package runtime_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func (f *workSessionWeb) blockedApproval(member string, expire bool) (string, pgx.Tx, <-chan *httptest.ResponseRecorder) {
	t := f.t
	t.Helper()
	const text = "approve after runtime authorization"
	pid := f.propose(member, text)["proposal_id"].(string)
	target := sessionJSON{"session_id": f.session, "proposal_id": pid}
	adopt := f.command(f.owner, "adopt", f.path()+"/proposals/"+pid+"/adopt", target, "Q1", sessionJSON{"text": text, "member_id": member})
	gate, err := f.pool.Begin(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = gate.Rollback(context.Background()) })
	_, err = gate.Exec(t.Context(), "SELECT pg_advisory_xact_lock(hashtextextended('runtime-agent-profile:' || $1::uuid::text,0))", f.agent.id)
	require.NoError(t, err)
	if expire {
		_, err = f.pool.Exec(t.Context(), `UPDATE work_session_proposals
		SET created_at=clock_timestamp()-interval '1 hour',expires_at=clock_timestamp()+interval '3 seconds'
		WHERE id=$1`, pid)
		require.NoError(t, err)
	}
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- adopt() }()
	blocker := int32(gate.Conn().PgConn().PID())
	require.Eventually(t, func() bool {
		return f.count("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid))", blocker) == 1
	}, 2500*time.Millisecond, 10*time.Millisecond)
	return pid, gate, done
}

func TestWorkSessionApprovalLockAllowsExistingRunProgress(t *testing.T) {
	f := newWorkSessionWeb(t)
	w := f.worker(f.agent)
	f.create()
	member := f.add(f.proposer, "proposer")
	turn := f.act(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "running", "reference": nil})
	var run uuid.UUID
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT run_id FROM work_session_turns WHERE id=$1", turn["turn_id"]).Scan(&run))
	w.claim(run)
	_, gate, done := f.blockedApproval(member, false)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	event := runtime.RuntimeEventRequest{ClientEventID: uuid.New(), ClientEventSeq: 1, EventType: "run.message.delta", Payload: sessionJSON{"text": "live update"}}
	ack, err := f.services.Runtime.AppendRuntimeEvent(ctx, w.principal.EventPrincipal(), w.offer.AttemptIdentity.RuntimeIdentity(), event)
	require.NoError(t, gate.Commit(t.Context()))
	select {
	case rec := <-done:
		require.Equal(t, 201, rec.Code, rec.Body.String())
	case <-time.After(5 * time.Second):
		t.Fatal("approval did not return after release")
	}
	require.NoError(t, err)
	require.True(t, ack.Inserted)
	require.Contains(t, fmt.Sprint(f.read(f.proposer, f.path())["turns"]), "live update")
}

func TestWorkSessionRechecksExpiryAfterRuntimeLock(t *testing.T) {
	f := newWorkSessionWeb(t)
	f.create()
	member := f.add(f.proposer, "proposer")
	pid, gate, done := f.blockedApproval(member, true)
	require.Eventually(t, func() bool {
		return f.count("SELECT count(*) FROM work_session_proposals WHERE id=$1 AND expires_at<=clock_timestamp()", pid) == 1
	}, 5*time.Second, 25*time.Millisecond)
	require.NoError(t, gate.Commit(t.Context()))
	select {
	case rec := <-done:
		require.Equal(t, 409, rec.Code, rec.Body.String())
	case <-time.After(5 * time.Second):
		t.Fatal("expired approval did not return after release")
	}
	require.Zero(t, f.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", f.session))
	require.Zero(t, f.count("SELECT count(*) FROM runs WHERE agent_id=$1", f.agent.id))
	require.Zero(t, f.count("SELECT count(*) FROM runtime_signal_outbox WHERE agent_id=$1", f.agent.id))
	require.Zero(t, f.count("SELECT count(*) FROM work_session_proposals WHERE id=$1 AND state='adopted'", pid))
	require.Empty(t, f.read(f.owner, f.path())["proposals"])
}

func TestWorkSessionLateRollbackNeverDispatches(t *testing.T) {
	f := newWorkSessionWeb(t)
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"output":{"message":"done"}}`))
	}))
	t.Cleanup(server.Close)
	f.agent.id = insertAgent(t, f.pool, f.owner, server.URL, 0, "approved")
	f.create()
	send := f.command(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "retry after commit failure", "reference": nil})
	name := "test_session_commit_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err := f.pool.Exec(t.Context(), fmt.Sprintf(`CREATE FUNCTION %[1]s() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'synthetic late rollback'; END $$;
		CREATE CONSTRAINT TRIGGER %[1]s AFTER INSERT ON work_session_turns DEFERRABLE INITIALLY DEFERRED
		FOR EACH ROW WHEN (NEW.session_id='%[2]s'::uuid) EXECUTE FUNCTION %[1]s()`, name, uuid.MustParse(f.session)))
	require.NoError(t, err)
	remove := func() {
		_, dropErr := f.pool.Exec(context.Background(), fmt.Sprintf(`DROP TRIGGER IF EXISTS %[1]s ON work_session_turns; DROP FUNCTION IF EXISTS %[1]s()`, name))
		require.NoError(t, dropErr)
	}
	t.Cleanup(remove)
	failed := send()
	require.Equal(t, 503, failed.Code, failed.Body.String())
	require.NotContains(t, failed.Body.String(), "synthetic late rollback")
	require.Zero(t, f.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", f.session))
	require.Zero(t, f.count("SELECT count(*) FROM runs WHERE agent_id=$1", f.agent.id))
	require.Zero(t, f.count("SELECT count(*) FROM runtime_signal_outbox WHERE agent_id=$1", f.agent.id))
	require.Never(t, func() bool { return calls.Load() != 0 }, 150*time.Millisecond, 5*time.Millisecond)
	remove()
	rec := send()
	require.Equal(t, 201, rec.Code, rec.Body.String())
	require.Eventually(t, func() bool {
		return f.count("SELECT count(*) FROM runs WHERE agent_id=$1 AND status='success'", f.agent.id) == 1
	}, 5*time.Second, 25*time.Millisecond)
	require.Equal(t, 200, send().Code)
	require.Equal(t, int64(1), calls.Load())
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", f.session))
}
