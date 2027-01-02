package runtime_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/usertoken"
)

type originFixture struct {
	*collaborationFixture
	server                     *httptest.Server
	calls                      atomic.Int32
	path, entry, token, schema string
}

type originResponse struct {
	id, status, replay string
	code               int
	err                error
}

func newOriginFixture(t *testing.T, route string) *originFixture {
	t.Helper()
	t.Setenv("WORK_ITEMS_MODE", "on")
	t.Setenv("WORK_PILOT_USERS", "*")
	t.Setenv("WORK_BINDING_SECRET", uuid.NewString())
	t.Setenv("WORK_SOURCES_ENABLED", "true")
	pool := setupTestDB(t)
	owner := insertCreator(t, pool)
	f := &originFixture{path: "/api/v1/" + route, entry: "rest_sync", schema: "origin_" + strings.ReplaceAll(uuid.NewString(), "-", "")}
	if route == "runs" {
		f.entry = "rest_async"
	}
	respond := mockEndpointReturning(200, `{"output":{"text":"synthetic result"}}`)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.calls.Add(1)
		respond(w, r)
	}))
	t.Cleanup(target.Close)
	agent := insertAgent(t, pool, owner, target.URL, 0, "approved")
	f.collaborationFixture = newCollaborationFixture(t, pool, presenceAgent{id: agent, creatorID: owner})
	f.sources()
	f.token = presenceJWT(t, f.caller)
	f.exec("CREATE SCHEMA " + f.schema)
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), "DROP SCHEMA "+f.schema+" CASCADE")
		require.NoError(t, err)
	})
	f.exec(fmt.Sprintf(`
CREATE SEQUENCE %[1]s.attempts;
CREATE SEQUENCE %[1]s.captures;
CREATE FUNCTION %[1]s.observe_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM nextval('%[1]s.attempts');
    PERFORM pg_advisory_xact_lock_shared(hashtextextended(NEW.agent_id::text,390011));
    RETURN NEW;
END $$;
CREATE TRIGGER %[1]s_attempt BEFORE INSERT ON runs FOR EACH ROW
WHEN (NEW.agent_id='%[2]s'::uuid) EXECUTE FUNCTION %[1]s.observe_attempt();
CREATE FUNCTION %[1]s.observe_capture() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM nextval('%[1]s.captures');
    IF EXISTS(SELECT 1 FROM public.runs WHERE id=NEW.run_id AND input->>'text'='capture-failure') THEN
        RAISE EXCEPTION 'synthetic capture failure';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER %[1]s_capture AFTER INSERT ON work_run_origins FOR EACH ROW
WHEN (NEW.agent_id='%[2]s'::uuid) EXECUTE FUNCTION %[1]s.observe_capture();
CREATE FUNCTION %[1]s.reject_run() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'synthetic late rollback';
END $$;
CREATE TRIGGER zz_%[1]s_rollback AFTER INSERT ON runs FOR EACH ROW
WHEN (NEW.agent_id='%[2]s'::uuid AND NEW.input->>'text'='rollback') EXECUTE FUNCTION %[1]s.reject_run();
`, f.schema, agent))
	f.server = httptest.NewServer(f.echo)
	t.Cleanup(f.server.Close)
	f.server.Client().Timeout = 20 * time.Second
	return f
}

func (f *originFixture) create(key, input, token string) <-chan originResponse {
	f.t.Helper()
	body, err := json.Marshal(map[string]any{"agent_id": f.agent.id, "input": map[string]string{"text": input}})
	require.NoError(f.t, err)
	req, err := http.NewRequestWithContext(f.t.Context(), http.MethodPost, f.server.URL+f.path, bytes.NewReader(body))
	require.NoError(f.t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	ch := make(chan originResponse, 1)
	go func() {
		resp, err := f.server.Client().Do(req)
		if err != nil {
			ch <- originResponse{err: err}
			return
		}
		defer resp.Body.Close()
		var data struct {
			RunID  string `json:"run_id"`
			Status string `json:"status"`
		}
		err = json.NewDecoder(resp.Body).Decode(&data)
		ch <- originResponse{id: data.RunID, status: data.Status, replay: resp.Header.Get("Idempotency-Replayed"), code: resp.StatusCode, err: err}
	}()
	return ch
}

func (f *originFixture) checkCreated(r originResponse, proof bool) {
	f.t.Helper()
	require.NoError(f.t, r.err)
	require.Equal(f.t, 201, r.code)
	require.Empty(f.t, r.replay)
	require.NotEmpty(f.t, r.id)
	require.Eventually(f.t, func() bool {
		var ok bool
		return f.pool.QueryRow(f.t.Context(), "SELECT status='success' FROM runs WHERE id=$1 AND user_id=$2 AND agent_id=$3", r.id, f.caller, f.agent.id).Scan(&ok) == nil && ok
	}, 10*time.Second, 10*time.Millisecond)
	require.Equal(f.t, 1, f.count("SELECT count(*) FROM run_authorization_basis WHERE run_id=$1 AND basis='public'", r.id))
	if !proof {
		require.Zero(f.t, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1", r.id))
		return
	}
	require.Equal(f.t, 1, f.count(`SELECT count(*) FROM work_run_origins o JOIN runs r ON r.id=o.run_id
        WHERE r.id=$1 AND o.user_id=r.user_id AND o.agent_id=r.agent_id AND o.entry=$2 AND o.basis='public'
        AND o.status='success' AND o.finished_at=r.finished_at AND o.created_at=r.started_at
        AND o.expires_at=o.created_at+interval '4320 hours'`, r.id, f.entry))
}

func (f *originFixture) checkTotals(attempts, captures, executions, proofs int) {
	f.t.Helper()
	require.Equal(f.t, attempts, f.count("SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM "+f.schema+".attempts"))
	require.Equal(f.t, captures, f.count("SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM "+f.schema+".captures"))
	require.EqualValues(f.t, executions, f.calls.Load())
	require.Equal(f.t, executions, f.count("SELECT count(*) FROM runs WHERE agent_id=$1", f.agent.id))
	require.Equal(f.t, executions, f.count("SELECT count(*) FROM run_authorization_basis b JOIN runs r ON b.run_id=r.id WHERE r.agent_id=$1", f.agent.id))
	require.Equal(f.t, proofs, f.count("SELECT count(*) FROM work_run_origins WHERE agent_id=$1", f.agent.id))
}

func (f *originFixture) checkEarlyReturn(key, input, id string) {
	f.t.Helper()
	r := <-f.create(key, input, f.token)
	require.NoError(f.t, r.err)
	require.Equal(f.t, 200, r.code)
	require.Equal(f.t, "true", r.replay)
	require.Equal(f.t, id, r.id)
	require.Equal(f.t, "success", r.status)
}

func TestCollaborationOriginCreationOrders(t *testing.T) {
	for _, route := range []string{"run", "runs"} {
		for _, second := range []string{"same", "different"} {
			t.Run(route+"/"+second, func(t *testing.T) {
				f := newOriginFixture(t, route)
				lock, err := f.pool.Begin(t.Context())
				require.NoError(t, err)
				defer lock.Rollback(context.Background())
				var pid int32
				require.NoError(t, lock.QueryRow(t.Context(), "SELECT pg_backend_pid() FROM pg_advisory_xact_lock(hashtextextended($1,390011))", f.agent.id.String()).Scan(&pid))
				key := uuid.NewString()
				a, b := f.create(key, "same", f.token), f.create(key, second, f.token)
				require.Eventually(t, func() bool {
					var n int
					return f.pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity
                        WHERE datname=current_database() AND $1::int=ANY(pg_blocking_pids(pid))`, pid).Scan(&n) == nil && n == 2
				}, 8*time.Second, 10*time.Millisecond)
				f.checkTotals(2, 0, 0, 0)
				require.NoError(t, lock.Rollback(t.Context()))
				winner, loser := <-a, <-b
				input := "same"
				if winner.code != 201 {
					winner, loser = loser, winner
					input = second
				}
				f.checkCreated(winner, true)
				require.NoError(t, loser.err)
				if second == "same" {
					require.Contains(t, []int{200, 202}, loser.code)
					require.Equal(t, "true", loser.replay)
					require.Equal(t, winner.id, loser.id)
				} else {
					require.Equal(t, 409, loser.code)
					require.Empty(t, loser.replay)
					require.Empty(t, loser.id)
				}
				require.Equal(t, 1, f.count("SELECT count(*) FROM runs WHERE id=$1 AND input->>'text'=$2", winner.id, input))
				f.checkTotals(2, 1, 1, 1)
				f.exec("UPDATE agents SET visibility='private' WHERE id=$1", f.agent.id)
				f.checkEarlyReturn(key, input, winner.id)
				f.checkTotals(2, 1, 1, 1)
			})
		}
	}
}

func TestCollaborationOriginRollbackAndNoBackfill(t *testing.T) {
	for _, route := range []string{"run", "runs"} {
		t.Run(route, func(t *testing.T) {
			f := newOriginFixture(t, route)
			key := uuid.NewString()
			failed := <-f.create(key, "rollback", f.token)
			require.NoError(t, failed.err)
			require.Equal(t, 500, failed.code)
			require.Empty(t, failed.id)
			f.checkTotals(1, 1, 0, 0)
			f.exec("DROP FUNCTION " + f.schema + ".reject_run() CASCADE")
			first := <-f.create(key, "rollback", f.token)
			f.checkCreated(first, true)
			f.checkEarlyReturn(key, "rollback", first.id)
			f.checkTotals(2, 2, 1, 1)
			lossCount := runtime.RunOriginLosses()
			broken := <-f.create("capture-failure", "capture-failure", f.token)
			f.checkCreated(broken, false)
			f.checkEarlyReturn("capture-failure", "capture-failure", broken.id)
			require.Equal(t, lossCount+1, runtime.RunOriginLosses())
			f.checkTotals(3, 3, 2, 1)
			f.exec("UPDATE work_mode SET p1_sources_enabled=false,sources_enabled=false WHERE singleton")
			legacy := <-f.create("legacy", "legacy", f.token)
			f.checkCreated(legacy, false)
			f.exec("UPDATE work_mode SET sources_enabled=true,p1_sources_enabled=true WHERE singleton")
			f.checkEarlyReturn("legacy", "legacy", legacy.id)
			f.checkTotals(4, 3, 3, 1)
			tok, err := usertoken.NewService(f.pool).Create(t.Context(), f.caller, &usertoken.CreateRequest{Name: "synthetic", Scopes: []string{"agents:run", "runs:read"}})
			require.NoError(t, err)
			tokenRun := <-f.create("token", "token", tok.PlaintextToken)
			f.checkCreated(tokenRun, false)
			f.checkTotals(5, 3, 4, 1)
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, f.server.URL+"/api/v1/collaboration/eligible-runs", nil)
			require.NoError(t, err)
			req.Header.Set("Authorization", "Bearer "+f.token)
			req.Header.Set("Origin", f.cfg.FrontendURL)
			req.Header.Set("X-Collaboration-Schema", "1")
			eligible, err := f.server.Client().Do(req)
			require.NoError(t, err)
			defer eligible.Body.Close()
			require.Equal(t, 200, eligible.StatusCode)
			var data struct {
				Items []struct {
					SourceRef string `json:"source_ref"`
				} `json:"items"`
			}
			require.NoError(t, json.NewDecoder(eligible.Body).Decode(&data))
			require.Len(t, data.Items, 1)
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1 AND source_id=$2", first.id, data.Items[0].SourceRef))
		})
	}
}
