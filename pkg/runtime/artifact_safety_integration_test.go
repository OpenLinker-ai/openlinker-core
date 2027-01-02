package runtime_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestArtifactNextLiveRevocation(t *testing.T) {
	a := artifactRuntimeNext(t, "final_only")
	a.finish(a.result(0, artifactTextNext("live", "present")))
	member := a.add(a.observer, "observer")
	path := artifactLinksNext(t, a.workSessionWeb, a.observer, a.turn)["live.txt"]
	require.NotEmpty(t, path)
	artifactCheckBytesNext(t, a.workSessionWeb, a.observer, path, "live.txt", "present")
	tx, err := a.pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	var pid int32
	require.NoError(t, tx.QueryRow(t.Context(), "SELECT pg_backend_pid() FROM work_sessions WHERE id=$1 FOR UPDATE", a.session).Scan(&pid))
	code := make(chan int, 1)
	go func() { code <- a.request(a.observer, "GET", path, nil, nil).Code }()
	require.Eventually(t, func() bool {
		return a.count("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid))", pid) > 0
	}, 3*time.Second, 10*time.Millisecond)
	_, err = tx.Exec(t.Context(), "UPDATE work_session_members SET status='ended',ended_by=$1,ended_at=clock_timestamp(),version=version+1 WHERE id=$2", a.owner, member)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(t.Context()))
	require.Equal(t, 404, <-code)
	artifactCheckClosedNext(t, a.workSessionWeb, a.observer, path, path+"/preview", a.path(), a.path()+"/turns")
}

func TestArtifactNextRecoveryFences(t *testing.T) {
	a := artifactRuntimeNext(t, "final_only")
	result := a.result(0, artifactTextNext("before", "stored"))
	a.finish(result)
	path := a.ownFiles()["before.txt"]
	require.NotEmpty(t, path)
	_, err := a.pool.Exec(t.Context(), "UPDATE work_mode SET verified=false WHERE singleton")
	require.NoError(t, err)
	require.Equal(t, 503, a.request(a.owner, "GET", path, nil, nil).Code)
	_, err = a.pool.Exec(t.Context(), "UPDATE work_mode SET incarnation=incarnation+1,verified=true WHERE singleton")
	require.NoError(t, err)
	require.True(t, a.finish(result).Replayed)
	artifactCheckClosedNext(t, a.workSessionWeb, a.owner, path, path+"/preview")
	require.Empty(t, a.ownFiles())
	require.Zero(t, a.count("SELECT count(*) FROM runtime_artifact_publications p JOIN runtime_artifact_sources s ON p.source_id=s.id WHERE s.run_id=$1", a.identity.RunID))
	require.Equal(t, 1, a.count("SELECT count(*) FROM run_artifacts WHERE run_id=$1 AND content->>'text'='stored'", a.identity.RunID))
}

func TestArtifactNextAbortedAndFailedAttempts(t *testing.T) {
	a := artifactRuntimeNext(t, "stream_only")
	a.send(artifactEventNext(1, "rejected", "discard", false, true))
	request := retryableRuntimeResult(a.eventStoreFixture)
	request.FinalClientEventSeq = 1
	request.Error.RetryableHint = false
	ack, err := a.services.Runtime.FinalizeRuntimeResult(t.Context(), a.principal, request)
	require.NoError(t, err)
	require.Equal(t, "failed", ack.RunStatus)
	require.Empty(t, a.ownFiles())
	require.NotEqual(t, "ok", a.state("rejected"))
	require.Zero(t, a.count("SELECT count(*) FROM runtime_artifact_publications p JOIN runtime_artifact_sources s ON s.id=p.source_id WHERE s.run_id=$1", a.identity.RunID))
}

func TestArtifactNextSingleStreamFork(t *testing.T) {
	a := artifactRuntimeNext(t, "stream_only")
	ev := artifactEventNext(1, "fork", "original", false, true)
	a.send(ev)
	other := artifactEventNext(1, "fork", "other", false, true)
	_, err := a.services.Runtime.AppendRuntimeEvent(t.Context(), a.principal, a.identity, other)
	require.True(t, runtime.IsRuntimeEventError(err, runtime.RuntimeEventErrorIDConflict))
	a.send(artifactEventNext(2, "other", "safe", false, true))
	a.finish(a.result(2))
	require.Equal(t, "conflict", a.state("fork"))
	require.Equal(t, "ok", a.state("other"))
	files := a.ownFiles()
	require.Len(t, files, 1)
	artifactCheckBytesNext(t, a.workSessionWeb, a.owner, files["other.txt"], "other.txt", "safe")
}

func TestArtifactNextTerminalSequenceFork(t *testing.T) {
	a := artifactRuntimeNext(t, "stream_only")
	event := artifactEventNext(1, "event", "confirmed", false, true)
	a.send(event)
	a.finish(a.result(1))
	files := a.ownFiles()
	require.Len(t, files, 1)
	duplicate := event
	duplicate.ClientEventID = uuid.New()
	_, err := a.services.Runtime.AppendRuntimeEvent(t.Context(), a.principal, a.identity, duplicate)
	require.True(t, runtime.IsRuntimeEventError(err, runtime.RuntimeEventErrorRunAlreadyTerminal))
	require.Equal(t, files, a.ownFiles())
	duplicate.Payload = artifactEventNext(1, "event", "altered", false, true).Payload
	_, err = a.services.Runtime.AppendRuntimeEvent(t.Context(), a.principal, a.identity, duplicate)
	require.True(t, runtime.IsRuntimeEventError(err, runtime.RuntimeEventErrorRunAlreadyTerminal))
	require.Equal(t, "conflict", a.state("event"))
	artifactCheckClosedNext(t, a.workSessionWeb, a.owner, files["event.txt"])
}

func TestArtifactNextNoRawProjectionFallback(t *testing.T) {
	a := artifactRuntimeNext(t, "stream_only")
	clear := artifactRejectNext(t, a, "run_artifact_chunks")
	ev := artifactEventNext(1, "missing-copy", "retrieved", false, true)
	a.send(ev)
	clear()
	require.Empty(t, a.ownFiles())
	a.finish(a.result(1))
	files := a.ownFiles()
	require.Len(t, files, 1)
	artifactCheckBytesNext(t, a.workSessionWeb, a.owner, files["missing-copy.txt"], "missing-copy.txt", "retrieved")
	require.Equal(t, 1, a.count("SELECT count(*) FROM run_artifacts WHERE run_id=$1 AND source_artifact_id='missing-copy' AND content->>'text'='retrieved'", a.identity.RunID))
	require.True(t, a.send(ev).Replayed)
	require.Equal(t, files, a.ownFiles())
}

func TestArtifactNextOrderedRaces(t *testing.T) {
	a := artifactRuntimeNext(t, "stream_only")
	services := []*runtime.Service{a.services.Runtime, runtime.NewService(a.pool, a.cfg)}
	type result struct {
		ack runtime.RuntimeEventAck
		err error
	}
	const rounds = 100
	for round := range rounds {
		ev := artifactEventNext(int64(round+1), fmt.Sprintf("piece-%03d", round), "stable", false, true)
		gate := make(chan struct{})
		replies := make(chan result, 2)
		for _, service := range services {
			go func() {
				<-gate
				ack, err := service.AppendRuntimeEvent(t.Context(), a.principal, a.identity, ev)
				replies <- result{ack, err}
			}()
		}
		close(gate)
		first, second := <-replies, <-replies
		require.NoError(t, first.err)
		require.NoError(t, second.err)
		require.Equal(t, first.ack.EventID, second.ack.EventID)
		require.NotEqual(t, first.ack.Inserted, second.ack.Inserted)
	}
	a.finish(a.result(rounds))
	require.Len(t, a.ownFiles(), rounds)
	require.Equal(t, rounds, a.count("SELECT count(*) FROM runtime_artifact_publications p JOIN runtime_artifact_sources s ON s.id=p.source_id WHERE s.run_id=$1", a.identity.RunID))
	require.Equal(t, rounds, a.count("SELECT count(*) FROM run_artifact_chunks WHERE run_id=$1", a.identity.RunID))
	t.Log("100 separate event identities, two service instances, one receipt and one publication per identity")
}

func TestArtifactNextMigration(t *testing.T) {
	dsn := os.Getenv("ART_MIGRATION_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires a separate disposable Core predecessor in ART_MIGRATION_TEST_DATABASE_URL")
	}
	t.Setenv("SESSION_TEST_DATABASE_URL", dsn)
	a := artifactRuntimeNext(t, "final_only")
	require.Equal(t, 1, a.count("SELECT count(*) WHERE to_regclass('public.runtime_artifact_sources') IS NULL"))
	dir := os.Getenv("ART_MIGRATIONS_DIR")
	if dir == "" {
		dir = filepath.Join("..", "..", "migrations")
	}
	read := func(direction string) string {
		raw, err := os.ReadFile(filepath.Join(dir, "120_runtime_artifact_publications."+direction+".sql"))
		require.NoError(t, err)
		return string(raw)
	}
	up, down := read("up"), read("down")
	oldID := uuid.New()
	_, err := a.pool.Exec(t.Context(), `INSERT INTO run_artifacts(id,run_id,artifact_type,title,content,visibility)
        VALUES($1,$2,'text','legacy','{"text":"not verified"}','shared')`, oldID, a.identity.RunID)
	require.NoError(t, err)
	require.Empty(t, a.ownFiles())
	apply := func(sql string) error {
		conn, err := pgx.Connect(t.Context(), dsn)
		require.NoError(t, err)
		defer conn.Close(context.Background())
		_, err = conn.Exec(t.Context(), sql)
		return err
	}
	require.NoError(t, apply(up))
	require.Empty(t, a.ownFiles())
	require.Error(t, apply(up))
	require.NoError(t, apply(down))
	require.Empty(t, a.ownFiles())
	require.NoError(t, apply(up))
	a.finish(a.result(0, artifactTextNext("current", "verified")))
	require.Len(t, a.ownFiles(), 1)
	require.ErrorContains(t, apply(down), "runtime artifact")
	require.Equal(t, 1, a.count("SELECT count(*) FROM run_artifacts WHERE id=$1 AND content->>'text'='not verified' AND visibility='shared' AND source_artifact_id IS NULL", oldID))
	require.Equal(t, 1, a.count("SELECT count(*) FROM runtime_artifact_sources WHERE run_id=$1", a.identity.RunID))
	require.Error(t, apply(`UPDATE runtime_artifact_sources SET attempt_id=gen_random_uuid()`))
	require.Error(t, apply(`UPDATE runtime_artifact_publications SET body='tampered'`))
	require.Error(t, apply(`INSERT INTO runtime_artifact_parts SELECT * FROM runtime_artifact_parts LIMIT 1`))
	require.NoError(t, apply("ALTER TABLE runtime_artifact_parts RENAME TO unavailable_parts"))
	defer func() { require.NoError(t, apply("ALTER TABLE unavailable_parts RENAME TO runtime_artifact_parts")) }()
	r := a.request(a.owner, "GET", a.path(), nil, nil)
	require.Equal(t, 503, r.Code)
	require.NotContains(t, r.Body.String(), "verified")
}
