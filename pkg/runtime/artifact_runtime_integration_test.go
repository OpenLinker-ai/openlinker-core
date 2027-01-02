package runtime_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

type artifactCaseNext struct {
	*workSessionWeb
	eventStoreFixture
	turn string
}

func artifactRuntimeNext(t *testing.T, modes ...string) *artifactCaseNext {
	t.Helper()
	return artifactSessionNext(t, newWorkSessionWeb(t), modes...)
}

func artifactSessionNext(t *testing.T, web *workSessionWeb, modes ...string) *artifactCaseNext {
	t.Helper()
	shared := *web
	f := &shared
	features := []string{}
	for _, mode := range modes {
		features = append(features, "artifact_text."+mode+".v1")
	}
	fixture := insertEventStoreExecutingAttempt(t, f.pool, 5*time.Minute, features...)
	a := &artifactCaseNext{workSessionWeb: f, eventStoreFixture: fixture, turn: uuid.NewString()}
	a.session = uuid.NewString()
	a.agent.id = fixture.identity.AgentID
	require.NoError(t, a.pool.QueryRow(t.Context(), "SELECT user_id FROM runs WHERE id=$1", a.identity.RunID).Scan(&a.owner))
	a.logins[a.owner] = presenceJWT(t, a.owner)
	root := "work-" + a.session
	require.NoError(t, pgx.BeginFunc(t.Context(), a.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `INSERT INTO work_sessions(id,owner_id,owner_epoch,agent_id,root_context_id,reserved,title)
           SELECT $1,user_id,epoch,$3,$4,true,'Artifact case' FROM work_accounts WHERE user_id=$2`, a.session, a.owner, a.agent.id, root); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `INSERT INTO work_session_turns(id,session_id,run_id,executor_id) VALUES($1,$2,$3,$4)`, a.turn, a.session, a.identity.RunID, a.owner); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `INSERT INTO a2a_context_mappings(run_id,user_id,agent_id,root_context_id,protocol_context_id,protocol_task_id)
            VALUES($1,$2,$3,$4,$4,'task')`, a.identity.RunID, a.owner, a.agent.id, root)
		return err
	}))
	return a
}

func artifactTextNext(key string, body any) sessionJSON {
	return sessionJSON{"artifact_id": key, "title": key + ".txt", "artifact_type": "text", "visibility": "shared", "content": body}
}

func artifactEventNext(seq int64, key string, body any, appendPart, last bool) runtime.RuntimeEventRequest {
	p := artifactTextNext(key, body)
	p["append"], p["last_chunk"] = appendPart, last
	return runtime.RuntimeEventRequest{ClientEventSeq: seq, ClientEventID: uuid.New(), EventType: "run.artifact.delta", Payload: p}
}

func (a *artifactCaseNext) send(ev runtime.RuntimeEventRequest) runtime.RuntimeEventAck {
	a.t.Helper()
	ack, err := a.services.Runtime.AppendRuntimeEvent(a.t.Context(), a.principal, a.identity, ev)
	require.NoError(a.t, err)
	return ack
}

func (a *artifactCaseNext) result(seq int64, raw ...any) runtime.RuntimeResultRequest {
	r := successfulRuntimeResult(a.eventStoreFixture, sessionJSON{"message": "ordinary"})
	r.FinalClientEventSeq = seq
	if len(raw) != 0 {
		r.Output["artifacts"] = raw
	}
	return r
}

func (a *artifactCaseNext) finish(r runtime.RuntimeResultRequest) runtime.RuntimeResultAck {
	a.t.Helper()
	ack, err := a.services.Runtime.FinalizeRuntimeResult(a.t.Context(), a.principal, r)
	require.NoError(a.t, err)
	require.Equal(a.t, "success", ack.RunStatus)
	require.Equal(a.t, 1, a.count("SELECT count(*) FROM runs WHERE id=$1 AND result_id=$2 AND status='success' AND latest_attempt_id=$3", a.identity.RunID, r.ResultID, a.identity.AttemptID))
	require.Equal(a.t, 1, a.count("SELECT count(*) FROM run_events WHERE run_id=$1 AND event_type='run.completed'", a.identity.RunID))
	return ack
}

func (a *artifactCaseNext) ownFiles() map[string]string {
	a.t.Helper()
	return artifactLinksNext(a.t, a.workSessionWeb, a.owner, a.turn)
}

func (a *artifactCaseNext) state(key string) string {
	a.t.Helper()
	var state string
	require.NoError(a.t, a.pool.QueryRow(a.t.Context(), `SELECT state FROM runtime_artifact_sources WHERE run_id=$1 AND attempt_id=$2 AND source_artifact_id=$3`, a.identity.RunID, a.identity.AttemptID, key).Scan(&state))
	return state
}

func TestArtifactNextRuntimeMatrix(t *testing.T) {
	for _, tc := range []struct {
		name          string
		modes         []string
		stream, final bool
		want          string
	}{
		{"only-final", []string{"final_only"}, false, true, "ok"},
		{"only-stream", []string{"stream_only"}, true, false, "ok"},
		{"both", []string{"both"}, true, true, "ok"},
		{"missing-stream", []string{"both"}, false, true, "incomplete"},
		{"missing-final", []string{"both"}, true, false, "incomplete"},
		{"extra-stream", []string{"final_only"}, true, true, "conflict"},
		{"extra-final", []string{"stream_only"}, true, true, "conflict"},
		{"unverified", nil, false, true, "incomplete"},
		{"contradictory", []string{"stream_only", "final_only"}, true, true, "incomplete"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := artifactRuntimeNext(t, tc.modes...)
			var seq int64
			if tc.stream {
				seq = 2
				last := artifactEventNext(2, "case", sessionJSON{"text": artifactBodyNext[2:]}, true, true)
				require.True(t, a.send(last).Inserted)
				require.True(t, a.send(last).Replayed)
				require.Empty(t, a.ownFiles())
				_, err := a.services.Runtime.FinalizeRuntimeResult(t.Context(), a.principal, a.result(2))
				require.True(t, runtime.IsRuntimeResultError(err, runtime.RuntimeResultErrorEventsMissing))
				require.True(t, a.send(artifactEventNext(1, "case", artifactBodyNext[:2], false, false)).Inserted)
				require.Empty(t, a.ownFiles())
			}
			request := a.result(seq)
			if tc.final {
				request = a.result(seq, artifactTextNext("case", artifactBodyNext))
			}
			if tc.name == "unverified" {
				request.Output["source_mode"] = "final_only"
			}
			require.False(t, a.finish(request).Replayed)
			require.True(t, a.finish(request).Replayed)
			require.Equal(t, tc.want, a.state("case"))
			if tc.want == "ok" {
				files := a.ownFiles()
				require.Len(t, files, 1)
				artifactCheckBytesNext(t, a.workSessionWeb, a.owner, files["case.txt"], "case.txt", artifactBodyNext)
				require.Equal(t, 1, a.count(`SELECT count(*) FROM runtime_artifact_publications p JOIN runtime_artifact_sources s ON s.id=p.source_id
                    WHERE s.run_id=$1 AND s.expected_tail=$2 AND s.projected_through=s.expected_tail AND p.revision=s.revision
                    AND p.size_bytes=octet_length(p.body) AND p.digest=sha256(convert_to(p.body,'UTF8'))`, a.identity.RunID, seq))
				rows, err := a.services.Runtime.ListRunArtifacts(t.Context(), a.owner, a.identity.RunID)
				require.NoError(t, err)
				require.Len(t, rows, 1)
				require.Equal(t, artifactBodyNext, rows[0].Content["text"])
			} else {
				require.Empty(t, a.ownFiles())
			}
		})
	}
}

func TestArtifactNextIsolationAndCorrection(t *testing.T) {
	a := artifactRuntimeNext(t, "final_only")
	good := artifactTextNext("good", sessionJSON{"text": "sealed"})
	r := a.result(0, artifactTextNext("same", "single"), artifactTextNext("same", sessionJSON{"text": "single"}),
		artifactTextNext("conflict", "a"), artifactTextNext("conflict", "b"), good)
	a.finish(r)
	require.Equal(t, "conflict", a.state("conflict"))
	files := a.ownFiles()
	require.Len(t, files, 2)
	artifactCheckBytesNext(t, a.workSessionWeb, a.owner, files["good.txt"], "good.txt", "sealed")
	alternate := r
	alternate.Output = sessionJSON{"message": "ordinary", "artifacts": []any{
		artifactTextNext("same", "single"), artifactTextNext("same", sessionJSON{"text": "single"}),
		artifactTextNext("conflict", "a"), artifactTextNext("conflict", "b"), artifactTextNext("good", "different")}}
	stranger := a.principal
	stranger.AgentID = uuid.New()
	_, err := a.services.Runtime.FinalizeRuntimeResult(t.Context(), stranger, alternate)
	require.Error(t, err)
	require.Equal(t, files, a.ownFiles())
	for range 2 {
		_, err = a.services.Runtime.FinalizeRuntimeResult(t.Context(), a.principal, alternate)
		require.True(t, runtime.IsRuntimeResultError(err, runtime.RuntimeResultErrorResultIDConflict))
		require.True(t, a.finish(r).Replayed)
	}
	artifactCheckClosedNext(t, a.workSessionWeb, a.owner, files["good.txt"], files["good.txt"]+"/preview")
	require.Equal(t, "conflict", a.state("good"))
	require.Equal(t, "ok", a.state("same"))
	require.Equal(t, 1, a.count(`SELECT count(*) FROM runtime_artifact_corrections c JOIN runtime_artifact_sources s ON c.source_id=s.id WHERE s.run_id=$1 AND s.source_artifact_id='good'`, a.identity.RunID))
	require.Equal(t, 1, a.count(`SELECT count(*) FROM run_artifacts WHERE run_id=$1 AND source_artifact_id='good' AND content->>'text'='sealed'`, a.identity.RunID))
	require.Equal(t, 1, a.count(`SELECT count(*) FROM run_artifacts WHERE run_id=$1 AND source_artifact_id='same'`, a.identity.RunID))
}

func TestArtifactNextAttemptAndEventConflict(t *testing.T) {
	a := artifactRuntimeNext(t, "stream_only")
	old := artifactEventNext(1, "number", "old-", true, true)
	a.send(old)
	oldID := a.identity
	a.identity = rotateEventStoreAttempt(t, a.pool, a.eventStoreFixture)
	x := artifactEventNext(1, "number", sessionJSON{"text": "new"}, true, true)
	a.send(x)
	a.send(artifactEventNext(2, "other", "kept", true, true))
	a.finish(a.result(2))
	files := a.ownFiles()
	require.Len(t, files, 2)
	artifactCheckBytesNext(t, a.workSessionWeb, a.owner, files["number.txt"], "number.txt", "new")
	rows, err := a.services.Runtime.ListRunArtifacts(t.Context(), a.owner, a.identity.RunID)
	require.NoError(t, err)
	for _, v := range rows {
		if v.SourceArtifactID == "number" {
			require.Equal(t, "new", v.Content["text"])
		}
	}
	stale := old
	stale.Payload = artifactEventNext(1, "number", "old-conflict", true, true).Payload
	_, err = a.services.Runtime.AppendRuntimeEvent(t.Context(), a.principal, oldID, stale)
	require.True(t, runtime.IsRuntimeEventError(err, runtime.RuntimeEventErrorIDConflict))
	require.Equal(t, files, a.ownFiles())
	wrongLease := a.identity
	wrongLease.LeaseID = uuid.New()
	altered := x
	altered.Payload = artifactEventNext(1, "number", "new-conflict", true, true).Payload
	_, err = a.services.Runtime.AppendRuntimeEvent(t.Context(), a.principal, wrongLease, altered)
	require.Error(t, err)
	require.Equal(t, files, a.ownFiles())
	for range 2 {
		_, err = a.services.Runtime.AppendRuntimeEvent(t.Context(), a.principal, a.identity, altered)
		require.True(t, runtime.IsRuntimeEventError(err, runtime.RuntimeEventErrorIDConflict))
	}
	require.True(t, a.send(x).Replayed)
	require.Equal(t, "conflict", a.state("number"))
	require.Len(t, a.ownFiles(), 1)
	artifactCheckClosedNext(t, a.workSessionWeb, a.owner, files["number.txt"])
	artifactCheckBytesNext(t, a.workSessionWeb, a.owner, files["other.txt"], "other.txt", "kept")
}

func TestArtifactNextWireAndChecksum(t *testing.T) {
	a := artifactRuntimeNext(t, "both")
	mixed := artifactEventNext(1, "wire", sessionJSON{"text": "visible"}, true, true)
	raw, err := json.Marshal(sessionJSON{"attempt_identity": a.identity, "client_event_id": mixed.ClientEventID, "client_event_seq": 1, "event_type": mixed.EventType, "payload": mixed.Payload})
	require.NoError(t, err)
	unsafe := bytes.Replace(raw, []byte(`"text":"visible"`), []byte(`"text":"wrong","te\u0078t":"visible"`), 1)
	payload, err := runtime.DecodeRuntimeBody[runtime.RunEventPayload](bytes.NewReader(unsafe))
	require.NoError(t, err)
	a.send(payload.StoreRequest())
	checksum := artifactEventNext(2, "checksum", "bad", true, true)
	checksum.Payload["parts_sha256"] = strings.Repeat("0", 64)
	a.send(checksum)
	a.send(artifactEventNext(3, "wire2", "approved", true, true))
	a.send(artifactEventNext(4, "wire3", "yes", true, true))
	a.send(artifactEventNext(5, "safe", "good", true, true))
	result := a.result(5, artifactTextNext("wire", "visible"), artifactTextNext("checksum", "bad"), artifactTextNext("wire2", "approved"), artifactTextNext("wire3", "yes"), artifactTextNext("safe", "good"))
	raw, err = json.Marshal(result)
	require.NoError(t, err)
	raw = bytes.Replace(raw, []byte(`"content":"approved"`), []byte(`"content":"discard","content":"approved"`), 1)
	raw = bytes.Replace(raw, []byte(`"content":"yes"`), []byte(`"content":"\ud800"`), 1)
	body, err := runtime.DecodeRuntimeBody[runtime.RunResultPayload](bytes.NewReader(raw))
	require.NoError(t, err)
	parsed, err := body.FinalizerRequest()
	require.NoError(t, err)
	a.finish(parsed)
	require.Equal(t, "invalid_shape", a.state("wire"))
	require.Equal(t, "invalid_shape", a.state("wire2"))
	require.Equal(t, "invalid_shape", a.state("wire3"))
	require.NotEqual(t, "ok", a.state("checksum"))
	files := a.ownFiles()
	require.Len(t, files, 1)
	artifactCheckBytesNext(t, a.workSessionWeb, a.owner, files["safe.txt"], "safe.txt", "good")
}

func TestArtifactNextStreamBoundaries(t *testing.T) {
	a := artifactRuntimeNext(t, "stream_only")
	cases := []runtime.RuntimeEventRequest{
		artifactEventNext(1, "missing", "draft", true, false),
		artifactEventNext(2, "reset", "old", true, false),
		artifactEventNext(3, "reset", "", false, true),
		artifactEventNext(4, "good", "replace", true, false),
		artifactEventNext(5, "good", sessionJSON{"text": "new"}, false, true),
		artifactEventNext(6, "oversize", strings.Repeat("x", 2*1024*1024), true, false),
		artifactEventNext(7, "oversize", strings.Repeat("y", 2*1024*1024+1), true, true),
		artifactEventNext(8, "mixed", "old", true, false),
		artifactEventNext(9, "mixed", "new", true, true),
		artifactEventNext(10, "unknown", "first", true, false),
		artifactEventNext(11, "unknown", "last", true, true),
	}
	cases[7].Payload["visibility"] = "private"
	delete(cases[9].Payload, "artifact_id")
	delete(cases[10].Payload, "artifact_id")
	for _, ev := range cases {
		a.send(ev)
	}
	a.finish(a.result(int64(len(cases))))
	require.Equal(t, "incomplete", a.state("missing"))
	require.Equal(t, "too_large", a.state("oversize"))
	require.NotEqual(t, "ok", a.state("mixed"))
	require.NotEqual(t, "ok", a.state("reset"))
	require.Equal(t, 2, a.count("SELECT count(*) FROM runtime_artifact_sources WHERE run_id=$1 AND source_artifact_id IS NULL", a.identity.RunID))
	require.Equal(t, 2, a.count("SELECT count(DISTINCT p.generation) FROM runtime_artifact_parts p JOIN runtime_artifact_sources s ON s.id=p.source_id WHERE s.run_id=$1 AND s.source_artifact_id='good'", a.identity.RunID))
	require.Zero(t, a.count("SELECT count(*) FROM run_artifacts WHERE run_id=$1 AND source_artifact_id='default'", a.identity.RunID))
	files := a.ownFiles()
	require.Len(t, files, 1)
	artifactCheckBytesNext(t, a.workSessionWeb, a.owner, files["good.txt"], "good.txt", "new")
}

func artifactRejectNext(t *testing.T, a *artifactCaseNext, table string) func() {
	t.Helper()
	name := "art_block_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	ddl := fmt.Sprintf(`CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $a$ BEGIN RAISE EXCEPTION 'synthetic ART persistence failure'; END $a$;
         CREATE TRIGGER %s BEFORE INSERT ON %s FOR EACH ROW EXECUTE FUNCTION %s()`, name, name, table, name)
	_, err := a.pool.Exec(t.Context(), ddl)
	require.NoError(t, err)
	undo := sync.OnceFunc(func() {
		_, e := a.pool.Exec(context.Background(), fmt.Sprintf("DROP TRIGGER %s ON %s; DROP FUNCTION %s()", name, table, name))
		require.NoError(t, e)
	})
	t.Cleanup(undo)
	return undo
}

func TestArtifactNextProjectionRecovery(t *testing.T) {
	a := artifactRuntimeNext(t, "both")
	ev := artifactEventNext(1, "commit", sessionJSON{"text": "sealed"}, true, true)
	clear := artifactRejectNext(t, a, "runtime_artifact_parts")
	_, err := a.services.Runtime.AppendRuntimeEvent(t.Context(), a.principal, a.identity, ev)
	require.Error(t, err)
	require.Zero(t, a.count("SELECT count(*) FROM run_events WHERE run_id=$1 AND client_event_seq=1", a.identity.RunID))
	clear()
	a.send(ev)
	r := a.result(1, artifactTextNext("commit", "sealed"))
	clear = artifactRejectNext(t, a, "runtime_artifact_parts")
	_, err = a.services.Runtime.FinalizeRuntimeResult(t.Context(), a.principal, r)
	require.Error(t, err)
	assertFinalizerAttemptStillExecuting(t, a.pool, a.identity.RunID, a.identity.AttemptID)
	require.Empty(t, a.ownFiles())
	clear()
	clear = artifactRejectNext(t, a, "runtime_artifact_publications")
	require.False(t, a.finish(r).Replayed)
	require.Equal(t, "pending", a.state("commit"))
	require.Empty(t, a.ownFiles())
	clear()
	restarted := collaboration.NewHandler(a.pool, a.cfg, runtime.NewService(a.pool, a.cfg))
	require.NoError(t, restarted.Tick(t.Context()))
	require.NoError(t, restarted.Tick(t.Context()))
	require.Equal(t, "ok", a.state("commit"))
	files := a.ownFiles()
	require.Len(t, files, 1)
	artifactCheckBytesNext(t, a.workSessionWeb, a.owner, files["commit.txt"], "commit.txt", "sealed")
	require.True(t, a.finish(r).Replayed)
	require.Equal(t, 1, a.count("SELECT count(*) FROM runtime_artifact_publications p JOIN runtime_artifact_sources s ON s.id=p.source_id WHERE s.run_id=$1", a.identity.RunID))
	_, err = a.pool.Exec(t.Context(), `DELETE FROM runtime_artifact_parts p USING runtime_artifact_sources s WHERE s.run_id=$1 AND s.id=p.source_id AND p.origin='stream'`, a.identity.RunID)
	require.NoError(t, err)
	artifactCheckClosedNext(t, a.workSessionWeb, a.owner, files["commit.txt"], files["commit.txt"]+"/preview")
	require.True(t, a.finish(r).Replayed)
	require.Empty(t, a.ownFiles())
}

func TestArtifactNextUnpublishableRunsDoNotBlockOthers(t *testing.T) {
	a := artifactRuntimeNext(t, "final_only")
	clear := artifactRejectNext(t, a, "runtime_artifact_publications")
	cases := []*artifactCaseNext{a}
	for range 32 {
		cases = append(cases, artifactSessionNext(t, a.workSessionWeb, "final_only"))
	}
	for _, each := range cases {
		each.finish(each.result(0, artifactTextNext("late", "ready")))
		require.Equal(t, "pending", each.state("late"))
	}
	clear()
	stuck, last := cases[:32], cases[32]
	for _, each := range stuck {
		_, err := a.pool.Exec(t.Context(), `UPDATE work_accounts SET eligible=false WHERE user_id=$1`, each.owner)
		require.NoError(t, err)
	}
	restarted := collaboration.NewHandler(a.pool, a.cfg, runtime.NewService(a.pool, a.cfg))
	require.NoError(t, restarted.Tick(t.Context()))
	require.Equal(t, "ok", last.state("late"))
	for _, each := range stuck {
		require.Equal(t, "pending", each.state("late"))
	}
}

func TestArtifactNextConcurrentSeal(t *testing.T) {
	a := artifactRuntimeNext(t, "both")
	services := []*runtime.Service{a.services.Runtime, runtime.NewService(a.pool, a.cfg)}
	ev := artifactEventNext(1, "once", "verified", true, true)
	result := a.result(1, artifactTextNext("once", sessionJSON{"text": "verified"}))
	for _, phase := range []string{"event", "result"} {
		start := make(chan struct{})
		errors := make(chan error, 100)
		accepted := make(chan bool, 100)
		for i := range 100 {
			go func() {
				<-start
				service := services[i%2]
				if phase == "event" {
					ack, err := service.AppendRuntimeEvent(t.Context(), a.principal, a.identity, ev)
					accepted <- ack.Inserted
					errors <- err
				} else {
					ack, err := service.FinalizeRuntimeResult(t.Context(), a.principal, result)
					accepted <- !ack.Replayed
					errors <- err
				}
			}()
		}
		close(start)
		winners := 0
		for range 100 {
			require.NoError(t, <-errors)
			if <-accepted {
				winners++
			}
		}
		require.Equal(t, 1, winners)
		t.Logf("two services phase=%s requests=100 commits=%d", phase, winners)
	}
	require.Equal(t, 1, a.count("SELECT count(*) FROM run_artifact_chunks WHERE run_id=$1", a.identity.RunID))
	require.Equal(t, 2, a.count("SELECT count(*) FROM runtime_artifact_parts p JOIN runtime_artifact_sources s ON s.id=p.source_id WHERE s.run_id=$1", a.identity.RunID))
	files := a.ownFiles()
	require.Len(t, files, 1)
	artifactCheckBytesNext(t, a.workSessionWeb, a.owner, files["once.txt"], "once.txt", "verified")
}
