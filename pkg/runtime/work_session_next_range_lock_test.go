package runtime_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestWorkSessionNextRangeAgentContention(t *testing.T) {
	for _, reason := range []string{"commit", "disabled", "membership", "expired", "busy", "canceled", "deadline"} {
		t.Run(reason, func(t *testing.T) {
			f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
			f.active()
			data := bytes.Repeat([]byte("x"), 64)
			file := f.uploadMaterial(data, "text/plain")
			turn := f.adoptFiles(f.proposeFiles("confirmed", file))
			fresh := f.claimFresh(turn)
			f.attest()
			items := fresh["inputs"].([]any)
			f.readAck(items[0].(sessionJSON), 0, []byte("confirmed"))
			entry := items[1].(sessionJSON)
			packet := f.inputAction(entry, "read", 0, len(data))
			raw, err := json.Marshal(packet)
			require.NoError(t, err)
			w := f.workerFixture
			tx, err := f.pool.Begin(t.Context())
			require.NoError(t, err)
			defer tx.Rollback(context.Background())
			tag, err := tx.Exec(t.Context(), "UPDATE agents SET total_calls=total_calls+1 WHERE id=$1", w.agent)
			require.NoError(t, err)
			require.EqualValues(t, 1, tag.RowsAffected())
			pid := int(tx.Conn().PgConn().PID())
			switch reason {
			case "disabled":
				tag, err = tx.Exec(t.Context(), "UPDATE agents SET lifecycle_status='disabled' WHERE id=$1", w.agent)
			case "membership":
				tag, err = tx.Exec(t.Context(), "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.observer)
			case "expired":
				tag, err = tx.Exec(t.Context(), "UPDATE work_material_uses SET expires_at=clock_timestamp() WHERE input_ref=$1 AND kind='input'", entry["input_ref"])
			}
			require.NoError(t, err)
			require.EqualValues(t, 1, tag.RowsAffected())
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if reason == "deadline" {
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(ctx, 125*time.Millisecond)
				defer stop()
			}
			path := "/api/v1/agent-runtime/runs/" + w.offer.AttemptIdentity.RunID.String() + "/readonly-inputs"
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, path, bytes.NewReader(raw))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+w.token)
			req.Header.Set(runtime.RuntimeNodeIDHeader, w.principal.NodeID.String())
			req.Header.Set(runtime.RuntimeAttachmentIDHeader, w.principal.AttachmentID.String())
			rec := httptest.NewRecorder()
			done := make(chan struct{})
			started := time.Now()
			go func() {
				defer close(done)
				f.echo.ServeHTTP(rec, req)
			}()
			timer := time.NewTimer(2 * time.Second)
			defer timer.Stop()
			for f.count("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND $1=ANY(pg_blocking_pids(pid))", pid) == 0 {
				select {
				case <-done:
					t.Fatalf("read returned before agent lock release status=%d", rec.Code)
				case <-timer.C:
					t.Fatal("read did not reach the agent lock")
				case <-time.After(2 * time.Millisecond):
				}
			}
			want := http.StatusConflict
			switch reason {
			case "canceled":
				cancel()
				want = http.StatusServiceUnavailable
			case "busy", "deadline":
				want = http.StatusServiceUnavailable
			default:
				time.Sleep(40 * time.Millisecond)
				require.NoError(t, tx.Commit(t.Context()))
				if reason == "commit" {
					want = http.StatusOK
				}
			}
			select {
			case <-done:
			case <-timer.C:
				t.Fatal("read exceeded bounded wait")
			}
			require.Equal(t, want, rec.Code)
			require.Contains(t, rec.Header().Get("Cache-Control"), "no-store")
			t.Logf("agent_lock=%s status=%d elapsed_ms=%d", reason, rec.Code, time.Since(started).Milliseconds())
			ranges := func() int {
				return f.count("SELECT count(*) FROM work_input_ranges WHERE input_ref=$1", entry["input_ref"])
			}
			if want != http.StatusOK {
				if want == http.StatusServiceUnavailable {
					if reason == "deadline" {
						require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
					}
					if reason == "busy" {
						require.NoError(t, ctx.Err())
					}
					require.NoError(t, tx.Commit(t.Context()))
				}
				require.NotContains(t, rec.Body.String(), base64.StdEncoding.EncodeToString(data))
				require.NotContains(t, decodePresenceObject(t, rec.Body.Bytes()), "data")
				require.Zero(t, ranges())
				return
			}
			result := decodePresenceObject(t, rec.Body.Bytes())
			require.Equal(t, base64.StdEncoding.EncodeToString(data), result["data"])
			require.Equal(t, nextSHA(data), result["sha256"])
			require.Equal(t, 1, ranges())
			f.machine("readonly-inputs", packet, 409)
			packet["action"], packet["sha256"] = "ack", result["sha256"]
			f.machine("readonly-inputs", packet, 200)
			f.machine("readonly-inputs", f.inputAction(entry, "verify", len(data), 0), 200)
			require.Equal(t, "received", f.view(f.owner, f.path()+"/input-status/"+turn)["state"])
			require.Equal(t, 1, ranges())
		})
	}
}

func TestWorkSessionNextRangeUnderOrdinaryTraffic(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
	f.active()
	const piece = 1 << 20
	raw := bytes.Repeat([]byte("x"), 9*piece)
	turn := f.adoptFiles(f.proposeFiles("confirmed", f.uploadMaterial(raw, "text/plain")))
	fresh := f.claimFresh(turn)
	f.attest()
	items := fresh["inputs"].([]any)
	f.readAck(items[0].(sessionJSON), 0, []byte("confirmed"))
	entry := items[1].(sessionJSON)
	require.Equal(t, nextSHA(raw), entry["sha256"])
	w := f.workerFixture
	material := w.offer
	offers := make([]*runtime.RunAssignedPayload, 6)
	for i := range offers {
		w.start(true)
		offers[i] = w.offer
	}
	w.offer = material
	results := runtime.NewResultFinalizer(f.pool, nil, nil)
	done := make(chan error, len(offers))
	start := make(chan struct{})
	for _, offer := range offers {
		go func() {
			<-start
			_, err := results.Finalize(t.Context(), w.principal.EventPrincipal(), runtime.RuntimeResultRequest{
				AttemptIdentity: offer.AttemptIdentity.RuntimeIdentity(), ResultID: uuid.New(), Status: "success", Output: sessionJSON{"summary": "done"},
			})
			done <- err
		}()
	}
	close(start)
	for offset := 0; offset < len(raw); offset += piece {
		packet := f.inputAction(entry, "read", offset, piece)
		reply := f.machine("readonly-inputs", packet, 200)
		data, err := base64.StdEncoding.DecodeString(reply["data"].(string))
		require.NoError(t, err)
		require.True(t, bytes.Equal(raw[offset:offset+piece], data))
		require.Equal(t, nextSHA(data), reply["sha256"])
		if offset == 0 {
			for range offers {
				require.NoError(t, <-done)
			}
			require.Equal(t, len(offers), f.count("SELECT count(*) FROM runs WHERE agent_id=$1 AND status='success'", w.agent))
			f.machine("readonly-inputs", f.inputAction(entry, "read", piece, piece), 409)
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_input_ranges WHERE input_ref=$1 AND acknowledged_at IS NULL", entry["input_ref"]))
		}
		packet["action"], packet["sha256"] = "ack", reply["sha256"]
		f.machine("readonly-inputs", packet, 200)
	}
	f.machine("readonly-inputs", f.inputAction(entry, "verify", len(raw), 0), 200)
	require.Equal(t, 9, f.count("SELECT count(*) FROM work_input_ranges WHERE input_ref=$1 AND acknowledged_at IS NOT NULL", entry["input_ref"]))
	require.Equal(t, "received", f.view(f.owner, f.path()+"/input-status/"+turn)["state"])
}
