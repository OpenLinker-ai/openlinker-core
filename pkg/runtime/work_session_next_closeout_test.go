package runtime_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func stopSessionRows(page sessionJSON) (string, []sessionJSON) {
	coverage := ""
	for _, v := range page["coverage"].([]any) {
		row := v.(sessionJSON)
		if row["source"] == "sessions" {
			coverage = row["state"].(string)
		}
	}
	var rows []sessionJSON
	for _, v := range page["items"].([]any) {
		row := v.(sessionJSON)
		if row["source"] == "sessions" && row["disposition"] == "specialist" {
			rows = append(rows, row)
		}
	}
	return coverage, rows
}

func TestWorkSessionNextResidualCloseout(t *testing.T) {
	for _, condition := range []string{"archive", "archive_disabled", "archive_epoch", "withdrawn"} {
		t.Run(condition, func(t *testing.T) {
			f := nextSessionWithHandover(t, runtime.DefaultRuntimeLeaseConfig(), true, "fresh_session.v1", "readonly_input.v1")
			_, member := f.active()
			const privateText = "secret draft before session closure"
			turn := f.sendFresh(nextText(privateText))
			f.claimFresh(turn)
			f.attest()
			w := f.workerFixture
			identity := w.offer.AttemptIdentity
			run := identity.RunID
			for _, path := range []string{"/handover", "/closeout"} {
				state, rows := stopSessionRows(f.view(f.owner, path))
				require.Equal(t, "unresolved", state)
				require.Len(t, rows, 1)
				require.Equal(t, "wait_execution", rows[0]["kind"])
				require.Empty(t, rows[0]["allowed_actions"])
				require.Equal(t, f.target(), rows[0]["target"])
			}
			if condition == "withdrawn" {
				f.leave(f.observer, member)
			} else {
				rev := f.read(f.owner, f.path())["revision"].(string)
				f.act(f.owner, "archive", f.path()+"/archive", f.target(), rev, sessionJSON{"archived": true})
			}
			require.Eventually(t, func() bool {
				return f.count("SELECT count(*) FROM runs WHERE id=$1 AND cancel_request_id IS NOT NULL", run) == 1
			}, 20*time.Second, 100*time.Millisecond)
			if condition == "archive_disabled" {
				f.execNext("UPDATE agents SET lifecycle_status='disabled' WHERE creator_id=$1", f.owner)
			}
			if condition == "archive_epoch" {
				f.execNext("UPDATE work_accounts SET eligible=false,pilot=false WHERE user_id=$1", f.owner)
				f.execNext("UPDATE work_accounts SET eligible=true,pilot=true WHERE user_id=$1", f.owner)
			}
			var request uuid.UUID
			require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT cancel_request_id FROM runs WHERE id=$1", run).Scan(&request))
			coordinator := runtime.NewRuntimeCancellationCoordinator(f.pool)
			cmd := runtime.RunCancelAckPayload{CancellationID: request, AttemptIdentity: identity, CancelState: runtime.RuntimeCancelStopping}
			prior := ""
			for _, phase := range []string{"requested", "stopping", "stopped", "replayed"} {
				if phase != "requested" {
					if phase != "stopping" {
						cmd.CancelState = runtime.RuntimeCancelStopped
					}
					end, err := coordinator.AckCancel(t.Context(), w.principal, cmd)
					require.NoError(t, err)
					require.Equal(t, cmd.CancelState, end.CancelState)
				}
				stopped := phase == "stopped" || phase == "replayed"
				for _, path := range []string{"/closeout", "/handover"} {
					page := f.view(f.owner, path)
					state, rows := stopSessionRows(page)
					t.Logf("phase=%s path=%s state=%s rows=%d", phase, path, state, len(rows))
					if stopped {
						require.Empty(t, rows)
						if condition != "withdrawn" {
							require.Equal(t, "clear", state)
						}
						continue
					}
					require.Equal(t, false, page["cleared"])
					require.Equal(t, "unresolved", state)
					require.Len(t, rows, 1)
					row := rows[0]
					require.Equal(t, "owner", row["role"])
					require.Contains(t, []string{"wait_stop", "verify_execution"}, row["kind"])
					require.Empty(t, row["allowed_actions"])
					require.Nil(t, row["label"])
					if condition == "archive_epoch" {
						require.Empty(t, row["target"])
						require.NotEqual(t, f.target()["session_id"], row["object_ref"])
					}
					if path == "/closeout" {
						ref := row["responsibility_ref"].(string)
						if prior != "" {
							require.Equal(t, prior, ref)
						}
						prior = ref
						detail := f.view(f.owner, path+"/"+ref)
						require.Empty(t, detail["allowed_actions"])
						require.Equal(t, row["action_ref"], detail["action_ref"])
						raw, err := json.Marshal([]sessionJSON{row, detail})
						require.NoError(t, err)
						for _, secret := range []string{privateText, identity.AttemptID.String(), identity.LeaseID.String(), run.String(), request.String(), turn, f.agent.id.String()} {
							require.NotContains(t, string(raw), secret)
						}
						for _, user := range []uuid.UUID{f.stranger, f.observer, f.proposer} {
							require.Equal(t, 404, f.next(user, "GET", path+"/"+ref, nil, nil).Code)
							_, other := stopSessionRows(f.view(user, path))
							require.Empty(t, other)
						}
					}
				}
				if stopped {
					require.Equal(t, 404, f.next(f.owner, "GET", "/closeout/"+prior, nil, nil).Code)
				}
			}
		})
	}
}
