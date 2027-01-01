package runtime_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func batchDuty(t *testing.T, page batchBody, want bool) batchBody {
	t.Helper()
	var result batchBody
	for _, row := range page["items"].([]any) {
		item := row.(batchBody)
		if item["source"] == "delegation" {
			require.Nil(t, result)
			result = item
		}
	}
	state := ""
	for _, row := range page["coverage"].([]any) {
		source := row.(batchBody)
		if source["source"] == "delegation" {
			state, _ = source["state"].(string)
		}
	}
	if want {
		require.False(t, page["cleared"].(bool))
		require.Equal(t, "unresolved", state)
		require.NotNil(t, result)
	} else {
		require.Equal(t, "clear", state)
		require.Nil(t, result)
	}
	return result
}

func TestNextBatchResidualHandover(t *testing.T) {
	for _, event := range []string{"token_version", "control_epoch", "incarnation", "account_epoch", "policy", "pilot", "single", "unused"} {
		t.Run(event, func(t *testing.T) {
			f, read := batchDeskFixture(t)
			var version int64
			self := func(path string, code int) batchBody {
				t.Helper()
				return read(f.actor, version, path, code)
			}
			var receipt batchBody
			switch event {
			case "unused":
				receipt = f.approve()
			case "single":
				receipt = f.begin()
				w := f.children[0]
				require.Equal(t, 202, requestSingle(f.parent, w))
				w.accept("")
				failure := w.result(false)
				failure.Error.ErrorCode = "STOP_UNCONFIRMED"
				w.finish(failure, 200)
			default:
				receipt = f.begin()
				f.delegate()
				for _, w := range f.children {
					w.accept("child")
				}
			}
			initial := batchDuty(t, self("closeout", 200), true)
			before := initial["responsibility_ref"].(string)
			self("closeout/"+before, 200)
			switch event {
			case "token_version", "single", "unused":
				f.exec("UPDATE users SET token_version=token_version+1 WHERE id=$1", f.actor)
				self("closeout", 401)
				version++
			case "account_epoch":
				f.exec("UPDATE work_accounts SET eligible=false,pilot=false WHERE user_id=$1", f.actor)
				f.exec("UPDATE work_accounts SET eligible=true,pilot=true WHERE user_id=$1", f.actor)
			case "control_epoch":
				f.exec("UPDATE work_mode SET verified=false WHERE singleton")
				f.exec("UPDATE work_mode SET verified=true WHERE singleton")
			case "incarnation":
				f.exec("UPDATE work_mode SET incarnation=incarnation+1 WHERE singleton")
			case "policy":
				f.exec("UPDATE runtime_delegation_policy SET mode='disabled'")
			case "pilot":
				f.exec("UPDATE runtime_delegation_pilots SET enabled=false WHERE user_id=$1", f.actor)
			}
			if event == "single" {
				f.parent.finish(f.parent.result(true), 200)
			}
			f.reconcile()
			self("closeout/"+before, 404)
			for _, path := range []string{"handover", "closeout"} {
				batchDuty(t, read(f.stranger, 0, path, 200), false)
				item := batchDuty(t, self(path, 200), event != "unused")
				if item == nil {
					continue
				}
				require.Equal(t, "delegation_verify", item["kind"])
				require.Equal(t, "specialist", item["disposition"])
				require.Equal(t, batchBody{"intent_id": f.plan["launch_intent"]}, item["target"])
				require.Equal(t, []any{"lookup"}, item["allowed_actions"])
				require.NotEqual(t, initial["action_ref"], item["action_ref"])
				if path == "closeout" {
					ref := item["responsibility_ref"].(string)
					read(f.stranger, 0, "closeout/"+ref, 404)
					detail := self("closeout/"+ref, 200)
					require.Equal(t, "verify", detail["lane"])
					require.Equal(t, []any{"lookup"}, detail["allowed_actions"])
					require.Equal(t, []any{"lookup"}, detail["verify"].(batchBody)["allowed"])
					raw, err := json.Marshal(detail)
					require.NoError(t, err)
					for _, secret := range []any{receipt["run_id"], receipt["authorization_ref"], receipt["preview_ref"], f.actor.String(), f.parent.agent.id.String()} {
						if value, ok := secret.(string); ok && value != "" {
							require.NotContains(t, string(raw), value)
						}
					}
				}
			}
			if event == "unused" {
				require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity"))
				return
			}
			if event == "single" {
				require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
				return
			}
			require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
			f.children[0].stopped()
			f.reconcile()
			require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
			last := batchDuty(t, self("closeout", 200), true)
			f.children[1].stopped()
			f.reconcile()
			require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
			for _, path := range []string{"handover", "closeout"} {
				batchDuty(t, self(path, 200), false)
			}
			self("closeout/"+last["responsibility_ref"].(string), 404)
		})
	}
}
