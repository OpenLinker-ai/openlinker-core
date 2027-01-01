package collaboration_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
)

func TestInboxV3CommittedTicketRecoveryHTTP(t *testing.T) {
	for _, kind := range []string{"preference.set", "notice.read"} {
		t.Run(kind, func(t *testing.T) {
			t.Setenv("WORK_NOTICES_ENABLED", "true")
			p := newStaffingScenario(t, "independent")
			previous := *p.cfg
			require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT notices_enabled FROM work_mode WHERE singleton").Scan(&previous.WorkNoticesEnabled))
			require.NoError(t, collaboration.ChangeMode(t.Context(), p.pool, p.cfg))
			defer func() { require.NoError(t, collaboration.ChangeMode(t.Context(), p.pool, &previous)) }()
			h := collaboration.NewHandler(p.pool, p.cfg, nil)
			seat := p.fill("L", "L", "", "")
			action, notice := inboxRecoveryIDs(p, h)
			until := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
			w := reviewWrite{"L", kind, "/notices/" + notice + "/read", "N1", reviewJSON{"notice_id": notice}, reviewJSON{}}
			want := reviewJSON{"outcome": "processed"}
			if kind == "preference.set" {
				w = reviewWrite{"L", kind, "/preferences/" + action, "P0", reviewJSON{"subject": action},
					reviewJSON{"type": "snooze", "action_ref": action, "value": until}}
				want = reviewJSON{"outcome": "saved"}
			}
			ticket := p.check(kind, p.ticket(w), 201)
			key, ref := ticket["key"].(string), ticket["op_ref"].(string)
			path := "/collaboration/operations/" + ref
			send := func(n int, write reviewWrite) reviewResponse {
				t.Helper()
				if write.kind == "preference.set" {
					return p.request(n, write.who, "PUT", "/collaboration"+write.path, key, write.condition, "application/json", []byte(reviewsWire(t, write.input)))
				}
				return p.send(n, write, ticket)
			}
			require.Equal(t, 200, send(0, w).status)
			verify := func(lost bool) {
				t.Helper()
				check := func(receipt reviewJSON) {
					t.Helper()
					require.Equal(t, "committed", receipt["state"])
					require.Equal(t, ref, receipt["op_ref"])
					require.Equal(t, kind, receipt["kind"])
					result := receipt["result"].(reviewJSON)
					if !lost && kind == "preference.set" && result["preference_version"] != nil {
						require.Equal(t, reviewJSON{"outcome": "saved", "preference_version": float64(1)}, result)
					} else {
						require.Equal(t, want, result)
					}
					for _, value := range []string{key, p.item, seat, until, "交接验收"} {
						require.NotContains(t, reviewsWire(t, receipt), value)
					}
					if lost {
						require.NotContains(t, receipt, "target")
						require.NotContains(t, receipt, "condition")
						require.NotContains(t, reviewsWire(t, receipt), action)
						require.NotContains(t, reviewsWire(t, receipt), notice)
					}
				}
				check(p.check("lookup", p.exchange(1, "L", path, "", "", nil), 200))
				recent := p.get("L", "/operations?recent=1&op_ref="+ref, 200)
				require.Len(t, recent["items"], 1)
				check(recent["items"].([]any)[0].(reviewJSON))
				check(p.check("settle", p.exchange(1, "L", path+"/settle", "", "", reviewJSON{}), 200))
				replayed := p.check("replay", send(1, w), 200)
				require.Equal(t, true, replayed["replayed"])
				check(replayed)
				p.count(1, "SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state='committed'", ref)
			}
			verify(false)
			for _, other := range []string{"O", "outside"} {
				wrong := w
				wrong.who = other
				p.check("other account", send(1, wrong), 404)
				p.check("other lookup", p.exchange(1, other, path, "", "", nil), 404)
			}
			changed := reviewsCopy(t, w)
			if kind == "preference.set" {
				changed.input["value"] = nil
			} else {
				changed.input["other"] = true
			}
			wrongVersion := w
			wrongVersion.condition = w.condition[:1] + "9"
			for _, alternative := range []reviewWrite{changed, wrongVersion} {
				conflict := p.check("different body or condition", send(1, alternative), 409)
				require.Equal(t, "key_conflict", conflict["error"].(reviewJSON)["details"].(reviewJSON)["reason"])
			}
			verify(false)
			if kind == "preference.set" {
				p.count(1, "SELECT count(*) FROM work_inbox_entries WHERE id=$1 AND snooze_version=1 AND snooze_until=$2", action, until)
				p.count(1, "SELECT count(*) FROM work_notices WHERE id=$1 AND version=1 AND read_at IS NULL", notice)
			} else {
				p.count(1, "SELECT count(*) FROM work_notices WHERE id=$1 AND version=2 AND read_at IS NOT NULL", notice)
				p.count(1, "SELECT count(*) FROM work_inbox_entries WHERE id=$1 AND snooze_version=0 AND snooze_until IS NULL", action)
			}
			p.leave("L")
			p.get("L", "/preferences/"+action, 404)
			p.get("L", "/notices/"+notice, 404)
			p.get("L", "/notices/"+notice+"/target", 404)
			verify(true)
			require.NotEqual(t, seat, p.fill("L", "L", "", ""))
			freshAction, freshNotice := inboxRecoveryIDs(p, h)
			require.NotEqual(t, action, freshAction)
			require.NotEqual(t, notice, freshNotice)
			verify(true)
			require.EqualValues(t, 0, p.get("L", "/preferences/"+freshAction, 200)["preference_version"])
			require.Nil(t, p.get("L", "/notices/"+freshNotice, 200)["read_at"])
		})
	}
}

func inboxRecoveryIDs(p *staffingScenario, h *collaboration.Handler) (string, string) {
	p.t.Helper()
	require.NoError(p.t, h.Tick(p.t.Context()))
	actions := p.get("L", "/actions", 200)["items"].([]any)
	require.Len(p.t, actions, 1)
	rows := actions[0].(reviewJSON)["actions"].([]any)
	require.Len(p.t, rows, 1)
	require.Equal(p.t, "prepare", rows[0].(reviewJSON)["kind"])
	notices := p.get("L", "/notices?kind=ordinary&view=unread", 200)["items"].([]any)
	require.Len(p.t, notices, 1)
	return rows[0].(reviewJSON)["action_id"].(string), notices[0].(reviewJSON)["notice_id"].(string)
}
