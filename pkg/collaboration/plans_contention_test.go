package collaboration

import (
	"bytes"
	"fmt"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

type plansContestAction func() (int, error)

func plansContest(t *testing.T, first int, pair [2]plansContestAction) [2]int {
	t.Helper()
	type observation struct {
		code int
		err  error
	}
	barrier := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	output := [2]chan observation{make(chan observation, 1), make(chan observation, 1)}
	ready := make(chan int, 2)
	for side, act := range pair {
		go func() {
			ready <- side
			<-barrier[side]
			code, e := act()
			output[side] <- observation{code, e}
		}()
	}
	<-ready
	<-ready
	var result [2]observation
	if first < 0 {
		close(barrier[0])
		close(barrier[1])
		result[0], result[1] = <-output[0], <-output[1]
	} else {
		close(barrier[first])
		result[first] = <-output[first]
		close(barrier[1-first])
		result[1-first] = <-output[1-first]
	}
	for _, obs := range result {
		require.NoError(t, obs.err)
	}
	return [2]int{result[0].code, result[1].code}
}

func plansWriteRequest(api *workFixture, actor, path, key, revision string, input M) plansContestAction {
	return func() (int, error) {
		req := httptest.NewRequest("POST", "/api/v1/collaboration"+path, bytes.NewReader(canonical(input)))
		req.Header.Set("Authorization", "Bearer "+api.tokens[actor])
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Collaboration-Schema", "1")
		req.Header.Set("Idempotency-Key", key)
		req.Header.Set("If-Match", `"`+revision+`"`)
		rec := httptest.NewRecorder()
		api.api.ServeHTTP(rec, req)
		return rec.Code, nil
	}
}

func TestPlansReplicatedAuthorityContention(t *testing.T) {
	rounds := 1
	if os.Getenv("PLANS_CONTENTION") == "1" {
		rounds = 100
	}
	var timers, manualLeft, transfers int
	for batch := 0; batch < rounds+2; batch += 4 {
		ok := t.Run(fmt.Sprintf("batch-%03d", batch), func(t *testing.T) {
			f := plansSetup(t)
			clients := [2]*workFixture{f.replica(), f.replica()}
			for n := batch; n < batch+4 && n < rounds+2; n++ {
				first := -1
				if n < 2 {
					first = n
				}
				pid := f.create(f.draft("contest"))
				s := f.sender(pid)
				receipt, e := s.send(s.event(1))
				require.NoError(t, e)
				var jobs, manuals [2]plansContestAction
				for side, job := range []string{f.schedule(pid), s.job(pid, receipt)} {
					worker := *f
					worker.db = clients[side].p
					jobs[side] = func() (int, error) {
						_, err := worker.run("", "", "", nil, nil, func(c *command) (M, error) { return nil, planProcess(c, job) })
						return 0, err
					}
				}
				plansContest(t, first, jobs)
				p := f.period(pid)
				require.ElementsMatch(t, []string{"timer", "external"}, p["sources"])
				require.Equal(t, "created", p["status"])
				source := str(p, "source")
				require.Contains(t, []string{"timer", "external"}, source)
				if first >= 0 {
					require.Equal(t, []string{"timer", "external"}[first], source)
				}
				require.Equal(t, "2", f.value("select count(*)::text from work_plan_jobs where plan_id=$1 and status='committed'", pid))
				ver := str(p, "revision")
				target := M{"plan_id": pid, "period_key": f.key}
				path := "/plans/" + pid + "/periods/" + f.key + "/manual"
				var ids [2]string
				for n, client := range clients {
					ids[n] = uuid.NewString()
					in := M{"manual_id": ids[n], "reason": "manual", "seen_count": 0}
					ticket, _ := client.ticket("a", "plan.manual", target, ver, in)
					manuals[n] = plansWriteRequest(client, "a", path, str(ticket, "key"), ver, in)
				}
				manual := plansContest(t, first, manuals)
				require.Contains(t, [][2]int{{201, 409}, {409, 201}}, manual)
				winner := 0
				if manual[1] == 201 {
					winner = 1
				}
				if first >= 0 {
					require.Equal(t, first, winner)
				}
				require.Equal(t, ids[winner], f.value("select manual_id::text from work_plan_occurrences where plan_id=$1 and manual_id is not null", pid))
				require.Equal(t, "1/1/2/2", f.value(`select concat(count(*) filter(where manual_id is null),'/',count(manual_id),'/',count(distinct o.item_id),'/',count(distinct u.id))
				 from work_plan_occurrences o join work_items i on i.id=o.item_id and i.state='draft' and i.owner_id=$2
				 join work_usage u on u.item_id=i.id and u.user_id=$2 where o.plan_id=$1`, pid, f.owner))
				require.Equal(t, "1", f.value("select manual_count::text from work_plan_periods where plan_id=$1", pid))
				rid, _ := f.makeRoster()
				mid := f.invite(f.owner, rid, f.other)
				f.roster(f.other, "roster.accept", rid, mid)
				rt := M{"roster_id": rid, "membership_id": mid}
				rv := f.rv(rid)
				xfer, _ := clients[0].ticket("a", "roster.transfer", rt, rv, M{})
				leave, _ := clients[1].ticket("b", "roster.leave", rt, rv, M{})
				member := "/rosters/" + rid + "/members/" + mid
				codes := plansContest(t, first, [2]plansContestAction{
					plansWriteRequest(clients[0], "a", member+"/transfer", str(xfer, "key"), rv, M{}),
					plansWriteRequest(clients[1], "b", member+"/leave", str(leave, "key"), rv, M{}),
				})
				require.Contains(t, [][2]int{{200, 409}, {404, 200}}, codes)
				if first >= 0 {
					require.Equal(t, 200, codes[first])
				}
				manager := f.owner
				if codes[0] == 200 {
					manager = f.other
				}
				require.Equal(t, manager, f.value("select user_id::text from work_roster_members where roster_id=$1 and role='manager' and ended_at is null", rid))
				require.Equal(t, "1", f.value("select count(*)::text from work_roster_events where roster_id=$1 and kind in ('transfer','leave')", rid))
				require.Equal(t, "R4", f.rv(rid))
				require.Empty(t, list(clients[1].get("b", "/plans?view=mine"), "items"))
				if first < 0 {
					if source == "timer" {
						timers++
					}
					if manual[0] == 201 {
						manualLeft++
					}
					if codes[0] == 200 {
						transfers++
					}
				}
				var epoch int64
				var at time.Time
				require.NoError(t, f.db.QueryRow(f.ctx, "select mode_epoch,clock_timestamp() from work_mode where singleton").Scan(&epoch, &at))
				t.Logf("plans_contest round=%d first=%d mode_epoch=%d db_time=%s source=%s manual=%d/%d roster=%d/%d normal=1 extra=1 drafts=2 charged=2 directory_change=1", n, first, epoch, at.UTC().Format(time.RFC3339Nano), source, manual[0], manual[1], codes[0], codes[1])
				row := f.period(pid)
				for _, iid := range []string{str(row, "item_id"), str(list(row, "manuals")[0].(M), "item_id")} {
					term := f.value("select id::text from work_terms where item_id=$1 and slot='O'", iid)
					clients[0].act("a", "item.cancel", "/items/"+iid+"/cancel", M{"item_id": iid}, "J1", M{"owner_term": term, "reason_code": "abandon"}, 200)
				}
			}
		})
		if !ok {
			t.FailNow()
		}
	}
	t.Logf("plans_distribution free=%d timer=%d external=%d manual_a=%d manual_b=%d transfer=%d leave=%d", rounds, timers, rounds-timers, manualLeft, rounds-manualLeft, transfers, rounds-transfers)
}
