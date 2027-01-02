package collaboration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func quotaCreate(name string) reviewWrite {
	return reviewWrite{"O", "item.create", "/items", "", reviewJSON{}, reviewJSON{"create_id": nil, "draft": reviewBrief(name)}}
}

func quotaReset(p *reviewProbe, op string) {
	p.t.Helper()
	p.t.Cleanup(func() {
		_, err := p.pool.Exec(context.Background(), "DELETE FROM work_usage WHERE op_ref=$1", op)
		require.NoError(p.t, err)
	})
}

func TestWorkQuotaReplicasCompeteForFinalDraft(t *testing.T) {
	for _, first := range []int{0, 1, -1} {
		t.Run(fmt.Sprintf("first_%d", first), func(t *testing.T) {
			p := newReviewAccounts(t, []string{"O"})
			for range 9 {
				p.create("已有草稿")
			}
			w := [2]reviewWrite{quotaCreate("左侧创建"), quotaCreate("右侧创建")}
			tickets := [2]reviewJSON{}
			for side := range w {
				tickets[side] = p.check("reserve", p.ticket(w[side]), 201)
			}
			replies := [2]reviewResponse{}
			run := func(side int) { replies[side] = p.send(side, w[side], tickets[side]) }
			if first >= 0 {
				run(first)
				run(1 - first)
			} else {
				ready := make(chan bool, 2)
				goNow := make(chan struct{})
				done := make(chan bool, 2)
				for side := range w {
					go func() { ready <- true; <-goNow; run(side); done <- true }()
				}
				<-ready
				<-ready
				close(goNow)
				<-done
				<-done
			}
			require.ElementsMatch(t, []int{201, 409}, []int{replies[0].status, replies[1].status})
			win := 0
			if replies[1].status == 201 {
				win = 1
			}
			if first >= 0 {
				require.Equal(t, first, win)
			}
			winner := p.result(w[win], tickets[win], replies[win], 201, false)
			loser := 1 - win
			require.Equal(t, "item_limit", replies[loser].body["error"].(reviewJSON)["details"].(reviewJSON)["reason"])
			p.count(10, "SELECT count(*) FROM work_items WHERE owner_id=$1 AND state='draft'", p.user["O"])
			p.count(10, "SELECT count(*) FROM work_usage WHERE user_id=$1", p.user["O"])
			p.count(1, "SELECT count(*) FROM work_creations WHERE user_id=$1 AND item_id IS NULL", p.user["O"])
			retry := p.result(w[win], tickets[win], p.send(loser, w[win], tickets[win]), 200, true)
			require.Equal(t, winner, retry)
			p.count(1, "SELECT count(*) FROM work_usage WHERE op_ref=$1", tickets[win]["op_ref"])
			target := reviewJSON{"item_id": p.item}
			p.exec("INSERT INTO work_limits(scope,subject,at) SELECT 'issue',$1,clock_timestamp() FROM generate_series(1,60)", p.user["O"])
			p.check("ordinary saturated", p.ticket(quotaCreate("普通池已满")), 429)
			cancel := reviewWrite{"O", "item.cancel", p.path + "/cancel", "J1", target, reviewJSON{"owner_term": p.term["O"], "reason_code": "abandon"}}
			control := p.check("reserve control", p.ticket(cancel), 201)
			p.check("only one control", p.ticket(cancel), 409)
			p.result(cancel, control, p.send(0, cancel, control), 200, false)
			p.count(0, "SELECT count(*) FROM work_events WHERE item_id=$1", p.item)
			p.count(9, "SELECT count(*) FROM work_usage WHERE user_id=$1", p.user["O"])
			p.exec("DELETE FROM work_limits WHERE subject=$1", p.user["O"])
			p.write(w[loser], 201)
			p.count(10, "SELECT count(*) FROM work_items WHERE owner_id=$1 AND state='draft'", p.user["O"])
			p.count(10, "SELECT count(*) FROM work_usage WHERE user_id=$1", p.user["O"])
		})
	}
}

func TestWorkQuotaFinalBytesRollbackAndReissue(t *testing.T) {
	p := newReviewAccounts(t, []string{"O"})
	op := uuid.NewString()
	quotaReset(p, op)
	raw, err := json.Marshal(reviewJSON{"create_id": uuid.NewString(), "draft": reviewBrief("剩余一次")})
	require.NoError(t, err)
	p.exec("INSERT INTO work_usage(user_id,op_ref,bytes,reserved) VALUES($1,$2,$3,false)", p.user["O"], op, (128<<20)-len(raw))
	actions := [2]reviewWrite{quotaCreate("剩余一次"), quotaCreate("剩余一次")}
	out := p.race(actions[0], actions[1])
	require.ElementsMatch(t, []int{201, 409}, []int{out[0].status, out[1].status})
	p.count(1, "SELECT count(*) FROM work_items WHERE owner_id=$1", p.user["O"])
	p.count(1, "SELECT count(*) FROM work_creations WHERE user_id=$1 AND item_id IS NULL AND initial_fingerprint IS NULL", p.user["O"])
	p.count(1, "SELECT count(*) FROM work_operations WHERE user_id=$1 AND state='rejected' AND reason='capacity_limit'", p.user["O"])
	p.count(1, "SELECT count(*) FROM work_usage WHERE user_id=$1 AND bytes=$2 AND NOT reserved", p.user["O"], len(raw))
	for n, r := range out {
		if r.status == 409 {
			p.exec("DELETE FROM work_usage WHERE op_ref=$1", op)
			p.write(actions[n], 201)
		}
	}
	p.count(2, "SELECT count(*) FROM work_usage WHERE user_id=$1 AND NOT reserved", p.user["O"])
	p.count(2, "SELECT count(*) FROM work_items WHERE owner_id=$1", p.user["O"])
}

func TestWorkQuotaChildCreationThreshold(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	group := c.get("B", parent+"/parts", 200)
	part := b1Row(group, "items", 0)
	w := b1Write{"B", "part.child", parent + "/parts/" + part["part_id"].(string) + "/children", group["revision"].(string), b1JSON{"lead_term": group["lead_term"], "generation": part["generation"], "draft": b1Brief("child", "scope"), "purpose": "deliver to coordinator", "accept_dual_role": true}}
	op := uuid.NewString()
	t.Cleanup(func() {
		_, err := c.pool.Exec(context.Background(), "DELETE FROM work_usage WHERE op_ref=$1", op)
		require.NoError(t, err)
	})
	_, err := c.pool.Exec(t.Context(), `INSERT INTO work_usage(user_id,op_ref,bytes,reserved)
	 SELECT $1,$2,$3::bigint-COALESCE(sum(bytes),0)::bigint,false FROM work_usage WHERE NOT reserved`, uuid.NewString(), op, int64(4<<30)*9/10)
	require.NoError(t, err)
	response := c.write(w, 409)
	require.Equal(t, "capacity_limit", response["error"].(b1JSON)["details"].(b1JSON)["reason"])
	require.Zero(t, c.count("SELECT count(*) FROM work_items WHERE owner_id=$1", c.users["B"]))
	require.Zero(t, c.count("SELECT count(*) FROM part_links WHERE part_id=$1", part["part_id"]))
	_, err = c.pool.Exec(t.Context(), "UPDATE work_usage SET bytes=bytes-1 WHERE op_ref=$1", op)
	require.NoError(t, err)
	created := c.write(w, 201)
	require.Equal(t, 1, c.count("SELECT count(*) FROM work_usage WHERE item_id=$1 AND NOT reserved AND user_id=$2", created["child_id"], c.users["B"]))
}

func TestWorkQuotaDeliveryReserveBoundary(t *testing.T) {
	p := newReviewProbe(t, 1)
	preview := p.preview("最后一次收尾", nil)
	submit := p.submit(preview, p.write(preview, 201))
	payload, err := json.Marshal(submit.input)
	require.NoError(t, err)
	op := uuid.NewString()
	p.exec("INSERT INTO work_usage(user_id,item_id,bytes,reserved,op_ref) VALUES ($1,$2,$3,false,NULL),($1,$2,$4,true,$5)", p.user["L"], p.item, 8<<20, (1<<20)-len(payload)+1, op)
	for _, remaining := range []int64{int64(1<<20) - int64(len(payload)) + 1, 1<<63 - 1} {
		p.exec("UPDATE work_usage SET bytes=$1 WHERE op_ref=$2", remaining, op)
		rejected := p.write(submit, 409)
		require.Equal(t, "capacity_limit", rejected["error"].(reviewJSON)["details"].(reviewJSON)["reason"])
		p.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
		p.count(1, "SELECT count(*) FROM work_previews WHERE id=$1 AND used_at IS NULL", submit.input["preview_id"])
	}
	p.exec("UPDATE work_usage SET bytes=$1 WHERE op_ref=$2", (1<<20)-len(payload), op)
	p.write(submit, 201)
	p.count(1<<20, "SELECT sum(bytes)::bigint FROM work_usage WHERE item_id=$1 AND reserved", p.item)
}

func TestWorkQuotaAllowsReservedDeliveryVoteAndExit(t *testing.T) {
	for _, seats := range []int{1, 3} {
		t.Run(fmt.Sprintf("reviewers_%d", seats), func(t *testing.T) {
			p := newReviewProbe(t, seats)
			op := uuid.NewString()
			quotaReset(p, op)
			p.exec("INSERT INTO work_usage(user_id,item_id,op_ref,bytes,reserved) VALUES($1,$2,$3,$4,false)", p.user["L"], p.item, op, int64(4<<30))
			p.write(quotaCreate("超过部署预算"), 409)
			sent := p.deliver("收尾预留", nil)
			p.count(1, "SELECT count(*) FROM work_usage WHERE item_id=$1 AND reserved AND bytes>0", p.item)
			for n := 1; n <= seats; n++ {
				actor := fmt.Sprintf("R%d", n)
				p.exec("INSERT INTO work_limits(scope,subject,at) SELECT 'issue',$1,clock_timestamp() FROM generate_series(1,60)", p.user[actor])
				p.write(p.answer(actor, sent, ""), 200)
			}
			p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND state='accepted'", p.item)
			p.exec("INSERT INTO work_limits(scope,subject,at) SELECT 'issue',$1,clock_timestamp() FROM generate_series(1,60)", p.user["L"])
			p.write(reviewWrite{"L", "term.end", p.path + "/terms/" + p.term["L"] + "/end", "T1", reviewJSON{"item_id": p.item, "term_id": p.term["L"]}, reviewJSON{"actor_term": p.term["L"], "reason_code": "leave"}}, 200)
			p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND ended_at IS NOT NULL", p.term["L"])
		})
	}
}

func TestWorkQuotaWaitMustNotOutliveTicket(t *testing.T) {
	t.Run("already_expired", func(t *testing.T) {
		p := newReviewAccounts(t, []string{"O"})
		w := quotaCreate("已过截止时间")
		ticket := p.check("issue", p.ticket(w), 201)
		p.exec("UPDATE work_operations SET issued_at=clock_timestamp()-interval '2 hours',admit_until=clock_timestamp()-interval '1 hour' WHERE op_ref=$1", ticket["op_ref"])
		p.check("expired on arrival", p.send(1, w, ticket), 410)
		p.count(1, "SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state='closed_unused' AND reason='expired'", ticket["op_ref"])
		p.count(0, "SELECT count(*) FROM work_items WHERE owner_id=$1", p.user["O"])
	})
	for _, key := range []int{101, 102} {
		t.Run(fmt.Sprint(key), func(t *testing.T) {
			p := newReviewAccounts(t, []string{"O"})
			w := quotaCreate("不得晚点创建")
			ticket := p.check("issue", p.ticket(w), 201)
			tx, err := p.pool.Begin(t.Context())
			require.NoError(t, err)
			defer tx.Rollback(context.Background())
			var pid int32
			require.NoError(t, tx.QueryRow(t.Context(), "SELECT pg_backend_pid() FROM pg_advisory_xact_lock(182086,$1)", key).Scan(&pid))
			p.exec("UPDATE work_operations SET admit_until=clock_timestamp()+interval '1200 milliseconds' WHERE op_ref=$1", ticket["op_ref"])
			done := make(chan reviewResponse, 1)
			go func() { done <- p.send(1, w, ticket) }()
			p.waiter(pid)
			require.Eventually(t, func() bool {
				var past bool
				return p.pool.QueryRow(t.Context(), "SELECT clock_timestamp()>=admit_until FROM work_operations WHERE op_ref=$1", ticket["op_ref"]).Scan(&past) == nil && past
			}, 4*time.Second, 30*time.Millisecond)
			require.NoError(t, tx.Commit(t.Context()))
			p.check("ticket expired at capacity lock", <-done, 410)
			p.count(0, "SELECT count(*) FROM work_items WHERE owner_id=$1", p.user["O"])
			p.count(0, "SELECT count(*) FROM work_usage WHERE user_id=$1", p.user["O"])
			p.count(1, "SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state='closed_unused' AND reason='expired'", ticket["op_ref"])
			p.create("释放后可新建")
		})
	}
}
