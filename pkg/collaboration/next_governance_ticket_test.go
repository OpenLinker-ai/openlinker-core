package collaboration

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextGovDecode(t *testing.T) {
	const text = "e\u0301\r\n原文"
	v, e := decodeNextObject(canonical(M{"message": text}))
	require.NoError(t, e)
	require.Equal(t, text, v["message"])
	for _, bad := range []string{`{"x":1,"x":2}`, `{"a":{"b":2,"b":1}}`, `{"n":-0}`, `{"n":9007199254740992}`, `{"n":0.1}`, `{"n":1e3}`, `{}{}`, `{"n":"\ud800"}`, `{"n":"\u0000"}`, "{\"bad\":\"\xff\"}", `{"list":[` + strings.Repeat("1,", 1024) + "1]}"} {
		_, e = decodeNextObject([]byte(bad))
		require.Error(t, e)
	}
}

func TestNextGovRegisteredCommands(t *testing.T) {
	require.Len(t, nextRules, 52)
	seen := map[string]bool{}
	for name, rule := range nextRules {
		require.Equal(t, name, rule.action.kind)
		require.NotNil(t, rule.action.perform, name)
		require.NotNil(t, rule.guard, name)
		path := rule.action.method + " " + rule.action.path
		require.False(t, seen[path], name)
		seen[path] = true
		require.NotEmpty(t, rule.result)
	}
}

func govCommandProbe(t *testing.T) (*govProbe, *atomic.Int32) {
	t.Helper()
	rule := nextRules["desk.remind"]
	original := *rule
	cloned := *rule.action
	rule.action = &cloned
	t.Cleanup(func() { *rule = original })
	var delivered atomic.Int32
	rule.guard = func(c *command, result M) error {
		if result != nil && c.input != nil {
			return fail(503, "receipt_has_input")
		}
		if str(c.target, "action_ref") == "hidden" {
			return fail(404, "unavailable")
		}
		return nil
	}
	rule.action.perform = func(c *command) (M, error) {
		id := str(c.target, "action_ref")
		recipient := str(c.input, "recipient_ref")
		c.afterCommit(func() { delivered.Add(1) })
		tag, e := c.tx.Exec(c.ctx, `INSERT INTO work_next_previews(preview_ref,purpose,user_id,epoch,feature,generation,binding,expires_at)
   VALUES ($1,'gov-probe',$2,$3,'desk',1,$4,$5) ON CONFLICT DO NOTHING`, id, c.actor, c.epoch, c.digest("probe", recipient), c.now.Add(time.Minute))
		if e != nil {
			return nil, e
		}
		if tag.RowsAffected() == 0 {
			return nil, fail(409, "already_done")
		}
		switch recipient {
		case "retry":
			return nil, fail(503, "temporary")
		case "over":
			return nil, retryAfter(2)
		case "reject":
			return nil, fail(422, "declined")
		}
		c.once("display")
		return M{"recorded": true, "display": recipient}, nil
	}
	return govSite(t), &delivered
}

func (p *govProbe) remindIntent(ref, recipient string) M {
	return M{"schema": 2, "intent_id": p.intent(), "kind": "desk.remind", "target": M{"action_ref": ref}, "condition": "D7", "input": M{"recipient_ref": recipient}}
}

func govSubmitPath(body M) string {
	return "/desk/actions/" + str(obj(body, "target"), "action_ref") + "/remind"
}

func TestNextGovIssueHook(t *testing.T) {
	p, _ := govCommandProbe(t)
	rule := nextRules["desk.remind"]
	var issued []string
	nextIssued("desk.remind", func(c *command) error {
		issued = append(issued, c.opRef)
		if str(c.target, "action_ref") == "invalid" {
			return fail(409, "permission_conflict")
		}
		return nil
	})
	p.request(0, "/operations", p.remindIntent("hidden", id()), 404)
	require.Empty(t, issued)
	bad := p.remindIntent("invalid", id())
	p.request(0, "/operations", bad, 409)
	require.Len(t, issued, 1)
	require.NotNil(t, rule.issued)
	good := p.remindIntent(id(), id())
	initial := p.request(0, "/operations", good, 201)
	require.Equal(t, initial["op_ref"], p.request(1, "/operations", good, 200)["op_ref"])
	require.Len(t, issued, 2)
	require.Equal(t, initial["op_ref"], issued[1])
}

func (p *govProbe) submit(n int, body, ticket M) *httptest.ResponseRecorder {
	return p.exchange(n, 0, "POST", govSubmitPath(body), canonical(body["input"]), str(ticket, "key"), str(body, "condition"), nil)
}

func TestNextGovTicketProtection(t *testing.T) {
	p, delivered := govCommandProbe(t)
	target := id()
	payload := p.remindIntent(target, "private-"+id())
	initial := p.request(0, "/operations", payload, 201)
	again := p.request(1, "/operations", payload, 200)
	require.NotEmpty(t, initial["key"])
	require.NotContains(t, again, "key")
	require.Equal(t, initial["op_ref"], again["op_ref"])
	path := "/operations/" + str(initial, "op_ref")
	require.Equal(t, again, p.request(1, path, nil, 200))
	other := p.remindIntent(target, id())
	other["intent_id"] = payload["intent_id"]
	p.request(0, "/operations", other, 409)
	p.check(p.submit(0, other, initial), 409)
	p.check(p.exchange(0, 1, "POST", govSubmitPath(payload), canonical(payload["input"]), str(initial, "key"), "D7", nil), 404)
	for _, tc := range []struct {
		cond   string
		status int
	}{{"", 428}, {"*", 400}, {"D0", 400}, {"D9", 409}, {"D7,D1", 400}, {"W/D7", 400}} {
		p.check(p.exchange(1, 0, "POST", govSubmitPath(payload), canonical(payload["input"]), str(initial, "key"), tc.cond, nil), tc.status)
	}
	p.check(p.exchange(1, 0, "POST", govSubmitPath(payload), canonical(payload["input"]), str(initial, "key"), "D7", func(h http.Header) { h.Add("If-Match", `"D7"`) }), 400)
	require.Equal(t, "open", p.request(0, path, nil, 200)["state"])
	first := p.check(p.submit(1, payload, initial), 200)
	require.Equal(t, str(obj(payload, "input"), "recipient_ref"), obj(first, "result")["display"])
	require.NotContains(t, first, "key")
	for _, v := range []M{p.request(1, path, nil, 200), p.check(p.submit(0, payload, initial), 200), p.request(1, path+"/settle", M{}, 200), p.request(0, "/operations", payload, 200)} {
		require.Equal(t, M{"recorded": true}, obj(v, "result"))
		require.NotContains(t, v, "key")
	}
	var stored string
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT row_to_json(o)::text FROM work_next_operations o WHERE op_ref=$1", initial["op_ref"]).Scan(&stored))
	for _, value := range []string{str(initial, "key"), str(obj(payload, "input"), "recipient_ref"), str(payload, "intent_id")} {
		require.NotContains(t, stored, value)
	}
	rival := p.remindIntent(target, id())
	ticket := p.request(1, "/operations", rival, 201)
	p.check(p.submit(0, rival, ticket), 409)
	require.Equal(t, "rejected", p.request(1, "/operations/"+str(ticket, "op_ref"), nil, 200)["state"])
	require.Equal(t, int32(1), delivered.Load())
}

func TestNextGovSavepoint(t *testing.T) {
	p, sent := govCommandProbe(t)
	for _, tc := range []struct {
		label string
		code  int
		state string
	}{{"retry", 503, "open"}, {"over", 429, "open"}, {"reject", 422, "rejected"}} {
		ref := id()
		payload := p.remindIntent(ref, tc.label)
		ticket := p.request(0, "/operations", payload, 201)
		p.check(p.submit(0, payload, ticket), tc.code)
		p.check(p.submit(1, payload, ticket), tc.code)
		require.Equal(t, tc.state, p.request(1, "/operations/"+str(ticket, "op_ref"), nil, 200)["state"])
		var present bool
		require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT EXISTS (SELECT FROM work_next_previews WHERE preview_ref=$1)", ref).Scan(&present))
		require.False(t, present)
	}
	require.Zero(t, sent.Load())
}

func TestNextGovConcurrentFence(t *testing.T) {
	p, sent := govCommandProbe(t)
	for n := 0; n < 12; n++ {
		body := p.remindIntent(id(), id())
		var ticket M
		if n%2 == 0 {
			ticket = p.request(0, "/operations", body, 201)
		}
		ready := make(chan struct{})
		business, closed := make(chan *httptest.ResponseRecorder, 1), make(chan *httptest.ResponseRecorder, 1)
		go func() {
			<-ready
			if ticket == nil {
				business <- p.exchange(0, 0, "POST", "/operations", canonical(body), "", "", nil)
			} else {
				business <- p.submit(0, body, ticket)
			}
		}()
		go func() {
			<-ready
			closed <- p.exchange(1, 0, "POST", "/operations/settle-intent", canonical(M{"intent_id": body["intent_id"]}), "", "", nil)
		}()
		close(ready)
		got := <-business
		result := p.check(<-closed, 200)
		require.Contains(t, []int{200, 201, 409}, got.Code, fmt.Sprint(got.Code))
		view := p.request(0, "/operations?intent_id="+str(body, "intent_id"), nil, 200)
		require.Equal(t, result, view)
		if got.Code == 200 {
			require.Equal(t, "committed", view["state"])
		} else {
			require.Equal(t, "closed_unused", view["state"])
		}
	}
	var count int32
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT count(*) FROM work_next_operations WHERE user_id=$1 AND state='committed'", p.users[0]).Scan(&count))
	require.Equal(t, count, sent.Load())
}

func TestNextGovGenerationIsolation(t *testing.T) {
	p, _ := govCommandProbe(t)
	body := p.remindIntent(id(), id())
	first := p.request(0, "/operations", body, 201)
	change := func(feature string) {
		for _, mode := range []string{"finishing", "on"} {
			_, e := p.pool.Exec(t.Context(), "UPDATE work_next_policies SET mode=$2 WHERE feature=$1", feature, mode)
			require.NoError(t, e)
		}
	}
	change("handover")
	p.check(p.submit(1, body, first), 200)
	next := p.remindIntent(id(), id())
	ticket := p.request(0, "/operations", next, 201)
	change("desk")
	p.check(p.submit(1, next, ticket), 409)
	require.Equal(t, "closed_unused", p.request(0, "/operations/"+str(ticket, "op_ref"), nil, 200)["state"])
	require.Equal(t, "committed", p.request(0, "/operations/"+str(first, "op_ref"), nil, 200)["state"])
}
