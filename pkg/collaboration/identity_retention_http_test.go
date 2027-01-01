package collaboration_test

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
)

func retentionRead(p *reviewProbe, replica int, who, path string, status int) reviewJSON {
	p.t.Helper()
	server := p.api[replica]
	req, err := http.NewRequestWithContext(p.t.Context(), http.MethodGet, server.URL+"/api/v1/collaboration"+path, nil)
	require.NoError(p.t, err)
	req.Header.Set("Authorization", "Bearer "+p.token[who])
	req.Header.Set("X-Collaboration-Schema", "1")
	req.Header.Set("Origin", "https://reviews.example.test")
	req.Header.Set("If-None-Match", `"prior-representation"`)
	res, err := server.Client().Do(req)
	require.NoError(p.t, err)
	defer res.Body.Close()
	require.Equal(p.t, status, res.StatusCode, "%s read at replica %d", who, replica)
	require.Equal(p.t, "private, no-store", res.Header.Get("Cache-Control"))
	require.Equal(p.t, "no-referrer", res.Header.Get("Referrer-Policy"))
	require.Empty(p.t, res.Header.Get("ETag"))
	var body reviewJSON
	require.NoError(p.t, json.NewDecoder(res.Body).Decode(&body))
	return body
}

func retentionAbsent(t *testing.T, body reviewJSON, hidden ...string) {
	t.Helper()
	wire := reviewsWire(t, body)
	for n, marker := range hidden {
		require.NotEmpty(t, marker)
		require.False(t, strings.Contains(wire, marker), "restricted field %d in response", n)
	}
}

func TestWorkIdentityRetentionHTTPLeadHandover(t *testing.T) {
	s, first := newCorrectionScenario(t)
	p := s.reviewProbe
	blocker, ticket := s.answeredBlocker()
	work := p.path + "/work"
	old := retentionRead(p, 0, "L", work, 200)
	reason := old["last_change"].(reviewJSON)["reason"].(string)
	question := old["blocker"].(reviewJSON)
	require.Equal(t, "只给原接收人补正", reason)
	require.Equal(t, "需确认的私有问题", question["text"])
	require.Equal(t, "原任期的私有答复", question["answer"])
	activity := p.path + "/activity"
	prior := p.get("O", activity, 200)["items"].([]any)
	require.NotEmpty(t, prior)
	note := "请独立核对本轮范围"
	issued := p.write(s.offer("L", p.term["L"], note), 201)
	verified := s.candidate("D", "L", issued)
	require.Equal(t, "交接验收", verified["brief"].(reviewJSON)["title"])
	retentionRead(p, 1, "D", work, 404)
	p.term["D"] = p.write(s.acceptAction("D", verified), 200)["term_id"].(string)
	require.NotEqual(t, p.term["L"], p.term["D"])
	retentionRead(p, 0, "L", work, 404)
	p.get("L", blocker, 404)
	require.Equal(t, question["answer"], p.get("O", blocker, 200)["answer"])
	require.Equal(t, reason, p.get("O", p.reviewPath(first), 200)["decision"].(reviewJSON)["reason"])
	hidden := []string{reason, question["text"].(string), question["answer"].(string), "退修前的版本",
		first["delivery_id"].(string), first["review_id"].(string), question["blocker_id"].(string), ticket["op_ref"].(string)}
	for _, event := range prior {
		hidden = append(hidden, event.(reviewJSON)["event_id"].(string))
	}
	retentionAbsent(t, verified, hidden...)
	inspect := func(replica int, path string, status int) reviewJSON {
		t.Helper()
		body := retentionRead(p, replica, "D", path, status)
		retentionAbsent(t, body, hidden...)
		return body
	}
	for n := range p.api {
		area := inspect(n, work, 200)
		require.Equal(t, p.term["D"], area["lead_term"])
		require.Equal(t, note, area["handover"])
		require.Nil(t, area["last_change"])
		require.Nil(t, area["blocker"])
		require.Contains(t, area["allowed_actions"], "record_blocker")
		detail := inspect(n, p.path, 200)
		require.Equal(t, verified["brief"], detail["brief"])
		require.Contains(t, detail["allowed_actions"], "blocker.open")
		require.Len(t, inspect(n, "/items?q="+url.QueryEscape("交接验收"), 200)["items"], 1)
		for _, q := range hidden[:4] {
			require.Empty(t, inspect(n, "/items?q="+url.QueryEscape(q), 200)["items"])
		}
		for _, path := range []string{"/actions", "/operations?recent=1", "/offers?view=mine", activity} {
			inspect(n, path, 200)
		}
		for _, path := range []string{p.path + "/blockers", p.path + "/deliveries"} {
			require.Empty(t, inspect(n, path, 200)["items"])
		}
		for _, path := range []string{blocker, p.reviewPath(first), p.path + "/deliveries/" + first["delivery_id"].(string) + "/body", "/operations/" + ticket["op_ref"].(string)} {
			inspect(n, path, 404)
		}
	}
	s.requireAction("D", "L", "prepare")
	area := inspect(0, work, 200)
	opened := p.write(reviewWrite{"D", "blocker.open", p.path + "/blockers", area["revision"].(string), reviewJSON{"item_id": p.item},
		reviewJSON{"lead_term": p.term["D"], "kind": "material", "mode": "ask_owner", "text": "请提供本轮样例"}}, 201)
	path := p.path + "/blockers/" + opened["blocker_id"].(string)
	require.Equal(t, "请提供本轮样例", inspect(1, path, 200)["text"])
	require.Equal(t, p.term["D"], p.get("O", path, 200)["lead_term"])
	require.Len(t, inspect(0, p.path+"/blockers", 200)["items"], 1)
	inspect(1, activity, 200)
	t.Log("Y08-c 双副本核对退修后主动交接、简报、新问题、旧问答、活动、搜索、票与私有缓存响应头")
}

func TestWorkIdentityRetentionHTTPDeletedReviewer(t *testing.T) {
	const name, title = "宋蓝", "宋蓝的手写清单"
	const summary, reason = "向宋蓝交付手写说明", "请补足宋蓝提出的复核项"
	p := newReviewAccounts(t, []string{"O", "L", "R1", "D"})
	s := &staffingScenario{p}
	p.exec("UPDATE users SET display_name=$2 WHERE id=$1", p.user["R1"], name)
	draft := p.create(title)
	code := draft["item_code"].(string)
	p.write(reviewWrite{"O", "item.publish", p.path + "/publish", "J1", reviewJSON{"item_id": p.item},
		reviewJSON{"owner_term": p.term["O"], "mode": "request", "policy": "independent", "initial_reviewer": "pending", "brief_ref": draft["brief_ref"], "extensions": reviewJSON{}}}, 200)
	s.fill("L", "L", "", "")
	s.fill("R1", "R1", "", "")
	preview := p.preview(summary, nil)
	submit := p.submit(preview, p.write(preview, 201))
	ticket := p.check(submit.kind, p.ticket(submit), 201)
	first := p.result(submit, ticket, p.send(1, submit, ticket), 201, false)
	ref := ticket["op_ref"].(string)
	decision := p.answer("R1", first, reason)
	vote := p.check(decision.kind, p.ticket(decision), 201)
	decided := p.result(decision, vote, p.send(0, decision, vote), 200, false)
	require.Equal(t, "changes_requested", decided["outcome"])
	retentionAbsent(t, p.get("R1", "/operations/"+vote["op_ref"].(string), 200), name)
	review := p.reviewPath(first)
	original := retentionRead(p, 0, "L", review, 200)
	person := identityEntry(t, original, "audience", "term_id", p.term["R1"])["person_ref"].(string)
	require.Equal(t, name, original["display"].(reviewJSON)[person])
	p.exec("DELETE FROM users WHERE id=$1", p.user["R1"])
	p.count(1, "SELECT count(*) FROM work_accounts WHERE user_id=$1 AND erased AND NOT eligible", p.user["R1"])
	p.get("R1", review, 401)
	p.check("deleted reviewer replay", p.send(1, decision, vote), 401)
	checkFirst := func(row reviewJSON) {
		t.Helper()
		require.Equal(t, original["audience"], row["audience"])
		display := row["display"].(reviewJSON)
		require.Contains(t, display, person)
		require.Nil(t, display[person])
		retentionAbsent(t, display, name, p.user["R1"])
		require.Equal(t, title, row["brief"].(reviewJSON)["title"])
		require.Equal(t, summary, row["summary"])
		require.Equal(t, reason, row["decision"].(reviewJSON)["reason"])
		require.Equal(t, p.term["R1"], row["decision"].(reviewJSON)["actor_term"])
		retentionAbsent(t, row, p.user["R1"])
	}
	checkFirst(retentionRead(p, 1, "L", review, 200))
	s.fill("D", "R1", "", "")
	second := p.deliver("复核内容已经补齐", nil)
	require.Equal(t, "accepted", p.write(p.answer("D", second, ""), 200)["outcome"])
	search := "/items?q=" + url.QueryEscape(name)
	require.Equal(t, title, identityEntry(t, p.get("L", search, 200), "items", "item_code", code)["title"])
	require.Empty(t, p.get("outside", search, 200)["items"])
	require.Equal(t, first, p.result(submit, ticket, p.send(0, submit, ticket), 200, true))
	receipt := p.get("L", "/operations/"+ref, 200)
	require.Equal(t, first, receipt["result"])
	retentionAbsent(t, receipt, name, p.user["R1"])
	require.Len(t, p.get("L", "/operations?recent=1&op_ref="+ref, 200)["items"], 1)
	p.get("D", "/operations/"+ref, 404)
	firstID, secondID := first["delivery_id"].(string), second["delivery_id"].(string)
	v1 := p.path + "/deliveries/" + firstID + "/body"
	v2 := p.path + "/deliveries/" + secondID + "/body"
	forward, reverse := v1+"?compare_to="+secondID, v2+"?compare_to="+firstID
	checkFirst(retentionRead(p, 0, "L", forward, 200))
	checkFirst(retentionRead(p, 1, "L", reverse, 200)["compare_to"].(reviewJSON))
	require.Equal(t, "复核内容已经补齐", p.get("D", v2, 200)["summary"])
	for _, path := range []string{review, v1, forward, reverse} {
		p.get("D", path, 404)
	}
	var receiptRef, decisionRef string
	require.NoError(t, p.pool.QueryRow(t.Context(), `SELECT d.receipt_ref,a.decision_ref FROM work_deliveries d
        JOIN work_reviews q ON q.delivery_id=d.id JOIN work_decisions a ON a.review_id=q.id
        WHERE d.id=$1 AND a.id=$2 AND d.summary=$3 AND a.reason=$4`, firstID, decided["decision_id"], summary, reason).Scan(&receiptRef, &decisionRef))
	age := func(days int) {
		t.Helper()
		p.exec(`UPDATE work_items SET closed_at=stamp,body_until=stamp+interval '2160 hours',hold_until=stamp+interval '8760 hours'
            FROM (SELECT clock_timestamp()-$2::int*interval '24 hours' AS stamp) t WHERE id=$1 AND closed_at IS NOT NULL`, p.item, days)
	}
	age(90)
	h := collaboration.NewHandler(p.pool, p.cfg, nil)
	require.NoError(t, h.Tick(t.Context()))
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND cleared_at IS NOT NULL AND brief IS NULL AND brief_ref IS NULL", p.item)
	p.count(1, "SELECT count(*) FROM work_creations WHERE item_id=$1 AND initial_fingerprint IS NULL", p.item)
	p.count(2, `SELECT count(*) FROM work_deliveries WHERE item_id=$1 AND summary IS NULL AND findings IS NULL
        AND source_fact IS NULL AND files IS NULL AND contributions IS NULL AND brief_ref IS NULL AND manifest_ref IS NULL`, p.item)
	p.count(2, "SELECT count(*) FROM work_decisions WHERE item_id=$1 AND reason IS NULL AND criterion_ids IS NULL", p.item)
	for _, table := range []string{"work_operations", "work_events", "work_blockers", "work_offers", "work_previews", "work_usage"} {
		p.count(0, "SELECT count(*) FROM "+table+" WHERE item_id=$1", p.item)
	}
	hidden := []string{name, person, ref, p.user["R1"], p.term["R1"], firstID, secondID, p.item, decided["decision_id"].(string), vote["op_ref"].(string)}
	checkGone := func(status int) {
		t.Helper()
		for _, path := range []string{p.path, p.path + "/activity", p.path + "/deliveries", review, v1, v2, forward, reverse} {
			reply := retentionRead(p, 0, "L", path, status)
			if status == 410 {
				require.Equal(t, "body_removed", reply["error"].(reviewJSON)["details"].(reviewJSON)["reason"])
			}
			retentionAbsent(t, reply, hidden...)
		}
		for _, path := range []string{review, v1, forward, reverse} {
			p.get("D", path, 404)
		}
		p.get("L", "/operations/"+ref, 404)
		p.check("replay after removal", p.send(1, submit, ticket), 404)
		require.Empty(t, p.get("L", "/operations?recent=1&op_ref="+ref, 200)["items"])
		require.Empty(t, p.get("L", search, 200)["items"])
	}
	checkGone(410)
	exact := "/items?item_code=" + url.QueryEscape(code)
	proof := func(who string) string {
		t.Helper()
		row := identityEntry(t, p.get(who, exact, 200), "items", "item_code", code)
		require.Equal(t, reviewJSON{"item_code": code, "state": "accepted", "body_removed": true, "archived": false, "proof_ref": row["proof_ref"]}, row)
		return "/proofs/" + url.PathEscape(row["proof_ref"].(string))
	}
	leadProof, newProof := proof("L"), proof("D")
	p.get("D", leadProof, 404)
	p.get("L", newProof, 404)
	retained := retentionRead(p, 0, "L", leadProof, 200)
	retentionAbsent(t, retained, hidden...)
	require.Len(t, retained["versions"], 2)
	version := identityEntry(t, retained, "versions", "version", float64(1))
	require.Equal(t, receiptRef, version["receipt_ref"])
	require.Equal(t, decisionRef, version["decision_ref"])
	require.Equal(t, "changes_requested", version["outcome"])
	current := identityEntry(t, retained, "versions", "version", float64(2))
	require.Equal(t, "accepted", current["outcome"])
	require.Equal(t, []any{current}, p.get("D", newProof, 200)["versions"])
	age(365)
	for _, who := range []string{"L", "D", "O"} {
		require.Empty(t, p.get(who, exact, 200)["items"])
		require.Empty(t, p.get(who, "/items?q="+url.QueryEscape(code), 200)["items"])
	}
	p.get("L", leadProof, 404)
	p.get("D", newProof, 404)
	checkGone(404)
	require.NoError(t, h.Tick(t.Context()))
	p.count(0, "SELECT count(*) FROM work_items WHERE id=$1", p.item)
	for _, table := range []string{"work_creations", "work_terms", "work_operations", "work_deliveries", "work_recipients", "work_reviews", "work_decisions"} {
		p.count(0, "SELECT count(*) FROM "+table+" WHERE item_id=$1", p.item)
	}
	t.Log("Y10-c 双副本核对硬删后姓名列与手写姓名、搜索、旧票、双向比较、正文清理和凭证到期")
}
