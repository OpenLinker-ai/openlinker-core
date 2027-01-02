package collaboration_test

import (
	"fmt"
	"maps"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

type requiredJourney struct {
	*reviewProbe
	lab                                                       *checkLab
	group, groupPath, connection, ownerConnection, proof, run string
	seats, authors                                            int
	partsClient                                               *b1Client
}

func requiredStart(t *testing.T, seats int, authors int, setup ...func(*checkLab)) *requiredJourney {
	t.Helper()
	if os.Getenv("REQUIRED_TEST_DATABASE_URL") == "" {
		t.Skip("requires REQUIRED_TEST_DATABASE_URL")
	}
	lab := newCheckLab(t)
	for _, fn := range setup {
		fn(lab)
	}
	p := requiredAccounts(t)
	p.exec("UPDATE work_next_control SET initialized=true,all_users=true WHERE singleton")
	p.exec("UPDATE work_next_policies SET mode='on' WHERE feature IN ('desk','tracking','regression','required_checks') AND mode<>'on'")
	j := &requiredJourney{reviewProbe: p, lab: lab, seats: seats, authors: authors}
	j.ownerConnection = lab.connect(p, "O")
	return j
}

func (j *requiredJourney) policy(mode, policy, reviewer string) reviewWrite {
	j.t.Helper()
	i := j.create("G3 required review")
	ext := reviewJSON{}
	if j.seats > 1 {
		ext = reviewJSON{"review_mode": "unanimous", "reviewer_count": j.seats, "owner_slot": nil}
		if reviewer == "owner" {
			ext["owner_slot"] = "R1"
		}
	}
	if j.authors > 0 {
		var parts []any
		for k := range j.authors {
			parts = append(parts, reviewJSON{"criterion_ids": []any{b1Row(i["brief"].(reviewJSON), "criteria", k)["id"]}, "requirement": fmt.Sprint("proof ", k+1)})
		}
		ext["parts"] = parts
	}
	in := j.lab.policy(j.ownerConnection, j.authors)
	in["publication"] = reviewJSON{"owner_term": j.term["O"], "brief_ref": i["brief_ref"], "mode": mode, "policy": policy, "initial_reviewer": reviewer, "extensions": ext}
	return reviewWrite{"O", "required.policy", j.path + "/policy-previews", i["revision"].(string), reviewJSON{"item_id": j.item}, in}
}

func (j *requiredJourney) publication(w reviewWrite) reviewWrite {
	j.t.Helper()
	ticket := j.check(w.kind, j.requiredTicket(w), 201)
	preview := j.check(w.kind, j.requiredSend(0, w, ticket), 201)["result"].(reviewJSON)
	require.NotEmpty(j.t, preview["display"])
	receipt := j.requiredGet("O", "/operations/"+ticket["op_ref"].(string), 200)
	require.NotContains(j.t, receipt["result"], "display")
	return reviewWrite{"O", "required.publish", j.path + "/publish", w.condition, w.target, reviewJSON{"preview_ref": preview["preview_ref"], "publication": w.input["publication"], "coordination": w.input["coordination"]}}
}

func (j *requiredJourney) publish() {
	j.t.Helper()
	w := j.publication(j.policy("request", "independent", "pending"))
	v := j.requiredWrite(w, 200)
	j.group = v["group_id"].(string)
	j.groupPath = "/check-groups/" + j.group
	for n := range j.seats {
		j.invite(fmt.Sprint("R", n+1))
	}
}

func (j *requiredJourney) candidate(who string) (reviewWrite, string) {
	j.t.Helper()
	w := j.requiredOffer(who, "L", true)
	j.write(w, 409)
	j.count(0, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND user_id=$2 AND slot='L' AND ended_at IS NULL", j.item, j.user[who])
	connection := j.lab.connect(j.reviewProbe, who)
	e := reviewWrite{who, "required.eligibility", strings.TrimSuffix(w.path, "accept") + "eligibility", w.condition, w.target, reviewJSON{"connection_ref": connection}}
	eligibility := j.requiredWrite(e, 201)
	require.NotEmpty(j.t, eligibility["expires_at"])
	return reviewWrite{who, "required.take", w.path, w.condition, w.target, reviewJSON{"acceptance": w.input, "eligibility_ref": eligibility["eligibility_ref"]}}, connection
}

func (j *requiredJourney) lead() {
	j.t.Helper()
	accept, conn := j.candidate("L")
	j.connection = conn
	ticket := j.check(accept.kind, j.requiredTicket(accept), 201)
	first := j.check(accept.kind, j.requiredSend(1, accept, ticket), 200)["result"].(reviewJSON)
	require.Equal(j.t, first, j.check(accept.kind, j.requiredSend(0, accept, ticket), 200)["result"])
	require.Equal(j.t, j.item, first["item_id"])
	j.term["L"] = first["term_id"].(string)
	j.bindLead("L", conn)
}

func (j *requiredJourney) bindLead(who, conn string) {
	j.t.Helper()
	found := j.requiredGet(who, j.path+"/checks", 200)
	require.Equal(j.t, true, found["protected"])
	require.Equal(j.t, j.group, found["group_id"])
	target := reviewJSON{"group_id": j.group}
	x := found["X"].(string)
	eligible := j.requiredWrite(reviewWrite{who, "required.recheck", j.groupPath + "/eligibility", x, target, reviewJSON{"connection_ref": conn}}, 201)
	j.requiredWrite(reviewWrite{who, "required.bind", j.groupPath + "/bind", x, target, reviewJSON{"connection_ref": conn, "eligibility_ref": eligible["eligibility_ref"]}}, 200)
}

func (j *requiredJourney) sources() {
	j.t.Helper()
	if j.authors == 0 {
		return
	}
	c := &b1Client{t: j.t, pool: j.pool, cfg: j.cfg, tokens: map[string]string{}, users: map[string]string{}, window: map[string]string{}}
	for alias, role := range map[string]string{"A": "O", "B": "L", "C": "R1", "D": "D", "E": "E", "H": "H", "N": "R2"} {
		c.users[alias], c.tokens[alias], c.window[alias] = j.user[role], j.token[role], j.window[role]
	}
	c.origin = j.cfg.FrontendURL
	for n := range c.servers {
		c.servers[n] = j.api[n].Config.Handler.(*echo.Echo)
	}
	for n, who := range []string{"D", "H"}[:j.authors] {
		c.submitChild(j.path, who, n, true)
	}
	j.partsClient = c
}

func (j *requiredJourney) waitTargetReads() bool {
	j.t.Helper()
	deadline := time.Now().Add(40 * time.Second)
	for {
		var reading, open bool
		err := j.pool.QueryRow(j.t.Context(), `SELECT count(*) FILTER (WHERE lease_until>clock_timestamp())>0,
  count(*) FILTER (WHERE freshness='current' AND snapshot->>'state'='open')>0
  FROM work_check_targets WHERE group_id=$1`, j.group).Scan(&reading, &open)
		require.NoError(j.t, err)
		if !reading {
			return open
		}
		require.True(j.t, time.Now().Before(deadline), "target reads did not finish")
		time.Sleep(50 * time.Millisecond)
	}
}

func (j *requiredJourney) observeMerge() {
	j.t.Helper()
	observedOpen := j.waitTargetReads()
	j.lab.merge()
	if observedOpen {
		current := j.requiredGet("L", j.groupPath, 200)
		j.requiredWrite(reviewWrite{"L", "tracking.refresh", j.groupPath + "/refresh", current["X"].(string), reviewJSON{"group_id": j.group}, reviewJSON{}}, 200)
	}
	j.lab.drain(j.reviewProbe)
	j.waitTargetReads()
}

func (j *requiredJourney) execute() {
	j.t.Helper()
	j.observeMerge()
	ready := j.requiredGet("L", j.groupPath, 200)
	require.NotEmpty(j.t, ready["manifest_ref"])
	require.NotEmpty(j.t, ready["planning_ref"])
	require.Equal(j.t, float64(j.authors), ready["authors"])
	target := reviewJSON{"group_id": j.group}
	input := reviewJSON{"manifest_ref": ready["manifest_ref"], "expected_seq": ready["expected_seq"], "coordination": j.lab.coordination(ready["planning_ref"], j.authors)}
	w := reviewWrite{"L", "regression.preview", j.groupPath + "/execution-previews", ready["X"].(string), target, input}
	shown := j.requiredWrite(w, 201)
	delete(input, "coordination")
	input["preview_ref"] = shown["preview_ref"]
	w.kind, w.path = "regression.start", j.groupPath+"/regressions"
	ticket := j.check(w.kind, j.requiredTicket(w), 201)
	first := j.check(w.kind, j.requiredSend(1, w, ticket), 201)["result"].(reviewJSON)
	second := j.requiredGet("L", "/operations/"+ticket["op_ref"].(string), 200)["result"].(reviewJSON)
	require.Equal(j.t, first, second)
	require.Equal(j.t, first, j.check(w.kind, j.requiredSend(0, w, ticket), 200)["result"])
	j.run = second["run_ref"].(string)
	j.lab.drain(j.reviewProbe)
	j.lab.succeed()
	j.lab.drain(j.reviewProbe)
	out := j.requiredGet("L", j.groupPath+"/runs/"+j.run, 200)
	require.Equal(j.t, "verified", out["status"])
	require.True(j.t, out["applicable"].(bool))
	j.proof = out["proof_ref"].(string)
	j.count(0, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='accepted'", j.item)
}

func requiredReady(t *testing.T, seats, authors int, setup ...func(*checkLab)) *requiredJourney {
	t.Helper()
	j := requiredStart(t, seats, authors, setup...)
	j.ready()
	return j
}

func (j *requiredJourney) ready() {
	j.t.Helper()
	j.publish()
	j.lead()
	j.sources()
	j.execute()
}

func (j *requiredJourney) prepare(draft reviewJSON) reviewWrite {
	j.t.Helper()
	old := j.preview("G3 evidence", nil)
	if draft != nil {
		old.input["draft"] = draft
	}
	j.write(old, 409)
	w := reviewWrite{"L", "required.preview", old.path, old.condition, old.target, reviewJSON{"proof_ref": j.proof, "draft": old.input["draft"]}}
	ticket := j.check(w.kind, j.requiredTicket(w), 201)
	out := j.check(w.kind, j.requiredSend(0, w, ticket), 201)["result"].(reviewJSON)
	replay := j.check(w.kind, j.requiredSend(1, w, ticket), 200)["result"].(reviewJSON)
	require.NotContains(j.t, replay, "confirmation")
	require.NotContains(j.t, replay, "disclosure")
	disclosure := out["disclosure"].(reviewJSON)
	require.Equal(j.t, j.proof, disclosure["proof_ref"])
	require.NotEmpty(j.t, disclosure["projection"])
	require.NotEmpty(j.t, disclosure["submit_until"])
	require.Equal(j.t, float64(2), out["confirmation"].(reviewJSON)["manifest_version"])
	j.write(j.submit(old, out), 409)
	j.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1 AND version=$2", j.item, out["confirmation"].(reviewJSON)["version"])
	w.kind, w.path = "required.submit", j.path+"/deliveries"
	w.input["preview_id"], w.input["confirmation"] = out["preview_id"], out["confirmation"]
	return w
}

func (j *requiredJourney) decide(who string, change bool) reviewWrite {
	j.t.Helper()
	found := j.requiredGet(who, j.path+"/checks", 200)
	require.True(j.t, found["protected"].(bool))
	detail := found["review"].(reviewJSON)
	require.Equal(j.t, j.proof, detail["proof_ref"])
	require.Equal(j.t, "proof_projection_v1", detail["projection"].(reviewJSON)["schema"])
	for _, secret := range []string{j.run, j.connection, j.ownerConnection, j.user["L"], "remote_ref", "checkout_token", "expected_seq", "reserved", "used", "business_key"} {
		require.NotContains(j.t, reviewsWire(j.t, detail), secret)
	}
	reason := ""
	if change {
		reason = "复核第二项"
	}
	old := j.answer(who, detail, reason)
	require.Equal(j.t, old.input["base"], detail["base"])
	j.write(old, 409)
	w := old
	if old.kind == "review.decide" {
		require.Equal(j.t, w.condition, detail["J"])
		w.kind = "required.decide"
	} else {
		require.Equal(j.t, w.condition, detail["V"])
		w.kind = "required.vote"
	}
	w.input["proof_ref"] = j.proof
	return w
}

func TestNextRequiredPublicationHTTP(t *testing.T) {
	for _, combo := range []string{"request/assignable/owner", "request/assignable/pending", "request/independent/pending", "self/independent/pending"} {
		t.Run(combo, func(t *testing.T) {
			j := requiredStart(t, 1, 0)
			fields := strings.Split(combo, "/")
			w := j.policy(fields[0], fields[1], fields[2])
			pub := j.publication(w)
			wrong := reviewsCopy(t, pub)
			wrong.input["publication"].(reviewJSON)["brief_ref"] = uuid.NewString()
			j.requiredWrite(wrong, 409)
			j.count(0, "SELECT count(*) FROM work_required_items WHERE item_id=$1", j.item)
			j.count(0, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot<>'O'", j.item)
			j.requiredWrite(pub, 200)
			j.count(1, "SELECT count(*) FROM work_required_items WHERE item_id=$1", j.item)
			j.count(1, "SELECT count(*) FROM work_check_groups WHERE item_id=$1 AND required", j.item)
			j.requiredWrite(pub, 409)
			require.Zero(t, j.lab.count("/v1/create-or-get"))
			if fields[0] == "self" {
				j.count(1, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot='L'", j.item)
			}
		})
	}
}

func TestNextRequiredPublicationRestrictionsHTTP(t *testing.T) {
	j := requiredStart(t, 1, 1)
	j.requiredWrite(j.policy("self", "assignable", "owner"), 422)
	j.requiredWrite(j.policy("request", "independent", "owner"), 422)
	w := j.policy("request", "independent", "pending")
	w.input["coordination"] = j.lab.coordination(nil, 0)
	j.requiredWrite(w, 422)
	j.exec("UPDATE work_connection_grants SET revoked_at=clock_timestamp() WHERE connection_ref=$1 AND purpose='execute'", j.ownerConnection)
	j.requiredReject(j.policy("self", "independent", "pending"))
	j.requiredWrite(j.publication(j.policy("request", "independent", "pending")), 200)
}

func (j *requiredJourney) requiredReject(w reviewWrite) {
	j.t.Helper()
	res := j.requiredTicket(w)
	if res.status == 201 {
		res = j.requiredSend(1, w, res.body)
	}
	require.Contains(j.t, []int{403, 404, 409, 410, 422}, res.status, w.kind)
}

func TestNextRequiredEligibilityHTTP(t *testing.T) {
	j := requiredStart(t, 1, 0)
	j.publish()
	accept, conn := j.candidate("L")
	bad := reviewsCopy(t, accept)
	bad.input["acceptance"].(reviewJSON)["effects_ref"] = uuid.NewString()
	j.requiredWrite(bad, 409)
	j.lab.revoke(j.reviewProbe, "L", conn)
	j.requiredReject(accept)
	j.count(0, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot='L'", j.item)
	j.count(1, "SELECT count(*) FROM work_offers WHERE item_id=$1 AND slot='L' AND stage='verified'", j.item)
}

func TestNextRequiredFrozenVersionHTTP(t *testing.T) {
	j := requiredReady(t, 1, 0)
	j.requiredGet("outside", j.path+"/checks", 404)
	submit := j.prepare(nil)
	stale := reviewsCopy(t, submit)
	stale.input["confirmation"].(reviewJSON)["manifest_ref"] = uuid.NewString()
	j.requiredWrite(stale, 409)
	j.count(0, "SELECT count(*) FROM work_delivery_attestations WHERE item_id=$1", j.item)
	sent := j.requiredWrite(submit, 201)
	j.count(1, "SELECT count(*) FROM work_delivery_attestations WHERE item_id=$1 AND delivery_id=$2 AND manifest_version=2", j.item, sent["delivery_id"])
	require.NotEmpty(t, sent["receipt_ref"])
	j.exec("UPDATE work_regression_runs SET ended_at=clock_timestamp()-interval '25 hours' WHERE id=$1", j.run)
	vote := j.decide("R1", false)
	bad := reviewsCopy(t, vote)
	bad.input["proof_ref"] = uuid.NewString()
	j.requiredWrite(bad, 409)
	answer := j.requiredWrite(vote, 200)
	require.Equal(t, "accepted", answer["outcome"])
	require.NotEmpty(t, answer["decision_ref"])
	require.Equal(t, "accepted", j.get("L", j.path, 200)["state"])
	require.Equal(t, 1, j.lab.count("/v1/create-or-get"))
	require.Zero(t, j.lab.count("/v1/merge"))
	require.Zero(t, j.lab.count("/v1/deploy"))
	j.exec("UPDATE work_items SET body_until=clock_timestamp() WHERE id=$1", j.item)
	j.get("L", j.path+"/deliveries/"+sent["delivery_id"].(string), 410)
	j.tick()
	j.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND cleared_at IS NOT NULL", j.item)
	j.count(0, "SELECT count(*) FROM work_delivery_attestations WHERE item_id=$1 AND projection IS NOT NULL", j.item)
}

func TestNextRequiredConsensusHTTP(t *testing.T) {
	for seats := 2; seats <= 5; seats++ {
		t.Run(fmt.Sprint(seats), func(t *testing.T) {
			j := requiredReady(t, seats, 0)
			j.requiredWrite(j.prepare(nil), 201)
			last := j.decide("R1", true)
			for n := seats; n >= 2; n-- {
				vote := j.decide(fmt.Sprint("R", n), false)
				result := j.requiredWrite(vote, 200)
				require.Equal(t, reviewJSON{"recorded": true}, result)
				j.count(0, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND closed_at IS NOT NULL", j.item)
			}
			require.Equal(t, last.input["base"], j.decide("R1", true).input["base"])
			j.requiredWrite(last, 200)
			j.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='changes_requested'", j.item)
			second := j.requiredWrite(j.prepare(nil), 201)
			require.Equal(t, float64(2), second["version"])
			j.requiredReject(last)
			for n := 1; n <= seats; n++ {
				j.requiredWrite(j.decide(fmt.Sprint("R", n), false), 200)
			}
			j.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='accepted'", j.item)
			j.count(2*seats, "SELECT count(*) FROM review_votes v JOIN review_rounds r ON r.id=v.round_id WHERE r.item_id=$1", j.item)
		})
	}
}

func (j *requiredJourney) assembly() (string, reviewJSON) {
	j.t.Helper()
	indexes := []int{0, 1}[:j.authors]
	original := j.partsClient.assembly(j.path, indexes...)
	j.partsClient.write(original, 409)
	wrapped := maps.Clone(original.input)
	delete(wrapped, "lead_term")
	w := reviewWrite{"L", "required.assembly", original.route, original.condition, original.target(), reviewJSON{"draft": wrapped, "proof_ref": j.proof}}
	out := j.requiredWrite(w, 201)
	path := "/assemblies/" + out["draft_id"].(string)
	j.requiredGet("R1", path, 404)
	view := j.requiredGet("L", path, 200)
	require.Equal(j.t, "A1", view["A"])
	require.Len(j.t, view["requested_parts"], j.authors)
	require.False(j.t, view["permitted"].(bool))
	require.Nil(j.t, view["draft"])
	return path, view
}

func (j *requiredJourney) ask(path string, view reviewJSON) reviewJSON {
	j.t.Helper()
	original := j.partsClient.current(j.path)
	old := b1Write{"B", "assembly.request", path + "/request-consent", fmt.Sprint("A", original["version"]), reviewJSON{"lead_term": j.term["L"], "content_rev": view["content_rev"], "part_ids": view["requested_parts"]}}
	j.partsClient.write(old, 409)
	w := reviewWrite{"L", "required.consent", old.route, view["A"].(string), old.target(), reviewJSON{"proof_ref": j.proof}}
	ticket := j.check(w.kind, j.requiredTicket(w), 201)
	first := j.check(w.kind, j.requiredSend(0, w, ticket), 200)["result"]
	replay := j.check(w.kind, j.requiredSend(1, w, ticket), 200)["result"]
	require.Equal(j.t, first, replay)
	j.requiredWrite(w, 409)
	out := j.requiredGet("L", path, 200)
	require.Empty(j.t, out["requested_parts"])
	require.Len(j.t, out["inclusions"], j.authors)
	return out
}

func (j *requiredJourney) consent(who, choice string) {
	j.t.Helper()
	w := j.partsClient.consent(who, choice)
	path := strings.TrimSuffix(w.route, "/"+choice) + "/requirements"
	detail := j.requiredGet(who, path, 200)
	require.True(j.t, detail["required"].(bool))
	require.Equal(j.t, j.proof, detail["proof_ref"])
	require.NotContains(j.t, reviewsWire(j.t, detail), j.run)
	j.requiredGet("outside", path, 404)
	j.partsClient.write(w, 200)
}

func (j *requiredJourney) edit(path string, view reviewJSON, summary string) reviewJSON {
	j.t.Helper()
	assembly := view["assembly"].(reviewJSON)
	assembly["draft"].(reviewJSON)["summary"] = summary
	w := reviewWrite{"L", "required.edit", path, view["A"].(string), reviewJSON{"draft_id": view["draft_id"]}, reviewJSON{"draft": assembly, "proof_ref": j.proof}}
	j.requiredWrite(w, 200)
	return j.requiredGet("L", path, 200)
}

func TestNextRequiredAssemblyHTTP(t *testing.T) {
	j := requiredReady(t, 2, 2)
	path, view := j.assembly()
	require.Equal(t, "A2", j.ask(path, view)["A"])
	j.consent("D", "agree")
	view = j.requiredGet("L", path, 200)
	require.Equal(t, "A3", view["A"])
	require.False(t, view["permitted"].(bool))
	j.consent("H", "decline")
	view = j.requiredGet("L", path, 200)
	require.Equal(t, "A4", view["A"])
	require.Nil(t, view["draft"])
	j.requiredReject(reviewWrite{"L", "required.consent", path + "/request-consent", view["A"].(string), reviewJSON{"draft_id": view["draft_id"]}, reviewJSON{"proof_ref": j.proof}})
	view = j.edit(path, view, "new text")
	require.Equal(t, "A5", view["A"])
	j.count(0, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='agreed'", j.item)
	j.ask(path, view)
	j.consent("H", "agree")
	j.consent("D", "agree")
	view = j.requiredGet("L", path, 200)
	require.Equal(t, "A8", view["A"])
	require.True(t, view["permitted"].(bool))
	submit := j.prepare(view["draft"].(reviewJSON))
	j.exec("UPDATE work_next_policies SET mode='finishing' WHERE feature IN ('tracking','regression','required_checks')")
	j.requiredReject(submit)
	j.count(0, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='consumed'", j.item)
	j.requiredWrite(j.prepare(view["draft"].(reviewJSON)), 201)
	j.count(2, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='consumed'", j.item)
	j.requiredWrite(j.decide("R1", false), 200)
	j.requiredWrite(j.decide("R2", false), 200)
}

func TestNextRequiredThreeLateAuthorsHTTP(t *testing.T) {
	for _, timely := range []bool{false, true} {
		t.Run(fmt.Sprint(timely), func(t *testing.T) {
			j := requiredReady(t, 1, 1)
			path, view := j.assembly()
			for attempt := 1; attempt <= 3; attempt++ {
				j.ask(path, view)
				if !timely || attempt != 3 {
					j.exec("UPDATE work_regression_runs SET ended_at=clock_timestamp()-interval '25 hours' WHERE id=$1", j.run)
				}
				j.consent("D", "agree")
				view = j.requiredGet("L", path, 200)
				if timely && attempt == 3 {
					require.True(t, view["permitted"].(bool))
					j.requiredWrite(j.prepare(view["draft"].(reviewJSON)), 201)
					j.count(1, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='consumed'", j.item)
					break
				}
				require.False(t, view["applicable"].(bool))
				require.Nil(t, view["draft"])
				j.count(0, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='consumed'", j.item)
				if attempt < 3 {
					before := j.proof
					j.execute()
					require.NotEqual(t, before, j.proof)
					view = j.edit(path, view, "parent-witness")
					require.Len(t, view["requested_parts"], 1)
				}
			}
			require.Equal(t, 3, j.lab.count("/v1/create-or-get"))
			require.Equal(t, float64(3), j.requiredGet("L", j.groupPath, 200)["used"])
		})
	}
}

func TestNextRequiredHandoverHTTP(t *testing.T) {
	j := requiredReady(t, 1, 0)
	submit := j.prepare(nil)
	accept, conn := j.candidate("L2")
	j.requiredWrite(accept, 200)
	j.requiredReject(submit)
	j.requiredGet("L", j.path+"/checks", 404)
	j.requiredGet("L", j.groupPath+"/proofs/"+j.proof, 404)
	j.bindLead("L2", conn)
	j.requiredReject(reviewWrite{"L2", "required.preview", j.path + "/previews", j.get("L2", j.path, 200)["revision"].(string), submit.target, reviewJSON{"draft": submit.input["draft"], "proof_ref": j.proof}})
	j.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", j.item)
	j.count(1, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1 AND accepted_at IS NOT NULL", j.group)
}

func TestNextRequiredPreviewDeadlineHTTP(t *testing.T) {
	j := requiredReady(t, 1, 0)
	submit := j.prepare(nil)
	key := j.check(submit.kind, j.requiredTicket(submit), 201)
	tx, err := j.pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(t.Context())
	var pid int32
	require.NoError(t, tx.QueryRow(t.Context(), "SELECT pg_backend_pid() FROM work_previews WHERE id=$1 FOR UPDATE", submit.input["preview_id"]).Scan(&pid))
	done := make(chan reviewResponse, 1)
	go func() { done <- j.requiredSend(1, submit, key) }()
	j.waiter(pid)
	_, err = tx.Exec(t.Context(), "UPDATE work_previews SET expires_at=clock_timestamp() WHERE id=$1", submit.input["preview_id"])
	require.NoError(t, err)
	require.NoError(t, tx.Commit(t.Context()))
	j.check("post-lock expiry", <-done, 410)
	j.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", j.item)
	j.count(0, "SELECT count(*) FROM work_previews WHERE item_id=$1 AND used_at IS NOT NULL", j.item)
}

func TestNextRequiredAncestorsHTTP(t *testing.T) {
	j := requiredReady(t, 1, 0)
	submit := j.prepare(nil)
	ticket := j.check(submit.kind, j.requiredTicket(submit), 201)
	j.exec("UPDATE work_next_policies SET mode='finishing' WHERE feature='tracking'")
	j.check("closed ancestor", j.requiredSend(0, submit, ticket), 409)
	j.write(j.preview("attempt without proof", nil), 409)
	j.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", j.item)
	j.requiredWrite(j.prepare(nil), 201)
	j.exec("UPDATE work_next_policies SET mode='finishing' WHERE feature='desk'")
	j.requiredWrite(j.decide("R1", false), 200)
	j.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='accepted'", j.item)
}

func TestNextRequiredOriginalAudienceHTTP(t *testing.T) {
	j := requiredStart(t, 1, 1)
	j.publish()
	accept, conn := j.candidate("L")
	remove := func(who string) {
		j.exec("INSERT INTO work_next_members(user_id,enabled) VALUES($1,false) ON CONFLICT(user_id) DO UPDATE SET enabled=false", j.user[who])
	}
	restore := func(who string) {
		j.exec("UPDATE work_next_members SET enabled=true WHERE user_id=$1", j.user[who])
	}
	remove("L")
	offer := strings.TrimSuffix(accept.path, "/accept")
	require.Equal(t, reviewJSON{"F": accept.condition, "required": true, "requirements": nil}, j.requiredGet("L", offer+"/requirements", 200))
	j.requiredGet("outside", offer+"/requirements", 404)
	j.requiredGet("L", j.path+"/checks", 404)
	restore("L")
	j.requiredReject(accept)
	eligibility := j.requiredWrite(reviewWrite{"L", "required.eligibility", offer + "/eligibility", accept.condition, accept.target, reviewJSON{"connection_ref": conn}}, 201)
	accept.input["eligibility_ref"] = eligibility["eligibility_ref"]
	first := j.requiredWrite(accept, 200)
	j.term["L"], j.connection = first["term_id"].(string), conn
	j.bindLead("L", conn)
	j.sources()
	j.execute()
	path, view := j.assembly()
	j.ask(path, view)
	k := j.partsClient.consent("D", "agree")
	checkActions := func(mayAgree bool) {
		t.Helper()
		page := j.requiredGet("D", "/desk?source=inclusions", 200)
		matches := 0
		for _, group := range page["groups"].([]any) {
			for _, entry := range group.(reviewJSON)["actions"].([]any) {
				row := entry.(reviewJSON)
				if row["kind"] != "inclusion" || row["object_ref"] != k.target()["inclusion_id"] {
					continue
				}
				matches++
				detail := j.requiredGet("D", "/desk/actions/"+row["action_ref"].(string), 200)
				for _, action := range []reviewJSON{row, detail} {
					require.Equal(t, k.target(), action["target"])
					require.Contains(t, action["allowed_actions"], "inclusion.decline")
					if mayAgree {
						require.Contains(t, action["allowed_actions"], "inclusion.agree")
					} else {
						require.NotContains(t, action["allowed_actions"], "inclusion.agree")
					}
				}
			}
		}
		require.Equal(t, 1, matches)
	}
	checkActions(true)
	remove("D")
	requirements := strings.TrimSuffix(k.route, "/agree") + "/requirements"
	summary := j.requiredGet("D", requirements, 200)
	require.Equal(t, reviewJSON{"required": true, "version": summary["version"], "content_rev": k.input["content_rev"], "proof_ref": nil, "projection": nil, "submit_until": nil}, summary)
	require.Equal(t, k.condition, fmt.Sprint("K", summary["version"]))
	j.requiredGet("L", requirements, 404)
	j.requiredGet("outside", requirements, 404)
	j.partsClient.write(k, 409)
	restore("D")
	j.exec("UPDATE work_next_policies SET mode='finishing' WHERE feature='required_checks'")
	checkActions(false)
	j.partsClient.write(k, 409)
	j.partsClient.write(j.partsClient.consent("D", "decline"), 200)
	j.count(0, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='agreed'", j.item)
	remove("L")
	mini := j.requiredGet("L", j.path+"/checks", 200)
	require.Equal(t, true, mini["protected"])
	require.Equal(t, j.get("L", j.path, 200)["revision"], mini["item_revision"])
	for _, key := range []string{"review", "attestations", "group_id", "items", "draft_id", "X"} {
		require.Empty(t, mini[key], key)
	}
	j.requiredGet("L", path, 404)
	j.requiredGet("outside", j.path+"/checks", 404)
	j.write(j.preview("still protected", nil), 409)
	j.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", j.item)
}

func TestNextRequiredCompetingSubmissionsHTTP(t *testing.T) {
	j := requiredReady(t, 2, 0)
	submit := j.prepare(nil)
	second := reviewsCopy(t, submit)
	firstKey := j.check(submit.kind, j.requiredTicket(submit), 201)
	secondKey := j.check(second.kind, j.requiredTicket(second), 201)
	results := make(chan reviewResponse, 2)
	go func() { results <- j.requiredSend(1, submit, firstKey) }()
	go func() { results <- j.requiredSend(0, second, secondKey) }()
	states := []int{(<-results).status, (<-results).status}
	require.ElementsMatch(t, []int{201, 409}, states)
	j.count(1, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", j.item)
	j.count(1, "SELECT count(*) FROM work_delivery_attestations WHERE item_id=$1", j.item)
	j.count(1, "SELECT count(*) FROM work_previews WHERE item_id=$1 AND used_at IS NOT NULL", j.item)
}

func TestNextRequiredSourceCoverageHTTP(t *testing.T) {
	j := requiredReady(t, 2, 0)
	j.requiredWrite(j.prepare(nil), 201)
	a := j.decide("R1", false)
	j.requiredWrite(a, 200)
	b := j.decide("R2", false)
	ticket := j.check(b.kind, j.requiredTicket(b), 201)
	j.exec("DELETE FROM work_proof_dependencies WHERE proof_ref=$1 AND scope_id=$2", j.proof, "local:proof:"+j.proof)
	j.check("missing proof scope", j.requiredSend(1, b, ticket), 503)
	require.Equal(t, "open", j.requiredGet("R2", "/operations/"+ticket["op_ref"].(string), 200)["state"])
	j.count(1, "SELECT count(*) FROM review_votes v JOIN review_rounds r ON r.id=v.round_id WHERE r.item_id=$1", j.item)
	j.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='pending'", j.item)
	j.exec("INSERT INTO work_proof_dependencies(proof_ref,scope_id) VALUES($1,$2)", j.proof, "local:proof:"+j.proof)
	j.check("restored proof scope", j.requiredSend(0, b, ticket), 200)
}

func TestNextRequiredReceiptExpiryHTTP(t *testing.T) {
	j := requiredReady(t, 1, 0)
	j.requiredWrite(j.prepare(nil), 201)
	j.requiredWrite(j.decide("R1", false), 200)
	j.exec("UPDATE work_items SET body_until=clock_timestamp(),hold_until=clock_timestamp() WHERE id=$1", j.item)
	j.get("L", j.path, 404)
	j.tick()
	j.count(0, "SELECT count(*) FROM work_items WHERE id=$1", j.item)
	j.count(0, "SELECT count(*) FROM work_delivery_attestations WHERE item_id=$1", j.item)
	j.count(0, "SELECT count(*) FROM work_required_items WHERE item_id=$1", j.item)
	j.count(0, "SELECT count(*) FROM work_proof_dependencies WHERE proof_ref=$1", j.proof)
	j.count(0, "SELECT count(*) FROM work_proof_guards WHERE scope_id=$1", "local:proof:"+j.proof)
}

func TestNextRequiredPolicyExpiryHTTP(t *testing.T) {
	j := requiredStart(t, 1, 0)
	pub := j.publication(j.policy("request", "assignable", "owner"))
	j.exec("UPDATE work_required_previews SET created_at=created_at-interval '20 minutes',expires_at=expires_at-interval '20 minutes' WHERE preview_ref=$1", pub.input["preview_ref"])
	j.requiredWrite(pub, 410)
	j.count(0, "SELECT count(*) FROM work_check_groups WHERE item_id=$1", j.item)
	j.count(0, "SELECT count(*) FROM work_required_items WHERE item_id=$1", j.item)
}

func TestNextRequiredEligibilityExpiryHTTP(t *testing.T) {
	j := requiredStart(t, 1, 0)
	j.publish()
	accept, _ := j.candidate("L")
	j.exec("UPDATE work_required_eligibilities SET created_at=created_at-interval '10 minutes',expires_at=expires_at-interval '10 minutes' WHERE eligibility_ref=$1", accept.input["eligibility_ref"])
	j.requiredWrite(accept, 410)
	j.count(0, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot='L'", j.item)
}

func TestNextRequiredEligibilityWaitHTTP(t *testing.T) {
	j := requiredStart(t, 1, 0)
	j.publish()
	offer := j.requiredOffer("L", "L", true)
	conn := j.lab.connect(j.reviewProbe, "L")
	w := reviewWrite{"L", "required.eligibility", strings.TrimSuffix(offer.path, "accept") + "eligibility", offer.condition, offer.target, reviewJSON{"connection_ref": conn}}
	ticket := j.check(w.kind, j.requiredTicket(w), 201)
	ctx := t.Context()
	tx, err := j.pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	var pid int32
	require.NoError(t, tx.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
	_, err = tx.Exec(ctx, "LOCK TABLE work_required_eligibilities IN SHARE MODE")
	require.NoError(t, err)
	j.exec("UPDATE work_check_connections SET expires_at=clock_timestamp()+interval '1 second' WHERE id=$1", conn)
	done := make(chan reviewResponse, 1)
	go func() { done <- j.requiredSend(1, w, ticket) }()
	j.waiter(pid)
	_, err = tx.Exec(ctx, "SELECT pg_sleep(1.05)")
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))
	j.check("credentials expired during eligibility issue", <-done, 410)
	j.count(0, "SELECT count(*) FROM work_required_eligibilities WHERE item_id=$1", j.item)
	j.count(0, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot='L'", j.item)
}

func TestNextRequiredAfterDeadlineHTTP(t *testing.T) {
	j := requiredReady(t, 1, 0)
	submit := j.prepare(nil)
	key := j.check(submit.kind, j.requiredTicket(submit), 201)
	j.exec("UPDATE work_regression_runs SET ended_at=$2 WHERE id=$1", j.run, time.Now().Add(-24*time.Hour))
	r := j.requiredSend(0, submit, key)
	require.Contains(t, []int{409, 410}, r.status)
	j.count(0, "SELECT count(*) FROM work_delivery_attestations WHERE item_id=$1", j.item)
	j.count(0, "SELECT count(*) FROM work_previews WHERE item_id=$1 AND used_at IS NOT NULL", j.item)
}

func TestNextRequiredAuthorWithdrawalHTTP(t *testing.T) {
	j := requiredReady(t, 1, 1)
	path, initial := j.assembly()
	j.ask(path, initial)
	j.consent("D", "agree")
	view := j.requiredGet("L", path, 200)
	submit := j.prepare(view["draft"].(reviewJSON))
	key := j.check(submit.kind, j.requiredTicket(submit), 201)
	j.consent("D", "revoke")
	j.check("withdrawn consent", j.requiredSend(0, submit, key), 409)
	j.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", j.item)
	j.count(0, "SELECT count(*) FROM work_previews WHERE item_id=$1 AND used_at IS NOT NULL", j.item)
	view = j.requiredGet("L", path, 200)
	require.Equal(t, "A4", view["A"])
	require.Empty(t, view["requested_parts"])
	require.Nil(t, view["draft"])
	standalone := j.preview("not authorized", nil)
	j.requiredReject(reviewWrite{"L", "required.preview", standalone.path, standalone.condition, standalone.target, reviewJSON{"proof_ref": j.proof, "draft": standalone.input["draft"]}})
	view = j.edit(path, view, "new terms for consent")
	j.ask(path, view)
	j.consent("D", "agree")
	draft := j.requiredGet("L", path, 200)["draft"].(reviewJSON)
	j.requiredWrite(j.prepare(draft), 201)
	j.count(1, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='revoked'", j.item)
	j.count(1, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='consumed'", j.item)
}

func TestNextRequiredTwoFrozenVersionsHTTP(t *testing.T) {
	j := requiredReady(t, 1, 0)
	for k := 1; k <= 2; k++ {
		j.requiredWrite(j.prepare(nil), 201)
		j.requiredWrite(j.decide("R1", k == 1), 200)
	}
	before := j.requiredGet("R1", j.path+"/checks", 200)
	require.Len(t, before["attestations"], 2)
	for index := range 2 {
		entry := b1Row(before, "attestations", index)
		require.Equal(t, fmt.Sprint("v", 2-index), entry["projection"].(reviewJSON)["version_alias"])
		require.Equal(t, j.proof, entry["proof_ref"])
		require.Equal(t, false, entry["corrected"])
	}
	require.NotEqual(t, b1Row(before, "attestations", 0)["manifest_ref"], b1Row(before, "attestations", 1)["manifest_ref"])
	j.requiredGet("R1", j.groupPath+"/proofs/"+j.proof, 200)
	j.requiredGet("outside", j.groupPath+"/proofs/"+j.proof, 404)
	tx, err := j.pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(t.Context())
	j.revocation("local:proof:"+j.proof, tx)
	require.NoError(t, tx.Commit(t.Context()))
	j.requiredGet("R1", j.groupPath+"/proofs/"+j.proof, 404)
	j.tick()
	first := j.requiredGet("R1", j.path+"/checks", 200)
	j.tick()
	second := j.requiredGet("R1", j.path+"/checks", 200)
	require.Equal(t, first["attestations"], second["attestations"])
	for n, status := range []string{"accepted", "changes_requested"} {
		entry := b1Row(second, "attestations", n)
		require.Equal(t, status, entry["status"])
		require.Equal(t, true, entry["corrected"])
		require.NotNil(t, entry["corrected_at"])
		require.Nil(t, entry["projection"])
	}
	j.count(2, "SELECT count(*) FROM work_decisions WHERE item_id=$1", j.item)
	j.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND state='accepted'", j.item)
}

func TestNextRequiredDeskAndCloseoutHTTP(t *testing.T) {
	for _, seats := range []int{1, 2} {
		t.Run(fmt.Sprint(seats), func(t *testing.T) {
			j := requiredReady(t, seats, 0)
			w := j.prepare(nil)
			before := j.requiredGet("R1", "/desk?source=work", 200)
			for _, g := range before["groups"].([]any) {
				for _, raw := range g.(reviewJSON)["actions"].([]any) {
					row := raw.(reviewJSON)
					require.False(t, row["kind"] == "review" && row["object_ref"] == j.item)
				}
			}
			var start, end, disclosed time.Time
			require.NoError(t, j.pool.QueryRow(t.Context(), "SELECT clock_timestamp()").Scan(&start))
			sent := j.requiredWrite(w, 201)
			view := j.requiredGet("R1", j.path+"/checks", 200)["review"].(reviewJSON)
			page := j.requiredGet("R1", "/desk?source=work", 200)
			var ref string
			for _, g := range page["groups"].([]any) {
				for _, raw := range g.(reviewJSON)["actions"].([]any) {
					row := raw.(reviewJSON)
					if row["kind"] == "review" && row["route_kind"] == "checks" && row["object_ref"] == j.item {
						ref = row["action_ref"].(string)
					}
				}
			}
			require.NotEmpty(t, ref)
			detail := j.requiredGet("R1", "/desk/actions/"+ref, 200)
			require.Equal(t, true, detail["required"])
			require.Equal(t, j.proof, detail["proof_ref"])
			require.Contains(t, detail["allowed_actions"], "accept")
			require.NoError(t, j.pool.QueryRow(t.Context(), `SELECT clock_timestamp(),a.disclosed_at FROM work_delivery_attestations a
 JOIN work_reviews r ON r.delivery_id=a.delivery_id AND r.status='pending'
 JOIN work_recipients p ON p.delivery_id=a.delivery_id AND p.term_id=$2
 WHERE a.delivery_id=$1 AND a.proof_ref=$3`, sent["delivery_id"], j.term["R1"], j.proof).Scan(&end, &disclosed))
			require.False(t, disclosed.Before(start) || end.Before(disclosed))
			t.Logf("entry=core seats=%d receipt_to_review_upper_ms=%d", seats, end.Sub(start).Milliseconds()+1)
			j.requiredGet("outside", "/desk/actions/"+ref, 404)
			require.Equal(t, view["base"], detail["base"])
			require.Equal(t, sent["delivery_id"], detail["base"].(reviewJSON)["delivery_id"])
			j.exec("UPDATE work_next_policies SET mode='finishing' WHERE feature='desk'")
			duties := j.requiredGet("R1", "/closeout", 200)
			var responsibility string
			for _, raw := range duties["items"].([]any) {
				row := raw.(reviewJSON)
				if row["kind"] == "review" && row["object_ref"] == j.item {
					responsibility = row["responsibility_ref"].(string)
				}
			}
			require.NotEmpty(t, responsibility)
			closeout := j.requiredGet("R1", "/closeout/"+responsibility, 200)
			for _, name := range []string{"base", "proof_ref", "projection", "findings", "J", "V"} {
				require.Equal(t, view[name], closeout[name], name)
			}
			j.requiredGet("outside", "/closeout/"+responsibility, 404)
			j.requiredWrite(j.decide("R1", false), 200)
			if seats == 2 {
				j.requiredWrite(j.decide("R2", false), 200)
			}
			j.requiredGet("R1", "/closeout/"+responsibility, 404)
		})
	}
}
