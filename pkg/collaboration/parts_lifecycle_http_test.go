package collaboration_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/stretchr/testify/require"
)

func (c *b1Client) mode(mode, parts string) {
	c.t.Helper()
	cfg := *c.cfg
	cfg.WorkItemsMode = mode
	cfg.WorkExtensions = "consensus:on"
	if parts != "disabled" {
		cfg.WorkExtensions += ",parts:" + parts
	}
	require.NoError(c.t, collaboration.ChangeMode(c.t.Context(), c.pool, &cfg))
}

func (c *b1Client) verifyOnly(path, owner, join string) (string, b1JSON) {
	c.t.Helper()
	i := c.get(owner, path, 200)
	issue := b1JSON{"owner_term": b1Seat(i, "O"), "slot": "L", "incumbent": b1JSON{"term_id": b1Seat(i, "L"), "term_version": 1}, "reason_code": "handoff", "replace": nil}
	issued := c.write(b1Write{owner, "offer.issue", path + "/offers", i["revision"].(string), issue}, 201)
	o := "/offers/" + issued["offer_id"].(string)
	c.write(b1Write{join, "offer.apply", "/offers/apply", "", b1JSON{"token": issued["fragment"]}}, 200)
	applied := c.get(join, o, 200)
	c.write(b1Write{owner, "offer.verify", o + "/verify", fmt.Sprint("F", applied["version"]), b1JSON{"owner_term": b1Seat(i, "O"), "applicant_ref": applied["applicant_ref"], "slot": "L", "check_code": applied["check_code"]}}, 200)
	return o, c.get(join, o, 200)
}

func TestPartsDetachedOfferAndRestrictedSeatHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	child := c.child(parent, "D", 0)
	i := c.get("B", child, 200)
	old := b1Seat(i, "R1")
	c.write(b1Write{"B", "term.end", child + "/terms/" + old + "/end", "T1", b1JSON{"actor_term": old, "reason_code": "leave"}}, 200)
	i = c.get("B", child, 200)
	c.write(b1Write{"B", "offer.issue", child + "/offers", i["revision"].(string), b1JSON{"owner_term": b1Seat(i, "O"), "slot": "R1", "incumbent": nil, "reason_code": "vacancy", "replace": nil}}, 409)
	c.write(b1Write{"B", "seat.take", child + "/take-review", i["revision"].(string), b1JSON{"owner_term": b1Seat(i, "O"), "slot": "R1", "reason_code": "owner_take", "close_offer": nil}}, 200)
	i = c.get("B", child, 200)
	require.NotEqual(t, old, b1Seat(i, "R1"))
	offer, verified := c.verifyOnly(child, "B", "H")
	effects := verified["effects"].(b1JSON)["child"].(b1JSON)
	require.Equal(t, "linked", effects["state"])
	require.Len(t, effects["audience"], 2)
	require.Len(t, effects["display"], 1)
	for _, name := range effects["display"].(b1JSON) {
		require.Equal(t, "B", name)
	}
	c.assign(parent, "A", "E", "L")
	closed := c.get("H", offer, 200)
	require.NotContains(t, closed, "brief")
	require.NotContains(t, closed, "effects")
	c.write(b1Write{"H", "offer.accept", offer + "/accept", fmt.Sprint("F", verified["version"]), b1JSON{"slot": "L", "brief_ref": verified["brief_ref"], "effects_ref": verified["effects_ref"]}}, 404, 409, 410)
	c.get("H", child, 404)
	c.get("E", child, 404)
}

func TestPartsOptOutAndProgressHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	child := c.child(parent, "D", 0)
	d := c.write(c.preview(child, "D", c.childDraft(child, "D", false), 201), 201)
	for _, status := range []string{"pending", "accepted"} {
		if status == "accepted" {
			c.decide(child, "B", d, "accepted")
		}
		for _, actor := range []string{"A", "B"} {
			seat := b1Row(c.get(actor, parent+"/parts", 200), "items", 0)
			require.Equal(t, status, seat["status"])
			require.Nil(t, seat["candidate"])
			if actor == "A" {
				require.Nil(t, seat["child_id"])
			}
		}
	}
	c.preview(parent, "B", c.draft(parent, "B", "manual body", b1JSON{}), 409)
	c.get("A", parent+"/assemblies/current", 404)
	c.get("B", parent+"/parts?child_id=unknown", 400)
}

func TestPartsPrivateReceiptsHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	child, _ := c.submitChild(parent, "D", 0, true)
	draft := c.write(c.assembly(parent, 0), 201)
	c.request(parent, 0)
	agree := c.consent("D", "agree")
	code, ticket := c.issue(agree)
	c.check("request grant ticket", code, ticket, 201)
	result, accepted := c.execute(0, agree, ticket["key"].(string))
	c.check("author grant", result, accepted, 200)
	again, restored := c.execute(1, agree, ticket["key"].(string))
	c.check("same grant on second instance", again, restored, 200)
	require.Equal(t, true, restored["replayed"])
	require.Equal(t, restored["result"], accepted["result"])
	parentCode := c.get("A", parent, 200)["item_code"].(string)
	for _, route := range []string{"/operations/" + ticket["op_ref"].(string), "/operations?kind=inclusion.agree"} {
		body, err := json.Marshal(c.get("D", route, 200))
		require.NoError(t, err)
		for _, forbidden := range []string{parentCode, strings.TrimPrefix(parent, "/items/"), draft["draft_id"].(string), "item_code", "disclosure_ref", "parent-witness"} {
			require.NotContains(t, string(body), forbidden)
		}
	}
	require.Empty(t, c.get("D", "/operations?kind=inclusion.agree&item_code="+parentCode, 200)["items"])
	c.get("B", "/operations/"+ticket["op_ref"].(string), 404)
	data := c.get("D", child, 200)
	lead := b1Seat(data, "L")
	c.write(b1Write{"D", "term.end", child + "/terms/" + lead + "/end", "T1", b1JSON{"actor_term": lead, "reason_code": "leave"}}, 200)
	require.Nil(t, c.current(parent))
	closed := c.get("D", strings.TrimSuffix(agree.route, "/agree"), 200)
	require.Equal(t, "invalidated", closed["state"])
	require.Nil(t, closed["disclosure"])
}

func TestPartsReworkAndIndependentCopyHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	child, _ := c.submitChild(parent, "D", 0, true)
	first := c.write(c.assembly(parent, 0), 201)
	c.request(parent, 0)
	c.write(c.consent("D", "agree"), 200)
	submitted := c.ready(parent)
	d := c.write(c.preview(parent, "B", submitted, 201), 201)
	c.decide(parent, "C", d, "changes_requested")
	c.preview(parent, "B", submitted, 409)
	second := c.write(c.assembly(parent, 0), 201)
	require.NotEqual(t, first["draft_id"], second["draft_id"])
	require.Equal(t, float64(2), c.current(parent)["target_version"])
	require.Nil(t, c.current(parent)["submission"])
	c.request(parent, 0)
	c.write(c.consent("D", "agree"), 200)
	d = c.write(c.preview(parent, "B", c.ready(parent), 201), 201)
	childID := strings.TrimPrefix(child, "/items/")
	_, err := c.pool.Exec(t.Context(), "UPDATE work_items SET closed_at=clock_timestamp()-interval '91 days',body_until=clock_timestamp()-interval '1 day' WHERE id=$1", childID)
	require.NoError(t, err)
	c.get("D", child, 410)
	require.Zero(t, c.count("SELECT count(*) FROM part_children WHERE child_id=$1", childID))
	view := c.get("C", parent+"/deliveries/"+d["delivery_id"].(string), 200)
	require.Equal(t, "仓D", b1Row(b1Row(view, "contributions", 0), "segments", 0)["text"])
	c.decide(parent, "C", d, "accepted")
	require.Equal(t, 2, c.count("SELECT count(*) FROM part_delivery_authors WHERE item_id=$1", strings.TrimPrefix(parent, "/items/")))
}

func TestPartsFinishingAndDisabledHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	child, _ := c.submitChild(parent, "D", 0, true)
	c.write(c.assembly(parent, 0), 201)
	c.request(parent, 0)
	c.write(c.consent("D", "agree"), 200)
	c.mode("on", "finishing")
	current := c.current(parent)
	require.Equal(t, "ready", current["state"])
	view := c.get("B", parent+"/parts", 200)
	input := b1JSON{"lead_term": view["lead_term"], "content_rev": current["content_rev"], "part_ids": []any{b1Row(current, "selections", 0)["part_id"]}}
	c.write(b1Write{"B", "assembly.request", "/assemblies/" + current["draft_id"].(string) + "/request-consent", fmt.Sprint("A", current["version"]), input}, 404)
	d := c.write(c.preview(parent, "B", c.ready(parent), 201), 201)
	c.mode("on", "disabled")
	c.get("B", parent+"/parts", 404)
	c.get("D", "/inclusions?view=mine", 404)
	require.Nil(t, c.get("B", child, 200)["child"])
	q := parent + "/reviews/" + d["review_id"].(string)
	detail := c.get("C", q, 200)
	findings := []any{}
	for _, row := range detail["findings"].([]any) {
		findings = append(findings, row.(b1JSON)["criterion_id"])
	}
	c.write(b1Write{"C", "review.decide", q + "/decision", detail["revision"].(string), b1JSON{"base": detail["base"], "decision": b1JSON{"outcome": "accepted", "criterion_ids": findings, "reason": nil}}}, 409)
	c.mode("on", "on")
	c.decide(parent, "C", d, "accepted")
}

func TestPartsDeploymentAndDrainHTTP(t *testing.T) {
	for _, event := range []string{"drain", "blocked", "restore"} {
		t.Run(event, func(t *testing.T) {
			c := b1Start(t)
			parent := c.parent(1)
			child, _ := c.submitChild(parent, "D", 0, true)
			d := c.write(c.assembly(parent, 0), 201)
			c.request(parent, 0)
			agree := c.consent("D", "agree")
			status, ticket := c.issue(agree)
			c.check("ticket", status, ticket, 201)
			switch event {
			case "restore":
				_, err := c.pool.Exec(t.Context(), "UPDATE work_mode SET incarnation=incarnation+1 WHERE singleton")
				require.NoError(t, err)
			case "blocked":
				c.mode("blocked", "on")
				c.get("D", child, 404)
				c.mode("drain", "on")
			default:
				c.mode("drain", "on")
			}
			standalone := c.get("D", child+"/parts", 200)["child"].(b1JSON)
			require.Equal(t, "detached", standalone["state"])
			require.Nil(t, c.current(parent))
			c.mode("on", "on")
			status, body := c.execute(0, agree, ticket["key"].(string))
			c.check("pre-change intent", status, body, 404, 409, 410)
			p := b1Row(c.get("B", parent+"/parts", 200), "items", 0)
			require.Equal(t, "missing", p["status"])
			require.Equal(t, float64(2), p["generation"])
			require.Zero(t, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND closed_at IS NULL", d["draft_id"]))
			require.Zero(t, c.count("SELECT count(*) FROM assembly_selections WHERE draft_id=$1", d["draft_id"]))
			require.Zero(t, c.count("SELECT count(*) FROM part_links WHERE child_id=$1", strings.TrimPrefix(child, "/items/")))
		})
	}
}

func TestPartsSweepDeadlineHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	c.submitChild(parent, "D", 0, true)
	d := c.write(c.assembly(parent, 0), 201)
	c.request(parent, 0)
	agree := c.consent("D", "agree")
	k := agree.target()["inclusion_id"]
	_, err := c.pool.Exec(t.Context(), "UPDATE inclusions SET expires_at=clock_timestamp() WHERE id=$1", k)
	require.NoError(t, err)
	handler := collaboration.NewHandler(c.pool, c.cfg, nil)
	require.NoError(t, handler.Tick(t.Context()))
	require.Equal(t, 1, c.count("SELECT count(*) FROM inclusions WHERE id=$1 AND state='expired' AND disclosure_ref IS NULL", k))
	require.Equal(t, "collecting", c.current(parent)["state"])
	c.request(parent, 0)
	c.write(c.consent("D", "agree"), 200)
	_, err = c.pool.Exec(t.Context(), "UPDATE assembly_drafts SET created_at=created_at-interval '2 days',expires_at=clock_timestamp() WHERE id=$1", d["draft_id"])
	require.NoError(t, err)
	require.NoError(t, handler.Tick(t.Context()))
	require.NoError(t, handler.Tick(t.Context()))
	require.Zero(t, c.count("SELECT count(*) FROM assembly_selections WHERE draft_id=$1", d["draft_id"]))
	require.Zero(t, c.count("SELECT count(*) FROM assembly_drafts WHERE id=$1 AND draft IS NOT NULL", d["draft_id"]))
	require.Zero(t, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND closed_at IS NULL", d["draft_id"]))
	_, err = c.pool.Exec(t.Context(), "UPDATE inclusions SET retire_at=clock_timestamp() WHERE id=$1", k)
	require.NoError(t, err)
	c.get("D", "/inclusions/"+k.(string), 404)
	require.NoError(t, handler.Tick(t.Context()))
	require.Zero(t, c.count("SELECT count(*) FROM inclusions WHERE id=$1", k))
}

func TestPartsTicketShapesHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	child, sent := c.submitChild(parent, "D", 0, false)
	reject := func(w b1Write) {
		t.Helper()
		status, response := c.issue(w)
		c.check(w.kind+" shape", status, response, 422)
		require.NotContains(t, response, "key")
	}
	bad := c.assembly(parent, 0)
	b1Row(b1Row(bad.input, "selections", 0), "ranges", 0)["text"] = "forged"
	reject(bad)
	saved := c.write(c.assembly(parent, 0), 201)
	d := c.current(parent)
	view := c.get("B", parent+"/parts", 200)
	partID := b1Row(view, "items", 0)["part_id"].(string)
	lead := view["lead_term"]
	reject(b1Write{"B", "part.create", parent + "/parts", view["revision"].(string), b1JSON{"lead_term": lead, "criterion_ids": []any{}, "requirement": "tiny"}})
	reject(b1Write{"B", "part.child", parent + "/parts/" + partID + "/children", view["revision"].(string), b1JSON{"lead_term": lead, "generation": 1, "draft": b1Brief("test", "test"), "purpose": "test", "accept_dual_role": false}})
	reject(b1Write{"B", "assembly.request", "/assemblies/" + saved["draft_id"].(string) + "/request-consent", fmt.Sprint("A", d["version"]), b1JSON{"lead_term": lead, "content_rev": d["content_rev"], "part_ids": []any{partID, partID}}})
	c.request(parent, 0)
	choice := c.consent("D", "agree")
	choice.input["mute"] = true
	reject(choice)
	i := c.get("D", child, 200)
	reject(b1Write{"D", "comment.create", child + "/deliveries/" + sent["delivery_id"].(string) + "/comments", "C0", b1JSON{"actor_term": b1Seat(i, "L"), "criterion_id": b1Row(i["brief"].(b1JSON), "criteria", 0)["id"], "reply_to": nil, "text": "text", "mentions": []any{}, "extra": true}})
}

func TestPartsConsumptionRaceHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(2)
	c.submitChild(parent, "D", 0, true)
	c.submitChild(parent, "H", 1, true)
	d := c.write(c.assembly(parent, 0, 1), 201)
	c.request(parent, 0, 1)
	c.write(c.consent("D", "agree"), 200)
	c.write(c.consent("H", "agree"), 200)
	s := c.preview(parent, "B", c.ready(parent), 201)
	r := c.consent("D", "revoke")
	codes := c.race(s, r)
	require.Contains(t, [][]int{{200, 409}, {201, 409}}, codes)
	consumed := 0
	if codes[0] == 201 {
		consumed = 2
		require.Nil(t, c.current(parent))
	} else {
		require.Nil(t, c.current(parent)["submission"])
		require.Equal(t, 1, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='agreed'", d["draft_id"]))
		require.Equal(t, 1, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='revoked'", d["draft_id"]))
	}
	parentID := strings.TrimPrefix(parent, "/items/")
	require.Equal(t, consumed, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='consumed'", d["draft_id"]))
	require.Equal(t, consumed, c.count("SELECT count(*) FROM part_delivery_authors WHERE item_id=$1", parentID))
	require.Equal(t, consumed/2, c.count("SELECT count(*) FROM work_deliveries WHERE item_id=$1", parentID))
	require.Equal(t, consumed/2, c.count("SELECT count(*) FROM work_reviews WHERE item_id=$1", parentID))
}

func TestPartsSweepChangedAudienceHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	c.submitChild(parent, "D", 0, true)
	d := c.write(c.assembly(parent, 0), 201)
	c.request(parent, 0)
	c.write(c.consent("D", "agree"), 200)
	_, err := c.pool.Exec(t.Context(), "UPDATE users SET display_name='reviewer changed' WHERE id=$1", c.users["C"])
	require.NoError(t, err)
	handler := collaboration.NewHandler(c.pool, c.cfg, nil)
	require.NoError(t, handler.Tick(t.Context()))
	require.Equal(t, 1, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='invalidated' AND disclosure_ref IS NULL", d["draft_id"]))
	require.Equal(t, d["content_rev"].(float64)+1, c.current(parent)["content_rev"])
	require.NoError(t, handler.Tick(t.Context()))
	require.Equal(t, d["content_rev"].(float64)+1, c.current(parent)["content_rev"])
	c.request(parent, 0)
	c.write(c.consent("D", "agree"), 200)
	require.NoError(t, handler.Tick(t.Context()))
	require.Equal(t, "ready", c.current(parent)["state"])
}

func TestPartsParentCleanupAnonymousReceiptsHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	child, submitted := c.submitChild(parent, "D", 0, true)
	c.write(c.assembly(parent, 0), 201)
	c.request(parent, 0)
	approve := c.consent("D", "agree")
	status, ticket := c.issue(approve)
	c.check("grant ticket", status, ticket, 201)
	status, result := c.execute(1, approve, ticket["key"].(string))
	c.check("grant", status, result, 200)
	d := c.write(c.preview(parent, "B", c.ready(parent), 201), 201)
	c.decide(parent, "C", d, "accepted")
	itemID := strings.TrimPrefix(parent, "/items/")
	require.Equal(t, 1, c.count("SELECT count(*) FROM work_usage WHERE item_id=$1 AND op_ref=$2", itemID, ticket["op_ref"]))
	_, err := c.pool.Exec(t.Context(), "UPDATE work_items SET body_until=clock_timestamp() WHERE id=$1", itemID)
	require.NoError(t, err)
	c.get("A", parent, 410)
	c.get("D", strings.TrimSuffix(approve.route, "/agree"), 404)
	c.get("D", "/operations/"+ticket["op_ref"].(string), 404)
	c.get("D", child+"/deliveries/"+submitted["delivery_id"].(string), 200)
	require.Zero(t, c.count("SELECT count(*) FROM work_operations WHERE op_ref=$1", ticket["op_ref"]))
	for _, table := range []string{"assembly_drafts", "part_delivery_authors", "work_parts", "work_comments", "inclusions"} {
		require.Zero(t, c.count("SELECT count(*) FROM "+table+" WHERE item_id=$1", itemID))
	}
}

func TestPartsGenerationRaceHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	v := c.get("B", parent+"/parts", 200)
	p := b1Row(v, "items", 0)
	path := parent + "/parts/" + p["part_id"].(string)
	makeChild := b1Write{"B", "part.child", path + "/children", v["revision"].(string), b1JSON{"lead_term": v["lead_term"], "generation": p["generation"], "draft": b1Brief("separate brief", "test"), "purpose": "deliver once", "accept_dual_role": true}}
	require.Equal(t, []int{201, 409}, c.race(makeChild, makeChild))
	require.Equal(t, 1, c.count("SELECT count(*) FROM part_links WHERE part_id=$1", p["part_id"]))
	require.Equal(t, 1, c.count("SELECT count(*) FROM work_items WHERE owner_id=$1", c.users["B"]))
	v = c.get("B", parent+"/parts", 200)
	old := b1Row(v, "items", 0)["child_id"].(string)
	require.Zero(t, c.count("SELECT count(*) FROM work_creations WHERE item_id=$1", old))
	c.write(b1Write{"B", "part.detach", path + "/detach", v["revision"].(string), b1JSON{"lead_term": v["lead_term"], "generation": 1}}, 200)
	v = c.get("B", parent+"/parts", 200)
	makeChild.condition = v["revision"].(string)
	c.write(makeChild, 409)
	makeChild.input["generation"] = 2
	fresh := c.write(makeChild, 201)
	require.NotEqual(t, old, fresh["child_id"])
	require.Equal(t, "detached", c.get("B", "/items/"+old+"/parts", 200)["child"].(b1JSON)["state"])
	require.Equal(t, 1, c.count("SELECT count(*) FROM part_links WHERE part_id=$1 AND generation=2", p["part_id"]))
}

func TestPartsConsensusAuthorRecusalHTTP(t *testing.T) {
	for _, actor := range []string{"D", "A"} {
		t.Run(actor, func(t *testing.T) {
			c := b1Start(t)
			created := c.write(b1Write{"A", "item.create", "/items", "", b1JSON{"create_id": nil, "draft": b1Brief("two reviewers", "warehouse")}}, 201)
			parent := "/items/" + created["item_id"].(string)
			i := c.get("A", parent, 200)
			k := b1Row(i["brief"].(b1JSON), "criteria", 0)["id"]
			ext := b1JSON{"parts": []any{b1JSON{"criterion_ids": []any{k}, "requirement": "warehouse"}},
				"review_mode": "unanimous", "reviewer_count": 2, "owner_slot": "R2"}
			c.write(b1Write{"A", "item.publish", parent + "/publish", i["revision"].(string), b1JSON{"owner_term": b1Seat(i, "O"), "mode": "request", "policy": "assignable", "initial_reviewer": "owner", "brief_ref": i["brief_ref"], "extensions": ext}}, 200)
			c.assign(parent, "A", "D", "R1")
			c.assign(parent, "A", "B", "L")
			c.submitChild(parent, actor, 0, true)
			c.write(c.assembly(parent, 0), 409)
			replace := "R1"
			voters := []string{"A", "E"}
			if actor == "A" {
				replace, voters = "R2", []string{"D", "E"}
			}
			c.assign(parent, "A", "E", replace)
			c.write(c.assembly(parent, 0), 201)
			c.request(parent, 0)
			c.write(c.consent(actor, "agree"), 200)
			sent := c.write(c.preview(parent, "B", c.ready(parent), 201), 201)
			round := parent + "/rounds/" + sent["round_id"].(string)
			for n, voter := range voters {
				view := c.get(voter, round, 200)
				input := b1JSON{"base": view["base"], "decision": b1JSON{"outcome": "accepted", "criterion_ids": []any{k}, "reason": nil}}
				c.write(b1Write{voter, "round.vote", round + "/votes", fmt.Sprint("V", view["seat_version"]), input}, 200)
				if n == 0 {
					require.Equal(t, "review", c.get("A", parent, 200)["state"])
				}
			}
			require.Equal(t, "accepted", c.get("A", parent, 200)["state"])
		})
	}
}

func TestPartsDetachRevisionHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(2)
	a := c.child(parent, "D", 0)
	b := c.child(parent, "H", 1)
	id := strings.TrimPrefix(parent, "/items/")
	before := c.count("SELECT revision FROM work_items WHERE id=$1", id)
	c.mode("drain", "on")
	defer c.mode("on", "on")
	for _, child := range []string{a, b} {
		require.Equal(t, "detached", c.get("B", child+"/parts", 200)["child"].(b1JSON)["state"])
	}
	require.Equal(t, 2, c.count("SELECT count(*) FROM work_parts WHERE item_id=$1 AND generation=2", id))
	require.Equal(t, before+1, c.count("SELECT revision FROM work_items WHERE id=$1", id))
	require.Equal(t, 1, c.count("SELECT count(*) FROM work_events WHERE item_id=$1 AND seq>$2", id, before))
}

func TestPartsErasedAuthorHTTP(t *testing.T) {
	for _, at := range []string{"before consumption", "after consumption"} {
		t.Run(at, func(t *testing.T) {
			c := b1Start(t)
			parent := c.parent(1)
			child, source := c.submitChild(parent, "D", 0, true)
			draft := c.write(c.assembly(parent, 0), 201)
			c.request(parent, 0)
			approve := c.consent("D", "agree")
			c.write(approve, 200)
			held := c.preview(parent, "B", c.ready(parent), 201)
			var submitted b1JSON
			if at == "after consumption" {
				submitted = c.write(held, 201)
			}
			_, err := c.pool.Exec(t.Context(), "DELETE FROM users WHERE id=$1", c.users["D"])
			require.NoError(t, err)
			require.Equal(t, 1, c.count("SELECT count(*) FROM work_accounts WHERE user_id=$1 AND erased AND NOT eligible", c.users["D"]))
			status, _ := c.send(0, "D", "GET", strings.TrimSuffix(approve.route, "/agree"), nil, "", "")
			require.Contains(t, []int{401, 403, 404}, status)
			if submitted == nil {
				c.write(held, 404, 409, 410)
				require.Nil(t, c.current(parent))
				require.Equal(t, 1, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='invalidated'", draft["draft_id"]))
				require.Zero(t, c.count("SELECT count(*) FROM assembly_selections WHERE draft_id=$1", draft["draft_id"]))
			} else {
				c.decide(parent, "C", submitted, "accepted")
				view := c.get("C", parent+"/deliveries/"+submitted["delivery_id"].(string), 200)
				require.Len(t, view["contributions"], 1)
				require.Equal(t, 1, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='consumed'", draft["draft_id"]))
			}
			c.get("B", child+"/deliveries/"+source["delivery_id"].(string), 200)
		})
	}
}

func TestPartsFrozenDiscussionHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(0)
	d := c.write(c.preview(parent, "B", c.draft(parent, "B", "draft one", b1JSON{}), 201), 201)
	view := c.get("B", parent, 200)
	actor := b1Seat(view, "L")
	path := parent + "/deliveries/" + d["delivery_id"].(string) + "/comments"
	w := b1Write{"B", "comment.create", path, "C0", b1JSON{"actor_term": actor, "criterion_id": b1Row(view["brief"].(b1JSON), "criteria", 0)["id"], "reply_to": nil, "text": "readable after freeze", "mentions": []any{b1Seat(view, "O")}}}
	key := c.write(w, 201)["comment_id"].(string)
	_, err := c.pool.Exec(t.Context(), "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", c.users["A"])
	require.NoError(t, err)
	comment := b1Row(c.get("B", path, 200), "items", 0)
	require.Equal(t, false, comment["can_resolve"])
	require.Empty(t, comment["mentions"])
	require.Equal(t, "readable after freeze", comment["text"])
	c.write(w, 403, 404, 409)
	c.write(b1Write{"B", "comment.resolve", path + "/" + key + "/resolve", "C1", b1JSON{"actor_term": actor}}, 403, 404, 409)
	_, err = c.pool.Exec(t.Context(), "UPDATE users SET disabled_at=NULL WHERE id=$1", c.users["A"])
	require.NoError(t, err)
	status, _ := c.send(1, "A", "GET", path, nil, "", "")
	require.Contains(t, []int{401, 403, 404}, status)
	require.Len(t, c.get("B", path, 200)["items"], 1)
	require.Zero(t, c.count("SELECT count(*) FROM work_comment_mentions WHERE comment_id=$1", key))
}

func TestPartsSameAuthorTwoSeatsHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(2)
	c.submitChild(parent, "D", 0, true)
	c.submitChild(parent, "D", 1, true)
	attempt := c.assembly(parent, 0, 1)
	b1Row(attempt.input, "selections", 1)["delivery_id"] = b1Row(attempt.input, "selections", 0)["delivery_id"]
	c.write(attempt, 422)
	d := c.write(c.assembly(parent, 0, 1), 201)
	c.request(parent, 0)
	first := c.consent("D", "agree")
	c.write(first, 200)
	i := c.get("B", parent, 200)
	c.write(b1Write{"B", "part.create", parent + "/parts", i["revision"].(string), b1JSON{"lead_term": b1Seat(i, "L"), "criterion_ids": []any{b1Row(i["brief"].(b1JSON), "criteria", 0)["id"]}, "requirement": "unselected"}}, 201)
	partial := c.current(parent)
	require.Nil(t, partial["submission"])
	require.Equal(t, d["content_rev"], partial["content_rev"])
	require.Equal(t, "agreed", b1Row(partial, "inclusions", 0)["state"])
	c.request(parent, 1)
	second := c.consent("D", "agree")
	require.NotEqual(t, first.route, second.route)
	wrong := second
	wrong.input = first.input
	c.write(wrong, 409)
	c.write(second, 200)
	forged := c.ready(parent)
	assembly := forged["extensions"].(b1JSON)["assembly"].(b1JSON)
	refs := assembly["inclusion_refs"].([]any)
	require.Len(t, refs, 2)
	require.NotEqual(t, refs[0], refs[1])
	refs[1] = refs[0]
	c.preview(parent, "B", forged, 409)
	require.Zero(t, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='consumed'", d["draft_id"]))
	submitted := c.write(c.preview(parent, "B", c.ready(parent), 201), 201)
	require.Equal(t, 2, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='consumed'", d["draft_id"]))
	c.decide(parent, "C", submitted, "accepted")
}

func TestPartsReturningCoordinatorHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	oldChild, _ := c.submitChild(parent, "D", 0, true)
	old := c.assembly(parent, 0)
	c.write(old, 201)
	c.request(parent, 0)
	grant := c.consent("D", "agree")
	c.write(grant, 200)
	held := c.preview(parent, "B", c.ready(parent), 201)
	c.assign(parent, "A", "E", "L")
	c.get("E", oldChild, 404)
	c.assign(parent, "A", "B", "L")
	view := c.get("B", parent+"/parts", 200)
	require.NotEqual(t, old.input["lead_term"], view["lead_term"])
	require.Equal(t, "missing", b1Row(view, "items", 0)["status"])
	require.Equal(t, float64(2), b1Row(view, "items", 0)["generation"])
	require.Nil(t, c.current(parent))
	c.write(held, 404, 409, 410)
	old.condition = view["revision"].(string)
	old.input["lead_term"] = view["lead_term"]
	c.write(old, 409)
	receipt := c.get("D", strings.TrimSuffix(grant.route, "/agree"), 200)
	require.Equal(t, "invalidated", receipt["state"])
	require.Nil(t, receipt["disclosure"])
	require.Equal(t, "detached", c.get("B", oldChild+"/parts", 200)["child"].(b1JSON)["state"])
	fresh, _ := c.submitChild(parent, "D", 0, true)
	require.NotEqual(t, oldChild, fresh)
	c.write(c.assembly(parent, 0), 201)
	c.request(parent, 0)
	next := c.consent("D", "agree")
	require.NotEqual(t, grant.route, next.route)
	c.write(next, 200)
	c.write(c.preview(parent, "B", c.ready(parent), 201), 201)
}
