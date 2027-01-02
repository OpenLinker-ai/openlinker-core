package collaboration_test

import (
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func inboxChildConfirm(c *b1Client, child string) {
	c.t.Helper()
	p := c.get("D", child+"/parts", 200)
	view := p["child"].(b1JSON)
	c.write(b1Write{"D", "part.confirm", child + "/confirm-standalone", p["revision"].(string),
		b1JSON{"lead_term": p["lead_term"], "purpose_ref": view["purpose_ref"], "link_ref": view["link_ref"]}}, 200)
}

func TestInboxHTTPChildActionsMatchCurrentAudience(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	child := c.child(parent, "D", 0)
	initial := c.get("B", child, 200)
	code := initial["item_code"].(string)
	owner, lead, reviewer := b1Seat(initial, "O"), b1Seat(initial, "L"), b1Seat(initial, "R1")
	staffing := func(issue, take bool) {
		t.Helper()
		for _, view := range []b1JSON{c.get("B", child, 200), c.get("B", child+"/staffing", 200),
			b1Row(c.get("B", "/items?item_code="+code, 200), "items", 0)} {
			for key, want := range map[string]bool{"offer.issue": issue, "seat.take": take} {
				if want {
					assert.Contains(t, view["allowed_actions"], key)
				} else {
					assert.NotContains(t, view["allowed_actions"], key)
				}
			}
		}
	}
	work := func(confirmed bool) {
		t.Helper()
		view := c.get("D", child, 200)
		inbox := b1Row(b1Row(c.get("D", "/actions?item_code="+code, 200), "items", 0), "actions", 0)
		area := c.get("D", child+"/work", 200)
		for _, key := range []string{"delivery.preview", "blocker.open"} {
			if confirmed {
				assert.Contains(t, view["allowed_actions"], key)
				assert.Contains(t, inbox["allowed_actions"], key)
			} else {
				assert.NotContains(t, view["allowed_actions"], key)
				assert.NotContains(t, inbox["allowed_actions"], key)
			}
		}
		if confirmed {
			assert.Contains(t, view["allowed_actions"], "delivery.submit")
			assert.ElementsMatch(t, []any{"leave", "preview", "record_blocker"}, area["allowed_actions"])
			c.preview(child, "D", c.childDraft(child, "D", false), 201)
		} else {
			assert.NotContains(t, view["allowed_actions"], "delivery.submit")
			assert.Equal(t, []any{"leave"}, area["allowed_actions"])
			c.preview(child, "D", c.childDraft(child, "D", false), 409)
		}
	}
	staffing(true, false)
	work(true)
	c.write(b1Write{"B", "term.end", child + "/terms/" + reviewer + "/end", "T1",
		b1JSON{"actor_term": reviewer, "reason_code": "leave"}}, 200)
	staffing(false, true)
	c.write(b1Write{"B", "offer.issue", child + "/offers", c.get("B", child, 200)["revision"].(string),
		b1JSON{"owner_term": owner, "slot": "L", "reason_code": "handoff", "replace": nil,
			"incumbent": b1JSON{"term_id": lead, "term_version": 1}}}, 409)
	c.write(b1Write{"B", "seat.take", child + "/take-review", c.get("B", child, 200)["revision"].(string),
		b1JSON{"owner_term": owner, "slot": "R1", "reason_code": "owner_take", "close_offer": nil}}, 200)
	c.assign(parent, "A", "E", "L")
	staffing(false, false)
	work(false)
	c.write(b1Write{"B", "part.purpose", child + "/standalone-purpose", c.get("B", child, 200)["revision"].(string),
		b1JSON{"owner_term": owner, "purpose": "independent"}}, 200)
	staffing(true, false)
	work(false)
	inboxChildConfirm(c, child)
	work(true)
	_, err := c.pool.Exec(t.Context(), "UPDATE users SET display_name='new child owner' WHERE id=$1", c.users["B"])
	require.NoError(t, err)
	work(false)
	inboxChildConfirm(c, child)
	work(true)
}

func TestInboxHTTPChildQuestionRequiresConfirmedPurpose(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	child := c.child(parent, "D", 0)
	i := c.get("D", child, 200)
	lead, owner := b1Seat(i, "L"), b1Seat(i, "O")
	q := c.write(b1Write{"D", "blocker.open", child + "/blockers", i["revision"].(string),
		b1JSON{"lead_term": lead, "kind": "material", "mode": "ask_owner", "text": "where?"}}, 201)
	path := child + "/blockers/" + q["blocker_id"].(string)
	check := func(enabled bool, want int) {
		t.Helper()
		ask := c.get("B", path, 200)
		inbox := b1Row(b1Row(c.get("B", "/actions?item_code="+i["item_code"].(string), 200), "items", 0), "actions", 0)
		area := c.get("D", child+"/work", 200)
		if enabled {
			assert.Contains(t, ask["allowed_actions"], "answer")
			assert.Contains(t, inbox["allowed_actions"], "blocker.answer")
			assert.Contains(t, area["allowed_actions"], "resolve")
		} else {
			assert.Empty(t, ask["allowed_actions"])
			assert.Empty(t, inbox["allowed_actions"])
			assert.Empty(t, area["blocker"].(b1JSON)["allowed_actions"])
			assert.NotContains(t, area["allowed_actions"], "resolve")
		}
		c.write(b1Write{"B", "blocker.answer", path + "/answer", ask["revision"].(string),
			b1JSON{"owner_term": owner, "lead_term": lead, "blocker_version": q["version"], "text": "here"}}, want)
	}
	c.assign(parent, "A", "E", "L")
	check(false, 409)
	c.write(b1Write{"B", "part.purpose", child + "/standalone-purpose", c.get("B", child, 200)["revision"].(string),
		b1JSON{"owner_term": owner, "purpose": "independent"}}, 200)
	check(false, 409)
	inboxChildConfirm(c, child)
	check(true, 200)
}

func TestInboxHTTPRestrictedPartsReplicaLeavesChildReviewPending(t *testing.T) {
	t.Setenv("WORK_NOTICES_ENABLED", "true")
	c := b1Start(t)
	require.NoError(t, collaboration.ChangeMode(t.Context(), c.pool, c.cfg))
	parent := c.parent(1)
	child := c.child(parent, "D", 0)
	c.write(c.preview(child, "D", c.childDraft(child, "D", false), 201), 201)
	item := c.get("B", child, 200)
	inbox := c.get("B", "/actions?item_code="+item["item_code"].(string), 200)
	entry := b1Row(b1Row(inbox, "items", 0), "actions", 0)
	require.Equal(t, []any{"review.decide"}, entry["allowed_actions"])
	narrow := *c.cfg
	narrow.WorkExtensions = "consensus:on"
	require.NoError(t, collaboration.NewHandler(c.pool, &narrow, nil).Tick(t.Context()))
	require.Equal(t, 1, c.count("SELECT count(*) FROM work_outbox WHERE entry_id=$1 AND completed_at IS NULL AND claim_ref IS NULL", entry["action_id"]))
	require.Zero(t, c.count("SELECT count(*) FROM work_notices WHERE entry_id=$1", entry["action_id"]))
	for range 2 {
		require.NoError(t, collaboration.NewHandler(c.pool, c.cfg, nil).Tick(t.Context()))
		require.Equal(t, 1, c.count("SELECT count(*) FROM work_notices WHERE entry_id=$1", entry["action_id"]))
	}
}
