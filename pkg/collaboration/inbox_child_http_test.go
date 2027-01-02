package collaboration

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInboxHTTPChildVacanciesRespectRestrictedSeats(t *testing.T) {
	f := inboxHTTPFixture(t)
	f.cfg.WorkExtensions = "consensus:on,parts:on"
	require.NoError(t, ChangeMode(t.Context(), f.p, f.cfg))
	item, owner := inboxHTTPPublish(f, M{})
	lead := inboxHTTPAppoint(f, item, owner, "L", "b")
	parent := "/items/" + item
	view := f.get("b", parent)
	criterion := list(obj(view, "brief"), "criteria")[0].(M)["id"]
	part := f.act("b", "part.create", parent+"/parts", M{"item_id": item}, str(view, "revision"),
		M{"lead_term": lead, "criterion_ids": []any{criterion}, "requirement": "review evidence"}, 201)
	target := M{"item_id": item, "part_id": part["part_id"]}
	slot := parent + "/parts/" + str(part, "part_id")
	created := f.act("b", "part.child", slot+"/children", target, str(part, "revision"), M{
		"lead_term": lead, "generation": part["generation"], "draft": workTestDraft(), "purpose": "review",
		"accept_dual_role": true}, 201)
	id := str(created, "child_id")
	t.Cleanup(func() {
		_, err := f.p.Exec(context.Background(), "DELETE FROM work_items WHERE id=$1", id)
		require.NoError(t, err)
	})
	child := "/items/" + id
	detail := f.get("b", child)
	var reviewer, childOwner string
	for _, raw := range list(detail, "terms") {
		term := raw.(M)
		switch term["slot"] {
		case "O":
			childOwner = str(term, "term_id")
		case "R1":
			reviewer = str(term, "term_id")
		}
	}
	require.NotEmpty(t, reviewer)
	require.NotEmpty(t, childOwner)
	f.act("b", "term.end", child+"/terms/"+reviewer+"/end", M{"item_id": id, "term_id": reviewer}, "T1",
		M{"actor_term": reviewer, "reason_code": "leave"}, 200)
	current := func() M {
		return f.get("b", "/actions?item_code="+str(detail, "item_code"))
	}
	actions := current()
	require.Equal(t, []any{"offer.issue"}, inboxTestAction(t, actions, "L")["allowed_actions"])
	require.Equal(t, []any{"seat.take"}, inboxTestAction(t, actions, "R1")["allowed_actions"])
	childTarget := M{"item_id": id}
	f.act("b", "seat.take", child+"/take-review", childTarget, str(f.get("b", child), "revision"),
		M{"owner_term": childOwner, "slot": "R1", "reason_code": "owner_take", "close_offer": nil}, 200)
	require.EqualValues(t, 1, current()["visible_actions"])
	f.act("b", "part.detach", slot+"/detach", target, str(f.get("b", parent), "revision"),
		M{"lead_term": lead, "generation": part["generation"]}, 200)
	require.NotContains(t, inboxTestAction(t, current(), "L")["allowed_actions"], "offer.issue")
	f.act("b", "part.purpose", child+"/standalone-purpose", childTarget, str(f.get("b", child), "revision"),
		M{"owner_term": childOwner, "purpose": "standalone review"}, 200)
	require.Equal(t, []any{"offer.issue"}, inboxTestAction(t, current(), "L")["allowed_actions"])
}
