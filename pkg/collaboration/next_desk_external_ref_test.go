package collaboration

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNextDeskSameExternalReferenceHTTP(t *testing.T) {
	d := newDeskProbe(t)
	const same = "Invoice 8701"
	items := map[string]bool{}
	for range 2 {
		draft := workTestDraft()
		draft["external_ref"] = same
		creation := d.act("a", "item.create", "/items", M{}, "", M{"create_id": nil, "draft": draft}, 201)
		item := str(creation, "item_id")
		path := "/items/" + item
		detail := d.get("a", path)
		owner := str(list(detail, "terms")[0].(M), "term_id")
		d.act("a", "item.publish", path+"/publish", M{"item_id": item}, "J1", M{"owner_term": owner, "mode": "request", "policy": "independent", "initial_reviewer": "pending", "brief_ref": detail["brief_ref"], "extensions": M{}}, 200)
		items[item] = true
	}
	require.Len(t, items, 2)
	require.Equal(t, 2, d.count("SELECT count(*) FROM work_items WHERE owner_id=$1 AND brief->>'external_ref'=$2 AND state='open'", d.users["a"], same))
	expected := map[string]string{}
	for _, v := range list(d.get("a", "/actions?view=all"), "items") {
		for _, a := range list(v.(M), "actions") {
			row := a.(M)
			id := str(obj(row, "subject_ref"), "item_id")
			require.Contains(t, items, id)
			expected[str(row, "action_id")] = id
		}
	}
	require.Len(t, expected, 4)
	page := d.read("a", "/desk")
	require.Equal(t, true, page["complete"])
	require.EqualValues(t, 2, obj(page, "counts")["groups"])
	require.EqualValues(t, 4, obj(page, "counts")["actions"])
	groups := map[string]string{}
	refs := map[string]bool{}
	for _, v := range list(page, "groups") {
		g := v.(M)
		ref := str(g, "group_ref")
		require.NotEmpty(t, ref)
		require.NotContains(t, groups, ref)
		require.Len(t, list(g, "actions"), 2)
		for _, raw := range list(g, "actions") {
			row := raw.(M)
			target := obj(row, "target")
			item := str(target, "item_id")
			legacy := str(target, "action_ref")
			require.Contains(t, items, item)
			require.Equal(t, item, expected[legacy])
			delete(expected, legacy)
			if prior := groups[ref]; prior != "" {
				require.Equal(t, prior, item)
			}
			groups[ref] = item
			action := str(row, "action_ref")
			require.NotContains(t, refs, action)
			refs[action] = true
			route := "/desk/actions/" + action
			require.Equal(t, target, obj(d.read("a", route), "target"))
			d.read("b", route, 404)
		}
		delete(items, groups[ref])
	}
	require.Empty(t, items)
	require.Empty(t, expected)
	require.Len(t, groups, 2)
	require.Len(t, refs, 4)
	require.Empty(t, deskTestRows(d.read("b", "/desk")))
	t.Log("independent items=2 external references=1 groups=2 original=4 matched=4 foreign_details_refused=4")
}
