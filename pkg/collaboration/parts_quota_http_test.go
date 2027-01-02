package collaboration_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func quotaChildRequest(c *b1Client, parent string, n int) b1Write {
	c.t.Helper()
	group := c.get("B", parent+"/parts", 200)
	part := b1Row(group, "items", n)
	return b1Write{"B", "part.child", parent + "/parts/" + part["part_id"].(string) + "/children",
		group["revision"].(string), b1JSON{"lead_term": group["lead_term"], "generation": part["generation"],
			"draft": b1Brief("direct child", "scope"), "purpose": "review", "accept_dual_role": true}}
}

func quotaCoordinatorDraft() b1Write {
	return b1Write{"B", "item.create", "/items", "", b1JSON{"create_id": nil, "draft": b1Brief("ordinary draft", "scope")}}
}

func TestWorkQuotaPublishedChildDoesNotConsumeDraft(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	for range 10 {
		c.write(quotaCoordinatorDraft(), 201)
	}
	owner := c.users["B"]
	full := func() {
		t.Helper()
		response := c.write(quotaCoordinatorDraft(), 409)
		require.Equal(t, "item_limit", response["error"].(b1JSON)["details"].(b1JSON)["reason"])
		require.Equal(t, 10, c.count("SELECT count(*) FROM work_items WHERE owner_id=$1 AND state='draft' AND draft_until IS NOT NULL", owner))
	}
	full()
	create := quotaChildRequest(c, parent, 0)
	status, ticket := c.issue(create)
	c.check("child ticket", status, ticket, 201)
	status, response := c.execute(1, create, ticket["key"].(string))
	c.check("publish child", status, response, 201)
	child := response["result"].(b1JSON)["child_id"]
	require.Equal(t, 1, c.count(`SELECT count(*) FROM work_items WHERE id=$1 AND owner_id=$2 AND state='open'
		AND published_at=created_at AND draft_until IS NULL AND mode='request' AND policy='assignable'`, child, owner))
	require.Equal(t, 2, c.count("SELECT count(*) FROM work_terms WHERE item_id=$1 AND user_id=$2 AND slot IN ('O','R1') AND ended_at IS NULL", child, owner))
	status, replay := c.execute(0, create, ticket["key"].(string))
	c.check("repeat child", status, replay, 200)
	require.Equal(t, true, replay["replayed"])
	require.Equal(t, child, replay["result"].(b1JSON)["child_id"])
	require.Equal(t, 1, c.count("SELECT count(*) FROM work_usage WHERE item_id=$1 AND user_id=$2", child, owner))
	require.Equal(t, 11, c.count("SELECT count(*) FROM work_items WHERE owner_id=$1 AND closed_at IS NULL", owner))
	full()
}

func TestWorkQuotaChildHonorsOpenItemLimits(t *testing.T) {
	for _, level := range []string{"owner", "deployment"} {
		t.Run(level, func(t *testing.T) {
			c := b1Start(t)
			parent := c.parent(2)
			owner := c.users["B"]
			draft := c.write(quotaCoordinatorDraft(), 201)
			count := 48
			if level == "deployment" {
				count = 999 - c.count("SELECT count(*) FROM work_items WHERE closed_at IS NULL")
			}
			require.Positive(t, count)
			prefix := uuid.NewString()
			t.Cleanup(func() {
				_, err := c.pool.Exec(context.Background(), "DELETE FROM work_items WHERE item_code LIKE $1", prefix+"%")
				require.NoError(t, err)
			})
			_, err := c.pool.Exec(t.Context(), `INSERT INTO work_items(item_code,owner_id,state,mode,policy,brief,brief_ref,published_at,draft_until)
				SELECT $1::text||n, CASE WHEN $2 THEN $3::uuid ELSE gen_random_uuid() END, 'open','request','independent','{}',
				gen_random_uuid()::text,clock_timestamp(),NULL FROM generate_series(1,$4::int) n`, prefix, level == "owner", owner, count)
			require.NoError(t, err)
			c.write(quotaChildRequest(c, parent, 0), 201)
			if level == "owner" {
				require.Equal(t, 50, c.count("SELECT count(*) FROM work_items WHERE owner_id=$1 AND closed_at IS NULL", owner))
			} else {
				require.Equal(t, 1000, c.count("SELECT count(*) FROM work_items WHERE closed_at IS NULL"))
			}
			next := quotaChildRequest(c, parent, 1)
			usage := c.count("SELECT count(*) FROM work_usage WHERE user_id=$1", owner)
			before := c.count("SELECT count(*) FROM work_items WHERE owner_id=$1", owner)
			for _, attempt := range []b1Write{next, quotaCoordinatorDraft()} {
				rejected := c.write(attempt, 409)
				require.Equal(t, "item_limit", rejected["error"].(b1JSON)["details"].(b1JSON)["reason"])
			}
			require.Equal(t, before, c.count("SELECT count(*) FROM work_items WHERE owner_id=$1", owner))
			require.Equal(t, usage, c.count("SELECT count(*) FROM work_usage WHERE user_id=$1", owner))
			require.Equal(t, next.condition, c.get("B", parent, 200)["revision"])
			require.Zero(t, c.count("SELECT count(*) FROM part_links WHERE part_id=$1", next.target()["part_id"]))
			path := "/items/" + draft["item_id"].(string)
			i := c.get("B", path, 200)
			c.write(b1Write{"B", "item.cancel", path + "/cancel", i["revision"].(string),
				b1JSON{"owner_term": b1Seat(i, "O"), "reason_code": "abandon"}}, 200)
			c.write(next, 201)
			require.Equal(t, 1, c.count("SELECT count(*) FROM part_links WHERE part_id=$1", next.target()["part_id"]))
		})
	}
}
