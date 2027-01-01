package collaboration_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNextDeskInclusionRevisionAndAudienceHTTP(t *testing.T) {
	for _, change := range []string{"draft", "recipient"} {
		t.Run(change, func(t *testing.T) {
			deskSourcesSetup(t, "PARTS_TEST_DATABASE_URL")
			c := b1Start(t)
			api := deskSourceServers(t, c.pool, nil)
			parent := c.parent(1)
			c.submitChild(parent, "D", 0, true)
			c.write(c.assembly(parent, 0), 201)
			c.request(parent, 0)
			read := func(n int, who, path string, code int) flowJSON {
				t.Helper()
				page := deskSourceRead(t, api[n], c.tokens[who], "parts", path, code)
				if who == "D" {
					for _, secret := range []string{"parent-private", "parent-witness", "private-", "audience", strings.TrimPrefix(parent, "/items/"), c.users["B"], c.users["C"], c.users["E"]} {
						require.NotContains(t, fmt.Sprint(page), secret)
					}
				}
				return page
			}
			author := func() (b1Write, string) {
				t.Helper()
				active := []any{}
				for _, it := range c.get("D", "/inclusions?view=mine", 200)["items"].([]any) {
					if it.(b1JSON)["state"] == "proposed" {
						active = append(active, it.(b1JSON)["inclusion_id"])
					}
				}
				require.Len(t, active, 1)
				consent := c.consent("D", "agree")
				require.Equal(t, active[0], consent.target()["inclusion_id"])
				page := read(0, "D", "/desk?source=inclusions", 200)
				require.Equal(t, true, page["complete"])
				for _, key := range []string{"groups", "actions"} {
					require.EqualValues(t, 1, page["counts"].(flowJSON)[key])
				}
				rows := deskSourceActions(page)
				require.Len(t, rows, 1)
				a := rows[0]
				require.Equal(t, flowJSON{"inclusion_id": active[0]}, a["target"])
				require.Contains(t, a["allowed_actions"], "inclusion.agree")
				require.Contains(t, a["allowed_actions"], "inclusion.decline")
				ref := a["action_ref"].(string)
				require.Equal(t, a, read(1, "D", "/desk/actions/"+ref, 200))
				read(1, "C", "/desk/actions/"+ref, 404)
				require.Len(t, deskSourceActions(read(1, "B", "/desk?source=inclusions&lane=waiting", 200)), 1)
				return consent, ref
			}
			previous, oldRef := author()
			status, ticket := c.issue(previous)
			require.Equal(t, 201, status)
			if change == "draft" {
				edit := c.assembly(parent, 0)
				d := c.current(parent)
				edit.kind, edit.route, edit.condition = "assembly.edit", "/assemblies/"+d["draft_id"].(string), fmt.Sprint("A", d["version"])
				edit.input["draft"].(b1JSON)["summary"] = "parent-witness updated"
				c.write(edit, 200)
			} else {
				c.assign(parent, "A", "E", "R1")
			}
			read(0, "D", "/desk/actions/"+oldRef, 404)
			require.Empty(t, deskSourceActions(read(1, "D", "/desk?source=inclusions", 200)))
			require.Empty(t, deskSourceActions(read(1, "B", "/desk?source=inclusions&lane=waiting", 200)))
			code, reply := c.execute(1, previous, ticket["key"].(string))
			c.check("stale permission", code, reply, 409, 410)
			before := previous.target()["inclusion_id"].(string)
			old := c.get("D", "/inclusions/"+before, 200)
			require.Equal(t, "invalidated", old["state"])
			require.Nil(t, old["disclosure"])
			require.Equal(t, 1, c.count("SELECT count(*) FROM inclusions WHERE id=$1 AND state='invalidated' AND disclosure_ref IS NULL AND closed_at IS NOT NULL", before))
			c.request(parent, 0)
			current, newRef := author()
			require.NotEqual(t, oldRef, newRef)
			require.NotEqual(t, before, current.target()["inclusion_id"])
			require.NotEqual(t, previous.input["disclosure_ref"], current.input["disclosure_ref"])
			require.Greater(t, current.input["content_rev"].(float64), previous.input["content_rev"].(float64))
			require.Equal(t, 1, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='proposed'", previous.input["draft_id"]))
			read(0, "D", "/desk/actions/"+oldRef, 404)
			c.write(current, 200)
			require.Empty(t, deskSourceActions(read(1, "D", "/desk?source=inclusions", 200)))
			require.Equal(t, 1, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='agreed' AND id=$2", previous.input["draft_id"], current.target()["inclusion_id"]))
			t.Logf("changed=%s old_reply=%d invalidated=1 active_replacement=1 agreed=1", change, code)
		})
	}
}
