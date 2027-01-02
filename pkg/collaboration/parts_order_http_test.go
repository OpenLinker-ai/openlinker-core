package collaboration_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPartsHTTPConsentConsumptionOrders(t *testing.T) {
	checkWriteOrders(t, "submit", "revoke", func(t *testing.T, first int) int {
		c := b1Start(t)
		parent := c.parent(2)
		item := strings.TrimPrefix(parent, "/items/")
		c.submitChild(parent, "D", 0, true)
		c.submitChild(parent, "H", 1, true)
		draft := c.write(c.assembly(parent, 0, 1), 201)["draft_id"]
		c.request(parent, 0, 1)
		for _, actor := range []string{"D", "H"} {
			c.write(c.consent(actor, "agree"), 200)
		}
		writes := [2]b1Write{c.preview(parent, "B", c.ready(parent), 201), c.consent("D", "revoke")}
		var tickets [2]b1JSON
		for i, w := range writes {
			status, ticket := c.issue(w)
			c.check(w.kind+" ticket", status, ticket, 201)
			tickets[i] = ticket
		}
		replies := competeForItem(t, c.pool, item, first, func(i int) reviewResponse {
			status, body := c.execute(i, writes[i], tickets[i]["key"].(string))
			return reviewResponse{status, body}
		})
		winner, consumed := 1, 0
		if replies[0].status == 201 {
			winner, consumed = 0, 2
			require.Nil(t, c.current(parent))
			id := replies[0].body["result"].(b1JSON)["delivery_id"].(string)
			view := c.get("C", parent+"/deliveries/"+id, 200)
			require.Len(t, view["contributions"], 2)
			payload, err := json.Marshal(view["contributions"])
			require.NoError(t, err)
			for _, text := range []string{"仓D", "仓H"} {
				require.Contains(t, string(payload), text)
			}
			for _, field := range []string{"private-", "child_id", "source_ref", "run_id", "term_id"} {
				require.NotContains(t, string(payload), field)
			}
		} else {
			c.check("revoke", replies[1].status, replies[1].body, 200)
			require.Nil(t, c.current(parent)["submission"])
			require.Equal(t, 1, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND author_id=$2 AND state='revoked'", draft, c.users["D"]))
			require.Equal(t, 1, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND author_id=$2 AND state='agreed'", draft, c.users["H"]))
		}
		c.check("late "+writes[1-winner].kind, replies[1-winner].status, replies[1-winner].body, 409)
		require.Equal(t, "committed", replies[winner].body["state"])
		require.Equal(t, tickets[winner]["op_ref"], replies[winner].body["op_ref"])
		status, replay := c.execute(1-winner, writes[winner], tickets[winner]["key"].(string))
		c.check("winner replay", status, replay, 200)
		require.Equal(t, true, replay["replayed"])
		require.Equal(t, replies[winner].body["result"], replay["result"])
		require.Equal(t, consumed, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='consumed' AND disclosure_ref IS NULL", draft))
		require.Equal(t, consumed, c.count("SELECT count(*) FROM part_delivery_authors WHERE item_id=$1", item))
		require.Equal(t, consumed/2, c.count("SELECT count(*) FROM work_deliveries WHERE item_id=$1", item))
		require.Equal(t, consumed/2, c.count("SELECT count(*) FROM work_reviews WHERE item_id=$1", item))
		return winner
	})
}
