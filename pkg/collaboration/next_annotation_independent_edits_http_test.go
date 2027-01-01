package collaboration_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

func TestNextAnnotationIndependentEditsHTTP(t *testing.T) {
	for batch := range 5 {
		t.Run(fmt.Sprintf("batch_%02d", batch), func(t *testing.T) {
			t.Setenv("REVIEWS_TEST_DATABASE_URL", shareDatabase(t))
			t.Setenv("WORK_NEXT_FEATURES", "desk:on,snapshots:on,annotations:on")
			t.Setenv("WORK_NEXT_PILOT_USERS", "*")
			p := newReviewAccountsMode(t, []string{"A", "B", "C", "D", "H", "E", "X", "Y"}, true)
			p.exec("UPDATE work_mode SET verified=true WHERE singleton")
			p.exec("UPDATE work_next_policies SET mode='on' WHERE feature IN ('desk','snapshots','annotations') AND mode<>'on'")
			s := &shareProbe{reviewProbe: p, windows: map[string]string{}}
			common := p.independentEditor("B", "D", "H")
			root := common.parent(2)
			writers := [2]string{"D", "H"}
			var leaves, versions [2]string
			for n, who := range writers {
				child := common.child(root, who, n)
				draft := common.childDraft(child, who, true)
				w := common.preview(child, who, draft, 201)
				sent := common.write(w, 201)
				leaves[n], versions[n] = strings.TrimPrefix(child, "/items/"), sent["delivery_id"].(string)
				other := writers[1-n]
				path := child + "/deliveries/" + versions[n] + "/annotations"
				s.read(who, path, 200)
				s.read(other, path, 404)
				draft["summary"] = "other author rewrite"
				cross := reviewWrite{other, "delivery.preview", child + "/previews", w.condition, reviewJSON{"item_id": leaves[n]}, reviewJSON{"lead_term": w.input["lead_term"], "draft": draft}}
				p.check("other author preview", p.ticket(cross), 404)
				common.decide(child, "B", sent, "accepted")
				common.get(other, child, 404)
			}
			require.NotEqual(t, versions[0], versions[1])
			var parents [2]string
			var before [2]b1JSON
			var clients [2]*b1Client
			for n, who := range writers {
				c := p.independentEditor(who, "X", "Y")
				parent := c.parent(1)
				c.submitChild(parent, "D", 0, true)
				c.write(c.assembly(parent, 0), 201)
				parents[n], clients[n] = parent, c
				before[n] = c.current(parent)
				w := c.independentEdit(parent, before[n], "foreign")
				other := writers[1-n]
				p.get(other, parent+"/assemblies/current", 404)
				p.check("other editor", p.ticket(reviewWrite{other, w.kind, w.route, w.condition, w.target(), w.input}), 404)
				require.Equal(t, before[n], c.current(parent))
			}
			require.NotEqual(t, before[0]["draft_id"], before[1]["draft_id"])
			for n, who := range writers {
				c, parent := clients[n], parents[n]
				expected := before[n]
				if batch == 0 && n == 0 {
					for _, order := range []string{"left_first", "right_first"} {
						expected = p.editPair(c, who, parent, expected, order, 0)
					}
				}
				for i := range 10 {
					expected = p.editPair(c, who, parent, expected, "free", batch*20+n*10+i)
				}
				before[n] = expected
				require.Equal(t, before[1-n], clients[1-n].current(parents[1-n]))
			}
			for n, who := range writers {
				p.count(1, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", leaves[n])
				p.count(1, `SELECT count(*) FROM work_deliveries d JOIN work_terms t ON t.id=d.lead_term
					JOIN work_items i ON i.id=d.item_id AND i.accepted_delivery_id=d.id
					WHERE d.id=$1 AND d.item_id=$2 AND t.user_id=$3 AND d.version=1 AND d.summary=$4`,
					versions[n], leaves[n], p.user[who], "é\n仓"+who+"仓"+who+"-private-"+who)
			}
		})
	}
}

func (p *reviewProbe) independentEditor(editor, first, second string) *b1Client {
	c := &b1Client{t: p.t, pool: p.pool, cfg: p.cfg, origin: p.cfg.FrontendURL, users: map[string]string{}, tokens: map[string]string{}, window: map[string]string{}}
	for alias, who := range map[string]string{"A": "A", "B": editor, "C": "C", "D": first, "H": second, "E": "E"} {
		c.users[alias], c.tokens[alias], c.window[alias] = p.user[who], p.token[who], p.window[who]
	}
	for i := range c.servers {
		c.servers[i] = p.api[i].Config.Handler.(*echo.Echo)
	}
	return c
}

func (c *b1Client) independentEdit(parent string, observed b1JSON, label string) b1Write {
	w := c.assembly(parent, 0)
	w.kind, w.route, w.condition = "assembly.edit", "/assemblies/"+observed["draft_id"].(string), fmt.Sprint("A", observed["version"])
	draft := w.input["draft"].(b1JSON)
	draft["summary"] = "edition " + label
	b1Row(draft, "findings", 0)["evidence"] = "detail " + label
	return w
}

func (p *reviewProbe) editPair(c *b1Client, who, parent string, expected b1JSON, order string, index int) b1JSON {
	t := p.t
	t.Helper()
	read := func(n int) b1JSON {
		r := p.exchange(n, who, "/collaboration"+parent+"/assemblies/current", "", "", nil)
		return p.check("read draft", r, 200)["assembly"].(b1JSON)
	}
	var pair [2]b1Write
	var tickets [2]reviewJSON
	var data [2][]byte
	prepare := func(n int, w b1Write) {
		pair[n] = w
		body := reviewJSON{"schema": 1, "kind": w.kind, "target": w.target(), "condition": w.condition, "input": w.input, "intent_id": p.window[who] + "." + uuid.NewString()}
		tickets[n] = p.check("issue edit", p.exchange(n, who, "/collaboration/operations", "", "", body), 201)
		var err error
		data[n], err = json.Marshal(w.input)
		require.NoError(t, err)
	}
	for n := range pair {
		seen := read(n)
		require.Equal(t, expected, seen)
		prepare(n, c.independentEdit(parent, seen, fmt.Sprintf("%s %03d %d", order, index, n)))
	}
	require.NotEqual(t, tickets[0]["op_ref"], tickets[1]["op_ref"])
	send := func(n int) reviewResponse {
		return p.request(n, who, http.MethodPatch, "/collaboration"+pair[n].route, tickets[n]["key"].(string), pair[n].condition, "application/json", data[n])
	}
	var replies [2]reviewResponse
	if order == "free" {
		start := make(chan struct{})
		var wg sync.WaitGroup
		for n := range replies {
			wg.Go(func() { <-start; replies[n] = send(n) })
		}
		close(start)
		wg.Wait()
	} else {
		first := 0
		if order == "right_first" {
			first = 1
		}
		replies[first] = send(first)
		replies[1-first] = send(1 - first)
		require.Equal(t, 200, replies[first].status)
	}
	require.ElementsMatch(t, []int{200, 409}, []int{replies[0].status, replies[1].status})
	win := 0
	if replies[1].status == 200 {
		win = 1
	}
	lose := 1 - win
	success := p.check("edit", replies[win], 200)
	require.Equal(t, "committed", success["state"])
	require.Equal(t, false, success["replayed"])
	require.Equal(t, tickets[win]["op_ref"], success["op_ref"])
	for _, r := range []reviewResponse{replies[lose], send(lose)} {
		failure := p.check("revision conflict", r, 409)
		require.Equal(t, "stale_revision", failure["error"].(reviewJSON)["details"].(reviewJSON)["reason"])
	}
	replay := p.check("edit replay", send(win), 200)
	require.Equal(t, true, replay["replayed"])
	require.Equal(t, success["result"], replay["result"])
	verify := func(previous, result, draft b1JSON) b1JSON {
		t.Helper()
		seen := read(lose)
		require.Equal(t, seen, read(win))
		require.Equal(t, previous["draft_id"], seen["draft_id"])
		require.Equal(t, "editing", seen["state"])
		require.Equal(t, draft, seen["draft"])
		require.Equal(t, previous["selections"], seen["selections"])
		require.Nil(t, seen["submission"])
		require.Empty(t, seen["inclusions"])
		for _, key := range []string{"version", "content_rev"} {
			require.Equal(t, previous[key].(float64)+1, seen[key])
			require.Equal(t, seen[key], result[key])
		}
		item := strings.TrimPrefix(parent, "/items/")
		p.count(1, "SELECT count(*) FROM assembly_drafts WHERE item_id=$1", item)
		p.count(1, "SELECT count(*) FROM assembly_drafts WHERE id=$1 AND item_id=$2 AND version=$3 AND content_rev=$4 AND draft=$5::jsonb AND closed_at IS NULL", seen["draft_id"], item, int64(seen["version"].(float64)), int64(seen["content_rev"].(float64)), draft)
		p.count(1, "SELECT count(*) FROM assembly_selections WHERE draft_id=$1", seen["draft_id"])
		p.count(0, "SELECT count(*) FROM inclusions WHERE draft_id=$1", seen["draft_id"])
		p.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", item)
		return seen
	}
	current := verify(expected, success["result"].(b1JSON), pair[win].input["draft"].(b1JSON))
	confirmed := c.independentEdit(parent, current, fmt.Sprintf("confirmed %s %03d %d", order, index, lose))
	require.NotEqual(t, pair[lose].condition, confirmed.condition)
	old := tickets[lose]["op_ref"]
	prepare(lose, confirmed)
	require.NotEqual(t, old, tickets[lose]["op_ref"])
	result := p.check("confirmed edit", send(lose), 200)
	require.Equal(t, tickets[lose]["op_ref"], result["op_ref"])
	require.Equal(t, "committed", result["state"])
	require.Equal(t, false, result["replayed"])
	final := verify(current, result["result"].(b1JSON), confirmed.input["draft"].(b1JSON))
	t.Logf("path=independent_edit order=%s index=%03d winner=%d before=%.0f committed=%.0f confirmed=%.0f reason=stale_revision", order, index, win, expected["content_rev"], current["content_rev"], final["content_rev"])
	return final
}
