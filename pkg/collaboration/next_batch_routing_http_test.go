package collaboration_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNextBatchQuestionDomainsHTTP(t *testing.T) {
	t.Run("child", func(t *testing.T) {
		c := b1Start(t)
		parent := c.parent(1)
		child := c.child(parent, "D", 0)
		item := c.get("D", child, 200)
		owner, lead := b1Seat(item, "O"), b1Seat(item, "L")
		q := c.write(b1Write{"D", "blocker.open", child + "/blockers", item["revision"].(string), b1JSON{"lead_term": lead, "mode": "ask_owner", "kind": "material", "text": "child-private-question"}}, 201)
		id := q["blocker_id"].(string)
		require.Equal(t, 1, c.count(`SELECT count(*) FROM work_blockers b JOIN work_terms o ON o.id=b.owner_term JOIN work_terms l ON l.id=b.lead_term
			WHERE b.id=$1 AND b.item_id=$2 AND o.user_id=$3 AND l.user_id=$4 AND b.mode='ask_owner' AND b.state='open'`, id, strings.TrimPrefix(child, "/items/"), c.users["B"], c.users["D"]))
		c.get("A", child, 404)
		require.NotContains(t, fmt.Sprint(c.get("A", parent+"/parts", 200)), "child-private-question")
		answer := b1Write{"B", "blocker.answer", child + "/blockers/" + id + "/answer", q["revision"].(string), b1JSON{"owner_term": owner, "lead_term": lead, "blocker_version": q["version"], "text": "child-private-answer"}}
		foreign := answer
		foreign.actor = "A"
		c.write(foreign, 403, 404)
		require.Zero(t, c.count("SELECT count(*) FROM work_blockers WHERE id=$1 AND answer IS NOT NULL", id))
		c.write(answer, 200)
		require.Equal(t, 1, c.count("SELECT count(*) FROM work_blockers WHERE id=$1 AND state='answered' AND answer='child-private-answer'", id))
		require.NotContains(t, fmt.Sprint(c.get("A", parent+"/parts", 200)), "child-private-answer")
	})
	t.Run("stage", func(t *testing.T) {
		p := newFlowProbe(t)
		d := p.start(2)
		p.write(p.confirm(d, 0), 200)
		d = p.drive(0)
		ask := p.question(d, 1)
		p.write(ask, 201)
		d = p.detail()
		gate := flowGateAt(d, 1)
		answer := p.answer(d, 1, "select")
		outsider := answer
		outsider.actor = "outsider"
		p.write(outsider, 404)
		path := fmt.Sprint("/gates/", gate["gate_id"])
		p.get("O", path, 404)
		private := p.get("R1", path, 200)
		require.Equal(t, ask.input["question"], private["question"])
		require.Equal(t, "pending", gate["status"])
		p.count(1, "SELECT count(*) FROM work_gates WHERE id=$1 AND answer_term=$2 AND status='pending' AND consumed_at IS NULL", gate["gate_id"], p.terms["R1"])
		p.write(answer, 200)
		require.Equal(t, "answered", flowGateAt(p.detail(), 1)["status"])
		p.count(1, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
	})
}
