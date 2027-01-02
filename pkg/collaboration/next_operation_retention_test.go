package collaboration

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextOperationItemErasure(t *testing.T) {
	d := newDeskProbe(t)
	item, owner := inboxHTTPPublish(d.workFixture, M{})
	inboxHTTPAppoint(d.workFixture, item, owner, "L", "b")
	row := d.action("b", "mine", "prepare")
	input := M{"until": time.Now().UTC().Add(2 * time.Hour).Format(time.RFC3339)}
	first := d.issue("b", "desk.snooze", row, input)
	second := d.issue("b", "desk.snooze", row, input)
	d.check("apply", d.post(1, "b", "desk.snooze", row, input, second), 200)
	d.read("b", "/operations/"+str(first, "op_ref"), 200)
	revision := str(d.get("a", "/items/"+item), "revision")
	d.act("a", "item.cancel", "/items/"+item+"/cancel", M{"item_id": item}, revision, M{"owner_term": owner, "reason_code": "changed_scope"}, 200)
	d.exec("UPDATE work_items SET body_until=clock_timestamp()-interval '1 second' WHERE id=$1", item)
	for phase := range 2 {
		if phase == 1 {
			require.NoError(t, d.h.Tick(t.Context()))
		}
		for _, o := range []M{first, second} {
			d.read("b", "/operations/"+str(o, "op_ref"), 404)
			d.read("b", "/operations?intent_id="+str(o, "intent_id"), 404)
			d.check("settle", d.request(1, "b", "/operations/settle-intent", "", "", M{"intent_id": o["intent_id"]}), 404)
			d.check("execute", d.post(1, "b", "desk.snooze", row, input, o), 404)
			request := M{"schema": 2, "kind": "desk.snooze", "target": M{"action_ref": row["action_ref"]}, "input": input, "intent_id": o["intent_id"], "condition": row["revision"]}
			d.check("repeat", d.request(0, "b", "/operations", "", "", request), 404)
		}
	}
	require.Zero(t, d.count("SELECT count(*) FROM work_next_operations WHERE op_ref=ANY($1::uuid[]) OR item_id=$2 OR target->>'action_ref'=$3", []string{str(first, "op_ref"), str(second, "op_ref")}, item, row["action_ref"]))
}
