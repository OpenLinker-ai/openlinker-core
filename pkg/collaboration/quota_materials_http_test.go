package collaboration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func quotaJSONBytes(t *testing.T, body any) int {
	t.Helper()
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	require.NoError(t, encoder.Encode(body))
	return len(bytes.TrimSuffix(buf.Bytes(), []byte{'\n'}))
}

func quotaChargeBytes(c *b1Client, item, actor string) int {
	c.t.Helper()
	return c.count("SELECT coalesce(sum(bytes),0) FROM work_usage WHERE item_id=$1 AND user_id=$2", item, c.users[actor])
}

func quotaFill(c *b1Client, item, scope string, remaining int) string {
	c.t.Helper()
	capacity := map[string]int64{"item": 8 << 20, "account": 128 << 20, "deployment": 4 << 30, "reserved": 1 << 20}[scope]
	require.Positive(c.t, capacity)
	op := uuid.NewString()
	c.t.Cleanup(func() {
		_, err := c.pool.Exec(context.Background(), "DELETE FROM work_usage WHERE op_ref=$1", op)
		require.NoError(c.t, err)
	})
	_, err := c.pool.Exec(c.t.Context(), `INSERT INTO work_usage(item_id,user_id,op_ref,bytes,reserved)
		SELECT CASE WHEN $1 IN ('item','reserved') THEN $2::uuid END,
			CASE WHEN $1='account' THEN $3::uuid ELSE gen_random_uuid() END, $4, $5::bigint-coalesce(sum(bytes),0)::bigint, $1='reserved'
		FROM work_usage WHERE reserved=($1='reserved') AND
			($1='deployment' OR ($1='account' AND user_id=$3) OR ($1 IN ('item','reserved') AND item_id=$2))`,
		scope, item, c.users["B"], op, capacity-int64(remaining))
	require.NoError(c.t, err)
	return op
}

func quotaDelivery(c *b1Client, source, files, contributions bool) (b1Write, int) {
	c.t.Helper()
	required := 0
	if contributions {
		required = 2
	}
	parent := c.parent(required)
	draft := c.draft(parent, "B", "evidence <&> 材料", b1JSON{})
	var assembly b1Write
	if contributions {
		c.submitChild(parent, "D", 0, true)
		c.submitChild(parent, "H", 1, true)
		assembly = c.assembly(parent, 0, 1)
		draft = assembly.input["draft"].(b1JSON)
	}
	if files {
		draft["extensions"].(b1JSON)["files"] = []any{c.upload("B", parent, "evidence.txt"), c.upload("B", parent, "复核.txt")}
	}
	if source {
		draft["source_ref"] = c.source("B")
	}
	if contributions {
		c.write(assembly, 201)
		c.request(parent, 0, 1)
		c.write(c.consent("D", "agree"), 200)
		c.write(c.consent("H", "agree"), 200)
		draft = c.ready(parent)
	}
	detail := c.get("B", parent, 200)
	item := detail["item_id"].(string)
	before := quotaChargeBytes(c, item, "B")
	input := b1JSON{"lead_term": b1Seat(detail, "L"), "draft": draft}
	revision := detail["revision"].(string)
	preview := c.write(b1Write{"B", "delivery.preview", parent + "/previews", revision, input}, 201)
	require.Equal(c.t, before, quotaChargeBytes(c, item, "B"))
	input["preview_id"], input["confirmation"] = preview["preview_id"], preview["confirmation"]
	disclosure := preview["disclosure"].(b1JSON)
	measured := maps.Clone(input)
	if files {
		require.Len(c.t, disclosure["files"], 2)
		expanded := maps.Clone(draft)
		extensions := maps.Clone(draft["extensions"].(b1JSON))
		extensions["files"] = disclosure["files"]
		expanded["extensions"] = extensions
		measured["draft"] = expanded
	}
	size := quotaJSONBytes(c.t, measured)
	if source {
		require.Equal(c.t, "success", disclosure["source_fact"].(b1JSON)["status"])
		size += quotaJSONBytes(c.t, disclosure["source_fact"])
	}
	if contributions {
		require.Len(c.t, disclosure["contributions"], 2)
		size += quotaJSONBytes(c.t, disclosure["contributions"])
	}
	return b1Write{"B", "delivery.submit", parent + "/deliveries", revision, input}, size
}

func TestWorkQuotaDeliveryMaterialBytes(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		source, files, contributions bool
	}{
		{"text", false, false, false}, {"source", true, false, false}, {"files", false, true, false},
		{"contributions", false, false, true}, {"combined", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := b1StartWithMaterials(t, true)
			submit, expected := quotaDelivery(c, tc.source, tc.files, tc.contributions)
			item := submit.target()["item_id"].(string)
			before := quotaChargeBytes(c, item, "B")
			author := quotaChargeBytes(c, item, "D")
			quotaFill(c, item, "item", expected)
			status, ticket := c.issue(submit)
			c.check("submit ticket", status, ticket, 201)
			for server, want := range []int{201, 200} {
				status, response := c.execute(server, submit, ticket["key"].(string))
				c.check("submit", status, response, want)
				require.Equal(t, server == 1, response["replayed"])
				require.Equal(t, expected, quotaChargeBytes(c, item, "B")-before)
				require.Equal(t, author, quotaChargeBytes(c, item, "D"))
				require.Equal(t, 1, c.count("SELECT count(*) FROM work_usage WHERE op_ref=$1 AND NOT reserved", ticket["op_ref"]))
			}
		})
	}
}

func TestWorkQuotaDeliveryMaterialRollback(t *testing.T) {
	c := b1StartWithMaterials(t, true)
	submit, expected := quotaDelivery(c, true, true, true)
	item := submit.target()["item_id"].(string)
	reserved := quotaFill(c, item, "reserved", expected-1)
	for _, scope := range []string{"account", "deployment", "item"} {
		op := quotaFill(c, item, scope, expected-1)
		response := c.write(submit, 409)
		require.Equal(t, "capacity_limit", response["error"].(b1JSON)["details"].(b1JSON)["reason"])
		require.Zero(t, c.count("SELECT count(*) FROM work_deliveries WHERE item_id=$1", item))
		require.Equal(t, 1, c.count("SELECT count(*) FROM work_previews WHERE id=$1 AND used_at IS NULL", submit.input["preview_id"]))
		require.Equal(t, 2, c.count("SELECT count(*) FROM work_files WHERE item_id=$1 AND status='ready'", item))
		require.Equal(t, 2, c.count("SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='agreed'", item))
		require.Zero(t, c.count("SELECT count(*) FROM work_usage u JOIN work_operations o USING(op_ref) WHERE o.item_id=$1 AND o.kind='delivery.submit'", item))
		if scope != "item" {
			_, err := c.pool.Exec(t.Context(), "DELETE FROM work_usage WHERE op_ref=$1", op)
			require.NoError(t, err)
		}
	}
	_, err := c.pool.Exec(t.Context(), "UPDATE work_usage SET bytes=bytes-1 WHERE op_ref=$1", reserved)
	require.NoError(t, err)
	c.write(submit, 201)
	require.Equal(t, 1<<20, c.count("SELECT sum(bytes) FROM work_usage WHERE item_id=$1 AND reserved", item))
	require.Equal(t, 2, c.count("SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='consumed'", item))
	require.Equal(t, 2, c.count("SELECT count(*) FROM work_files WHERE item_id=$1 AND status='bound'", item))
}

func TestWorkQuotaUnchangedAssemblyAtCapacity(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	c.submitChild(parent, "D", 0, true)
	create := c.assembly(parent, 0)
	saved := c.write(create, 201)
	c.request(parent, 0)
	c.write(c.consent("D", "agree"), 200)
	item := create.target()["item_id"].(string)
	prior := c.current(parent)
	edit := b1Write{"B", "assembly.edit", "/assemblies/" + saved["draft_id"].(string), fmt.Sprint("A", prior["version"]), create.input}
	before := quotaChargeBytes(c, item, "B")
	op := quotaFill(c, item, "item", 0)
	same := c.write(edit, 200)
	require.Equal(t, prior["content_rev"], same["content_rev"])
	require.Equal(t, prior["version"], same["version"])
	require.Equal(t, before, quotaChargeBytes(c, item, "B"))
	edit.input["draft"].(b1JSON)["summary"] = "changed"
	c.write(edit, 409)
	require.Equal(t, "ready", c.current(parent)["state"])
	_, err := c.pool.Exec(t.Context(), "DELETE FROM work_usage WHERE op_ref=$1", op)
	require.NoError(t, err)
	next := c.write(edit, 200)
	require.Equal(t, prior["content_rev"].(float64)+1, next["content_rev"])
	require.Equal(t, quotaJSONBytes(t, edit.input), quotaChargeBytes(c, item, "B")-before)
	edit.condition = fmt.Sprint("A", next["version"])
	c.write(edit, 200)
	require.Equal(t, quotaJSONBytes(t, edit.input), quotaChargeBytes(c, item, "B")-before)
}

func TestWorkQuotaRepeatedChildConfirmation(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	child := c.child(parent, "D", 0)
	c.assign(parent, "A", "E", "L")
	detail := c.get("B", child, 200)
	item := detail["item_id"].(string)
	c.write(b1Write{"B", "part.purpose", child + "/standalone-purpose", detail["revision"].(string),
		b1JSON{"owner_term": b1Seat(detail, "O"), "purpose": "independent"}}, 200)
	before := quotaChargeBytes(c, item, "D")
	inboxChildConfirm(c, child)
	after := quotaChargeBytes(c, item, "D")
	require.Greater(t, after, before)
	quotaFill(c, item, "item", 0)
	inboxChildConfirm(c, child)
	require.Equal(t, after, quotaChargeBytes(c, item, "D"))
}

func TestWorkQuotaLocatedAndUnchangedDraftAtCapacity(t *testing.T) {
	c := b1Start(t)
	create := quotaCoordinatorDraft()
	result := c.write(create, 201)
	item := result["item_id"].(string)
	before := quotaChargeBytes(c, item, "B")
	quotaFill(c, item, "item", 0)
	require.Equal(t, "located", c.write(create, 200)["outcome"])
	input := b1JSON{"draft": create.input["draft"]}
	w := b1Write{"B", "item.edit", "/items/" + item, "J1", input}
	status, ticket := c.issue(w)
	c.check("edit ticket", status, ticket, 201)
	status, response := c.send(1, "B", "PATCH", w.route, input, ticket["key"].(string), w.condition)
	c.check("same draft", status, response, 200)
	require.Equal(t, false, response["result"].(b1JSON)["changed"])
	require.Equal(t, before, quotaChargeBytes(c, item, "B"))
}
