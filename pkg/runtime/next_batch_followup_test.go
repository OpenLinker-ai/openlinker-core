package runtime_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
)

func TestNextBatchNoFollowupChannel(t *testing.T) {
	f := batchTestCore(t)
	f.exec(`UPDATE work_mode SET mode='on',extensions='{"interactions":"on"}' WHERE singleton`)
	cfg := *f.cfg
	cfg.WorkItemsMode = "on"
	cfg.WorkExtensions = "interactions:on"
	f.echo = echo.New()
	f.echo.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	f.services = coreapi.Register(ctx, f.echo, f.pool, &cfg, coreapi.Options{CoreInstanceID: uuid.New()})
	f.enable()
	connect := func(w *batchWorker, child bool) {
		ready := w.connect(append(batchFeatures(child), interaction.Feature, interaction.QuestionFeature)...)
		require.Contains(t, ready["features"], batchParentFeature)
		require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_sessions WHERE runtime_session_id=$1 AND features @> ARRAY['interaction.v1','interaction.question.v1']", w.session))
	}
	connect(f.parent, false)
	for _, w := range f.children {
		connect(w, true)
	}
	f.begin()
	view := f.delegate()
	for _, w := range f.children {
		w.accept("child")
		require.NotContains(t, w.offer.Metadata, interaction.MetadataKey)
		id := w.offer.AttemptIdentity
		question := batchBody{"action": "submit", "attempt_identity": id, "request_id": uuid.NewString(), "policy_version": 1, "remaining_ms": 60000, "request": interactionQuestion()}
		w.request("runs/"+id.RunID.String()+"/interactions", question, 409)
		w.finish(w.result(true), 200)
	}
	v := f.poll(view)
	child := batchSlot(v, 0)["run_id"]
	single := func(input batchBody) int { return f.parent.single(uuid.NewString(), input, true).Code }
	require.Equal(t, 200, single(batchBody{"run_id": child}))
	for _, addition := range []string{"question", "answer", "message"} {
		require.Equal(t, 422, single(batchBody{"run_id": child, addition: "forbidden-followup"}))
	}
	require.Zero(t, f.number("SELECT count(*) FROM interaction_requests WHERE run_id IN (SELECT child_run_id FROM run_delegations UNION SELECT parent_run_id FROM run_delegations)"))
	require.Equal(t, 2, f.number("SELECT count(*) FROM run_delegations"))
	require.Equal(t, "success", f.parent.finish(f.parent.result(true), 200)["run_status"])
}
