package runtime_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (f *interactionFixture) adminMode() func(string) {
	f.t.Helper()
	ctx := context.Background()
	dir := f.t.TempDir()
	require.NoError(f.t, os.Chmod(dir, 0700))
	var system, deployment string
	var timeline, incarnation int64
	require.NoError(f.t, f.pool.QueryRow(ctx, `SELECT system_identifier::text,timeline_id,deployment::text,incarnation FROM pg_catalog.pg_control_system() CROSS JOIN pg_catalog.pg_control_checkpoint() CROSS JOIN work_mode WHERE singleton`).Scan(&system, &timeline, &deployment, &incarnation))
	var keys []any
	for _, role := range []string{"governance", "reviewer"} {
		key, _, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(f.t, err)
		keys = append(keys, map[string]any{"key_id": uuid.NewString(), "role": role, "ed25519": base64.StdEncoding.EncodeToString(key)})
	}
	config, err := json.Marshal(map[string]any{"system_identifier": system, "timeline": timeline, "deployment": deployment, "incarnation": incarnation, "keys": keys})
	require.NoError(f.t, err)
	require.NoError(f.t, os.WriteFile(filepath.Join(dir, "trust.json"), config, 0600))
	adminCfg := *f.cfg
	adminCfg.WorkBindingSecret = strings.Repeat("test-authority", 4)
	adminCfg.WorkExtensions = "interactions:on"
	adminCfg.WorkItemsMode = "off"
	return func(mode string) {
		f.t.Helper()
		var epoch int64
		require.NoError(f.t, f.pool.QueryRow(ctx, "SELECT mode_epoch FROM work_mode WHERE singleton").Scan(&epoch))
		raw, err := json.Marshal(map[string]any{"mode": "off", "mode_epoch": epoch, "incarnation": incarnation, "features": map[string]any{"extensions": map[string]string{"interactions": mode}}})
		require.NoError(f.t, err)
		state, err := collaboration.RunWorkAdmin(ctx, f.pool, &adminCfg, dir, "mode", raw)
		require.NoError(f.t, err, "admin %s %s", mode, collaboration.WorkAdminError(err))
		require.Equal(f.t, "off", state["mode"])
		manifest := collaboration.NewHandler(f.pool, &adminCfg, f.svc).Manifest(ctx)
		if mode == "disabled" {
			require.NotContains(f.t, manifest.Features.WorkExtensions, "interactions")
		} else {
			require.Equal(f.t, mode, manifest.Features.WorkExtensions["interactions"])
		}
	}
}

func TestInteractionAdminFinishingAndImmediateDisable(t *testing.T) {
	f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature, interaction.SandboxToolFeature)
	admin := f.adminMode()
	f.enable(true, "fixed", "ask", "owner")
	f.start(true)
	pending := f.submit(interactionQuestion())
	pendingReceipt := f.wire(pending, 200)
	answered := f.submit(interactionQuestion())
	answeredReceipt := f.wire(answered, 200)
	approval := f.submit(map[string]any{"kind": "approval", "tool": "scoped_tool", "environment": "sandbox", "arguments": map[string]any{"value": "approved"}})
	approvedReceipt := f.wire(approval, 200)
	for _, item := range f.pending(f.caller) {
		d := item.(map[string]any)
		if d["args_binding"] == answeredReceipt["args_binding"] {
			f.web(f.caller, "POST", "/api/v1/interactions/"+d["id"].(string)+"/answer", map[string]any{"decision": "answer", "args_binding": d["args_binding"], "policy_version": 1, "answer": "sealed answer"}, 200)
		}
	}
	d := f.pending(f.owner)[0].(map[string]any)
	f.web(f.owner, "POST", "/api/v1/interactions/"+d["id"].(string)+"/answer", map[string]any{"decision": "approve", "args_binding": d["args_binding"], "policy_version": 1}, 200)
	admin("finishing")
	require.Len(t, f.pending(f.caller), 1)
	f.wire(f.submit(interactionQuestion()), 409)
	require.Equal(t, "pending", f.wire(pending, 200)["status"])
	require.Equal(t, "execution_unknown", f.wire(interactionPoll(approval, approvedReceipt, "ack"), 200)["status"])
	admin("disabled")
	check := func(body map[string]any, expected string) {
		t.Helper()
		var status, reason string
		require.NoError(t, f.pool.QueryRow(context.Background(), `SELECT status,COALESCE(closed_reason,'') FROM interaction_requests WHERE request_id=$1`, body["request_id"]).Scan(&status, &reason))
		require.Equal(t, expected, status)
		require.Equal(t, "authority_changed", reason)
	}
	check(pending, "aborted")
	check(answered, "ineffective")
	check(approval, "execution_unknown")
	admin("on")
	f.wire(interactionPoll(pending, pendingReceipt, "wait"), 409)
	f.wire(interactionPoll(answered, answeredReceipt, "ack"), 409)
	f.wire(interactionPoll(approval, approvedReceipt, "ack"), 409)
	require.Empty(t, f.pending(f.caller))
	f.start(true)
	f.wire(f.submit(interactionQuestion()), 200)
	require.Len(t, f.pending(f.caller), 1)
}
