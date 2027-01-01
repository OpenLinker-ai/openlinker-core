package runtime_test

import (
	"context"
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/agentgrant"
	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestInteractionGrantAudienceAndRevocation(t *testing.T) {
	for _, visibility := range []string{"private", "public"} {
		t.Run(visibility, func(t *testing.T) {
			f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature, agentgrant.Feature)
			f.cfg.AgentSharingMode = "on"
			ctx := context.Background()
			_, err := f.pool.Exec(ctx, "UPDATE agents SET visibility='private' WHERE id=$1", f.agent)
			require.NoError(t, err)
			c := newCollaborationFixture(t, f.pool, presenceAgent{id: f.agent, creatorID: f.owner})
			c.caller = f.caller
			c.enable()
			grant := c.activate("caller")
			_, err = f.pool.Exec(ctx, "UPDATE agents SET visibility=$2 WHERE id=$1", f.agent, visibility)
			require.NoError(t, err)
			settings := interactionSettings(false, "fixed", "fixed", "owner")
			settings["invited"] = interactionSettings(true, "fixed", "fixed", "owner")["invited"]
			f.web(f.owner, "PUT", f.policyPath, settings, 200)
			f.start(true)
			var audience string
			require.NoError(t, f.pool.QueryRow(ctx, `SELECT audience FROM run_interaction_policies WHERE run_id=$1`, f.offer.AttemptIdentity.RunID).Scan(&audience))
			body := f.submit(interactionQuestion())
			if visibility == "public" {
				require.Equal(t, "public", audience)
				f.wire(body, 409)
				require.Empty(t, f.pending(f.caller))
				return
			}
			require.Equal(t, "invited", audience)
			res := f.wire(body, 200)
			items := f.pending(f.caller)
			require.Len(t, items, 1)
			require.Empty(t, f.pending(f.owner))
			require.Empty(t, f.pending(f.other))
			path := "/api/v1/interactions/" + items[0].(map[string]any)["id"].(string) + "/answer"
			f.web(f.caller, "POST", path, map[string]any{"decision": "answer", "answer": "private grant response", "args_binding": res["args_binding"], "policy_version": 1}, 200)
			c.revoke(grant)
			require.NoError(t, interaction.NewService(f.pool, f.cfg.EffectiveRuntimeMasterSecret(), "on", interaction.Options{HeartbeatTTL: runtime.DefaultRuntimeLeaseConfig().HeartbeatTTL}).Reconcile(ctx))
			var status string
			require.NoError(t, f.pool.QueryRow(ctx, `SELECT status FROM interaction_requests WHERE run_id=$1`, f.offer.AttemptIdentity.RunID).Scan(&status))
			require.Equal(t, "ineffective", status)
			f.wire(interactionPoll(body, res, "ack"), 409)
			require.Empty(t, f.pending(f.caller))
		})
	}
}

func TestInteractionIneligibleWorkerCannotClaim(t *testing.T) {
	f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature)
	f.enable(true, "fixed", "fixed", "owner")
	ctx := context.Background()
	rec := f.do(presenceCall{method: "POST", path: "/api/v1/runs", token: presenceJWT(t, f.caller), headers: map[string]string{"Idempotency-Key": uuid.NewString()}, body: map[string]any{"agent_id": f.agent, "input": map[string]any{"text": "waiting"}}})
	require.Contains(t, []int{200, 201, 202}, rec.Code, rec.Body.String())
	for _, features := range [][]string{runtime.RuntimeRequiredFeatures(), append(runtime.RuntimeRequiredFeatures(), interaction.Feature)} {
		legacy := f.principal
		legacy.Features = features
		offer, err := f.leases.ClaimOffer(ctx, legacy)
		require.NoError(t, err)
		require.Nil(t, offer)
	}
	offer, err := f.leases.ClaimOffer(ctx, f.principal)
	require.NoError(t, err)
	require.NotNil(t, offer)
	require.Equal(t, "configured", offer.Metadata["_openlinker_interaction"].(map[string]any)["mode"])
}
