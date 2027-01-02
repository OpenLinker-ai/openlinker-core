package runtime

import (
	"slices"
	"strings"
	"testing"
	"time"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNextNativeIsolationReady(t *testing.T) {
	const marker = "native_isolation.v1"
	const prefix = "native_binding.v1."
	proof := prefix + strings.Repeat("ab", 32)
	second := prefix + strings.Repeat("dc", 32)
	base := []string{RuntimeDelegatedRunReadFeature, "delegation_batch.v1", "delegation_join_pending.v1", "delegation_readonly.v1", "fresh_session.v1", "readonly_input.v1"}
	denied := map[string][]string{
		"no_proof":        nil,
		"feature_only":    {marker},
		"binding_only":    {proof},
		"empty":           {marker, prefix},
		"zero":            {marker, prefix + strings.Repeat("0", 64)},
		"space":           {marker, proof + " "},
		"multibyte":       {marker, proof[:len(proof)-1] + "零"},
		"wrong_case":      {marker, prefix + strings.Repeat("AB", 32)},
		"short":           {marker, proof[:len(proof)-1]},
		"long":            {marker, proof + "0"},
		"other_version":   {marker, proof, "native_binding.v2." + strings.Repeat("a", 64)},
		"damaged_second":  {marker, proof, prefix + "foo"},
		"second":          {marker, proof, second},
		"repeated":        {marker, proof, proof},
		"repeated_marker": {marker, marker, proof},
		"unknown_marker":  {marker, "native_isolation.v2", proof},
	}
	for name, claim := range denied {
		t.Run(name, func(t *testing.T) {
			raw := append(slices.Clone(base), claim...)
			require.Empty(t, batchRoles(raw))
			require.Empty(t, runtimeDispatchEligibilityClass(raw))
			require.Empty(t, runtimeClaimCandidateParams(uuid.New(), raw).DelegationRoles)
			require.Equal(t, []string{"required", RuntimeDelegatedRunReadFeature}, negotiatedRuntimeFeatures([]string{"required"}, raw))
			dual := append(slices.Clone(raw), "delegation_parent.v1")
			require.Equal(t, []string{"parent"}, batchRoles(dual))
			ready := negotiatedRuntimeFeatures(nil, dual)
			require.ElementsMatch(t, []string{RuntimeDelegatedRunReadFeature, batchFeature, joinFeature, batchParentFeature}, ready)
			require.Equal(t, []string{"parent"}, batchRoles(ready))
		})
	}
	for name, raw := range map[string][]string{
		"child":   {RuntimeDelegatedRunReadFeature, batchFeature, joinFeature, batchReadonlyFeature, marker, proof},
		"regular": {RuntimeDelegatedRunReadFeature, batchFeature, joinFeature},
		"root":    {"fresh_session.v1", marker, proof},
		"files":   {"fresh_session.v1", "readonly_input.v1", marker, proof},
		"dual":    append(slices.Clone(base), proof, marker, batchParentFeature),
	} {
		t.Run(name, func(t *testing.T) {
			original := slices.Clone(raw)
			negotiated := negotiatedRuntimeFeatures(nil, raw)
			require.ElementsMatch(t, raw, negotiated)
			require.ElementsMatch(t, raw, negotiatedRuntimeFeatures(nil, negotiated))
			require.Equal(t, original, raw)
			switch name {
			case "dual":
				require.Equal(t, []string{"parent", "child"}, batchRoles(negotiated))
			case "regular":
				require.Equal(t, []string{"parent"}, batchRoles(negotiated))
			case "child":
				require.Equal(t, []string{"child"}, batchRoles(negotiated))
				require.NotEqual(t, runtimeDispatchEligibilityClass(raw), runtimeDispatchEligibilityClass(append(slices.Clone(raw[:len(raw)-1]), second)))
			default:
				require.Empty(t, batchRoles(negotiated))
			}
		})
	}
	require.Empty(t, negotiatedRuntimeFeatures(nil, []string{marker, proof, "readonly_input.v1"}))
	require.Equal(t, []string{RuntimeDelegatedRunReadFeature}, negotiatedRuntimeFeatures(nil, []string{marker, proof, batchFeature, batchReadonlyFeature, RuntimeDelegatedRunReadFeature}))
}

func TestNextNativePreviousReady(t *testing.T) {
	for _, digest := range []string{runtimePreviousContractDigest, RuntimeContractDigest} {
		core := uuid.New()
		required := runtimeRequiredFeaturesForDigest(digest)
		native := []string{RuntimeDelegatedRunReadFeature, batchFeature, joinFeature, batchReadonlyFeature, "fresh_session.v1", "readonly_input.v1", "native_isolation.v1", "native_binding.v1." + strings.Repeat("1", 64)}
		all := append(slices.Clone(required), native...)
		slices.Sort(all)
		state := RuntimeSessionState{Session: db.RuntimeSession{RuntimeContractDigest: digest, AttachedCoreInstanceID: &core, Features: all},
			DatabaseTime: time.Now().UTC(), Attachment: &db.RuntimeSessionAttachment{ID: uuid.New()}}
		payload, err := runtimeReadyFromSessionState(state)
		require.NoError(t, err)
		ready := payload.(RuntimeReadyPayload)
		if digest == RuntimeContractDigest {
			require.ElementsMatch(t, all, ready.Features)
		} else {
			require.ElementsMatch(t, append(slices.Clone(required), RuntimeDelegatedRunReadFeature), ready.Features)
			require.Empty(t, batchRoles(ready.Features))
		}
	}
}
