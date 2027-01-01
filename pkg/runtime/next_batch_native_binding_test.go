package runtime

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func ReadNativeProviderFixture(r *http.Request, target any) bool {
	return batchReadBody(r, target)
}

func TestNextNativeIsolationBinding(t *testing.T) {
	proof := "native_binding.v1." + strings.Repeat("b", 64)
	require.Equal(t, "native_isolation.v1", RuntimeNativeIsolationFeature)
	require.Equal(t, "native_binding.v1.", RuntimeNativeBindingPrefix)
	for _, features := range [][]string{
		{RuntimeNativeIsolationFeature, proof},
		{proof, "other", RuntimeNativeIsolationFeature},
	} {
		got, ok := NativeIsolationBinding(features)
		require.True(t, ok)
		require.Equal(t, proof, got)
		require.True(t, nativeIsolationCapable(features))
	}
	for _, features := range [][]string{
		nil, {proof}, {RuntimeNativeIsolationFeature},
		{proof, proof, RuntimeNativeIsolationFeature},
		{proof, RuntimeNativeIsolationFeature, RuntimeNativeIsolationFeature},
		{proof, RuntimeNativeIsolationFeature, "native_binding.v2.foo"},
		{proof, RuntimeNativeIsolationFeature, "native_isolation.v2"},
		{proof, RuntimeNativeIsolationFeature, " native_binding"},
		{proof, RuntimeNativeIsolationFeature, "\tnative_binding"},
		{proof, RuntimeNativeIsolationFeature, "　native_isolation.V1"},
		{proof, RuntimeNativeIsolationFeature, "NATIVE_BINDING.foo"},
		{proof, RuntimeNativeIsolationFeature, "native_isolation"},
		{proof, RuntimeNativeIsolationFeature, "native_binding_v2"},
		{RuntimeNativeBindingPrefix + strings.Repeat("0", 64), RuntimeNativeIsolationFeature},
		{RuntimeNativeBindingPrefix + strings.Repeat("A", 64), RuntimeNativeIsolationFeature},
		{proof + "\n", RuntimeNativeIsolationFeature},
	} {
		got, ok := NativeIsolationBinding(features)
		require.False(t, ok)
		require.Empty(t, got)
		require.False(t, nativeIsolationCapable(features))
	}
}

func TestNextNativeIsolationPrincipal(t *testing.T) {
	proof := RuntimeNativeBindingPrefix + strings.Repeat("9", 64)
	p := RuntimeSessionPrincipal{RuntimeContractDigest: RuntimeContractDigest, Features: []string{RuntimeNativeIsolationFeature, proof}}
	require.Equal(t, proof, p.EventPrincipal().NativeBinding)
	p.RuntimeContractDigest = runtimePreviousContractDigest
	require.Empty(t, p.EventPrincipal().NativeBinding)
	p.RuntimeContractDigest = RuntimeContractDigest
	p.Features = append(p.Features, proof)
	require.Empty(t, p.EventPrincipal().NativeBinding)
}
