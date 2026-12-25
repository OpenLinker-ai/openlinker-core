package registry

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runoutput"
)

func TestProxyArtifactDigestCannotCarryAKnownCredential(t *testing.T) {
	token := strings.Repeat("ab12", 16)
	artifact := projectProxyRunArtifact(runoutput.ForNonCreator(token), ProxyRunArtifactResponse{FileSHA256: token})
	require.Equal(t, "[redacted]", artifact.FileSHA256)
	require.True(t, artifact.OutputRedacted)
}

func TestPendingProxyRunNeedsNoAgentLookup(t *testing.T) {
	pending := ProxyRunResponse{ID: "run", LocalAgentID: uuid.NewString(), Status: "queued"}
	projected, err := (&Service{}).projectProxyRunForRequester(context.Background(), uuid.New(), pending)
	require.NoError(t, err)
	require.Equal(t, &pending, projected)
}
