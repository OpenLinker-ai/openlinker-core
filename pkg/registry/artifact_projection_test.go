package registry

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runoutput"
)

func TestProxyArtifactDigestCannotCarryAKnownCredential(t *testing.T) {
	token := strings.Repeat("ab12", 16)
	artifact := projectProxyRunArtifact(runoutput.ForNonCreator(token), ProxyRunArtifactResponse{FileSHA256: token})
	require.Equal(t, "[redacted]", artifact.FileSHA256)
	require.True(t, artifact.OutputRedacted)
}
