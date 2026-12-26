package runtime

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runoutput"
)

func TestArtifactDigestCannotCarryAKnownCredential(t *testing.T) {
	token := strings.Repeat("ab12", 16)
	artifact := projectRunArtifact(RunProjection{Output: runoutput.ForNonCreator(token)}, RunArtifactResponse{FileSHA256: token})
	require.Equal(t, "[redacted]", artifact.FileSHA256)
	require.True(t, artifact.OutputRedacted)
	digest := strings.Repeat("cd34", 16)
	artifact = projectRunArtifact(RunProjection{Output: runoutput.ForNonCreator(token)}, RunArtifactResponse{FileSHA256: digest})
	require.Equal(t, digest, artifact.FileSHA256)
	require.False(t, artifact.OutputRedacted)
}
