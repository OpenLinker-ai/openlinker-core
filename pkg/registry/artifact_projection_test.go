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

func TestProxyMetadataCutAtItsLimitHidesThePartialCredential(t *testing.T) {
	const token = "seller-token-16b"
	projection := runoutput.ForNonCreator(token)
	cut := func(limit int) string {
		return (strings.Repeat("x", limit-16) + " " + token)[:limit]
	}
	artifact := projectProxyRunArtifact(projection, ProxyRunArtifactResponse{
		SourceArtifactID: cut(160), Title: cut(300), ArtifactType: cut(80), MimeType: cut(200), FileURI: cut(2000), FileName: cut(500),
	})
	for field, value := range map[string]string{
		"source": artifact.SourceArtifactID, "title": artifact.Title, "type": artifact.ArtifactType,
		"mime": artifact.MimeType, "uri": artifact.FileURI, "name": artifact.FileName,
	} {
		require.NotContains(t, value, "seller", field)
	}
	require.True(t, artifact.OutputRedacted)
	run := projectProxyRun(projection, ProxyRunResponse{OutputSummary: cut(1000), ErrorMessage: cut(1000)})
	require.NotContains(t, run.OutputSummary, "seller")
	require.NotContains(t, run.ErrorMessage, "seller")

	plain := ProxyRunArtifactResponse{Title: "report", FileName: "report.pdf"}
	require.Equal(t, plain, projectProxyRunArtifact(projection, plain))
}
