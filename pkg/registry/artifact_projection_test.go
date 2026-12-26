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

func TestProxyRunHidesValuesItRemovedElsewhere(t *testing.T) {
	output := map[string]any{"headers": map[string]any{"Authorization": "Bearer internal-gateway-key"}, "debug": "sent internal-gateway-key"}
	run := projectProxyRun(runoutput.ForNonCreator(), ProxyRunResponse{
		Output: output, OutputSummary: "used internal-gateway-key", ErrorMessage: "refused internal-gateway-key",
	})
	require.Equal(t, "sent [redacted]", run.Output["debug"])
	require.Equal(t, "used [redacted]", run.OutputSummary)
	require.Equal(t, "refused [redacted]", run.ErrorMessage)

	artifacts := projectProxyRunArtifacts(runoutput.ForNonCreator(), []byte(`{"origin":"203.0.113.7"}`), []ProxyRunArtifactResponse{
		{Title: "seen by internal-gateway-key"}, {Content: output, FileName: "203.0.113.7.txt"},
	})
	require.Equal(t, "seen by [redacted]", artifacts[0].Title)
	require.Equal(t, "[redacted].txt", artifacts[1].FileName)
	require.Equal(t, "sent [redacted]", artifacts[1].Content["debug"])
}

func TestProxySummaryAndErrorHideValuesTheyRepeatThemselves(t *testing.T) {
	const echoed = `{"headers":{"Authorization":"Bearer internal-gateway-key"},"debug":"sent internal-gateway-key"}`
	run := projectProxyRun(runoutput.ForNonCreator(), ProxyRunResponse{OutputSummary: echoed, ErrorMessage: "gateway refused internal-gateway-key"})
	require.NotContains(t, run.OutputSummary, "internal-gateway-key")
	require.Equal(t, "gateway refused [redacted]", run.ErrorMessage)
	require.True(t, run.OutputRedacted)
}

func TestProxyArtifactSizeCannotRepeatAHiddenNumber(t *testing.T) {
	size, other := int64(471100), int64(471101)
	artifacts := projectProxyRunArtifacts(runoutput.ForNonCreator(), []byte(`{"caller_service_id":471100}`), []ProxyRunArtifactResponse{
		{FileSizeBytes: &size}, {FileSizeBytes: &other},
	})
	require.Nil(t, artifacts[0].FileSizeBytes)
	require.True(t, artifacts[0].OutputRedacted)
	require.Equal(t, other, *artifacts[1].FileSizeBytes)
	require.False(t, artifacts[1].OutputRedacted)
}

func TestProxyErrorsAreCutOnlyWhereTheNodeCutsThem(t *testing.T) {
	projection := runoutput.ForNonCreator("seller-token")
	clean := `{"errors":["` + strings.Repeat("a", 660) + `"]}`
	run := projectProxyRun(projection, ProxyRunResponse{ErrorMessage: clean, ErrorCode: strings.Repeat("E", 60)})
	require.Equal(t, clean, run.ErrorMessage)
	require.False(t, run.OutputRedacted)

	for _, limit := range []int{300, 500, 1000} {
		run = projectProxyRun(projection, ProxyRunResponse{ErrorMessage: strings.Repeat("x", limit-10) + " seller-to"})
		require.NotContains(t, run.ErrorMessage, "seller", limit)
	}
	run = projectProxyRun(projection, ProxyRunResponse{ErrorMessage: "local agent endpoint returned non-JSON: " + strings.Repeat("x", 290) + " seller-to"})
	require.NotContains(t, run.ErrorMessage, "seller")
	run = projectProxyRun(projection, ProxyRunResponse{ErrorCode: strings.Repeat("E", 70) + " seller-to"})
	require.NotContains(t, run.ErrorCode, "seller")
}

func TestProxyArtifactsHideWhatTheSummaryAndErrorHide(t *testing.T) {
	artifacts := projectProxyRunArtifacts(runoutput.ForNonCreator(), nil, []ProxyRunArtifactResponse{
		{Title: "seen by internal-gateway-key"}, {Title: "from other-gateway-key"},
	}, `{"headers":{"Authorization":"Bearer internal-gateway-key"}}`, `{"headers":{"X-Api-Key":"other-gateway-key"}}`)
	require.Equal(t, "seen by [redacted]", artifacts[0].Title)
	require.Equal(t, "from [redacted]", artifacts[1].Title)
}

func TestProxyArtifactFileNameHidesWhatItsTitleHides(t *testing.T) {
	artifacts := projectProxyRunArtifacts(runoutput.ForNonCreator(), nil, []ProxyRunArtifactResponse{
		{Title: "origin=203.0.113.7", FileName: "203.0.113.7.json"},
	})
	require.NotContains(t, artifacts[0].Title, "203.0.113.7")
	require.Equal(t, "[redacted].json", artifacts[0].FileName)
}
