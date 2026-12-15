package task

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRecommendQueryLengthCountsCharactersNotBytes(t *testing.T) {
	require.NoError(t, validateRecommendQuery(strings.Repeat("用", 187)))
	require.NoError(t, validateRecommendQuery(strings.Repeat("用", 500)))
	require.NoError(t, validateRecommendQuery(strings.Repeat("🟦", 150)))
	require.NoError(t, validateRecommendQuery("四个汉字"))
	require.Error(t, validateRecommendQuery(strings.Repeat("用", 501)))
	require.Error(t, validateRecommendQuery("三个字"))
	require.Error(t, validateRecommendQuery(strings.Repeat("a", 501)))
}

func TestRecommendHandlerAndServiceAgreeOnQueryLength(t *testing.T) {
	validator := NewHandler(nil).validator
	mixed := strings.Repeat("用a🟦", 166) + "用a"
	for _, query := range []string{strings.Repeat("🟦", 500), strings.Repeat("用", 500), mixed} {
		require.NoError(t, validator.Struct(&RecommendRequest{Query: query}))
		require.NoError(t, validateRecommendQuery(query))
	}
	for _, query := range []string{strings.Repeat("🟦", 501), mixed + "🟦"} {
		require.Error(t, validator.Struct(&RecommendRequest{Query: query}))
		require.Error(t, validateRecommendQuery(query))
	}
}
