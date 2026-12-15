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
