package workmetrics

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func nextHash(s string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(s))) }

func TestNextMetricsCatalog(t *testing.T) {
	require.Equal(t, "8287e43dc5ae8c117a00c28413ac7158f4de45076cceadfe3517d241c3b57360", nextCatalogSHA256)
	for _, tc := range []struct {
		profile string
		count   int
		hash    string
	}{
		{"team", 313, "4152dac1b395ed57015bc8b63a3ad8f5336c0eb4effbd8460abf72b8f7acfda5"},
		{"tracking", 360, "8a1672d5a80e96907b502174036b67b9e91d2e8936f625130be002d22d58ba9a"},
		{"lab", 400, "cd00f1e9c2e93ba04012de1864e535ebd79185d8ff773c2a47b65ad7530d2be2"},
		{"required", 507, "d2c9c1a76a55773eef3067700f99c17f4f14e00f0be8be2cb4d1415d6619a6c6"},
		{"snapshot", 346, "863a50572fd0b4a03c592e5328d7e49e3a1de11225eadda2846b6d32f8901b97"},
		{"session", 405, "6acd168bd74f561d3ab8d5b1446ff52b1772790c8c18e8db9cff65a47568b439"},
		{"files", 468, "87c18caeab616e95e4e9eece5983a5905aee774d62eddc34ca2fef02cf92b046"},
		{"comments", 346, "05e4b8824ec04f22dcdd9c201a6b857c28fee585d5a079889105ad9dc288502f"},
		{"device", 389, "32b1bd765ef467d1a69328c85efc122396e57339262bdeac11b571b877eaf84d"},
		{"parallel", 193, "1a563aa52e58df77347167f24a6d146158c93220d96c37b3a07363f87a83dc4b"},
		{"all", 929, "4281d81d7b75fd3ceb1c57af888545cd9158da708174e4fe17142f99051be0ee"},
	} {
		cells := targetCells(tc.profile)
		require.Len(t, cells, tc.count, tc.profile)
		slices.Sort(cells)
		require.Equal(t, tc.hash, nextHash(strings.Join(cells, "\n")), tc.profile)
	}
	require.Empty(t, targetCells("TEAM"))
	require.Empty(t, targetCells("*"))
	require.Empty(t, targetCells(""))
}
