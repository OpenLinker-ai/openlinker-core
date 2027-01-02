package collaboration

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNextAnnotationUnicodeAndParagraphLocation(t *testing.T) {
	source := "甲\r\ne\u0301👩‍💻乙\n\nsecond paragraph"
	span := partsRange{"evidence", "K7", 2, 6}
	for _, tc := range []struct {
		name, target string
		start        int64
	}{
		{"no automatic original", "甲\né👩‍💻乙\n\nsecond paragraph", 2},
		{"paragraph moved", "second paragraph\n \t\n甲\né👩‍💻乙", 22},
		{"prefix with spaces", " \t\r\n \r\n甲\né👩‍💻乙", 7},
		{"repeated", "甲\né👩‍💻乙\n\nother é👩‍💻", -1},
		{"case changed", "甲\nÉ👩‍💻乙", -1},
		{"split", "甲\n\né👩‍💻乙", -1},
		{"merged", "甲\né👩‍💻乙\nsecond paragraph", -1},
		{"inside a cluster", "甲\né👩‍💻🏻乙", -1},
		{"deleted", "甲\n乙", -1},
		{"surrounding text changed", "甲\né👩‍💻丙", -1},
		{"invalid", string([]byte{255}) + source, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hit, ok := nextAnnotationLocate(source, tc.target, span)
			require.Equal(t, tc.start >= 0, ok)
			if ok {
				require.Equal(t, partsRange{"evidence", "K7", tc.start, tc.start + 4}, hit)
			}
		})
	}
	for _, invalid := range []partsRange{
		{"summary", "", 2, 6}, {"evidence", "K7", 3, 4}, {"evidence", "K7", 2, 278}, {"evidence", "K7", 2, 12}, {"evidence", "K7", 6, 9},
	} {
		_, ok := nextAnnotationLocate(source, source, invalid)
		require.False(t, ok)
	}
	for _, before := range []string{"甲\n\n句\n\n句", "xx", "甲\n\n甲"} {
		i := int64(0)
		if before[0] != byte('x') && strings.Contains(before, "句") {
			i = 3
		}
		_, ok := nextAnnotationLocate(before, string([]rune(before)[i:i+1]), partsRange{"evidence", "K7", i, i + 1})
		require.False(t, ok)
	}
	prefix := strings.Repeat("👩🏽‍💻", 16)
	start := int64(len([]rune(prefix))) + 1
	end := start + 1
	_, ok := nextAnnotationLocate("1"+prefix+"示", "2"+prefix+"示", partsRange{"evidence", "K7", start, end})
	require.True(t, ok)
	_, ok = nextAnnotationLocate("1"+prefix+"示", "1👩‍💻"+strings.Repeat("👩🏽‍💻", 15)+"示", partsRange{"evidence", "K7", start, end})
	require.False(t, ok)
}
