package collaboration

import (
	"bufio"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestPartsExactSelections(t *testing.T) {
	fields := []partsField{{"", "e\u0301\r\n仓A仓A"}, {"K7", "同意\r复核"}, {"K2", "同意"}}
	granted := []partsRange{{"summary", "", 4, 6}, {"evidence", "K7", 0, 2}, {"evidence", "K7", 2, 5}}
	check := func(t *testing.T, selected, allowed []partsRange, expected []string) {
		t.Helper()
		out, ok := partsSlice(fields, selected, allowed)
		if ok != (expected != nil) || !reflect.DeepEqual(out, expected) {
			t.Fatalf("got %q, %v, expected %q", out, ok, expected)
		}
	}
	check(t, granted, nil, []string{"仓A", "同意", "\n复核"})
	check(t, []partsRange{{"summary", "", 5, 6}, {"evidence", "K7", 3, 5}}, granted, []string{"A", "复核"})
	check(t, []partsRange{{"summary", "", 0, 2}}, nil, []string{"é\n"})
	check(t, []partsRange{{"summary", "", 4, 6}}, []partsRange{}, nil)
	check(t, []partsRange{{"evidence", "K7", 0, 5}, {"evidence", "K2", 0, 2}}, nil, []string{"同意\n复核", "同意"})
	for name, selected := range map[string][]partsRange{
		"same words at other offsets": {{"summary", "", 2, 4}},
		"spans adjacent permissions":  {{"evidence", "K7", 1, 3}},
		"spans unselected prefix":     {{"summary", "", 3, 5}},
		"other evidence":              {{"evidence", "K2", 0, 2}},
		"summary with criterion":      {{"summary", "K7", 4, 6}},
		"evidence without criterion":  {{"evidence", "", 4, 6}},
		"external reference":          {{"source_ref", "", 4, 6}},
		"negative":                    {{"summary", "", -1, 6}},
		"oversized":                   {{"summary", "", 4, 9007199254740991}},
		"zero width":                  {{"summary", "", 4, 4}},
		"backwards":                   {{"summary", "", 6, 4}},
		"repeated":                    {granted[0], granted[0]},
		"overlap":                     {granted[0], {"summary", "", 5, 6}},
		"out of order":                {granted[2], granted[1]},
		"out of field order":          {granted[2], granted[0]},
		"one good one bad":            {granted[0], {"evidence", "K9", 0, 2}},
		"empty":                       {},
	} {
		t.Run(name, func(t *testing.T) { check(t, selected, granted, nil) })
	}
}

func TestPartsUnicodeBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name, cluster string
	}{
		{"astral", "𠮷"}, {"tone", "👍🏿"}, {"regional", "🇸🇬"}, {"keycap", "1️⃣"},
		{"family", "👩‍👩‍👦‍👦"}, {"emoji modifier and ZWJ", "🧑🏽‍💻"},
		{"non-composing mark", "q\u0301"}, {"Indic consonants", "क्ष"},
		{"prepend", "\u0600م"}, {"hangul", "\u1100\u1100"}, {"spacing mark", "का"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := int64(utf8.RuneCountInString(tc.cluster))
			fields := []partsField{{"", "a" + tc.cluster + "z"}}
			got, ok := partsSlice(fields, []partsRange{{"summary", "", 1, n + 1}}, nil)
			if !ok || len(got) != 1 || got[0] != tc.cluster {
				t.Fatalf("intact cluster rejected: %q", got)
			}
			for cut := int64(2); cut <= n; cut++ {
				for _, selection := range []partsRange{{"summary", "", 1, cut}, {"summary", "", cut, n + 1}} {
					if _, ok := partsSlice(fields, []partsRange{selection}, nil); ok {
						t.Fatalf("cut through glyph at %d", cut)
					}
				}
			}
		})
	}
	for _, clusters := range [][]string{
		{"🇦🇧", "🇨🇩", "🇪"}, {"a\u200d", "b"}, {"🦦", "🐝"}, {"🪴\u200d🌱"},
		{"a", "\r\n", "\u000b", "\n"}, {"क्", "a"}, {"ㄱ", "ㅎ"}, {"\u1100\u1161\u11a8", "\u1100"},
	} {
		partsCheckBreaks(t, clusters)
	}
}

func partsCheckBreaks(t *testing.T, clusters []string) {
	t.Helper()
	input := strings.Join(clusters, "")
	breaks := partsGraphemeBreaks([]rune(input))
	expected := make([]bool, utf8.RuneCountInString(input)+1)
	offset := 0
	expected[0] = true
	for _, cluster := range clusters {
		offset += utf8.RuneCountInString(cluster)
		expected[offset] = true
	}
	if !reflect.DeepEqual(breaks, expected) {
		t.Fatalf("segmentation %q got %v want %v", input, breaks, expected)
	}
}

func TestPartsUnicodeCorpus(t *testing.T) {
	file := os.Getenv("PARTS_UNICODE_CASES")
	if file == "" {
		t.Skip("set PARTS_UNICODE_CASES to a Unicode 17 cluster corpus in JSON Lines format")
	}
	f, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	n := 0
	for s.Scan() {
		var clusters []string
		if err := json.Unmarshal(s.Bytes(), &clusters); err != nil {
			t.Fatal(err)
		}
		partsCheckBreaks(t, clusters)
		n++
	}
	if err := s.Err(); err != nil {
		t.Fatal(err)
	}
	if n < 1000 {
		t.Fatalf("only %d corpus cases", n)
	}
	t.Logf("Unicode 17 cases verified: %d", n)
}

func TestPartsClocks(t *testing.T) {
	start := time.Date(2026, 12, 1, 0, 0, 0, 123456000, time.UTC)
	day := func(n int) time.Time { return start.Add(time.Duration(n) * 24 * time.Hour) }
	never := time.Time{}
	for _, timer := range []struct {
		name      string
		got, want time.Time
	}{
		{"editing", partsDraftEnd(start, start, false, never), day(7)},
		{"edition later", partsDraftEnd(start, day(4), false, never), day(11)},
		{"editing maximum", partsDraftEnd(start, day(26), false, never), day(30)},
		{"collecting", partsDraftEnd(start, start, true, never), day(14)},
		{"collecting maximum", partsDraftEnd(start, day(25), true, never), day(30)},
		{"body limit", partsDraftEnd(start, start, true, day(6)), day(6)},
		{"first proposed", partsInclusionEnd(start, day(14), never), day(7)},
		{"D agrees", partsInclusionEnd(day(1), day(14), never), day(8)},
		{"H agrees", partsInclusionEnd(day(6), day(14), never), day(13)},
		{"new request", partsInclusionEnd(day(8), day(14), never), day(14)},
		{"source limit", partsInclusionEnd(day(1), day(14), day(4)), day(4)},
	} {
		t.Run(timer.name, func(t *testing.T) {
			if !timer.got.Equal(timer.want) {
				t.Fatalf("got %s want %s", timer.got, timer.want)
			}
			if !timer.want.Add(-time.Microsecond).Before(timer.got) || timer.want.Before(timer.got) || timer.want.Add(time.Microsecond).Before(timer.got) {
				t.Fatal("expiry lost microsecond resolution")
			}
		})
	}
}

func TestPartsOrderedCriteria(t *testing.T) {
	order := []string{"K7", "K1", "K8"}
	for _, tc := range []struct {
		values []string
		ok     bool
	}{
		{nil, false}, {[]string{}, false}, {[]string{"K1"}, true}, {[]string{"K1", "K1"}, false},
		{[]string{"K7", "K1"}, true}, {[]string{"K7", "K8"}, true}, {order, true},
		{[]string{"K8", "K1"}, false}, {[]string{"K3"}, false}, {[]string{"K1", "K9"}, false},
	} {
		if partsOrderedCriteria(order, tc.values) != tc.ok {
			t.Fatalf("wrong verdict on %v", tc.values)
		}
	}
}
