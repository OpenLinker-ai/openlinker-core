package collaboration

import (
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

const nextShareTextRule = "lf-nfc-u17-v1"

func nextShareText(raw string) string {
	if !utf8.ValidString(raw) {
		return ""
	}
	return norm.NFC.String(strings.ReplaceAll(strings.ReplaceAll(raw, "\r\n", "\n"), "\r", "\n"))
}

func nextSnapshotSameEpoch(bound, current int64) bool {
	return bound > 0 && bound == current
}

func nextSnapshotDeadline(now time.Time, input any, maximum time.Duration) (time.Time, bool) {
	if input == nil {
		return now.Add(24 * time.Hour), true
	}
	raw, ok := input.(string)
	if !ok || !strings.HasSuffix(raw, "Z") || !datePattern.MatchString(raw) {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	return t, err == nil && now.Before(t) && !t.After(now.Add(maximum))
}

func nextSnapshotExcerpt(raw string, selection M, mask []any) (string, bool) {
	if !exact(selection, "field", "start", "end") || str(selection, "field") != "message" || mask == nil {
		return "", false
	}
	body := []rune(nextShareText(raw))
	lo, hi := num(selection, "start"), num(selection, "end")
	if lo < 0 || lo >= hi || hi > int64(len(body)) || int64(len(mask)) > hi-lo {
		return "", false
	}
	boundaries := partsGraphemeBreaks(body)
	if !boundaries[lo] || !boundaries[hi] {
		return "", false
	}
	var output strings.Builder
	visible := false
	add := func(start, end int64) {
		part := string(body[start:end])
		output.WriteString(part)
		visible = visible || strings.TrimSpace(part) != ""
	}
	at := lo
	for i, entry := range mask {
		m, _ := entry.(M)
		start, end := num(m, "start"), num(m, "end")
		if !exact(m, "start", "end") || start < at || start >= end || end > hi || !boundaries[start] || !boundaries[end] {
			return "", false
		}
		if i == 0 || start > at {
			add(at, start)
			output.WriteRune('█')
		}
		at = end
	}
	add(at, hi)
	if !visible || output.Len() > 16*1024 {
		return "", false
	}
	return output.String(), true
}
