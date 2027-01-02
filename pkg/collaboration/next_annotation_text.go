package collaboration

import (
	"strings"
	"unicode/utf8"
)

type nextAnnotationContext struct {
	Left, Right    string
	AtStart, AtEnd bool
}

func nextAnnotationParagraph(text []rune, start, end int) (int, int, bool) {
	first, last := -1, -1
	for a := 0; a <= len(text); {
		b := a
		for b < len(text) && text[b] != '\n' {
			b++
		}
		if strings.Trim(string(text[a:b]), " \t") == "" {
			if first >= 0 && first <= start && end <= last {
				return first, last, true
			}
			first = -1
		} else {
			if first < 0 {
				first = a
			}
			last = b
		}
		a = b + 1
	}
	return first, last, first >= 0 && first <= start && end <= last
}

func nextAnnotationSurrounding(text []rune, start, end int) (nextAnnotationContext, bool) {
	if start < 0 || end <= start || end > len(text) {
		return nextAnnotationContext{}, false
	}
	boundaries := partsGraphemeBreaks(text)
	if !boundaries[start] || !boundaries[end] {
		return nextAnnotationContext{}, false
	}
	first, last, ok := nextAnnotationParagraph(text, start, end)
	if !ok {
		return nextAnnotationContext{}, false
	}
	left, right := start, end
	for n := 0; left > first && n < 16; {
		left--
		if boundaries[left] {
			n++
		}
	}
	for n := 0; right < last && n < 16; {
		right++
		if boundaries[right] {
			n++
		}
	}
	return nextAnnotationContext{string(text[left:start]), string(text[end:right]), left == first, right == last}, true
}

func nextAnnotationLocate(source, target string, span partsRange) (partsRange, bool) {
	source, target = nextShareText(source), nextShareText(target)
	pieces, ok := partsSlice([]partsField{{}, {span.criterion, source}}, []partsRange{span}, nil)
	if !ok || span.field != "evidence" {
		return partsRange{}, false
	}
	needle := pieces[0]
	offset := strings.Index(target, needle)
	if offset < 0 || strings.LastIndex(target, needle) != offset || strings.Index(source, needle) != strings.LastIndex(source, needle) {
		return partsRange{}, false
	}
	basis, ok := nextAnnotationSurrounding([]rune(source), int(span.start), int(span.end))
	if !ok {
		return partsRange{}, false
	}
	start := utf8.RuneCountInString(target[:offset])
	end := start + utf8.RuneCountInString(needle)
	found, ok := nextAnnotationSurrounding([]rune(target), start, end)
	if !ok || found != basis {
		return partsRange{}, false
	}
	return partsRange{span.field, span.criterion, int64(start), int64(end)}, true
}
