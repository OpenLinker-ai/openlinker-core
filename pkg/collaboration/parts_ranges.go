package collaboration

import (
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

const (
	partsOther uint8 = iota
	partsControl
	partsCR
	partsLF
	partsExtend
	partsL
	partsLV
	partsLVT
	partsT
	partsV
	partsSpacing
	partsPrepend
	partsRegional
	partsZWJ
)

const (
	partsClassMask   = 15
	partsConsonant   = 16
	partsIndicExtend = 32
	partsLinker      = 48
	partsIndicMask   = 48
	partsPictograph  = 64
)

func partsProperties(r rune) uint8 {
	if r >= 0xac00 && r <= 0xd7a3 {
		if (r-0xac00)%28 == 0 {
			return partsLV
		}
		return partsLVT
	}
	if r >= 0x20 && r < 0x7f {
		return partsOther
	}
	n := sort.Search(len(partsUnicode17), func(j int) bool { return partsUnicode17[j].last >= r })
	if n < len(partsUnicode17) && partsUnicode17[n].first <= r {
		return partsUnicode17[n].properties
	}
	return partsOther
}

func partsGraphemeBreaks(chars []rune) []bool {
	boundaries := make([]bool, len(chars)+1)
	boundaries[0], boundaries[len(chars)] = true, true
	var last, indic uint8
	var extended, joined bool
	regional := 0
	for j, r := range chars {
		flags := partsProperties(r)
		cur := flags & partsClassMask
		conjunct := flags & partsIndicMask
		if j != 0 {
			switch {
			case last == partsCR && cur == partsLF:
			case last >= partsControl && last <= partsLF || cur >= partsControl && cur <= partsLF:
				boundaries[j] = true
			case last == partsL && (cur == partsL || cur == partsV || cur == partsLV || cur == partsLVT):
			case (last == partsLV || last == partsV) && (cur == partsV || cur == partsT):
			case (last == partsLVT || last == partsT) && cur == partsT:
			case cur == partsExtend || cur == partsZWJ || cur == partsSpacing || last == partsPrepend:
			case indic == partsLinker && conjunct == partsConsonant:
			case joined && flags&partsPictograph != 0:
			case cur == partsRegional && regional%2 == 1:
			default:
				boundaries[j] = true
			}
		}
		if cur == partsRegional {
			regional++
		} else {
			regional = 0
		}
		joined = extended && cur == partsZWJ
		extended = flags&partsPictograph != 0 || extended && cur == partsExtend
		switch conjunct {
		case partsConsonant:
			indic = partsConsonant
		case partsLinker:
			if indic != 0 {
				indic = partsLinker
			}
		case partsIndicExtend:
		default:
			indic = 0
		}
		last = cur
	}
	return boundaries
}

type partsField struct {
	criterion, text string
}

type partsRange struct {
	field, criterion string
	start, end       int64
}

type partsIndexedField struct {
	ordinal int
	text    []rune
	breaks  []bool
}

func partsSlice(fields []partsField, requested, allowed []partsRange) ([]string, bool) {
	if len(fields) == 0 || len(requested) == 0 || fields[0].criterion != "" {
		return nil, false
	}
	index := make(map[string]*partsIndexedField, len(fields))
	for n, f := range fields {
		if _, dup := index[f.criterion]; dup || !utf8.ValidString(f.text) {
			return nil, false
		}
		text := []rune(norm.NFC.String(strings.ReplaceAll(strings.ReplaceAll(f.text, "\r\n", "\n"), "\r", "\n")))
		index[f.criterion] = &partsIndexedField{ordinal: n, text: text}
	}
	out := make([]string, 0, len(requested))
	var previous int64
	ordinal, grant := -1, 0
	for _, s := range requested {
		f, ok := index[s.criterion]
		if !ok || (s.field != "summary" && s.field != "evidence") || (s.field == "summary") != (s.criterion == "") ||
			s.start < 0 || s.start >= s.end || s.end > int64(len(f.text)) || ordinal > f.ordinal || (ordinal == f.ordinal && previous > s.start) {
			return nil, false
		}
		if f.breaks == nil {
			f.breaks = partsGraphemeBreaks(f.text)
		}
		if !f.breaks[s.start] || !f.breaks[s.end] {
			return nil, false
		}
		if allowed != nil {
			for grant < len(allowed) {
				a := allowed[grant]
				g := index[a.criterion]
				if g == nil {
					return nil, false
				}
				if g.ordinal > f.ordinal || g.ordinal == f.ordinal && a.end > s.start {
					break
				}
				grant++
			}
			if grant == len(allowed) {
				return nil, false
			}
			a := allowed[grant]
			if a.field != s.field || a.criterion != s.criterion || a.start > s.start || a.end < s.end {
				return nil, false
			}
		}
		ordinal, previous = f.ordinal, s.end
		out = append(out, string(f.text[s.start:s.end]))
	}
	return out, true
}

func partsOrderedCriteria(order, selected []string) bool {
	if len(selected) == 0 {
		return false
	}
	n := 0
	for _, criterion := range order {
		if criterion == selected[n] {
			n++
			if n == len(selected) {
				return true
			}
		}
	}
	return false
}

func partsEarlier(t, deadline time.Time) time.Time {
	if !deadline.IsZero() && deadline.Before(t) {
		return deadline
	}
	return t
}

func partsDraftEnd(created, started time.Time, collecting bool, bodyUntil time.Time) time.Time {
	duration := 7 * 24 * time.Hour
	if collecting {
		duration *= 2
	}
	return partsEarlier(partsEarlier(started.Add(duration), created.Add(30*24*time.Hour)), bodyUntil)
}

func partsInclusionEnd(started, collectionEnd, materialEnd time.Time) time.Time {
	return partsEarlier(partsEarlier(started.Add(7*24*time.Hour), collectionEnd), materialEnd)
}
