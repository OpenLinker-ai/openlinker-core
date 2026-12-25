package runoutput

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

const (
	minMaskedSecretLength = 8
	secretPrefixLength    = 7
	maxSecretEscapeLevels = 3
	maxSecretBytes        = 16 << 20
	maxLengthsPerPrefix   = 64
	maxCutSecretLength    = 8 << 10
)

type secretSet struct {
	fragments map[string]struct{}
	exact     map[string]struct{}
	numbers   map[string]struct{}
	lengths   map[string][]int
	sorted    []string
	bytes     int
	overflow  bool
}

func (s *secretSet) empty() bool {
	return s == nil || (!s.overflow && len(s.fragments) == 0 && len(s.exact) == 0 && len(s.numbers) == 0)
}

func (s *secretSet) with(values []any) *secretSet {
	next := &secretSet{
		fragments: map[string]struct{}{}, exact: map[string]struct{}{}, numbers: map[string]struct{}{},
		lengths: map[string][]int{},
	}
	if s != nil {
		next.overflow = s.overflow
		next.bytes = s.bytes
		maps.Copy(next.fragments, s.fragments)
		maps.Copy(next.exact, s.exact)
		maps.Copy(next.numbers, s.numbers)
	}
	for _, value := range values {
		if text, ok := value.(string); ok {
			next.addText(text)
		} else if number, ok := numberKey(value); ok {
			next.numbers[number] = struct{}{}
			next.addExact(numberText(value))
		}
	}
	for fragment := range next.fragments {
		prefix := fragment[:secretPrefixLength]
		if !slices.Contains(next.lengths[prefix], len(fragment)) {
			next.lengths[prefix] = append(next.lengths[prefix], len(fragment))
			next.overflow = next.overflow || len(next.lengths[prefix]) > maxLengthsPerPrefix
		}
		if next.overflow {
			break
		}
	}
	if next.overflow {
		return &secretSet{overflow: true, numbers: next.numbers}
	}
	next.sorted = slices.Sorted(maps.Keys(next.fragments))
	for _, lengths := range next.lengths {
		slices.SortFunc(lengths, func(left, right int) int { return right - left })
	}
	return next
}

func (s *secretSet) addText(value string) {
	value = strings.TrimSpace(value)
	if value == "" || s.overflow {
		return
	}
	s.addExact(value)
	s.addFragment(value)
	if len(value) > 7 && strings.EqualFold(value[:7], "bearer ") {
		value = strings.TrimSpace(value[7:])
		s.addExact(value)
		s.addFragment(value)
	}
}

func (s *secretSet) addExact(value string) {
	if _, seen := s.exact[value]; !seen && value != "" && !s.overflow {
		s.exact[value] = struct{}{}
		s.grow(len(value))
	}
}

func (s *secretSet) addFragment(value string) {
	if len(value) < minMaskedSecretLength && !isIPv4(value) {
		return
	}
	for level := 0; level <= maxSecretEscapeLevels && !s.overflow; level++ {
		for _, form := range []string{value, escapedJSONText(value, true)} {
			if _, seen := s.fragments[form]; !seen {
				s.fragments[form] = struct{}{}
				s.grow(len(form))
			}
		}
		escaped := escapedJSONText(value, false)
		if escaped == value {
			return
		}
		value = escaped
	}
}

func (s *secretSet) grow(size int) {
	s.bytes += size
	s.overflow = s.overflow || s.bytes > maxSecretBytes
}

func (s *secretSet) maskText(text string) string {
	if s.empty() || text == "" {
		return text
	}
	if s.overflow {
		return redactedText
	}
	if _, hidden := s.exact[strings.TrimSpace(text)]; hidden {
		return redactedText
	}
	return s.maskFragments(text)
}

func (s *secretSet) maskKey(key string) string {
	if s.empty() || key == "" {
		return key
	}
	if s.overflow {
		return redactedText
	}
	if _, hidden := s.exact[key]; hidden {
		return redactedText
	}
	return s.maskFragments(key)
}

func (s *secretSet) matchesFold(text string) bool {
	if s.empty() || text == "" {
		return false
	}
	for known := range s.exact {
		if strings.EqualFold(known, text) {
			return true
		}
	}
	return false
}

func (s *secretSet) maskFragments(text string) string {
	if len(s.lengths) == 0 || len(text) < secretPrefixLength {
		return text
	}
	var out strings.Builder
	copied, start, end := 0, -1, -1
	flush := func() {
		if start >= 0 {
			out.WriteString(text[copied:start])
			out.WriteString(redactedText)
			copied = end
			start = -1
		}
	}
	for i := 0; i+secretPrefixLength <= len(text); i++ {
		for _, length := range s.lengths[text[i:i+secretPrefixLength]] {
			if i+length > len(text) {
				continue
			}
			if _, hidden := s.fragments[text[i:i+length]]; !hidden {
				continue
			}
			if start < 0 || i >= end {
				flush()
				start = i
				end = i
			}
			end = max(end, i+length)
			break
		}
	}
	if cut, cutEnd := s.cutSecret(text); cut >= 0 {
		if start < 0 || cut >= end {
			flush()
			start = cut
		}
		end = max(end, cutEnd)
	}
	if start < 0 && copied == 0 {
		return text
	}
	flush()
	out.WriteString(text[copied:])
	return out.String()
}

// cutSecret 找出被存储长度截断、只剩开头的值；太短的残段不处理。
func (s *secretSet) cutSecret(text string) (int, int) {
	end := len(strings.TrimRightFunc(text, isTruncationMark))
	for i := max(0, end-maxCutSecretLength); i+minMaskedSecretLength <= end; i++ {
		if _, known := s.lengths[text[i:i+secretPrefixLength]]; !known {
			continue
		}
		tail := text[i:end]
		if index, _ := slices.BinarySearch(s.sorted, tail); index < len(s.sorted) && strings.HasPrefix(s.sorted[index], tail) {
			return i, end
		}
	}
	return -1, -1
}

func (s *secretSet) hidesNumber(value any) bool {
	if s.empty() {
		return false
	}
	number, ok := numberKey(value)
	if !ok {
		return false
	}
	_, hidden := s.numbers[number]
	return hidden
}

func numberKey(value any) (string, bool) {
	switch typed := value.(type) {
	case float64:
		return strconv.FormatFloat(typed, 'g', -1, 64), true
	case json.Number:
		if number, err := typed.Float64(); err == nil {
			return strconv.FormatFloat(number, 'g', -1, 64), true
		}
		return typed.String(), true
	default:
		return "", false
	}
}

func numberText(value any) string {
	if number, ok := value.(float64); ok {
		return strconv.FormatFloat(number, 'f', -1, 64)
	}
	return fmt.Sprint(value)
}

func escapedJSONText(text string, escapeHTML bool) string {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(escapeHTML)
	_ = encoder.Encode(text)
	encoded := bytes.TrimSuffix(buffer.Bytes(), []byte("\n"))
	return string(encoded[1 : len(encoded)-1])
}

func uniqueKey(key string, taken func(string) bool) string {
	if !taken(key) {
		return key
	}
	for suffix := 2; ; suffix++ {
		candidate := key + " (" + strconv.Itoa(suffix) + ")"
		if !taken(candidate) {
			return candidate
		}
	}
}
