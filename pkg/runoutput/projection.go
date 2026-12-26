package runoutput

import (
	"bytes"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
)

// Projection 决定一次读取要如何过滤。零值不过滤。
type Projection struct {
	active     bool
	valuesOnly bool
	tokens     *secretSet
	secrets    *secretSet
}

const (
	maxHiddenTail     = 4 << 10
	errorCodeLimit    = 120
	errorMessageLimit = 500
)

// ForViewer 只对 Agent 创建者保留原文：创建者本来就掌握自己的端点和令牌，其他人都要过滤。
func ForViewer(viewerID, creatorID uuid.UUID, endpointToken *string) Projection {
	if viewerID != uuid.Nil && viewerID == creatorID {
		return Projection{}
	}
	if endpointToken == nil {
		return ForNonCreator()
	}
	return ForNonCreator(*endpointToken)
}

// ForNonCreator 用于已知查看者不是创建者的读取。tokens 是涉及 Agent 当前的端点令牌。
func ForNonCreator(tokens ...string) Projection {
	values := make([]any, len(tokens))
	for i, token := range tokens {
		values[i] = token
	}
	projection := Projection{active: true}.withSecrets(values)
	projection.tokens = projection.secrets
	return projection
}

// WithRedactedValuesOf 追加 sources 中会被剔除的值，使改名或转述后的同一个值也被遮盖。
func (p Projection) WithRedactedValuesOf(sources ...map[string]any) Projection {
	if !p.active {
		return p
	}
	values := []any{}
	for _, source := range sources {
		collectRedactedValues(source, 0, false, func(value any) { values = append(values, value) })
	}
	return p.withSecrets(values)
}

// WithOwnOutput 追加这个 Run 自己输出里会被剔除的值。查看者自己的 Agent 产生的字段保留，不追加。
func (p Projection) WithOwnOutput(outputs ...map[string]any) Projection {
	if p.valuesOnly {
		return p
	}
	return p.WithRedactedValuesOf(outputs...)
}

// ValuesOnly 只遮盖已知的值，不按字段名剔除，用于查看者自己的 Agent 收到过他方内容的 Run。
func (p Projection) ValuesOnly() Projection {
	p.valuesOnly = true
	return p
}

func (p Projection) withSecrets(values []any) Projection {
	p.secrets = p.secrets.with(values)
	return p
}

// Active 表示这次读取需要过滤。
func (p Projection) Active() bool {
	return p.active
}

// Object 返回过滤后的副本和内容是否有变化，不修改入参。
func (p Projection) Object(object map[string]any) (map[string]any, bool) {
	if !p.active || object == nil {
		return object, false
	}
	filtered, _ := p.beforeRules().maskValue(object).(map[string]any)
	if !p.valuesOnly {
		filtered = Redact(filtered)
	}
	out, _ := p.maskValue(filtered).(map[string]any)
	return out, !reflect.DeepEqual(out, object)
}

// Text 处理单独存放的文本，如错误信息，规则与 Object 内的字符串相同。
func (p Projection) Text(text string) (string, bool) {
	if !p.active || text == "" {
		return text, false
	}
	if p.valuesOnly {
		return p.Token(text)
	}
	out := p.maskText(redactEmbeddedJSON(p.beforeRules().maskText(text, 0), 0, false), 0)
	return out, out != text
}

// StoredError 处理保存时可能被截断的错误信息。
func (p Projection) StoredError(text string) (string, bool) {
	out, _ := p.Text(text)
	out = p.hideCutError(out, text)
	return out, out != text
}

func (p Projection) hideCutError(filtered, stored string) string {
	limit := errorMessageLimit
	_, body, _ := strings.Cut(stored, ": ")
	for _, text := range []string{stored, body} {
		if len(text) <= errorMessageLimit && len(text) > errorMessageLimit-utf8.UTFMax {
			limit = 0
		}
	}
	return p.HideCutTail(filtered, stored, limit)
}

// StoredCode 处理保存时可能被截断的错误码。
func (p Projection) StoredCode(text string) (string, bool) {
	return p.StoredToken(text, errorCodeLimit)
}

// StoredText 处理保存时最多留 limit 个字符的文本。截断只留下值的开头，无法比对，
// 所以达到上限时不看是否命中，一律遮盖末尾一段，避免用猜测的开头试出内容。
func (p Projection) StoredText(text string, limit int) (string, bool) {
	out, _ := p.Text(text)
	out = p.HideCutTail(out, text, limit)
	return out, out != text
}

// StoredToken 与 StoredText 相同，用于标识和链接。
func (p Projection) StoredToken(text string, limit int) (string, bool) {
	out, _ := p.Token(text)
	out = p.HideCutTail(out, text, limit)
	return out, out != text
}

// HideCutTail 在原文达到保存上限时遮盖过滤结果的末尾一段，limit 按字符算。
func (p Projection) HideCutTail(filtered, stored string, limit int) string {
	if !p.active || p.secrets.empty() || utf8.RuneCountInString(stored) < limit {
		return filtered
	}
	return hideTail(filtered)
}

// Pieces 过滤依次相连的几段文本。一个值被拆在几段里时，它替换后的内容放进第一段，其余各段去掉相应部分。
func (p Projection) Pieces(pieces []string) []string {
	if !p.active || len(pieces) == 0 {
		return pieces
	}
	out := make([]string, len(pieces))
	for i, piece := range pieces {
		out[i], _ = p.Text(piece)
	}
	joined := strings.Join(pieces, "")
	shown, changed := p.Text(joined)
	if !changed || strings.Join(out, "") == shown {
		return out
	}
	return spreadChange(pieces, out, joined, shown)
}

func spreadChange(pieces, alone []string, joined, shown string) []string {
	out := slices.Clone(alone)
	start, end := changedRange(joined, shown)
	replacement := shown[start : len(shown)-(len(joined)-end)]
	offset := 0
	for i, piece := range pieces {
		from, to := offset, offset+len(piece)
		offset = to
		if to <= start || from >= end {
			continue
		}
		out[i] = piece[:max(start-from, 0)] + replacement + piece[min(end-from, len(piece)):]
		replacement = ""
	}
	return out
}

func changedRange(stored, shown string) (int, int) {
	start := 0
	for start < min(len(stored), len(shown)) && stored[start] == shown[start] {
		start++
	}
	for start > 0 && start < len(stored) && !utf8.RuneStart(stored[start]) {
		start--
	}
	tail := 0
	for tail < min(len(stored), len(shown))-start && stored[len(stored)-1-tail] == shown[len(shown)-1-tail] {
		tail++
	}
	for tail > 0 && !utf8.RuneStart(stored[len(stored)-tail]) {
		tail--
	}
	return start, len(stored) - tail
}

func hideTail(text string) string {
	body := strings.TrimRightFunc(text, isTextSpace)
	if strings.HasSuffix(body, redactedText) {
		return text
	}
	compactJSON := strings.HasPrefix(body, "{") || strings.HasPrefix(body, "[")
	start := strings.LastIndexFunc(body, func(r rune) bool { return isTextSpace(r) || r >= utf8.RuneSelf || (compactJSON && r == ',') })
	if start >= 0 {
		_, size := utf8.DecodeRuneInString(body[start:])
		start += size
	}
	start = max(start, len(body)-maxHiddenTail, 0)
	for start < len(body) && !utf8.RuneStart(body[start]) {
		start++
	}
	return body[:start] + redactedText + text[len(body):]
}

// beforeRules 在按字段名处理之前使用：字段规则会切开原文，之后就认不出完整的令牌了。
func (p Projection) beforeRules() Projection {
	p.secrets = p.tokens
	return p
}

// Token 只遮盖已知的值，用于标识、错误码和链接这类不含说明文字的字段。
func (p Projection) Token(text string) (string, bool) {
	if !p.active {
		return text, false
	}
	out := p.maskText(p.beforeRules().maskText(text, 0), 0)
	return out, out != text
}

// Digest 用于会被统一转成小写的十六进制摘要，与已知的值比对时不区分大小写。
func (p Projection) Digest(text string) (string, bool) {
	if !p.active {
		return text, false
	}
	if p.secrets.matchesFold(text) {
		return redactedText, true
	}
	return p.Token(text)
}

// JSON 过滤已序列化的内容，保留成员顺序和数字原文；没有命中时原样返回。
func (p Projection) JSON(raw []byte) ([]byte, bool) {
	if !p.active || len(raw) == 0 {
		return raw, false
	}
	value, err := parseEmbeddedJSON(string(raw))
	if err != nil {
		text, changed := p.Text(string(raw))
		if !changed {
			return raw, false
		}
		var buffer bytes.Buffer
		writeEmbeddedString(&buffer, text)
		return buffer.Bytes(), true
	}
	value, replaced := p.beforeRules().maskEmbedded(value, 0)
	removed := false
	if !p.valuesOnly {
		value, removed = redactEmbeddedValue(value, 0, false)
	}
	value, masked := p.maskEmbedded(value, 0)
	if !replaced && !removed && !masked {
		return raw, false
	}
	var buffer bytes.Buffer
	writeEmbeddedValue(&buffer, value)
	return buffer.Bytes(), true
}

func (p Projection) maskEmbedded(value any, depth int) (any, bool) {
	switch typed := value.(type) {
	case string:
		masked := p.maskText(typed, depth)
		return masked, masked != typed
	case []any:
		out := make([]any, len(typed))
		changed := false
		for i, item := range typed {
			masked, itemChanged := p.maskEmbedded(item, depth)
			out[i] = masked
			changed = changed || itemChanged
		}
		return out, changed
	case embeddedObject:
		keys := make([]string, len(typed))
		for i, member := range typed {
			keys[i] = member.key
		}
		maskedKeys := p.maskKeys(keys)
		out := make(embeddedObject, len(typed))
		changed := false
		for i, member := range typed {
			value, joined := member.value, false
			if member.key == partsKey {
				value, joined = p.maskParts(value)
			}
			masked, memberChanged := p.maskEmbedded(value, depth)
			out[i] = embeddedMember{key: maskedKeys[i], value: masked}
			changed = changed || joined || memberChanged || maskedKeys[i] != member.key
		}
		return out, changed
	default:
		if p.secrets.hidesNumber(value) {
			return redactedText, true
		}
		return value, false
	}
}

// EventPayload 过滤事件负载。事件的 id、序号和类型由调用方保留，断点续传不受影响。
func (p Projection) EventPayload(eventType string, payload map[string]any) (map[string]any, bool) {
	// 卖家的上游主机不属于输出，不算 output_redacted。
	if _, named := payload["endpoint_host"]; named && p.active && !p.valuesOnly && eventType == "run.started" {
		payload = maps.Clone(payload)
		delete(payload, "endpoint_host")
	}
	out, changed := p.Object(payload)
	if !p.active || strings.HasSuffix(eventType, ".delta") || eventType == "run.status.changed" {
		return out, changed
	}
	// 平台事件里的错误字段与 Run 上保存的一样会被截断。
	for key, hide := range map[string]func(string, string) string{
		"error_code":    func(filtered, stored string) string { return p.HideCutTail(filtered, stored, errorCodeLimit) },
		"error_message": p.hideCutError,
	} {
		stored, isText := payload[key].(string)
		filtered, kept := out[key].(string)
		if !isText || !kept {
			continue
		}
		if hidden := hide(filtered, stored); hidden != filtered {
			if !changed {
				out, changed = maps.Clone(out), true
			}
			out[key] = hidden
		}
	}
	return out, changed
}

func (p Projection) maskValue(value any) any {
	if p.secrets.empty() {
		return value
	}
	switch typed := value.(type) {
	case string:
		return p.maskText(typed, 0)
	case []any:
		out := make([]any, len(typed))
		for i, item := range typed {
			out[i] = p.maskValue(item)
		}
		return out
	case map[string]any:
		keys := slices.Sorted(maps.Keys(typed))
		maskedKeys := p.maskKeys(keys)
		out := make(map[string]any, len(typed))
		for i, key := range keys {
			member := typed[key]
			if key == partsKey {
				member, _ = p.maskParts(member)
			}
			out[maskedKeys[i]] = p.maskValue(member)
		}
		return out
	default:
		if p.secrets.hidesNumber(value) {
			return redactedText
		}
		return value
	}
}

func (p Projection) maskKeys(keys []string) []string {
	masked := make([]string, len(keys))
	changed := false
	for i, key := range keys {
		masked[i] = p.secrets.maskKey(key)
		changed = changed || masked[i] != key
	}
	if !changed {
		return keys
	}
	taken := make(map[string]struct{}, len(keys))
	for i, key := range keys {
		if masked[i] == key {
			taken[key] = struct{}{}
		}
	}
	next := map[string]int{}
	for i, key := range keys {
		if masked[i] == key {
			continue
		}
		base := masked[i]
		for _, used := taken[masked[i]]; used; _, used = taken[masked[i]] {
			next[base] = max(next[base]+1, 2)
			masked[i] = base + " (" + strconv.Itoa(next[base]) + ")"
		}
		taken[masked[i]] = struct{}{}
	}
	return masked
}

// maskText 遮盖已知的值。JSON 字符串逐个标量比对，短值和数字在里面也要整值匹配。
func (p Projection) maskText(text string, depth int) string {
	masked := p.secrets.maskText(text)
	if p.secrets.empty() || masked == redactedText {
		return masked
	}
	if depth < maxEmbeddedJSONDepth && startsJSON(strings.TrimLeftFunc(text, isTextSpace)) {
		if parsed, err := parseEmbeddedJSON(text); err == nil {
			value, changed := p.maskEmbedded(parsed, depth+1)
			if !changed {
				return masked
			}
			var buffer bytes.Buffer
			writeEmbeddedValue(&buffer, value)
			return p.secrets.maskText(buffer.String())
		}
	}
	return masked
}

// HidesNumber 判断数字字段是否等于被剔除的数字。
func (p Projection) HidesNumber(value int64) bool {
	return p.active && p.secrets.hidesNumber(float64(value))
}
