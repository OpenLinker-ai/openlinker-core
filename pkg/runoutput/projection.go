package runoutput

import (
	"bytes"
	"maps"
	"reflect"
	"slices"

	"github.com/google/uuid"
)

var freeTextKeys = []string{"text", "content", "message", "delta", "error_message"}

// Projection 决定一次读取要如何过滤。零值不过滤。
type Projection struct {
	active     bool
	valuesOnly bool
	secrets    *secretSet
}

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
	return Projection{active: true}.withSecrets(values)
}

// WithRedactedValuesOf 追加 sources 中会被剔除的值，使改名或转述后的同一个值也被遮盖。
func (p Projection) WithRedactedValuesOf(sources ...map[string]any) Projection {
	if !p.active {
		return p
	}
	values := []any{}
	for _, source := range sources {
		collectRedactedValues(source, 0, func(value any) { values = append(values, value) })
	}
	return p.withSecrets(values)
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
	filtered := object
	if !p.valuesOnly {
		filtered = Redact(object)
	}
	out, _ := p.maskValue(filtered).(map[string]any)
	return out, !reflect.DeepEqual(out, object)
}

// Text 处理不一定是 JSON 的文本，如错误信息。对象内的字符串走 Object 的规则；
// 这里额外识别夹在说明文字中的回显，命中后整段替换，因为无法安全地只删其中一部分。
func (p Projection) Text(text string) (string, bool) {
	if !p.active || text == "" {
		return text, false
	}
	if p.valuesOnly {
		return p.Token(text)
	}
	out := redactEmbeddedJSON(text, 0)
	if out == text {
		out = redactUnparsedJSON(text)
	}
	out = p.maskText(out)
	return out, out != text
}

// Token 只遮盖已知的值，用于标识、错误码和链接这类不含说明文字的字段。
func (p Projection) Token(text string) (string, bool) {
	if !p.active {
		return text, false
	}
	out := p.maskText(text)
	return out, out != text
}

// Message 在 Object 之外再按自由文本处理正文字段，正文里夹带的回显与错误信息同样处理。
func (p Projection) Message(payload map[string]any) (map[string]any, bool) {
	out, changed := p.Object(payload)
	if !p.active {
		return out, changed
	}
	for _, key := range freeTextKeys {
		text, ok := out[key].(string)
		if !ok {
			continue
		}
		if filtered, textChanged := p.Text(text); textChanged {
			out[key] = filtered
			changed = true
		}
	}
	return out, changed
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
	removed := false
	if !p.valuesOnly {
		value, removed = redactEmbeddedValue(value, 0)
	}
	value, masked := p.maskEmbedded("", value)
	if !removed && !masked {
		return raw, false
	}
	var buffer bytes.Buffer
	writeEmbeddedValue(&buffer, value)
	return buffer.Bytes(), true
}

func (p Projection) maskEmbedded(key string, value any) (any, bool) {
	switch typed := value.(type) {
	case string:
		if slices.Contains(freeTextKeys, key) {
			return p.Text(typed)
		}
		return p.Token(typed)
	case []any:
		out := make([]any, len(typed))
		changed := false
		for i, item := range typed {
			masked, itemChanged := p.maskEmbedded("", item)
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
			masked, memberChanged := p.maskEmbedded(member.key, member.value)
			out[i] = embeddedMember{key: maskedKeys[i], value: masked}
			changed = changed || memberChanged || maskedKeys[i] != member.key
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
	out, changed := p.Message(payload)
	// 卖家的上游主机不属于输出，不算 output_redacted。
	if p.active && !p.valuesOnly && eventType == "run.started" {
		delete(out, "endpoint_host")
	}
	return out, changed
}

func (p Projection) maskValue(value any) any {
	if p.secrets.empty() {
		return value
	}
	switch typed := value.(type) {
	case string:
		return p.maskText(typed)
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
			out[maskedKeys[i]] = p.maskValue(typed[key])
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
	for i, key := range keys {
		if masked[i] == key {
			continue
		}
		masked[i] = uniqueKey(masked[i], func(candidate string) bool {
			_, used := taken[candidate]
			return used
		})
		taken[masked[i]] = struct{}{}
	}
	return masked
}

func (p Projection) maskText(text string) string {
	return p.secrets.maskText(text)
}
