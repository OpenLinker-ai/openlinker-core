package runoutput

import (
	"bytes"
	"encoding/json"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"

	"github.com/google/uuid"
)

// 太短的令牌按原值替换会误伤业务文本，这种令牌只靠请求头规则处理。
const minMaskedSecretLength = 8

const maxSecretEscapeLevels = 3

var freeTextKeys = []string{"text", "content", "message", "delta", "error_message"}

var echoedOriginInText = regexp.MustCompile(`(?i)["']origin\\*["']\s*:\s*\\*["'][0-9a-f:.,\s]+\\*["']`)

// Projection 决定一次读取要如何过滤。零值不过滤。
type Projection struct {
	active     bool
	valuesOnly bool
	secrets    []string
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
	return Projection{active: true}.withSecrets(tokens)
}

// WithRedactedValuesOf 追加 sources 中会被剔除的值，使改名或转述后的同一个值也被遮盖。
func (p Projection) WithRedactedValuesOf(sources ...map[string]any) Projection {
	if !p.active {
		return p
	}
	values := []string{}
	for _, source := range sources {
		collectRedactedValues(source, 0, func(value string) { values = append(values, value) })
	}
	return p.withSecrets(values)
}

// ValuesOnly 只遮盖已知的值，不按字段名剔除，用于查看者自己的 Agent 收到过他方内容的 Run。
func (p Projection) ValuesOnly() Projection {
	p.valuesOnly = true
	return p
}

func (p Projection) withSecrets(values []string) Projection {
	secrets := slices.Clone(p.secrets)
	add := func(secret string) {
		if len(secret) < minMaskedSecretLength && !isIPv4(secret) {
			return
		}
		for level := 0; level <= maxSecretEscapeLevels; level++ {
			for _, form := range []string{secret, escapedJSONText(secret, true)} {
				if !slices.Contains(secrets, form) {
					secrets = append(secrets, form)
				}
			}
			escaped := escapedJSONText(secret, false)
			if escaped == secret {
				return
			}
			secret = escaped
		}
	}
	for _, value := range values {
		value = strings.TrimSpace(value)
		add(value)
		// MCP 端点的令牌可能以 Authorization: Bearer xxx 发出，回显时只剩后半段也要命中。
		if len(value) > 7 && strings.EqualFold(value[:7], "bearer ") {
			add(strings.TrimSpace(value[7:]))
		}
	}
	// 先替换长的，避免短令牌是长令牌子串时留下残段。
	sort.SliceStable(secrets, func(i, j int) bool { return len(secrets[i]) > len(secrets[j]) })
	p.secrets = secrets
	return p
}

func escapedJSONText(text string, escapeHTML bool) string {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(escapeHTML)
	_ = encoder.Encode(text)
	encoded := bytes.TrimSuffix(buffer.Bytes(), []byte("\n"))
	return string(encoded[1 : len(encoded)-1])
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
		if out == text && echoedOriginInText.MatchString(decodeUnicodeEscapes(text)) {
			out = redactedText
		}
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
		out := make(embeddedObject, len(typed))
		changed := false
		for i, member := range typed {
			masked, memberChanged := p.maskEmbedded(member.key, member.value)
			out[i] = embeddedMember{key: member.key, value: masked}
			changed = changed || memberChanged
		}
		return out, changed
	default:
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
	if len(p.secrets) == 0 {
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
		out := make(map[string]any, len(typed))
		for key, item := range typed {
			out[key] = p.maskValue(item)
		}
		return out
	default:
		return value
	}
}

func (p Projection) maskText(text string) string {
	for _, secret := range p.secrets {
		text = strings.ReplaceAll(text, secret, redactedText)
	}
	return text
}
