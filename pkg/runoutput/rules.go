// Package runoutput 定义 Agent 输出对外展示时的过滤规则。
//
// Run 的库内原文是执行事实源，不在这里改写；调用方在读取时按查看者投影。
package runoutput

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

// echo 型 Agent 会回显它收到的请求：平台注入的他方身份、内部服务标识，以及传输层来源 IP 与凭据头。
// 规则与 Cloud 的服务订单快照和 Hosted Web 的展示过滤一致，
// testdata/output-redaction.json 是同一份用例的副本，改规则时要同时改三处。
var (
	internalIdentityKeys = []string{
		"seller_user_id",
		"caller_service_id",
		"principal_scope_id",
		"_openlinker_runtime_authority",
		"x-openlinker-user-id",
	}
	// 这些名字也可能是业务字段或工作流节点 key，所以只在 headers 容器内剔除。
	headerContainerKeys = []string{"headers", "request_headers", "requestheaders"}
	addressHeaderKeys   = []string{
		"forwarded",
		"x-forwarded-for",
		"x-original-forwarded-for",
		"x-real-ip",
		"x-client-ip",
		"x-cluster-client-ip",
		"x-remote-ip",
		"x-remote-addr",
		"x-appengine-user-ip",
		"x-azure-clientip",
		"x-envoy-external-address",
		"cf-connecting-ip",
		"cf-connecting-ipv6",
		"fastly-client-ip",
		"fly-client-ip",
		"true-client-ip",
	}
	transportHeaderKeys = slices.Concat(addressHeaderKeys, []string{
		"authorization",
		"proxy-authorization",
		"cookie",
		"set-cookie",
		"x-api-key",
		// Core 把卖家登记的 endpoint_auth_header 放在这个头里发给上游。
		endpointTokenHeader,
	})
	addressKeys = slices.Concat([]string{"origin"}, addressHeaderKeys)
)

const (
	// REMOTE_ADDR 是 CGI 变量；小写的 remote_addr 常见于访问日志这类交付内容，不处理。
	remoteAddressKey   = "remote-addr"
	maxIPAddressLength = 45
	// 字符串里还能再嵌字符串 JSON；超过这个层数不再解析，按无法安全处理对待。
	maxEmbeddedJSONDepth = 4
	// 单个 JSON 文本的结构嵌套上限，超过时同样按无法安全处理对待。
	maxEmbeddedJSONNesting = 1000
	redactedText           = "[redacted]"
	endpointTokenHeader    = "x-openlinker-token"
	proseSeparatorPattern  = `(?:\\*["']?` + rawSpacePattern + `(?:=>|[:=])|\]` + rawSpacePattern + `=>)` + rawSpacePattern
	quotedItemPattern      = `"(?:[^"\\]|\\.)*"?`
	proseQuotedPattern     = `b?` + quotedItemPattern + `|b?'(?:[^'\\]|\\.)*'?|\\+["']` +
		`|\[\]` + goListTypePattern + `\{(?:\\.|` + quotedItemPattern + `|[^"\\{}])*\}?` +
		`|\[(?:\\.|` + quotedItemPattern + `|[^"\\\[\]])*\]?`
	goListTypePattern     = `(?:string|interface \{\}|any|byte|uint8)`
	proseBoundaryPattern  = `^|[^\w-]|\\[nrtfbv]|\\u[0-9a-f]{4}`
	forwardedParamPattern = `(?:for|by|host|proto)=(?:\\*"[^"\\]*\\*"?|[^` + spaceClass + `;,"'\\]+)`
	proseBarePattern      = `(?:(?:bearer|basic|token)[ \t]+)?[^` + spaceClass + `"'=>,;{}()\[\]\\][^` + spaceClass + `"',;})\]\\]*`
	headerNamePrefix      = `(?:^|[\r\n]|\\[nr])[ \t]*`
	addressPattern        = `(?:` + bracketAddressPattern + `|[0-9a-f:.]*(?:::|[0-9a-f.:]\b))`
	bracketAddressPattern = `\[[0-9a-f:.]+\](?::\d{1,5})?`
	addressListPattern    = `(?:[ \t]*,[ \t]*` + addressPattern + `)*`
	spaceClass            = `\s\v\p{Z}\x{85}\x{FEFF}`
	rawSpacePattern       = `[` + spaceClass + `]*`
)

var (
	ipv4Pattern        = regexp.MustCompile(`^\d{1,3}(?:\.\d{1,3}){3}$`)
	addressTailPattern = regexp.MustCompile(`^(?:[0-9a-fA-F:.]*[0-9][0-9a-fA-F:.]*)?$`)
	ipv6GroupPattern   = regexp.MustCompile(`^[0-9a-fA-F]{1,4}$`)
	// MCP 服务的凭据头由卖家命名，按名字的结尾识别。
	credentialName        = regexp.MustCompile(`(?:api-?key|^x-.+-key|(?:access|app|application|auth|client|functions?|integration|license|master|private|secret|service|shared|signing|subscription)-key|auth|authorization|credentials?|password|secret|token)$`)
	ordinaryHeaderName    = regexp.MustCompile(`^access-control-|(?:^|-)(?:cache|idempotency|surrogate|websocket)-key$|(?:^|-)continuation-?token$|(?:^|-)(?:cursor|next|page|pagination|sync)-token$`)
	transportNamesPattern = `(?:` + keyNamesPattern(transportHeaderKeys) +
		`|(?:http_)?x[-_][\w-]*[-_]key|[\w-]*(?:api[-_]?key|(?:access|app|application|auth|client|functions?|integration|license|master|private|secret|service|shared|signing|subscription)[-_]key|auth|authorization|credentials?|password|secret|token))`
	transportKeyInRaw  = jsonKeyPattern(transportNamesPattern)
	sourceAddressInRaw = regexp.MustCompile(`(?i)["']` + keyNamesPattern(addressKeys) + `\\*["']` + rawSpacePattern + `:` + rawSpacePattern + `\[?` + rawSpacePattern + `\\*["']([^"'\\]*)`)
	addressPortPattern = regexp.MustCompile(`^(?:(\d{1,3}(?:\.\d{1,3}){3})|\[([0-9a-fA-F:.]+)\])(?::\d{1,5})?$`)
	proseOpening       = regexp.MustCompile(`^(?:b|\\+)?["']`)
	proseListSpace     = regexp.MustCompile(`[\s,]+`)
	escapedBreak       = regexp.MustCompile(`^\\[nr]$`)
	escapedOpening     = regexp.MustCompile(`^\\+["']$`)
	printedHeader      = prosePattern{
		field: regexp.MustCompile(`(?i)(\[)(` + transportNamesPattern + `)(\][ \t]*=>[ \t]*)`),
		value: headerLinePattern.value,
	}
	nestedKeyPattern     = regexp.MustCompile(`^[\w-]+:(?:[ \t\r\n]|$)`)
	identityExpression   = regexp.MustCompile(`(?i)^(?:u?int|float|string|uuid|varchar|char)[0-9]+$|^[a-z_]\w*(?:\.[a-z_]\w*)+$`)
	quotedOrList         = regexp.MustCompile(`^(?:b?["']|[\[\\])`)
	escapedSpaceInRaw    = regexp.MustCompile(`\\[nrtfb]`)
	platformValueInProse = proseValuePattern(transportNamesPattern, proseBarePattern)
	identityInProse      = proseValuePattern(keyNamesPattern(internalIdentityKeys), `[\w-](?:[\w.:@/+-]*[\w-])?`)
	endpointTokenInProse = proseValuePattern(keyNamesPattern([]string{endpointTokenHeader}), `[^`+spaceClass+`"'=>,;{}()\[\]\\][^\r\n"'\\]*`)
	quotedHeaderLine     = prosePattern{
		field:   regexp.MustCompile(`(?i)(["'][ \t]*)(` + transportNamesPattern + `)([ \t]*:[ \t]*)`),
		measure: quotedLineValue,
	}
	addressValueInProse = proseValuePattern(keyNamesPattern(append([]string{remoteAddressKey}, addressKeys...)),
		addressPattern+addressListPattern+`|`+forwardedParamPattern+`(?:[ \t]*[;,][ \t]*`+forwardedParamPattern+`)*`,
		bracketAddressPattern+addressListPattern, `\[`+addressPattern+`(?:[ \t,]+`+addressPattern+`)*\]`)
	headerLinePattern = prosePattern{
		field: regexp.MustCompile(`(?i)(` + headerNamePrefix + `)(` + transportNamesPattern + `)([ \t]*:[ \t]*)`),
		value: regexp.MustCompile(`(?i)^(?:[^` + spaceClass + `\\]|\\+[^rn\\])(?:[^\r\n\\]|\\+[^rn\\])*`),
	}
	cgiLinePattern = prosePattern{
		field: regexp.MustCompile(`(` + headerNamePrefix + `)(HTTP_[A-Z0-9_]+)(=)`),
		value: headerLinePattern.value,
	}
	mapEntryPattern = prosePattern{
		field: regexp.MustCompile(`(?i)([{,][ \t]*)(` + transportNamesPattern + `)(=)`),
		value: regexp.MustCompile(`^[^,{}\r\n"'\\]+`),
	}
	listedEntryPattern = prosePattern{
		field: regexp.MustCompile(`(?i)((?:["'](?:name|key)\\*["']` + rawSpacePattern + `:|[\[(,]` + rawSpacePattern + `[\[(])` + rawSpacePattern + `\\*["'])(` + transportNamesPattern +
			`)(\\*["']` + rawSpacePattern + `,` + rawSpacePattern + `(?:\\*["']value\\*["']` + rawSpacePattern + `:` + rawSpacePattern + `)?)`),
		value: regexp.MustCompile(`(?is)^(?:` + proseQuotedPattern + `)`),
	}
	pairEnd              = regexp.MustCompile(`^` + rawSpacePattern + `[\])]`)
	literalValue         = regexp.MustCompile(`^(?:true|false|null|True|False|None)$`)
	schemaTypes          = []string{"string", "array", "object", "integer", "number", "boolean", "null"}
	headerContainerValue = regexp.MustCompile(`(?i)(\\*)["'](?:` + strings.Join(headerContainerKeys, "|") + `)\\*["']` +
		rawSpacePattern + `(?:=>|:)` + rawSpacePattern + `(?:map\[string\](?:\[\]string|string|interface \{\}|any)|\[\]string|[\w.]+)?`)
	forwardedAddress     = regexp.MustCompile(`(?i)(?:^|[;,\s])(?:for|by)\s*=\s*\\*"?([^\s;,"'\\]+)`)
	goListValuePattern   = regexp.MustCompile(`(?is)^\[\]` + goListTypePattern + `\{(.*?)\}?$`)
	bracketTagPattern    = regexp.MustCompile(`^\[[^\[\]{}"']*\]`)
	proseWrapping        = strings.NewReplacer(`"`, "", `'`, "", `\`, "")
	backslashRunPattern  = regexp.MustCompile(`\\+`)
	unicodeEscapePattern = regexp.MustCompile(`\\u([0-9a-fA-F]{4})`)
	errMalformedEmbedded = errors.New("malformed embedded JSON")
)

// 传输层字段名也是普通英文词或业务字段，只有处在 JSON 键的位置才算命中。
func jsonKeyPattern(names string) *regexp.Regexp {
	return regexp.MustCompile(`(?i)["'](` + names + `)\\*["']` + rawSpacePattern + `:`)
}

// CGI 环境变量把请求头写成 HTTP_X_REAL_IP，按同一个头处理。
func keyNamesPattern(keys []string) string {
	return `(?:http_)?(?:` + strings.ReplaceAll(strings.Join(keys, "|"), "-", "[-_]") + `)`
}

func headerName(key string) (string, bool) {
	name, cgi := strings.CutPrefix(strings.ToLower(key), "http_")
	name = strings.ReplaceAll(name, "_", "-")
	if name == remoteAddressKey && key != "REMOTE_ADDR" {
		return "", false
	}
	return name, cgi
}

func credentialHeader(key string) (named, listed, cgi bool) {
	name, prefixed := headerName(key)
	listed = slices.Contains(transportHeaderKeys, name)
	named = listed || (credentialName.MatchString(name) && !ordinaryHeaderName.MatchString(name))
	return named, listed, named && prefixed && (listed || key == strings.ToUpper(key))
}

func isOrdinaryHeader(key string) bool {
	name, _ := headerName(key)
	return ordinaryHeaderName.MatchString(name)
}

func isHeaderValue(value any) bool {
	switch typed := value.(type) {
	case string, float64, json.Number:
		return true
	case []any:
		return !slices.ContainsFunc(typed, func(item any) bool {
			_, nested := item.([]any)
			return nested || !isHeaderValue(item)
		})
	default:
		return false
	}
}

func isHeaderNotation(field proseField) bool {
	_, listed, cgi := credentialHeader(field.key)
	if field.prefix == "" {
		return true
	}
	last := field.prefix[len(field.prefix)-1:]
	return !strings.ContainsAny(last, "?&") && (listed || cgi || !strings.ContainsAny(last, "=/#"))
}

func namesTransportKey(text string) bool {
	return slices.ContainsFunc(transportKeyInRaw.FindAllStringSubmatch(text, -1), func(match []string) bool {
		named, _, _ := credentialHeader(match[1])
		return named
	})
}

type prosePattern struct {
	field, value *regexp.Regexp
	measure      func(string, proseField) string
}

func proseValuePattern(names string, bare string, first ...string) prosePattern {
	values := append(first, proseQuotedPattern, bare)
	return prosePattern{
		field: regexp.MustCompile(`(?i)(` + proseBoundaryPattern + `)(` + names + `)(` + proseSeparatorPattern + `)`),
		value: regexp.MustCompile(`(?is)^(?:` + strings.Join(values, "|") + `)`),
	}
}

func (p prosePattern) valueOf(text string, field proseField) string {
	if p.measure != nil {
		return p.measure(text, field)
	}
	value := p.value.FindString(text[field.start:])
	if escapedOpening.MatchString(value) {
		return value + text[field.start+len(value):closingQuote(text, field.start+len(value), value[len(value)-1], len(value)-1, false)]
	}
	return value
}

func quotedLineValue(text string, field proseField) string {
	opening := field.start - len(field.separator) - len(field.key) - len(field.prefix)
	level := opening - len(strings.TrimRight(text[:opening], `\`))
	return text[field.start:closingQuote(text, field.start, text[opening], level, true)]
}

func closingQuote(text string, from int, quote byte, level int, line bool) int {
	slashes := 0
	for i := from; i < len(text); i++ {
		char := text[i]
		if char == '\\' {
			slashes++
			continue
		}
		escapedBreak := slashes > 0 && (char == 'r' || char == 'n')
		if (char == quote && slashes <= level) || (line && (escapedBreak || char == '\r' || char == '\n')) {
			return i - slashes
		}
		slashes = 0
	}
	return len(text)
}

func Redact(output map[string]any) map[string]any {
	if output == nil {
		return nil
	}
	return redactOutputObject(output, false)
}

func redactOutputObject(object map[string]any, inHeaders bool) map[string]any {
	out := make(map[string]any, len(object))
	for key, value := range object {
		if isRedactedMember(key, value, inHeaders) {
			continue
		}
		out[key] = redactOutputValue(value, inHeaders || isHeaderContainer(key))
	}
	return out
}

func redactOutputValue(value any, inHeaders bool) any {
	switch typed := value.(type) {
	case string:
		return redactEmbeddedJSON(typed, 0, inHeaders)
	case []any:
		out := make([]any, 0, len(typed))
		for _, item := range typed {
			if !inHeaders || !isRedactedEntry(item) {
				out = append(out, redactOutputValue(item, inHeaders))
			}
		}
		return out
	case map[string]any:
		return redactOutputObject(typed, inHeaders)
	default:
		return value
	}
}

func isHeaderContainer(key string) bool {
	return slices.Contains(headerContainerKeys, strings.ToLower(key))
}

// httpbin 系的 origin 是请求来源 IP；业务输出也可能有 origin（如出发地），只在值确为 IP 时剔除。
func isRedactedMember(key string, value any, inHeaders bool) bool {
	name, _ := headerName(key)
	named, _, cgi := credentialHeader(key)
	if name == endpointTokenHeader || slices.Contains(internalIdentityKeys, strings.ToLower(key)) || slices.Contains(internalIdentityKeys, name) ||
		(named && ((inHeaders && !isSchemaDeclaration(value)) || (cgi && isHeaderValue(value)))) {
		return true
	}
	return (name == remoteAddressKey || slices.Contains(addressKeys, name)) && isSourceAddress(name, value)
}

func isRedactedEntry(item any) bool {
	name, value, ok := headerEntry(item)
	return ok && isRedactedMember(name, value, true)
}

func objectFields(value any) map[string]any {
	object, ok := value.(embeddedObject)
	if !ok {
		fields, _ := value.(map[string]any)
		return fields
	}
	fields := make(map[string]any, len(object))
	for _, member := range object {
		fields[member.key] = member.value
	}
	return fields
}

func isSchemaDeclaration(value any) bool {
	fields := objectFields(value)
	kinds, isUnion := fields["type"].([]any)
	if !isUnion {
		kinds = []any{fields["type"]}
	}
	_, refers := fields["$ref"].(string)
	return refers || objectFields(fields["schema"]) != nil || isSchemaList(fields["anyOf"]) || isSchemaList(fields["oneOf"]) || isSchemaList(fields["allOf"]) ||
		(len(kinds) > 0 && !slices.ContainsFunc(kinds, func(kind any) bool {
			name, ok := kind.(string)
			return !ok || !slices.Contains(schemaTypes, name)
		}))
}

func isSchemaList(value any) bool {
	items, _ := value.([]any)
	return len(items) > 0 && !slices.ContainsFunc(items, func(item any) bool { return !isSchemaDeclaration(item) })
}

func headerEntry(item any) (string, any, bool) {
	var fields map[string]any
	switch typed := item.(type) {
	case []any:
		if len(typed) != 2 {
			return "", nil, false
		}
		fields = map[string]any{"name": typed[0], "value": typed[1]}
	default:
		fields = map[string]any{}
		for key, field := range objectFields(item) {
			fields[strings.ToLower(key)] = field
		}
	}
	value, hasValue := fields["value"]
	name, named := fields["name"].(string)
	if !named {
		name, named = fields["key"].(string)
	}
	return name, value, named && hasValue
}

func isSourceAddress(name string, value any) bool {
	switch typed := value.(type) {
	case string:
		return isIPList(typed) || (name == "forwarded" && namesForwardedAddress(typed))
	case []any:
		addresses := 0
		for _, item := range typed {
			text, ok := item.(string)
			if !ok {
				return false
			}
			if isSourceAddress(name, text) {
				addresses++
			}
		}
		return addresses > 0 && (name == "forwarded" || addresses == len(typed))
	default:
		return false
	}
}

func namesForwardedAddress(value string) bool {
	for _, param := range forwardedAddress.FindAllStringSubmatch(value, -1) {
		if isIPAddress(param[1]) {
			return true
		}
	}
	return false
}

func isIPList(value string) bool {
	parts := strings.Split(strings.TrimRightFunc(value, isTruncationMark), ",")
	for i, part := range parts {
		if isIPAddress(part) {
			continue
		}
		if i == 0 || i < len(parts)-1 || !addressTailPattern.MatchString(strings.TrimFunc(part, isTextSpace)) {
			return false
		}
	}
	return true
}

func isTruncationMark(r rune) bool {
	return r == '.' || r == '…' || isTextSpace(r)
}

func isIPAddress(text string) bool {
	address := strings.TrimFunc(text, isTextSpace)
	if parts := addressPortPattern.FindStringSubmatch(address); parts != nil {
		address = parts[1] + parts[2]
	}
	return len(address) <= maxIPAddressLength && (isIPv4(address) || isIPv6(address))
}

func isIPv4(address string) bool {
	if !ipv4Pattern.MatchString(address) {
		return false
	}
	for _, octet := range strings.Split(address, ".") {
		if parsed, err := strconv.Atoi(octet); err != nil || parsed > 255 {
			return false
		}
	}
	return true
}

func isIPv6(address string) bool {
	halves := strings.Split(address, "::")
	if len(halves) > 2 {
		return false
	}
	var groups []string
	for _, half := range halves {
		if half != "" {
			groups = append(groups, strings.Split(half, ":")...)
		}
	}
	tailIPv4 := len(groups) > 0 && isIPv4(groups[len(groups)-1])
	hexGroups := groups
	size := len(groups)
	if tailIPv4 {
		hexGroups = groups[:len(groups)-1]
		size++
	}
	for _, group := range hexGroups {
		if !ipv6GroupPattern.MatchString(group) {
			return false
		}
	}
	if len(halves) == 2 {
		return size < 8
	}
	return size == 8
}

func isTextSpace(r rune) bool {
	return unicode.IsSpace(r) || r == 0xFEFF
}

// echo 型 Agent（如 httpbin 的 data 字段）常把请求体作为 JSON 字符串原样返回，这里解析后同样剔除。
//   - 未命中时返回原字符串，格式不变；
//   - 命中时只删除对应成员，其余成员保持顺序，数字保持源文本；
//   - 无法安全处理（解析失败、嵌套过深）时，只要文本里出现相应字段名就整体隐藏。
func redactEmbeddedJSON(text string, depth int, inHeaders bool) string {
	var out strings.Builder
	for _, part := range splitEmbeddedText(text, depth) {
		switch part.kind {
		case proseText:
			out.WriteString(maskProse(part.text, inHeaders, nil))
		case unparsedText:
			out.WriteString(redactUnparsedJSON(part.text, inHeaders))
		default:
			redacted, changed := redactEmbeddedValue(part.value, depth, inHeaders)
			if !changed {
				out.WriteString(part.text)
				continue
			}
			var buffer bytes.Buffer
			writeEmbeddedValue(&buffer, redacted)
			out.Write(buffer.Bytes())
		}
	}
	return out.String()
}

type textKind int

const (
	proseText textKind = iota
	unparsedText
	parsedText
)

type textPart struct {
	kind  textKind
	text  string
	value any
}

func splitEmbeddedText(text string, depth int) []textPart {
	var parts []textPart
	for rest := text; rest != ""; {
		trimmed := strings.TrimLeftFunc(rest, isTextSpace)
		if !startsJSON(trimmed) {
			return append(parts, textPart{kind: proseText, text: rest})
		}
		end := balancedEnd(trimmed, 0, 0)
		if depth >= maxEmbeddedJSONDepth || end < 0 || continuesJSON(trimmed[end:]) {
			return append(parts, unparsedPart(rest, trimmed, depth))
		}
		value, err := parseEmbeddedJSON(trimmed[:end])
		if err != nil {
			return append(parts, unparsedPart(rest, trimmed, depth))
		}
		if lead := len(rest) - len(trimmed); lead > 0 {
			parts = append(parts, textPart{kind: proseText, text: rest[:lead]})
		}
		parts = append(parts, textPart{kind: parsedText, text: trimmed[:end], value: value})
		rest = trimmed[end:]
	}
	return parts
}

func unparsedPart(rest, trimmed string, depth int) textPart {
	if depth < maxEmbeddedJSONDepth && bracketTagPattern.MatchString(trimmed) {
		return textPart{kind: proseText, text: rest}
	}
	return textPart{kind: unparsedText, text: rest}
}

func continuesJSON(rest string) bool {
	rest = strings.TrimLeftFunc(rest, isTextSpace)
	return rest != "" && strings.IndexByte(":,]}", rest[0]) >= 0
}

func balancedEnd(text string, from, level int) int {
	depth, slashes := 0, 0
	var quote byte
	for i := from; i < len(text); i++ {
		char := text[i]
		if char == '\\' {
			slashes++
			continue
		}
		run := slashes
		slashes = 0
		switch {
		case (char == '"' || char == '\'') && run%(2*level+2) == level:
			if quote == 0 {
				quote = char
			} else if quote == char {
				quote = 0
				if depth == 0 {
					return i + 1
				}
			}
		case quote != 0:
		case char == '{' || char == '[':
			depth++
		case char == '}' || char == ']':
			depth--
			if depth <= 0 {
				return i + 1
			}
		}
	}
	return -1
}

func startsJSON(trimmed string) bool {
	return trimmed != "" && strings.IndexByte(`[{"`, trimmed[0]) >= 0
}

func redactUnparsedJSON(text string, inHeaders bool) string {
	decoded := decodeUnicodeEscapes(text)
	if namesIdentity(decoded) ||
		(inHeaders && namesTransportKey(decoded)) || namesTransportHeader(decoded) ||
		mentionsSourceIP(decoded) {
		return redactedText
	}
	return maskProse(text, inHeaders, nil)
}

func namesIdentity(decoded string) bool {
	named := false
	maskProseValues(decoded, identityInProse, func(string) { named = true }, nil, isIdentityValue)
	return named
}

func namesTransportHeader(decoded string) bool {
	checked := 0
	for _, region := range headerRegions(decoded) {
		if region.end <= checked {
			continue
		}
		end := region.end
		if !region.text {
			if braces := bracesEnd(decoded, region.start); braces < 0 {
				return namesTransportKey(decoded[region.start:])
			} else if braces > end {
				end = braces
			}
		}
		if namesTransportKey(decoded[region.start:end]) {
			return true
		}
		checked = end
	}
	return false
}

func bracesEnd(text string, from int) int {
	depth := 0
	for i := from; i < len(text); i++ {
		switch text[i] {
		case '{', '[':
			depth++
		case '}', ']':
			depth--
			if depth <= 0 {
				return i + 1
			}
		}
	}
	return -1
}

type headerRegion struct {
	start, end int
	text       bool
}

func headerRegions(text string) []headerRegion {
	var regions []headerRegion
	for offset := 0; ; {
		match := headerContainerValue.FindStringSubmatchIndex(text[offset:])
		if match == nil {
			return regions
		}
		region := headerRegion{start: offset + match[1]}
		offset = region.start
		opening := strings.TrimLeft(text[region.start:], `\`)
		if opening == "" || strings.IndexByte("{[\"'", opening[0]) < 0 {
			continue
		}
		region.text = opening[0] == '"' || opening[0] == '\''
		region.end = balancedEnd(text, region.start, match[3]-match[2])
		if region.end < 0 {
			region.end = len(text)
		}
		regions = append(regions, region)
		offset = region.end
	}
}

func maskHeaderLines(text string, inHeaders bool, found func(string)) string {
	if inHeaders {
		return maskProseValues(text, headerLinePattern, found, nil, nil)
	}
	var out strings.Builder
	copied := 0
	for _, region := range headerRegions(text) {
		if !region.text {
			continue
		}
		content := strings.TrimLeft(text[region.start:region.end], `\`)[1:]
		start := region.end - len(content)
		content = strings.TrimRight(strings.TrimRight(content, `"'`), `\`)
		out.WriteString(text[copied:start])
		out.WriteString(maskProseValues(content, headerLinePattern, found, nil, nil))
		copied = start + len(content)
	}
	if copied == 0 {
		return text
	}
	out.WriteString(text[copied:])
	return out.String()
}

func maskProse(text string, inHeaders bool, found func(string)) string {
	text = maskHeaderLines(text, inHeaders, found)
	text = maskProseValues(text, cgiLinePattern, found, func(field proseField) bool {
		_, _, cgi := credentialHeader(field.key)
		return cgi
	}, nil)
	quoted := inHeaderRegion(headerRegions(text), nil)
	text = maskProseValues(text, quotedHeaderLine, found, func(field proseField) bool { return inHeaders || quoted(field) }, nil)
	text = maskProseValues(text, printedHeader, found, func(field proseField) bool {
		name, _ := headerName(field.key)
		_, _, cgi := credentialHeader(field.key)
		return inHeaders || cgi || name == endpointTokenHeader
	}, nil)
	text = maskProseValues(text, endpointTokenInProse, found, func(field proseField) bool {
		startsLine := field.prefix == "" || strings.ContainsAny(field.prefix[len(field.prefix)-1:], "\r\n") || escapedBreak.MatchString(field.prefix)
		return !isQuotedKey(field) && strings.Contains(field.separator, ":") && (startsLine || !strings.HasSuffix(field.separator, ":"))
	}, nil)
	inMapRegion := func(region headerRegion, field proseField) bool {
		return region.text || isQuotedKey(field)
	}
	inRegion := inHeaderRegion(headerRegions(text), inMapRegion)
	text = maskProseValues(text, listedEntryPattern, found, func(field proseField) bool { return inHeaders || inRegion(field) }, isListedValue)
	inRegion = inHeaderRegion(headerRegions(text), inMapRegion)
	text = maskProseValues(text, mapEntryPattern, found, func(field proseField) bool { return inHeaders || inRegion(field) }, nil)
	inRegion = inHeaderRegion(headerRegions(text), inMapRegion)
	text = maskProseValues(text, platformValueInProse, found, func(field proseField) bool {
		name, _ := headerName(field.key)
		_, _, cgi := credentialHeader(field.key)
		return name == endpointTokenHeader || (cgi && isQuotedKey(field)) || ((inHeaders || inRegion(field)) && isHeaderNotation(field))
	}, func(field proseField) bool { return !isQuotedKey(field) || !literalValue.MatchString(field.value) })
	text = maskProseValues(text, identityInProse, found, nil, isIdentityValue)
	return maskProseValues(text, addressValueInProse, found, nil, func(field proseField) bool {
		name, _ := headerName(field.key)
		return name != "" && !continuesWord(field.after) && (isSourceAddress(name, field.value) || isSourceAddress(name, proseValueText(field.value)))
	})
}

func inHeaderRegion(regions []headerRegion, accept func(headerRegion, proseField) bool) func(proseField) bool {
	return func(field proseField) bool {
		for len(regions) > 0 && regions[0].end <= field.start {
			regions = regions[1:]
		}
		return len(regions) > 0 && field.start >= regions[0].start && (accept == nil || accept(regions[0], field))
	}
}

func isQuotedKey(field proseField) bool {
	return strings.ContainsAny(field.prefix, `"'`) && strings.ContainsAny(field.separator, `"'`)
}

// 平台注入的身份是 UUID、ps1_ 作用域或 openlinker-cloud，都含数字或连字符；其余写法是列名、变量或类型。
func isIdentityValue(field proseField) bool {
	if !strings.ContainsAny(proseValueText(field.value), "0123456789-") {
		return false
	}
	return quotedOrList.MatchString(field.value) ||
		!(identityExpression.MatchString(field.value) || strings.HasPrefix(field.after, "(") ||
			(strings.HasPrefix(field.after, ">") && strings.HasSuffix(field.value, "-")))
}

func isListedValue(field proseField) bool {
	if strings.IndexByte("[(,", field.prefix[0]) < 0 {
		return strings.Contains(field.separator, ":")
	}
	return !strings.Contains(field.separator, ":") && pairEnd.MatchString(field.after)
}

func isNestedKey(field proseField) bool {
	return strings.ContainsAny(field.separator, "\r\n") && nestedKeyPattern.MatchString(field.value)
}

func continuesWord(after string) bool {
	return after != "" && (after[0] == '-' || after[0] == '_' || after[0] >= '0' && after[0] <= '9' ||
		after[0] >= 'a' && after[0] <= 'z' || after[0] >= 'A' && after[0] <= 'Z')
}

func proseValueText(value string) string {
	text := value
	if list := goListValuePattern.FindStringSubmatch(value); list != nil {
		text = list[1]
	} else if strings.HasPrefix(value, "[") {
		text = strings.TrimSuffix(value[1:], "]")
	} else {
		text = strings.TrimPrefix(text, "b")
		if text == value || strings.IndexAny(text, `"'`) != 0 {
			return proseWrapping.Replace(value)
		}
	}
	text = proseWrapping.Replace(text)
	if text == "" || strings.HasPrefix(value, "[") {
		return proseListSpace.ReplaceAllString(strings.TrimFunc(text, isTextSpace), ",")
	}
	return text
}

type proseField struct {
	start                                int
	prefix, key, separator, value, after string
}

func maskProseValues(
	text string, pattern prosePattern, found func(string),
	inScope, sensitive func(proseField) bool,
) string {
	var out strings.Builder
	copied, offset := 0, 0
	for {
		match := pattern.field.FindStringSubmatchIndex(text[offset:])
		if match == nil {
			break
		}
		part := func(group int) string { return text[offset+match[2*group] : offset+match[2*group+1]] }
		start := offset + match[1]
		field := proseField{start: start, prefix: part(1), key: part(2), separator: part(3)}
		if !isOrdinaryHeader(field.key) && (inScope == nil || inScope(field)) {
			field.value = pattern.valueOf(text, field)
			field.after = text[start+len(field.value):]
		}
		value := field.value
		if value == "" || value == redactedText || isNestedKey(field) || (sensitive != nil && !sensitive(field)) {
			offset = start - 1
			continue
		}
		if found != nil {
			found(proseValueText(value))
		}
		opening, closing := proseQuotes(value)
		out.WriteString(text[copied:start])
		out.WriteString(opening + redactedText + closing)
		copied, offset = start+len(value), start+len(value)
	}
	if copied == 0 {
		return text
	}
	out.WriteString(text[copied:])
	return out.String()
}

func proseQuotes(value string) (string, string) {
	opening := proseOpening.FindString(value)
	if opening == "" {
		return "", ""
	}
	quote := opening[len(opening)-1:]
	if opening[0] != '\\' && len(value) > len(opening) && strings.HasSuffix(value, quote) {
		return opening, quote
	}
	return opening, ""
}

func mentionsSourceIP(decoded string) bool {
	for _, match := range sourceAddressInRaw.FindAllStringSubmatch(decoded, -1) {
		if isIPList(match[1]) {
			return true
		}
	}
	return false
}

// 结果只用于识别，不用于展示：键名可能写成 principal_scope_id，
// 嵌套 JSON 字符串里还会叠加多层反斜杠，所以先折叠反斜杠再展开 \uXXXX。
func decodeUnicodeEscapes(text string) string {
	current := backslashRunPattern.ReplaceAllString(text, `\`)
	for pass := 0; pass < maxEmbeddedJSONDepth+1; pass++ {
		next := unicodeEscapePattern.ReplaceAllStringFunc(current, func(escape string) string {
			code, err := strconv.ParseUint(escape[2:], 16, 32)
			if err != nil {
				return escape
			}
			return string(rune(code))
		})
		next = backslashRunPattern.ReplaceAllString(next, `\`)
		next = escapedSpaceInRaw.ReplaceAllString(next, " ")
		if next == current {
			break
		}
		current = next
	}
	return current
}

// embeddedObject 保留成员顺序和重复键，改写后的文本除被删成员外与原文语义一致。
type embeddedObject []embeddedMember

type embeddedMember struct {
	key   string
	value any
}

func parseEmbeddedJSON(text string) (any, error) {
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.UseNumber()
	value, err := parseEmbeddedValue(decoder, 0)
	if err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errMalformedEmbedded
	}
	return value, nil
}

func parseEmbeddedValue(decoder *json.Decoder, nesting int) (any, error) {
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	delim, isDelim := token.(json.Delim)
	if !isDelim {
		return token, nil
	}
	if nesting >= maxEmbeddedJSONNesting {
		return nil, errMalformedEmbedded
	}
	if delim == '[' {
		items := []any{}
		for decoder.More() {
			item, err := parseEmbeddedValue(decoder, nesting+1)
			if err != nil {
				return nil, err
			}
			items = append(items, item)
		}
		_, err := decoder.Token()
		return items, err
	}
	object := embeddedObject{}
	for decoder.More() {
		keyToken, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		key, ok := keyToken.(string)
		if !ok {
			return nil, errMalformedEmbedded
		}
		value, err := parseEmbeddedValue(decoder, nesting+1)
		if err != nil {
			return nil, err
		}
		object = append(object, embeddedMember{key: key, value: value})
	}
	_, err = decoder.Token()
	return object, err
}

func redactEmbeddedValue(value any, depth int, inHeaders bool) (any, bool) {
	switch typed := value.(type) {
	case string:
		redacted := redactEmbeddedJSON(typed, depth+1, inHeaders)
		return redacted, redacted != typed
	case []any:
		changed := false
		out := make([]any, 0, len(typed))
		for _, item := range typed {
			if inHeaders && isRedactedEntry(item) {
				changed = true
				continue
			}
			redacted, itemChanged := redactEmbeddedValue(item, depth, inHeaders)
			out = append(out, redacted)
			changed = changed || itemChanged
		}
		return out, changed
	case embeddedObject:
		changed := false
		out := make(embeddedObject, 0, len(typed))
		for _, member := range typed {
			if isRedactedMember(member.key, member.value, inHeaders) {
				changed = true
				continue
			}
			redacted, memberChanged := redactEmbeddedValue(member.value, depth, inHeaders || isHeaderContainer(member.key))
			changed = changed || memberChanged
			out = append(out, embeddedMember{key: member.key, value: redacted})
		}
		return out, changed
	default:
		return value, false
	}
}

func writeEmbeddedValue(buffer *bytes.Buffer, value any) {
	switch typed := value.(type) {
	case embeddedObject:
		buffer.WriteByte('{')
		for i, member := range typed {
			if i > 0 {
				buffer.WriteByte(',')
			}
			writeEmbeddedString(buffer, member.key)
			buffer.WriteByte(':')
			writeEmbeddedValue(buffer, member.value)
		}
		buffer.WriteByte('}')
	case []any:
		buffer.WriteByte('[')
		for i, item := range typed {
			if i > 0 {
				buffer.WriteByte(',')
			}
			writeEmbeddedValue(buffer, item)
		}
		buffer.WriteByte(']')
	case string:
		writeEmbeddedString(buffer, typed)
	case json.Number:
		buffer.WriteString(typed.String())
	case bool:
		buffer.WriteString(strconv.FormatBool(typed))
	default:
		buffer.WriteString("null")
	}
}

func writeEmbeddedString(buffer *bytes.Buffer, text string) {
	encoder := json.NewEncoder(buffer)
	encoder.SetEscapeHTML(false)
	// 字符串编码不会失败；Encode 末尾带换行，写完去掉。
	_ = encoder.Encode(text)
	buffer.Truncate(buffer.Len() - 1)
}

func collectRedactedValues(value any, depth int, inHeaders bool, add func(any)) {
	member := func(key string, item any) {
		if isRedactedMember(key, item, inHeaders) {
			if !isSchemaDeclaration(item) {
				collectLeafValues(item, add)
			}
			return
		}
		collectRedactedValues(item, depth, inHeaders || isHeaderContainer(key), add)
	}
	switch typed := value.(type) {
	case map[string]any:
		for key, item := range typed {
			member(key, item)
		}
	case embeddedObject:
		for _, item := range typed {
			member(item.key, item.value)
		}
	case []any:
		for _, item := range typed {
			if inHeaders && isRedactedEntry(item) {
				_, header, _ := headerEntry(item)
				collectLeafValues(header, add)
				continue
			}
			collectRedactedValues(item, depth, inHeaders, add)
		}
	case string:
		for _, part := range splitEmbeddedText(typed, depth) {
			switch {
			case part.kind == parsedText:
				collectRedactedValues(part.value, depth+1, inHeaders, add)
			case part.kind == unparsedText && redactUnparsedJSON(part.text, inHeaders) == redactedText:
				add(part.text)
			default:
				maskProse(part.text, inHeaders, func(value string) { collectLeafValues(value, add) })
			}
		}
	}
}

func collectLeafValues(value any, add func(any)) {
	switch typed := value.(type) {
	case string:
		add(typed)
		for _, part := range strings.Split(typed, ",") {
			part = strings.TrimFunc(part, isTextSpace)
			if len(part) >= minMaskedSecretLength || isIPList(part) {
				add(part)
			}
		}
	case []any:
		for _, item := range typed {
			collectLeafValues(item, add)
		}
	case map[string]any:
		for _, item := range typed {
			collectLeafValues(item, add)
		}
	case embeddedObject:
		for _, item := range typed {
			collectLeafValues(item.value, add)
		}
	case float64, json.Number:
		add(typed)
	}
}
