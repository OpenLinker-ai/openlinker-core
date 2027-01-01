package runtime

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"unicode/utf8"
)

type invalidArtifactVisibility string

func invalidArtifactOutput(output map[string]any) bool {
	for _, v := range artifactItems(output) {
		item, _ := v.(map[string]any)
		if _, invalid := item["visibility"].(invalidArtifactVisibility); invalid {
			return true
		}
	}
	return false
}

func inspectRuntimeArtifactWire(raw []byte, target any) {
	switch v := target.(type) {
	case *RunEventMessage:
		fields, ok := artifactWireObject(raw)
		inspectEventArtifactWire(fields["payload"], v.Payload.EventType, v.Payload.Payload, ok)
	case *RunResultMessage:
		fields, ok := artifactWireObject(raw)
		inspectResultArtifactWire(fields["payload"], v.Payload.Output, ok)
	case *RunEventPayload:
		inspectEventArtifactWire(raw, v.EventType, v.Payload, true)
	case *RunResultPayload:
		inspectResultArtifactWire(raw, v.Output, true)
	}
}

func inspectEventArtifactWire(raw []byte, event string, payload map[string]any, valid bool) {
	if event != artifactDeltaType || payload == nil {
		return
	}
	fields, ok := artifactWireObject(raw)
	if !valid || !ok || !artifactWireItem(fields["payload"]) {
		invalidateArtifact(payload)
	}
}

func inspectResultArtifactWire(raw []byte, output map[string]any, valid bool) {
	if len(artifactItems(output)) == 0 {
		return
	}
	fields, ok := artifactWireObject(raw)
	inspectArtifactOutput(fields["output"], output, valid && ok)
}

func inspectEndpointArtifactWire(raw []byte, output map[string]any, events []AgentEvent) {
	if len(artifactItems(output)) == 0 && len(events) == 0 {
		return
	}
	fields, valid := artifactWireObject(raw)
	var wireEvents []json.RawMessage
	if len(events) > 0 && (json.Unmarshal(fields["events"], &wireEvents) != nil || len(wireEvents) != len(events)) {
		valid = false
	}
	for i, event := range events {
		if i >= len(wireEvents) {
			break
		}
		inspectEventArtifactWire(wireEvents[i], event.EventType, event.Payload, valid)
	}
	if !valid {
		invalidateEndpointArtifacts(output, events)
		return
	}
	if body, exists := fields["output"]; exists {
		raw = body
	}
	inspectArtifactOutput(raw, output, true)
}

func inspectArtifactOutput(raw []byte, output map[string]any, valid bool) {
	items := artifactItems(output)
	if len(items) == 0 {
		return
	}
	fields, ok := artifactWireObject(raw)
	one, hasOne := fields["artifact"]
	many, hasMany := fields["artifacts"]
	var wire []json.RawMessage
	if hasMany {
		if json.Unmarshal(many, &wire) != nil {
			valid = false
		}
	} else if hasOne {
		wire = []json.RawMessage{one}
	}
	valid = valid && ok && hasOne != hasMany && len(wire) == len(items)
	for i, item := range items {
		if m, ok := item.(map[string]any); ok && (!valid || !artifactWireItem(wire[i])) {
			invalidateArtifact(m)
		}
	}
}

func artifactWireObject(raw []byte) (map[string]json.RawMessage, bool) {
	d := json.NewDecoder(bytes.NewReader(raw))
	if first, err := d.Token(); err != nil || first != json.Delim('{') {
		return nil, false
	}
	fields := make(map[string]json.RawMessage)
	valid := true
	for d.More() {
		k, err := d.Token()
		key, ok := k.(string)
		if err != nil || !ok {
			return nil, false
		}
		if _, dup := fields[key]; dup {
			valid = false
		}
		var value json.RawMessage
		if d.Decode(&value) != nil {
			return nil, false
		}
		fields[key] = value
	}
	return fields, valid
}

func artifactWireItem(raw []byte) bool {
	if !utf8.Valid(raw) {
		return false
	}
	for i := 0; i < len(raw)-1; i++ {
		if raw[i] != '\\' {
			continue
		}
		i++
		if raw[i] != 'u' {
			continue
		}
		if i+4 >= len(raw) {
			return false
		}
		v, err := strconv.ParseUint(string(raw[i+1:i+5]), 16, 16)
		if err != nil || v == 0 || v >= 0xdc00 && v <= 0xdfff {
			return false
		}
		i += 4
		if v >= 0xd800 && v <= 0xdbff {
			if i+6 >= len(raw) || raw[i+1] != '\\' || raw[i+2] != 'u' {
				return false
			}
			low, err := strconv.ParseUint(string(raw[i+3:i+7]), 16, 16)
			if err != nil || low < 0xdc00 || low > 0xdfff {
				return false
			}
			i += 6
		}
	}
	fields, ok := artifactWireObject(raw)
	if !ok {
		return false
	}
	if content := fields["content"]; len(content) > 0 && content[0] == '{' {
		if _, ok := artifactWireObject(content); !ok {
			return false
		}
	}
	if parts, exists := fields["parts"]; exists {
		var list []json.RawMessage
		if json.Unmarshal(parts, &list) != nil {
			return false
		}
		for _, v := range list {
			if len(v) > 0 && v[0] == '{' {
				if _, ok := artifactWireObject(v); !ok {
					return false
				}
			}
		}
	}
	return true
}

func invalidateEndpointArtifacts(output map[string]any, events []AgentEvent) {
	for _, item := range artifactItems(output) {
		if raw, ok := item.(map[string]any); ok {
			invalidateArtifact(raw)
		}
	}
	for _, event := range events {
		if event.EventType == artifactDeltaType {
			invalidateArtifact(event.Payload)
		}
	}
}

func invalidateArtifact(raw map[string]any) {
	removeArtifactNUL(raw)
	if v, ok := raw["visibility"].(string); ok {
		raw["visibility"] = invalidArtifactVisibility(v)
	}
}

func removeArtifactNUL(v any) any {
	switch value := v.(type) {
	case string:
		return strings.ReplaceAll(value, "\x00", "\ufffd")
	case map[string]any:
		for k, child := range value {
			clean := strings.ReplaceAll(k, "\x00", "\ufffd")
			if clean != k {
				delete(value, k)
			}
			value[clean] = removeArtifactNUL(child)
		}
	case []any:
		for i, child := range value {
			value[i] = removeArtifactNUL(child)
		}
	}
	return v
}
