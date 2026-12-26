package runoutput

import (
	"maps"
	"slices"
	"strings"
)

const partsKey = "parts"

func (p Projection) maskParts(value any) (any, bool) {
	parts, ok := value.([]any)
	if !ok || len(parts) < 2 {
		return value, false
	}
	places, pieces := []int{}, []string{}
	for i, part := range parts {
		if text, ok := partText(part); ok {
			places, pieces = append(places, i), append(pieces, text)
		}
	}
	joined := strings.Join(pieces, "")
	shown := p.secrets.maskText(joined)
	if len(pieces) < 2 || shown == joined {
		return value, false
	}
	alone := make([]string, len(pieces))
	for i, piece := range pieces {
		alone[i] = p.secrets.maskText(piece)
	}
	if strings.Join(alone, "") == shown {
		return value, false
	}
	out := slices.Clone(parts)
	for i, text := range spreadChange(pieces, alone, joined, shown) {
		out[places[i]] = withPartText(out[places[i]], text)
	}
	return out, true
}

func partText(part any) (string, bool) {
	switch typed := part.(type) {
	case string:
		return typed, true
	case map[string]any:
		text, ok := typed["text"].(string)
		return text, ok
	case embeddedObject:
		for _, member := range typed {
			if member.key == "text" {
				text, ok := member.value.(string)
				return text, ok
			}
		}
	}
	return "", false
}

func withPartText(part any, text string) any {
	switch typed := part.(type) {
	case map[string]any:
		typed = maps.Clone(typed)
		typed["text"] = text
		return typed
	case embeddedObject:
		typed = slices.Clone(typed)
		for i := range typed {
			if typed[i].key == "text" {
				typed[i].value = text
				break
			}
		}
		return typed
	default:
		return text
	}
}
