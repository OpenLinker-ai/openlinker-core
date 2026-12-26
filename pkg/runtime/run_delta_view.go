package runtime

import (
	"cmp"
	"maps"
	"slices"
	"strings"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runoutput"
)

const (
	messageDeltaEvent  = "run.message.delta"
	artifactDeltaEvent = "run.artifact.delta"
	statusChangedEvent = "run.status.changed"
)

// deltaSlot 指向一条流式记录里的一段文本。part 为 -1 时是 key 字段本身，否则是 parts 里的一项。
type deltaSlot struct {
	kind     string
	sequence int32
	key      string
	part     int
}

type deltaStream struct {
	slots    []deltaSlot
	pieces   map[deltaSlot]string
	restarts map[int32]bool
}

// deltaStreams 把依次相连的片段归到一起：同一条消息或同一个产物的同一个字段。
type deltaStreams map[string]*deltaStream

func (d deltaStreams) add(kind string, sequence int32, payload map[string]any) {
	owner := ""
	restarts := false
	if kind == artifactDeltaEvent {
		draft := artifactDeltaDraftFromPayload(payload)
		owner, restarts = draft.SourceArtifactID, !draft.Append
	} else {
		// 消息记录与它的事件内容相同，事件被清理后仍靠消息记录。
		kind = messageDeltaEvent
		owner = firstArtifactString(payload, "message_id", "messageId")
	}
	for _, text := range deltaTexts(payload) {
		slot := deltaSlot{kind: kind, sequence: sequence, key: text.key, part: text.part}
		name := strings.Join([]string{kind, owner, text.key}, "\x00")
		stream := d[name]
		if stream == nil {
			stream = &deltaStream{pieces: map[deltaSlot]string{}, restarts: map[int32]bool{}}
			d[name] = stream
		}
		if _, seen := stream.pieces[slot]; !seen {
			stream.slots = append(stream.slots, slot)
			stream.pieces[slot] = text.value
			stream.restarts[sequence] = restarts
		}
	}
}

type deltaText struct {
	key   string
	part  int
	value string
}

func deltaTexts(payload map[string]any) []deltaText {
	texts := []deltaText{}
	for _, key := range []string{"text", "content", "message", "delta", "summary", "query", "prompt"} {
		if value, ok := payload[key].(string); ok && value != "" {
			texts = append(texts, deltaText{key, -1, value})
		}
	}
	parts, _ := payload["parts"].([]any)
	for i, part := range parts {
		value, ok := part.(string)
		if object, isObject := part.(map[string]any); isObject {
			value, ok = object["text"].(string)
		}
		if ok && value != "" {
			texts = append(texts, deltaText{"parts", i, value})
		}
	}
	return texts
}

func (d *deltaStream) segments() [][]deltaSlot {
	slices.SortStableFunc(d.slots, func(left, right deltaSlot) int {
		return cmp.Or(cmp.Compare(left.sequence, right.sequence), cmp.Compare(left.part, right.part))
	})
	var segments [][]deltaSlot
	for i, slot := range d.slots {
		if i == 0 || (d.restarts[slot.sequence] && slot.sequence != d.slots[i-1].sequence) {
			segments = append(segments, nil)
		}
		segments[len(segments)-1] = append(segments[len(segments)-1], slot)
	}
	return segments
}

func (d *deltaStream) textsOf(segment []deltaSlot) []string {
	texts := make([]string, len(segment))
	for i, slot := range segment {
		texts[i] = d.pieces[slot]
	}
	return texts
}

func (d deltaStreams) texts() []string {
	var out []string
	for _, stream := range d {
		for _, segment := range stream.segments() {
			out = append(out, strings.Join(stream.textsOf(segment), ""))
		}
	}
	return out
}

func (d deltaStreams) shown(projection runoutput.Projection) map[deltaSlot]string {
	out := map[deltaSlot]string{}
	for _, stream := range d {
		for _, segment := range stream.segments() {
			for i, text := range projection.Pieces(stream.textsOf(segment)) {
				out[segment[i]] = text
			}
		}
	}
	return out
}

// showDelta 把已单独过滤的片段换成按整段文本过滤后的样子。
func (p RunProjection) showDelta(kind string, sequence int32, payload map[string]any) (map[string]any, bool) {
	changed := false
	var parts []any
	for _, text := range deltaTexts(payload) {
		shown, known := p.deltas[deltaSlot{kind: kind, sequence: sequence, key: text.key, part: text.part}]
		if !known || shown == text.value {
			continue
		}
		if !changed {
			payload, changed = maps.Clone(payload), true
		}
		if text.part < 0 {
			payload[text.key] = shown
			continue
		}
		if parts == nil {
			parts = slices.Clone(payload["parts"].([]any))
			payload["parts"] = parts
		}
		if object, ok := parts[text.part].(map[string]any); ok {
			object = maps.Clone(object)
			object["text"] = shown
			parts[text.part] = object
		} else {
			parts[text.part] = shown
		}
	}
	return payload, changed
}
