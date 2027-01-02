package collaboration

import (
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/OpenLinker-ai/openlinker-core/internal/sessiontext"
)

func sessionTextSafe(s string) bool {
	return sessiontext.Safe(s)
}

func sessionPlain(s string, max int) bool {
	return strings.TrimSpace(s) != "" && utf8.RuneCountInString(s) <= max && sessionTextSafe(s)
}

func sessionProposalInput(input map[string]any) (string, string, bool) {
	s, _ := input["text"].(string)
	member, _ := input["member_id"].(string)
	u, err := uuid.Parse(member)
	return s, member, len(input) == 2 && err == nil && u != uuid.Nil && u.String() == member && sessionPlain(s, 4000)
}

func sessionPublicText(raw map[string]any) any {
	for _, key := range []string{"text", "message", "answer", "content", "summary"} {
		if value, ok := raw[key]; ok {
			s, ok := value.(string)
			if ok && s != "" && sessionTextSafe(s) {
				return s
			}
			return nil
		}
	}
	return nil
}

func sessionPublicEvent(kind string, payload map[string]any) map[string]any {
	var label string
	var text any
	switch kind {
	case "run.message.delta":
		if role, set := payload["role"]; set && role != "assistant" && role != "agent" {
			return nil
		}
		text = sessionPublicText(map[string]any{"text": payload["text"]})
		if text == nil {
			return nil
		}
		label = "message"
	case "run.progress.changed", "run.status.changed":
		label = "progress"
	case "run.tool.delta":
		label = "tool"
	case "run.child.created":
		label = "delegated"
	case "run.child.completed":
		label = "delegation_finished"
	case "run.interaction.requested":
		label = "waiting"
	case "run.interaction.answered", "run.interaction.closed", "run.interaction.delivered":
		label = "processed"
	default:
		return nil
	}
	return map[string]any{"kind": label, "text": text}
}
