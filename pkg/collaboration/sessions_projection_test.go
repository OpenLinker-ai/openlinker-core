package collaboration

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSessionProjectionOnlyReturnsExplicitPublicFields(t *testing.T) {
	token := "olatt_" + strings.Repeat("x", 40)
	link := "https://example.test/api/v1/attachments/" + token
	for _, tc := range []struct {
		kind    string
		payload map[string]any
		visible string
		text    any
	}{
		{"run.message.delta", map[string]any{"text": "ready", "extra": "private", "command": "private", "arguments": []string{"private"}}, "message", "ready"},
		{"run.message.delta", map[string]any{"role": "tool", "text": "private", "arguments": "private"}, "", nil},
		{"run.message.delta", map[string]any{"role": "system", "text": "private"}, "", nil},
		{"run.message.delta", map[string]any{"text": map[string]any{"prompt": "private"}}, "", nil},
		{"run.message.delta", map[string]any{"text": link}, "", nil},
		{"run.progress.changed", map[string]any{"stage": "private", "text": "private", "command": "private"}, "progress", nil},
		{"run.tool.delta", map[string]any{"tool": "private", "command": "private", "output": "private", "args": "private"}, "tool", nil},
		{"run.child.created", map[string]any{"child_run_id": "private", "reason": "private"}, "delegated", nil},
		{"run.interaction.requested", map[string]any{"prompt": "private", "text": "private", "credential_owner": "private"}, "waiting", nil},
		{"run.interaction.answered", map[string]any{"answer": "private", "decision": "private"}, "processed", nil},
		{"run.interaction.custom", map[string]any{"answer": "private"}, "", nil},
		{"run.created", map[string]any{"user_id": "private", "a2a_context": "private"}, "", nil},
		{"run.artifact.delta", map[string]any{"data": "private", "file_uri": link}, "", nil},
		{"run.debug", map[string]any{"text": "private"}, "", nil},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			got := sessionPublicEvent(tc.kind, tc.payload)
			if tc.visible == "" {
				require.Nil(t, got)
				return
			}
			require.Equal(t, map[string]any{"kind": tc.visible, "text": tc.text}, got)
			blob, err := json.Marshal(got)
			require.NoError(t, err)
			require.NotContains(t, string(blob), "private")
			require.NotContains(t, string(blob), token)
		})
	}
}

func TestSessionTextDoesNotSerializeOpaquePayloadsOrCapabilities(t *testing.T) {
	for _, tc := range []struct {
		raw  map[string]any
		want any
	}{
		{map[string]any{"message": "  exact  ", "tool": "private"}, "  exact  "},
		{map[string]any{"answer": "yes", "extra": "private"}, "yes"},
		{map[string]any{"content": map[string]string{"text": "private"}}, nil},
		{map[string]any{"question": "private", "params": map[string]string{"secret": "private"}}, nil},
		{map[string]any{"tool_calls": []any{1}, "arguments": "private"}, nil},
		{map[string]any{"message": "view https://core.test/api/v1/attachments/opaque"}, nil},
		{map[string]any{"text": "link to /api%2fv1%2fattachments%2fprivate"}, nil},
		{map[string]any{"content": "https://core.test/api/v1/%61ttachments/private"}, nil},
		{map[string]any{"text": "https://core.test/API/V1/ATTACHMENTS/private"}, nil},
		{map[string]any{"text": "https://core.test/api/v1/attachments/private", "message": "fallback private"}, nil},
		{map[string]any{"text": "\u0000private"}, nil},
	} {
		require.Equal(t, tc.want, sessionPublicText(tc.raw))
	}
}

func TestSessionPlainInputEnforcesBoundedTextAndNothingElse(t *testing.T) {
	member := "86054b82-5981-48cf-95d9-314eefb243e5"
	for _, raw := range []map[string]any{
		{"member_id": member, "text": "hello", "attachment": "x"},
		{"member_id": member, "text": "hello", "files": []any{}},
		{"member_id": member, "text": "hello", "input": map[string]any{}},
		{"member_id": member, "text": "hello", "params": nil},
		{"member_id": member, "text": "hello", "delegation": true},
		{"member_id": member, "text": "hello", "permission": "approve"},
		{"member_id": member, "text": "hello", "actor_id": member},
		{"member_id": member, "text": " \r\n"},
		{"member_id": member, "text": "a\x00b"},
		{"member_id": member, "text": strings.Repeat("甲", 4001)},
		{"member_id": member, "text": "see https://example.test/api/v1/attachments/token"},
		{"member_id": member, "text": []any{"hello"}},
		{"member_id": member},
		{"text": "missing member"},
		{"member_id": "bad", "text": "hello"},
	} {
		_, _, ok := sessionProposalInput(raw)
		require.False(t, ok)
	}
	for _, message := range []string{" 原样\n确认 ", strings.Repeat("甲", 4000), "{\"tool\":\"plain text\"}"} {
		text, id, ok := sessionProposalInput(map[string]any{"member_id": member, "text": message})
		require.True(t, ok)
		require.Equal(t, message, text)
		require.Equal(t, member, id)
	}
}
