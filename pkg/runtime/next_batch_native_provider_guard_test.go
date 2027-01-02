package runtime_test

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNextNativeProviderEvidence(t *testing.T) {
	for _, provider := range []string{"codex", "claude"} {
		t.Run(provider, func(t *testing.T) {
			path, model, system, input, kind := "/v1/responses", "gpt-5.4", "instructions", "input", "input_text"
			if provider == "claude" {
				path, model, system, input, kind = "/v1/messages", "claude-sonnet-4-6", "system", "messages", "text"
			}
			marker := "VERIFIED_ORIGINAL_" + strings.ToUpper(provider) + "_INSTRUCTIONS_6"
			build := func() batchBody {
				b := batchBody{"model": model, system: "system " + marker, input: []any{batchBody{"role": "user", "content": []any{batchBody{"type": kind, "text": " exact\n原文 "}}}}, "stream": false}
				if provider == "codex" {
					b["store"] = false
				} else {
					b["max_tokens"] = 200
				}
				return b
			}
			attempt := func(route, body string) (*nativeTestTurn, bool, *httptest.ResponseRecorder) {
				req := httptest.NewRequest("POST", "http://127.0.0.1:9010"+route, strings.NewReader(body))
				req.RemoteAddr = "127.0.0.1:12980"
				req.Header.Set("Content-Type", "application/json; charset=utf-8")
				rec := httptest.NewRecorder()
				turn, ok := readNativeTurn(t, rec, req, provider)
				return turn, ok, rec
			}
			encode := func(body batchBody) string {
				raw, err := json.Marshal(body)
				require.NoError(t, err)
				return string(raw)
			}
			body := build()
			for _, flat := range []bool{false, true} {
				if flat {
					body[input].([]any)[0].(batchBody)["content"] = " exact\n原文 "
				}
				turn, ok, rec := attempt(path, encode(body))
				require.True(t, ok)
				require.Equal(t, " exact\n原文 ", turn.input)
				turn.respond(rec, "accepted", true)
				require.Equal(t, 200, rec.Code)
				require.Contains(t, rec.Body.String(), "accepted")
				require.NotContains(t, rec.Body.String(), marker)
				require.NotContains(t, rec.Body.String(), "原文")
				var out batchBody
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
				if provider == "codex" {
					require.Equal(t, "completed", out["status"])
					require.Equal(t, "output_text", out["output"].([]any)[0].(batchBody)["content"].([]any)[0].(batchBody)["type"])
				} else {
					require.Equal(t, "end_turn", out["stop_reason"])
					require.Equal(t, "assistant", out["role"])
					require.Equal(t, "text", out["content"].([]any)[0].(batchBody)["type"])
				}
			}
			for label, mutate := range map[string]func(batchBody){
				"no_instructions":      func(b batchBody) { delete(b, system) },
				"instructions_in_body": func(b batchBody) { b[system] = "no original"; b[input].([]any)[0].(batchBody)["content"] = marker },
				"mixed_instructions": func(b batchBody) {
					b[system] = "VERIFIED_ORIGINAL_CLAUDE_INSTRUCTIONS_6 VERIFIED_ORIGINAL_CODEX_INSTRUCTIONS_6"
				},
				"wrong_model": func(b batchBody) { b["model"] = "isolated-test" },
				"tools":       func(b batchBody) { b["tools"] = []any{} },
				"session":     func(b batchBody) { b["metadata"] = batchBody{"user_id": "old"} },
				"previous":    func(b batchBody) { b["previous_response_id"] = "old" },
				"store":       func(b batchBody) { b["store"] = true },
				"stream":      func(b batchBody) { b["stream"] = true },
				"bad_role":    func(b batchBody) { b[input].([]any)[0].(batchBody)["role"] = "assistant" },
				"extra_role":  func(b batchBody) { b[input] = append(b[input].([]any), batchBody{"role": "user", "content": "other"}) },
				"empty":       func(b batchBody) { b[input].([]any)[0].(batchBody)["content"] = "  " },
				"hidden":      func(b batchBody) { b[input].([]any)[0].(batchBody)["metadata"] = batchBody{} },
				"tool_part": func(b batchBody) {
					b[input].([]any)[0].(batchBody)["content"].([]any)[0].(batchBody)["type"] = "tool_result"
				},
			} {
				t.Run(label, func(t *testing.T) {
					b := build()
					mutate(b)
					turn, ok, rec := attempt(path, encode(b))
					require.False(t, ok)
					require.Nil(t, turn)
					require.Equal(t, 400, rec.Code)
				})
			}
			for _, route := range []string{"/v1/chat/completions", path + "?cache=1", "/v1/models/isolated-test"} {
				_, ok, rec := attempt(route, encode(body))
				require.False(t, ok)
				require.GreaterOrEqual(t, rec.Code, 400)
			}
			raw := encode(body)
			for _, wrong := range []string{raw + raw, "{\"model\":\"other\"," + raw[1:], "null"} {
				_, ok, _ := attempt(path, wrong)
				require.False(t, ok)
			}
		})
	}
}
