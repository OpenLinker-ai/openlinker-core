package runtime_test

import (
	"encoding/json"
	"net/http"
	"net/netip"
	"strings"
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

type nativeTestTurn struct {
	provider, model, input, instructions string
}

func readNativeTurn(t *testing.T, w http.ResponseWriter, r *http.Request, provider string) (*nativeTestTurn, bool) {
	t.Helper()
	turn, ok := parseNativeTurn(r, provider)
	if !ok {
		w.WriteHeader(http.StatusBadRequest)
		return nil, false
	}
	return turn, true
}

func parseNativeTurn(r *http.Request, provider string) (*nativeTestTurn, bool) {
	remote, err := netip.ParseAddrPort(r.RemoteAddr)
	if err != nil || !remote.Addr().IsLoopback() || r.Method != http.MethodPost || r.URL.RawQuery != "" || r.URL.ForceQuery || r.URL.RawPath != "" {
		return nil, false
	}
	path, model, system, messages, kind := "/v1/responses", "gpt-5.4", "instructions", "input", "input_text"
	if provider == "claude" {
		path, model, system, messages, kind = "/v1/messages", "claude-sonnet-4-6", "system", "messages", "text"
	} else if provider != "codex" {
		return nil, false
	}
	var body batchBody
	if r.URL.Path != path || !runtime.ReadNativeProviderFixture(r, &body) || body["model"] != model {
		return nil, false
	}
	if stream, has := body["stream"]; has {
		if stream != false {
			return nil, false
		}
		delete(body, "stream")
	}
	if len(body) != 4 {
		return nil, false
	}
	if provider == "codex" {
		if body["store"] != false {
			return nil, false
		}
	} else if limit, ok := body["max_tokens"].(float64); !ok || limit < 1 || limit != float64(int64(limit)) {
		return nil, false
	}
	marker := "VERIFIED_ORIGINAL_" + strings.ToUpper(provider) + "_INSTRUCTIONS_6"
	instructions, ok := body[system].(string)
	if !ok || strings.Count(instructions, marker) != 1 || strings.Count(instructions, "VERIFIED_ORIGINAL_") != 1 {
		return nil, false
	}
	items, ok := body[messages].([]any)
	if !ok || len(items) != 1 {
		return nil, false
	}
	item, ok := items[0].(batchBody)
	if !ok || len(item) != 2 || item["role"] != "user" {
		return nil, false
	}
	text, ok := item["content"].(string)
	if !ok {
		parts, ok := item["content"].([]any)
		if !ok || len(parts) != 1 {
			return nil, false
		}
		part, ok := parts[0].(batchBody)
		if !ok || len(part) != 2 || part["type"] != kind {
			return nil, false
		}
		text, _ = part["text"].(string)
	}
	if strings.TrimSpace(text) == "" || strings.Contains(text, "VERIFIED_ORIGINAL_") {
		return nil, false
	}
	return &nativeTestTurn{provider: provider, model: model, input: text, instructions: instructions}, true
}

func (turn *nativeTestTurn) respond(w http.ResponseWriter, text string, success bool) {
	w.Header().Set("Content-Type", "application/json")
	data := batchBody{"model": turn.model, "usage": batchBody{"input_tokens": 20, "output_tokens": 10}}
	if turn.provider == "codex" {
		data["id"], data["object"], data["status"] = "resp_local", "response", "completed"
		data["output"] = []batchBody{{"id": "msg_local", "type": "message", "status": "completed", "role": "assistant", "content": []batchBody{{"type": "output_text", "text": text, "annotations": []any{}}}}}
		if !success {
			data["status"] = "incomplete"
			data["incomplete_details"] = batchBody{"reason": "max_output_tokens"}
		}
	} else {
		data["id"], data["type"], data["role"] = "msg_local", "message", "assistant"
		data["content"] = []batchBody{{"type": "text", "text": text}}
		data["stop_reason"] = "end_turn"
		if !success {
			data["stop_reason"] = "max_tokens"
		}
	}
	_ = json.NewEncoder(w).Encode(data)
}
