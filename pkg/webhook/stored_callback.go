package webhook

import (
	"bytes"
	"encoding/json"
	"math"
	"reflect"

	runtimepkg "github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func projectStoredCallback(projection runtimepkg.RunProjection, eventType string, stored []byte) ([]byte, error) {
	if !projection.Output.Active() {
		return stored, nil
	}
	var envelope map[string]interface{}
	decoder := json.NewDecoder(bytes.NewReader(stored))
	decoder.UseNumber()
	if err := decoder.Decode(&envelope); err != nil {
		filtered, _ := projection.Output.JSON(stored)
		return filtered, nil
	}
	var rewritten, redacted bool
	if update, ok := envelope["statusUpdate"].(map[string]interface{}); ok {
		rewritten, redacted = projectStoredStatusUpdate(projection, eventType, update)
	} else if payload, ok := envelope["payload"].(map[string]interface{}); ok {
		envelope["payload"], rewritten, redacted = projectStoredEventPayload(projection, eventType, envelope["sequence"], payload)
		if redacted {
			envelope["output_redacted"] = true
		}
	} else {
		filtered, _ := projection.Output.JSON(stored)
		return filtered, nil
	}
	if !rewritten {
		return stored, nil
	}
	return json.Marshal(envelope)
}

func projectStoredEventPayload(
	projection runtimepkg.RunProjection, eventType string, sequence interface{}, payload map[string]interface{},
) (map[string]interface{}, bool, bool) {
	var position int64
	if number, ok := sequence.(json.Number); ok {
		position, _ = number.Int64()
	}
	filtered, redacted := projection.Event(int32(min(max(position, 0), math.MaxInt32)), eventType, payload) // #nosec G115 -- bounded above.
	return filtered, !reflect.DeepEqual(filtered, payload), redacted
}

func projectStoredStatusUpdate(projection runtimepkg.RunProjection, eventType string, update map[string]interface{}) (bool, bool) {
	var rewritten, redacted bool
	mask := func(object map[string]interface{}, key string, project func(string) (string, bool)) {
		text, ok := object[key].(string)
		if !ok {
			return
		}
		if filtered, changed := project(text); changed {
			object[key] = filtered
			rewritten, redacted = true, true
		}
	}
	var derived, shown string
	metadata, _ := update["metadata"].(map[string]interface{})
	if body, ok := metadata["openlinker_original_body"].(map[string]interface{}); ok {
		filtered, bodyRewritten, bodyRedacted := projectStoredEventPayload(projection, eventType, metadata["openlinker_sequence"], body)
		metadata["openlinker_original_body"] = filtered
		field := taskCallbackMessageField(body)
		derived, shown = taskCallbackA2AMessage(eventType, body, field), taskCallbackA2AMessage(eventType, filtered, field)
		rewritten = rewritten || bodyRewritten
		redacted = redacted || bodyRedacted
	}
	mask(update, "contextId", func(contextID string) (string, bool) {
		_, hidden := projection.Output.Text(contextID)
		taskID, _ := update["taskId"].(string)
		return taskID, hidden
	})
	status, _ := update["status"].(map[string]interface{})
	message, _ := status["message"].(map[string]interface{})
	parts, _ := message["parts"].([]interface{})
	for _, item := range parts {
		if part, ok := item.(map[string]interface{}); ok {
			// 正文取自事件负载时跟随过滤后的负载，被拆开的值单看正文认不出来。
			mask(part, "text", func(text string) (string, bool) {
				if text == derived {
					return shown, shown != text
				}
				return projection.Output.Text(text)
			})
		}
	}
	if redacted && metadata != nil {
		metadata["openlinker_output_redacted"] = true
	}
	return rewritten, redacted
}
