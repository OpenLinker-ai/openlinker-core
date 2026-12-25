package webhook

import (
	"bytes"
	"encoding/json"
	"reflect"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runoutput"
)

func projectStoredCallback(projection runoutput.Projection, eventType string, stored []byte) ([]byte, error) {
	if !projection.Active() {
		return stored, nil
	}
	var envelope map[string]interface{}
	decoder := json.NewDecoder(bytes.NewReader(stored))
	decoder.UseNumber()
	if err := decoder.Decode(&envelope); err != nil {
		filtered, _ := projection.JSON(stored)
		return filtered, nil
	}
	var rewritten, redacted bool
	if update, ok := envelope["statusUpdate"].(map[string]interface{}); ok {
		rewritten, redacted = projectStoredStatusUpdate(projection, eventType, update)
	} else if payload, ok := envelope["payload"].(map[string]interface{}); ok {
		envelope["payload"], rewritten, redacted = projectStoredEventPayload(projection, eventType, payload)
		if redacted {
			envelope["output_redacted"] = true
		}
	} else {
		filtered, _ := projection.JSON(stored)
		return filtered, nil
	}
	if !rewritten {
		return stored, nil
	}
	return json.Marshal(envelope)
}

func projectStoredEventPayload(projection runoutput.Projection, eventType string, payload map[string]interface{}) (map[string]interface{}, bool, bool) {
	filtered, redacted := projection.EventPayload(eventType, payload)
	return filtered, !reflect.DeepEqual(filtered, payload), redacted
}

func projectStoredStatusUpdate(projection runoutput.Projection, eventType string, update map[string]interface{}) (bool, bool) {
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
	mask(update, "contextId", projection.Token)
	status, _ := update["status"].(map[string]interface{})
	message, _ := status["message"].(map[string]interface{})
	parts, _ := message["parts"].([]interface{})
	for _, item := range parts {
		if part, ok := item.(map[string]interface{}); ok {
			mask(part, "text", projection.Text)
		}
	}
	metadata, _ := update["metadata"].(map[string]interface{})
	if body, ok := metadata["openlinker_original_body"].(map[string]interface{}); ok {
		filtered, bodyRewritten, bodyRedacted := projectStoredEventPayload(projection, eventType, body)
		metadata["openlinker_original_body"] = filtered
		rewritten = rewritten || bodyRewritten
		redacted = redacted || bodyRedacted
	}
	if redacted && metadata != nil {
		metadata["openlinker_output_redacted"] = true
	}
	return rewritten, redacted
}
