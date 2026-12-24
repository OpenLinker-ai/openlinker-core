package webhook

import (
	"encoding/json"

	"github.com/OpenLinker-ai/openlinker-core/pkg/agentpresence"
)

func (s *Service) visibleTaskCallbackPayload(payload TaskCallbackPayload) TaskCallbackPayload {
	agentpresence.HideWaitingReason(s.agentPresenceEnabled, payload.EventType, payload.Payload)
	return payload
}

func (s *Service) visibleDeliveryBody(eventType string, body []byte) []byte {
	if !agentpresence.HidesWaitingReason(s.agentPresenceEnabled, eventType) {
		return body
	}
	var document map[string]any
	if err := json.Unmarshal(body, &document); err != nil {
		return body
	}
	hidden := false
	if payload, ok := document["payload"].(map[string]any); ok {
		hidden = agentpresence.HideWaitingReason(false, eventType, payload) || hidden
	}
	if update, ok := document["statusUpdate"].(map[string]any); ok {
		if metadata, ok := update["metadata"].(map[string]any); ok {
			if original, ok := metadata["openlinker_original_body"].(map[string]any); ok {
				hidden = agentpresence.HideWaitingReason(false, eventType, original) || hidden
			}
		}
	}
	if !hidden {
		return body
	}
	visible, err := json.Marshal(document)
	if err != nil {
		return body
	}
	return visible
}
