package agentpresence

const WaitingReasonKey = "waiting_reason"

const (
	EventDispatchPending        = "run.dispatch.pending"
	EventDispatchWaitingRuntime = "run.dispatch.waiting_runtime"
)

func CarriesWaitingReason(eventType string) bool {
	return eventType == EventDispatchPending || eventType == EventDispatchWaitingRuntime
}

func HidesWaitingReason(enabled bool, eventType string) bool {
	return !enabled && CarriesWaitingReason(eventType)
}

func HideWaitingReason(enabled bool, eventType string, payload map[string]any) bool {
	if !HidesWaitingReason(enabled, eventType) {
		return false
	}
	if _, recorded := payload[WaitingReasonKey]; !recorded {
		return false
	}
	delete(payload, WaitingReasonKey)
	return true
}
