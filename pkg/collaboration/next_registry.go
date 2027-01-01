package collaboration

import (
	"context"
	"strings"

	"github.com/labstack/echo/v4"
)

type nextRule struct {
	action        *action
	template      string
	finish        bool
	input, result []string
	guard         func(*command, M) error
	preflight     []func(*command) error
	admission     func(*command) error
	issued        func(*command) error
}

func newRule(kind, feature, method, path, prefix string, first int, finish bool, input, result string) *nextRule {
	a := &action{kind: kind, feature: feature, method: method, status: first, prefix: prefix}
	parts := strings.Split(path, "/")
	for i, s := range parts {
		if !strings.HasPrefix(s, "{") {
			continue
		}
		name := strings.TrimSuffix(strings.TrimPrefix(s, "{"), "}")
		a.params = append(a.params, name)
		parts[i] = ":" + name
	}
	a.path = strings.Join(parts, "/")
	return &nextRule{action: a, template: path, finish: finish, input: strings.Fields(input), result: strings.Fields(result)}
}

var nextRules = map[string]*nextRule{
	"desk.snooze":          newRule("desk.snooze", "desk", "POST", "/desk/actions/{action_ref}/snooze", "D", 200, false, "until", "preference_version until"),
	"desk.resume":          newRule("desk.resume", "desk", "POST", "/desk/actions/{action_ref}/resume", "D", 200, true, "", "preference_version"),
	"desk.remind":          newRule("desk.remind", "desk", "POST", "/desk/actions/{action_ref}/remind", "D", 200, false, "recipient_ref", "recorded"),
	"desk.read":            newRule("desk.read", "desk", "POST", "/desk/notices/{notice_ref}/read", "N", 200, true, "", "recorded"),
	"tracking.preview":     newRule("tracking.preview", "tracking", "POST", "/items/{item_id}/check-previews", "J", 201, false, "connection_ref targets rule_ref", "preview_ref expires_at"),
	"tracking.create":      newRule("tracking.create", "tracking", "POST", "/items/{item_id}/check-groups", "J", 201, false, "preview_ref", "group_id revision"),
	"tracking.refresh":     newRule("tracking.refresh", "tracking", "POST", "/check-groups/{group_id}/refresh", "X", 200, true, "", "queued"),
	"tracking.acknowledge": newRule("tracking.acknowledge", "tracking", "POST", "/check-groups/{group_id}/acknowledge", "X", 200, false, "remind_at target_ref observation_ref", "revision"),
	"tracking.end":         newRule("tracking.end", "tracking", "POST", "/check-groups/{group_id}/end", "X", 200, true, "reason", "ended"),
	"regression.preview":   newRule("regression.preview", "regression", "POST", "/check-groups/{group_id}/execution-previews", "X", 201, false, "manifest_ref coordination expected_seq", "preview_ref expires_at"),
	"regression.start":     newRule("regression.start", "regression", "POST", "/check-groups/{group_id}/regressions", "X", 201, false, "manifest_ref preview_ref expected_seq", "run_ref seq"),
	"regression.stop":      newRule("regression.stop", "regression", "POST", "/check-groups/{group_id}/runs/{run_ref}/stop", "E", 200, true, "", "run_ref stop_state"),
	"required.policy":      newRule("required.policy", "required_checks", "POST", "/items/{item_id}/policy-previews", "J", 201, false, "connection_ref targets rule_ref provider_ref disclosure_ref publication coordination", "preview_ref expires_at"),
	"required.publish":     newRule("required.publish", "required_checks", "POST", "/items/{item_id}/publish", "J", 200, false, "preview_ref publication coordination", "item_id revision group_id"),
	"required.eligibility": newRule("required.eligibility", "required_checks", "POST", "/offers/{offer_id}/eligibility", "F", 201, false, "connection_ref", "eligibility_ref expires_at"),
	"required.take":        newRule("required.take", "required_checks", "POST", "/offers/{offer_id}/accept", "F", 200, false, "eligibility_ref acceptance", "item_id term_id"),
	"required.bind":        newRule("required.bind", "required_checks", "POST", "/check-groups/{group_id}/bind", "X", 200, false, "connection_ref eligibility_ref", "revision"),
	"required.recheck":     newRule("required.recheck", "required_checks", "POST", "/check-groups/{group_id}/eligibility", "X", 201, false, "connection_ref", "eligibility_ref expires_at"),
	"required.assembly":    newRule("required.assembly", "required_checks", "POST", "/items/{item_id}/assemblies", "J", 201, false, "draft proof_ref", "draft_id revision"),
	"required.edit":        newRule("required.edit", "required_checks", "PATCH", "/assemblies/{draft_id}", "A", 200, false, "draft proof_ref", "revision"),
	"required.consent":     newRule("required.consent", "required_checks", "POST", "/assemblies/{draft_id}/request-consent", "A", 200, false, "proof_ref", "revision"),
	"required.preview":     newRule("required.preview", "required_checks", "POST", "/items/{item_id}/previews", "J", 201, true, "draft proof_ref", "preview_id expires_at"),
	"required.submit":      newRule("required.submit", "required_checks", "POST", "/items/{item_id}/deliveries", "J", 201, true, "draft proof_ref preview_id confirmation", "delivery_id version receipt_ref"),
	"required.decide":      newRule("required.decide", "required_checks", "POST", "/items/{item_id}/reviews/{review_id}/decision", "J", 200, true, "base proof_ref decision", "outcome decision_ref"),
	"required.vote":        newRule("required.vote", "required_checks", "POST", "/items/{item_id}/rounds/{round_id}/votes", "V", 200, true, "base proof_ref decision", "recorded"),
	"snapshot.declare":     newRule("snapshot.declare", "snapshots", "POST", "/snapshot-sources/{source_ref}/declarations", "T", 201, false, "source_version statement_ref", "declaration_ref revision expires_at"),
	"snapshot.undeclare":   newRule("snapshot.undeclare", "snapshots", "POST", "/snapshot-declarations/{declaration_ref}/revoke", "T", 200, true, "", "closed"),
	"snapshot.issue":       newRule("snapshot.issue", "snapshots", "POST", "/snapshot-invitations", "", 201, false, "expires_at", "invitation_id"),
	"snapshot.apply":       newRule("snapshot.apply", "snapshots", "POST", "/snapshot-invitations/apply", "", 200, false, "invitation_code", "application_ref"),
	"snapshot.withdraw":    newRule("snapshot.withdraw", "snapshots", "POST", "/snapshot-applications/{application_ref}/withdraw", "Y", 200, true, "", "closed"),
	"snapshot.close":       newRule("snapshot.close", "snapshots", "POST", "/snapshot-invitations/{invitation_id}/close", "Y", 200, true, "", "closed"),
	"snapshot.preview":     newRule("snapshot.preview", "snapshots", "POST", "/snapshot-previews", "", 201, false, "source_ref source_version selection mask application_ref expires_at", "preview_ref expires_at"),
	"snapshot.create":      newRule("snapshot.create", "snapshots", "POST", "/snapshots", "", 201, false, "preview_ref", "snapshot_id revision"),
	"snapshot.revoke":      newRule("snapshot.revoke", "snapshots", "POST", "/snapshots/{snapshot_id}/revoke", "Y", 200, true, "", "closed"),
	"snapshot.dismiss":     newRule("snapshot.dismiss", "snapshots", "POST", "/snapshots/{snapshot_id}/dismiss", "Y", 200, true, "", "dismissed"),
	"fresh.create":         newRule("fresh.create", "fresh_sessions", "POST", "/sessions/fresh", "", 201, false, "agent_ref isolation_ref", "session_id revision"),
	"fresh.seal":           newRule("fresh.seal", "fresh_sessions", "POST", "/sessions/{session_id}/seal-audience", "S", 200, false, "audience_ref", "revision"),
	"fresh.preview":        newRule("fresh.preview", "fresh_sessions", "POST", "/sessions/{session_id}/send-previews", "S", 201, false, "message origin_turn proposal_ref", "preview_ref expires_at"),
	"fresh.send":           newRule("fresh.send", "fresh_sessions", "POST", "/sessions/{session_id}/messages", "S", 201, false, "message origin_turn proposal_ref preview_ref", "turn_id session_id"),
	"proposal.reserve":     newRule("proposal.reserve", "proposal_files", "POST", "/sessions/{session_id}/proposal-uploads", "S", 201, false, "descriptor", "upload_id expires_at"),
	"proposal.chunk":       newRule("proposal.chunk", "proposal_files", "PUT", "/proposal-uploads/{upload_id}/chunks/{index}", "C", 200, false, "descriptor", "received"),
	"proposal.complete":    newRule("proposal.complete", "proposal_files", "POST", "/proposal-uploads/{upload_id}/complete", "U", 200, false, "digest", "file_ref"),
	"proposal.cancel":      newRule("proposal.cancel", "proposal_files", "POST", "/proposal-uploads/{upload_id}/cancel", "U", 200, true, "", "closed"),
	"proposal.create":      newRule("proposal.create", "proposal_files", "POST", "/sessions/{session_id}/file-proposals", "S", 201, false, "text file_refs audience_ref purpose", "proposal_id revision"),
	"proposal.withdraw":    newRule("proposal.withdraw", "proposal_files", "POST", "/sessions/{session_id}/file-proposals/{proposal_id}/withdraw", "Q", 200, true, "", "closed"),
	"proposal.decline":     newRule("proposal.decline", "proposal_files", "POST", "/sessions/{session_id}/file-proposals/{proposal_id}/decline", "Q", 200, true, "", "closed"),
	"proposal.preview":     newRule("proposal.preview", "proposal_files", "POST", "/sessions/{session_id}/file-proposals/{proposal_id}/previews", "Q", 201, false, "", "preview_ref expires_at"),
	"proposal.adopt":       newRule("proposal.adopt", "proposal_files", "POST", "/sessions/{session_id}/file-proposals/{proposal_id}/adopt", "Q", 201, false, "preview_ref", "turn_id session_id"),
	"annotation.anchor":    newRule("annotation.anchor", "annotations", "POST", "/items/{item_id}/deliveries/{delivery_id}/comments/{comment_id}/anchor", "C", 201, false, "selection acting_ref", "anchor_id"),
	"annotation.place":     newRule("annotation.place", "annotations", "POST", "/items/{item_id}/deliveries/{delivery_id}/annotations/{anchor_id}", "C", 200, false, "mapping_revision selection disposition acting_ref", "mapping_revision"),
	"device.subscribe":     newRule("device.subscribe", "push", "POST", "/devices", "", 201, false, "subscription consent_ref", "device_id revision"),
	"device.disable":       newRule("device.disable", "push", "POST", "/devices/{device_id}/disable", "Z", 200, true, "", "disabled"),
}

var (
	nextReads           []readEndpoint
	nextRoutes          []func(*Handler, *echo.Group, echo.MiddlewareFunc)
	nextStarts          []func(*Handler, context.Context)
	nextTicks           []func(*command) error
	nextFinals          []func(*command) error
	nextLoginCheck      func(*command) error
	nextDeviceAvailable func(*command) bool
)

func nextIdentity(check func(*command) error, available func(*command) bool) {
	if check == nil || available == nil || nextLoginCheck != nil {
		panic("invalid collaboration login controls")
	}
	nextLoginCheck, nextDeviceAvailable = check, available
}

func nextAction(kind string, perform func(*command) (M, error), guard func(*command, M) error) {
	rule := nextRules[kind]
	if rule == nil || rule.action.perform != nil || guard == nil || perform == nil {
		panic("invalid collaboration command " + kind)
	}
	rule.action.perform = perform
	rule.guard = guard
}

func nextRead(path, feature string, fn func(*command) (M, error)) {
	if fn == nil || !strings.HasPrefix(path, "/") {
		panic("invalid collaboration read " + path)
	}
	for _, r := range nextReads {
		if r.path == path {
			panic("duplicate collaboration read " + path)
		}
	}
	nextReads = append(nextReads, readEndpoint{path, feature, fn})
}

func nextPreflight(kind string, fn func(*command) error) {
	r := nextRules[kind]
	if r == nil || fn == nil {
		panic("invalid collaboration preflight " + kind)
	}
	r.preflight = append(r.preflight, fn)
}
func nextServe(fn func(*Handler, *echo.Group, echo.MiddlewareFunc)) {
	nextRoutes = append(nextRoutes, fn)
}
func nextStart(fn func(*Handler, context.Context)) { nextStarts = append(nextStarts, fn) }
func nextTick(fn func(*command) error)             { nextTicks = append(nextTicks, fn) }
func nextFinal(fn func(*command) error)            { nextFinals = append(nextFinals, fn) }

func nextAdmission(kind string, fn func(*command) error) {
	r := nextRules[kind]
	if r == nil || r.admission != nil || fn == nil {
		panic("invalid collaboration admission " + kind)
	}
	r.admission = fn
}

func nextIssued(kind string, fn func(*command) error) {
	r := nextRules[kind]
	if r == nil || r.issued != nil || fn == nil {
		panic("invalid collaboration issuance " + kind)
	}
	r.issued = fn
}
