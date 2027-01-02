package collaboration

import "time"

type deskListAction struct {
	ActionRef      string    `json:"action_ref"`
	Revision       string    `json:"revision"`
	Source         string    `json:"source"`
	Domain         string    `json:"domain"`
	Kind           string    `json:"kind"`
	Role           string    `json:"role"`
	Lane           string    `json:"lane"`
	Route          string    `json:"route_kind"`
	Object         string    `json:"object_ref"`
	Target         M         `json:"target"`
	AllowedActions []string  `json:"allowed_actions"`
	Allowed        []string  `json:"allowed"`
	Condition      any       `json:"condition"`
	Label          any       `json:"label"`
	Since          time.Time `json:"since"`
	Due            any       `json:"due_at"`
	Hard           any       `json:"hard_until"`
	CanSnooze      bool      `json:"can_snooze"`
	Requested      any       `json:"requested_until"`
	Effective      any       `json:"effective_until"`
	Preference     int64     `json:"preference_version"`
	Recipient      any       `json:"recipient_ref"`
	Reason         any       `json:"reason"`
	Responsible    any       `json:"responsible_label"`
	NextCheck      any       `json:"next_check_at"`
	Recheck        any       `json:"recheck_at"`
	Verify         M         `json:"verify"`
}

func (r *deskRow) listAction() deskListAction {
	next := inboxNullable(r.NextCheck)
	return deskListAction{
		ActionRef: r.ref, Revision: r.revision, Source: r.source, Domain: r.source, Kind: r.Kind, Role: r.Role, Lane: r.Lane,
		Route: r.Route, Object: r.Object, Target: r.targetView(), AllowedActions: r.Allowed, Allowed: r.Allowed,
		Condition: inboxOptional(r.Condition), Label: inboxOptional(r.Label), Since: r.Since.UTC(),
		Due: inboxNullable(r.Due), Hard: inboxNullable(r.Hard), CanSnooze: r.canSnooze, Requested: inboxNullable(r.requested),
		Effective: inboxNullable(r.effective), Preference: r.preference, Recipient: inboxOptional(r.recipient),
		Reason: inboxOptional(r.Reason), Responsible: inboxOptional(r.Responsible), NextCheck: next, Recheck: next, Verify: r.Verify,
	}
}
