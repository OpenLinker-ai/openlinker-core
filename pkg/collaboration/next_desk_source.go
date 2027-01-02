package collaboration

import (
	"context"
	"time"
)

type deskQuery struct {
	restart string
	Purpose string
	After   string
	Limit   int
	Keys    []string
}

type deskAction struct {
	covers, command                                          string
	Key, Occurrence, Version, ItemID                         string
	Kind, Role, Lane, Route, Object, Label                   string
	Since, Due, Hard, NextCheck                              time.Time
	Reason, Responsible, Disposition                         string
	Target, Verify                                           M
	Allowed                                                  []string
	Condition                                                string
	legacy, delivery, review, round, recipient, recipientKey string
	vacantSlot                                               string
	preference, policy                                       int64
	requested, effective                                     time.Time
}

type deskScan func(*command, deskQuery) ([]deskAction, string, error)

var deskSources = map[string]deskScan{}
var deskProofDetail func(*command, string, string, string, string) (M, error)
var deskProofStatus func(*command, []string) (map[string]string, error)

func deskSource(name string, fn func(*command, deskQuery) ([]deskAction, string, error)) {
	if name == "" || fn == nil || deskSources[name] != nil {
		panic("invalid or duplicate desk source")
	}
	deskSources[name] = fn
}

func deskApplicable(c *command, name string) bool {
	switch name {
	case "access":
		return c.cfg.AgentSharingOn()
	case "flows":
		return c.feature("flows") != "disabled" && c.feature("sessions") != "disabled"
	case "inclusions":
		return c.feature("parts") != "disabled"
	case "sessions", "rosters", "plans", "interactions":
		return c.feature(name) != "disabled"
	case "checks":
		return c.nextMode("tracking") != "disabled"
	case "snapshots":
		return c.nextMode("snapshots") != "disabled"
	case "proposals":
		return c.nextMode("proposal_files") != "disabled"
	case "devices":
		return c.nextMode("push") != "disabled"
	default:
		return true
	}
}

func deskListed(c *command, name string) bool {
	return name != "devices" && name != "personal" && deskApplicable(c, name)
}

func deskReviewDetail(fn func(*command, string, string, string, string) (M, error)) {
	if fn == nil || deskProofDetail != nil {
		panic("invalid desk review detail")
	}
	deskProofDetail = fn
}

func deskReviewStatus(fn func(*command, []string) (map[string]string, error)) {
	if fn == nil || deskProofStatus != nil {
		panic("invalid desk review status")
	}
	deskProofStatus = fn
}

type deskObserverKey struct{}

func WithDeskObserver(ctx context.Context, observe func(source string, elapsed time.Duration)) context.Context {
	return context.WithValue(ctx, deskObserverKey{}, observe)
}

func deskObserve(ctx context.Context, source string, start time.Time) {
	if fn, ok := ctx.Value(deskObserverKey{}).(func(string, time.Duration)); ok && fn != nil {
		fn(source, time.Since(start))
	}
}
