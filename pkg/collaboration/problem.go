package collaboration

import (
	"errors"
	"github.com/jackc/pgx/v5"
)

type problem struct {
	status int
	reason string
	ticket string
	retry  int
}

func (p *problem) Error() string           { return p.reason }
func fail(status int, reason string) error { return &problem{status: status, reason: reason} }
func retryAfter(seconds int) error {
	return &problem{status: 429, reason: "rate_limited", retry: max(seconds, 1)}
}
func knownProblem(err error) *problem {
	var p *problem
	if errors.As(err, &p) {
		return p
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return &problem{status: 404, reason: "unavailable"}
	}
	return nil
}
func (p *problem) body() M {
	code := map[int]string{400: "bad_request", 401: "unauthorized", 403: "forbidden", 404: "unavailable", 409: "conflict", 410: "gone", 413: "too_large", 415: "unsupported_media", 422: "invalid", 428: "condition_required", 429: "rate_limited", 503: "unavailable"}[p.status]
	if code == "" {
		code = "unavailable"
	}
	details := M{"reason": p.reason}
	if p.ticket != "" && p.status != 404 {
		details["ticket_state"] = p.ticket
	}
	if p.status == 429 {
		details["retry_after_seconds"] = max(1, p.retry)
	}
	return M{"error": M{"code": code, "message": "请重新核对", "details": details}}
}
