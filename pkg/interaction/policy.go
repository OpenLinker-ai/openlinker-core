package interaction

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/mcpbinding"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	Feature            = "interaction.v1"
	QuestionFeature    = "interaction.question.v1"
	BoundMCPFeature    = "interaction.bound_mcp.v1"
	SandboxToolFeature = "interaction.sandbox_tool.v1"
	MetadataKey        = "_openlinker_interaction"
	WaitingEvent       = "run.interaction.waiting"
	returnMargin       = 500 * time.Millisecond
)

var (
	ErrInvalid  = errors.New("invalid interaction")
	ErrStale    = errors.New("interaction unavailable")
	ErrConflict = errors.New("interaction request identity conflict")
)

type Options struct {
	DeploymentID string
	HeartbeatTTL time.Duration
}

type Service struct {
	mode    string
	options Options
	pool    *pgxpool.Pool
	secret  string
	waiters sync.Map
}

func NewService(pool *pgxpool.Pool, secret, mode string, options Options) *Service {
	return &Service{pool: pool, secret: secret, mode: mode, options: options}
}

func (s *Service) Enabled() bool {
	return s != nil && (s.mode == "on" || s.mode == "finishing")
}

func PolicyRequired(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23514" && pgErr.Message == "interaction policy required"
}

type Rule struct {
	Question        bool   `json:"question"`
	BoundMCP        string `json:"bound_mcp"`
	SandboxTool     string `json:"sandbox_tool"`
	SandboxApprover string `json:"sandbox_approver"`
}

type Rules struct {
	Owner   Rule `json:"owner"`
	Invited Rule `json:"invited"`
	Public  Rule `json:"public"`
}

type Policy struct {
	Version int64 `json:"version"`
	Enabled bool  `json:"enabled"`
	Rules
}

type policyView struct {
	Policy
	Supported []string `json:"supported"`
}

func (r *Rule) defaults() {
	if r.BoundMCP == "" {
		r.BoundMCP = "fixed"
	}
	if r.SandboxTool == "" {
		r.SandboxTool = "fixed"
	}
	if r.SandboxApprover == "" {
		r.SandboxApprover = "owner"
	}
}

func (r Rule) decider(kind, environment string, executor, owner uuid.UUID) uuid.UUID {
	switch {
	case kind == "question" && environment == "sandbox" && r.Question:
		return executor
	case kind == "approval" && environment == "sandbox" && r.SandboxTool == "ask":
		if r.SandboxApprover == "executor" {
			return executor
		}
		if r.SandboxApprover == "owner" {
			return owner
		}
	case kind == "approval" && (environment == "external" || environment == "owner_credentials") && r.BoundMCP == "ask":
		return owner
	}
	return uuid.Nil
}

func covers(have, want []string) bool {
	for _, feature := range want {
		if !slices.Contains(have, feature) {
			return false
		}
	}
	return true
}

func (p Policy) validate(sessions [][]string) ([]string, error) {
	features := []string{}
	if p.Version < 0 {
		return nil, ErrInvalid
	}
	if p.Enabled {
		features = append(features, Feature)
	}
	for i, r := range []Rule{p.Owner, p.Invited, p.Public} {
		r.defaults()
		if (r.BoundMCP != "fixed" && r.BoundMCP != "ask" && r.BoundMCP != "deny") ||
			(r.SandboxTool != "fixed" && r.SandboxTool != "ask" && r.SandboxTool != "deny" && (r.SandboxTool != "auto" || i != 0)) ||
			(r.SandboxApprover != "owner" && r.SandboxApprover != "executor") {
			return nil, ErrInvalid
		}
		if !p.Enabled {
			continue
		}
		if r.Question {
			features = append(features, QuestionFeature)
		}
		if r.BoundMCP != "fixed" {
			features = append(features, BoundMCPFeature, mcpbinding.Feature, "delegated_run_read.v1")
		}
		if r.SandboxTool != "fixed" {
			features = append(features, SandboxToolFeature)
		}
	}
	if !p.Enabled {
		return features, nil
	}
	slices.Sort(features)
	features = slices.Compact(features)
	if len(features) < 2 {
		return nil, ErrInvalid
	}
	for _, session := range sessions {
		if covers(session, features) {
			return features, nil
		}
	}
	return nil, ErrStale
}

func supported(sessions [][]string) []string {
	result := []string{}
	for _, capability := range []struct {
		name     string
		required []string
	}{
		{"question", []string{Feature, QuestionFeature}},
		{"bound_mcp", []string{Feature, BoundMCPFeature, mcpbinding.Feature, "delegated_run_read.v1"}},
		{"sandbox_tool", []string{Feature, SandboxToolFeature}},
	} {
		for _, features := range sessions {
			if covers(features, capability.required) {
				result = append(result, capability.name)
				break
			}
		}
	}
	return result
}

func (s *Service) liveFeatures(ctx context.Context, tx pgx.Tx, agent uuid.UUID) ([][]string, error) {
	rows, err := tx.Query(ctx, `SELECT ARRAY(SELECT unnest(s.features) INTERSECT SELECT unnest(n.features))
FROM runtime_sessions s JOIN runtime_nodes n USING(node_id)
JOIN agent_tokens t ON t.id=s.credential_id AND t.agent_id=s.agent_id
JOIN agents g ON g.id=s.agent_id AND g.creator_id=t.creator_user_id AND g.lifecycle_status='active'
JOIN runtime_session_attachments a ON a.runtime_session_id=s.runtime_session_id AND a.detached_at IS NULL
WHERE s.agent_id=$1 AND s.status='active' AND s.disconnected_at IS NULL
AND s.heartbeat_at + $2::bigint*interval '1 millisecond'>clock_timestamp()
AND NOT EXISTS(SELECT 1 FROM runtime_sessions later WHERE later.worker_id=s.worker_id
 AND later.node_id=s.node_id AND later.agent_id=s.agent_id AND later.session_epoch>s.session_epoch)
AND n.status='active' AND n.revoked_at IS NULL AND a.core_instance_id=s.attached_core_instance_id
AND t.status='active_runtime' AND t.revoked_at IS NULL AND (t.expires_at IS NULL OR t.expires_at>clock_timestamp())
AND t.scopes @> ARRAY['agent:pull']::text[] AND s.features @> ARRAY['interaction.v1']::text[]`, agent, s.options.HeartbeatTTL.Milliseconds())
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[[]string])
}

func (s *Service) settings(ctx context.Context, agent, owner uuid.UUID, next *Policy) (policyView, error) {
	var view policyView
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		gate, err := s.requireMode(ctx, tx)
		if err != nil {
			return err
		}
		query := `SELECT a.connection_mode='runtime' AND NOT a.browser_execution_profile
FROM agents a JOIN users u ON u.id=a.creator_id AND u.disabled_at IS NULL AND u.deleted_at IS NULL
WHERE a.id=$1 AND a.creator_id=$2`
		if next != nil {
			query += " FOR UPDATE OF a"
		}
		var eligible bool
		if err := tx.QueryRow(ctx, query, agent, owner).Scan(&eligible); err != nil {
			return err
		}
		view.Owner.defaults()
		view.Invited.defaults()
		view.Public.defaults()
		var previous uuid.UUID
		err = tx.QueryRow(ctx, `SELECT owner_id,version,enabled,rules FROM interaction_policies WHERE agent_id=$1`, agent).Scan(&previous, &view.Version, &view.Enabled, &view.Rules)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if previous != uuid.Nil && previous != owner {
			return ErrStale
		}
		var sessions [][]string
		if eligible {
			sessions, err = s.liveFeatures(ctx, tx, agent)
			if err != nil {
				return err
			}
		}
		view.Supported = supported(sessions)
		if next == nil {
			return nil
		}
		if next.Enabled && gate.mode != "on" {
			return ErrStale
		}
		if next.Version != view.Version {
			return ErrStale
		}
		for _, r := range []*Rule{&next.Owner, &next.Invited, &next.Public} {
			if next.Enabled && (r.BoundMCP == "" || r.SandboxTool == "" || r.SandboxApprover == "") {
				return ErrInvalid
			}
			r.defaults()
		}
		required, err := next.validate(sessions)
		if err != nil {
			return err
		}
		view.Policy = *next
		view.Version++
		_, err = tx.Exec(ctx, `INSERT INTO interaction_policies(agent_id,owner_id,version,enabled,rules,required_features)
VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(agent_id) DO UPDATE SET version=EXCLUDED.version,enabled=EXCLUDED.enabled,
rules=EXCLUDED.rules,required_features=EXCLUDED.required_features,updated_at=clock_timestamp()`, agent, owner, view.Version, view.Enabled, view.Rules, required)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE interaction_requests i SET status=CASE WHEN status='answered' THEN 'ineffective' ELSE 'aborted' END,
closed_reason='policy_changed' FROM run_interaction_policies p WHERE i.run_id=p.run_id AND p.agent_id=$1
AND i.status IN ('pending','answered')`, agent)
		return err
	})
	return view, err
}

func (s *Service) Snapshot(ctx context.Context, tx pgx.Tx, run uuid.UUID, canWait bool) error {
	if !s.Enabled() {
		return nil
	}
	var active bool
	err := tx.QueryRow(ctx, `SELECT p.enabled FROM runs r JOIN interaction_policies p ON p.agent_id=r.agent_id WHERE r.id=$1 AND p.enabled FOR SHARE OF p`, run).Scan(&active)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	gate, err := s.requireMode(ctx, tx)
	if err != nil {
		return err
	}
	canWait = canWait && gate.mode == "on"
	_, err = tx.Exec(ctx, `INSERT INTO run_interaction_policies(run_id,agent_id,owner_id,version,audience,can_wait,rule,required_features)
SELECT r.id,p.agent_id,p.owner_id,p.version,c.audience,$2,p.rules->c.audience,p.required_features
FROM runs r JOIN interaction_policies p ON p.agent_id=r.agent_id AND p.enabled
CROSS JOIN LATERAL (SELECT CASE WHEN r.user_id=p.owner_id THEN 'owner'
WHEN EXISTS(SELECT 1 FROM run_authorization_basis b WHERE b.run_id=r.id AND b.basis='grant') THEN 'invited'
ELSE 'public' END AS audience) c WHERE r.id=$1`, run, canWait)
	return err
}

type Identity struct {
	RunID            uuid.UUID `json:"run_id"`
	AttemptID        uuid.UUID `json:"attempt_id"`
	LeaseID          uuid.UUID `json:"lease_id"`
	FencingToken     int64     `json:"fencing_token"`
	NodeID           uuid.UUID `json:"node_id"`
	AgentID          uuid.UUID `json:"agent_id"`
	WorkerID         string    `json:"worker_id"`
	RuntimeSessionID uuid.UUID `json:"runtime_session_id"`
}

func (s *Service) Declaration(ctx context.Context, tx pgx.Tx, id Identity, features []string, newOffer bool) (map[string]any, error) {
	var rule Rule
	rule.defaults()
	mode := "fixed"
	var version int64
	var wait bool
	var required []string
	var current bool
	err := tx.QueryRow(ctx, `SELECT r.version,r.can_wait,r.rule,r.required_features,
EXISTS(SELECT 1 FROM interaction_policies p JOIN agents a ON a.id=p.agent_id AND a.creator_id=p.owner_id
WHERE p.agent_id=r.agent_id AND p.owner_id=r.owner_id AND p.version=r.version AND p.enabled)
FROM run_interaction_policies r WHERE r.run_id=$1`, id.RunID).Scan(&version, &wait, &rule, &required, &current)
	if err == nil {
		if !s.Enabled() || !current || !covers(features, required) {
			return nil, ErrStale
		}
		_, modeErr := s.requireMode(ctx, tx)
		if modeErr != nil {
			return nil, modeErr
		}
		if newOffer {
			_, err = tx.Exec(ctx, `INSERT INTO interaction_attempt_policies(attempt_id,run_id,version) VALUES($1,$2,$3)`, id.AttemptID, id.RunID, version)
		} else {
			var ok bool
			err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM interaction_attempt_policies WHERE attempt_id=$1 AND run_id=$2 AND version=$3)`, id.AttemptID, id.RunID, version).Scan(&ok)
			if err == nil && !ok {
				return nil, ErrStale
			}
		}
		if err != nil {
			return nil, err
		}
		mode = "configured"
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if !slices.Contains(features, Feature) {
		return nil, nil
	}
	return map[string]any{"mode": mode, "version": version, "run_id": id.RunID.String(), "attempt_id": id.AttemptID.String(),
		"fencing_token": id.FencingToken, "can_wait": wait, "question": rule.Question, "bound_mcp": rule.BoundMCP, "sandbox_tool": rule.SandboxTool}, nil
}

func budgetDeadline(now, run, attempt, previous time.Time, remaining int64) (time.Time, bool) {
	if remaining <= returnMargin.Milliseconds() || remaining > int64((1<<63-1)/time.Millisecond) || run.IsZero() || attempt.IsZero() {
		return time.Time{}, false
	}
	end := now.Add(time.Duration(remaining) * time.Millisecond)
	if run.Before(end) {
		end = run
	}
	if attempt.Before(end) {
		end = attempt
	}
	end = end.Add(-returnMargin)
	if !previous.IsZero() && previous.Before(end) {
		end = previous
	}
	return end, end.After(now)
}
