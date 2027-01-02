package collaboration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Handler struct {
	life    *nextLifecycle
	nextID  string
	pool    *pgxpool.Pool
	cfg     *config.Config
	runtime *runtime.Service
}

type workPolicy struct {
	mode                        string
	sources, p1Sources, notices bool
	extensions                  map[string]string
}

func (c *command) policy() workPolicy {
	return workPolicy{c.mode, c.sources, c.p1Sources, c.notices, c.extensions}
}

func (c *command) storedPolicy() workPolicy {
	if c.authority != nil {
		return *c.authority
	}
	return c.policy()
}

func (c *command) setPolicy(p workPolicy) {
	c.mode, c.sources, c.p1Sources, c.notices, c.extensions = p.mode, p.sources, p.p1Sources, p.notices, p.extensions
}

func (c *command) applyAuthority() func() {
	local := c.policy()
	c.setPolicy(c.storedPolicy())
	return func() { c.setPolicy(local) }
}

func NewHandler(pool *pgxpool.Pool, cfg *config.Config, svc *runtime.Service) *Handler {
	return &Handler{pool: pool, cfg: cfg, runtime: svc, nextID: id(), life: &nextLifecycle{drained: make(chan struct{})}}
}

func BackfillAccounts(ctx context.Context, pool *pgxpool.Pool) error {
	return workauthority.BackfillAccounts(ctx, pool)
}

const modeQuery = `SELECT mode,mode_epoch,control_epoch,invite_epoch,incarnation,sources_enabled,p1_sources_enabled,
 notices_enabled,extensions,deployment::text,ready,verified FROM work_mode WHERE singleton`

func (c *command) loadMode(lock string, maintenance bool) error {
	var ready, verified bool
	if err := c.tx.QueryRow(c.ctx, modeQuery+lock).Scan(&c.mode, &c.modeEpoch, &c.controlEpoch, &c.inviteEpoch, &c.incarnation,
		&c.sources, &c.p1Sources, &c.notices, &c.extensions, &c.deployment, &ready, &verified); err != nil {
		return err
	}
	if !maintenance && (!ready || !verified) {
		return fail(503, "unavailable")
	}
	c.authority = nil
	if c.cfg != nil {
		if c.cfg.WorkDeploymentID != "" && c.cfg.WorkDeploymentID != c.deployment {
			return fail(503, "deployment_mismatch")
		}
		if !maintenance {
			policy := c.policy()
			c.authority = &policy
			c.extensions = maps.Clone(policy.extensions)
			if c.mode == "on" && c.cfg.WorkItemsMode == "drain" {
				c.mode = "drain"
			}
			c.sources = c.sources && c.mode == "on" && c.cfg.WorkSourcesEnabled
			c.p1Sources = c.p1Sources && c.sources && c.cfg.WorkP1SourcesEnabled && c.cfg.AgentSharingMode == "on"
			c.notices = c.notices && c.cfg.WorkItemsOn() && c.cfg.WorkNoticesEnabled
			for name, v := range c.extensions {
				local := c.cfg.WorkExtension(name)
				if local == "disabled" || local == "finishing" && v == "on" {
					c.extensions[name] = local
				}
			}
		}
	}
	return c.resample()
}

func governanceCommand(ctx context.Context, tx pgx.Tx, pool *pgxpool.Pool, cfg *config.Config) (*command, error) {
	c := &command{ctx: ctx, tx: tx, pool: pool, cfg: cfg, realm: "work", kind: "governance"}
	if err := c.loadMode("", true); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *command) governanceModeChanged() error {
	if err := c.loadMode("", true); err != nil {
		return err
	}
	if err := interaction.CloseDisabled(c.ctx, c.tx); err != nil {
		return err
	}
	for _, fn := range modeCallbacks {
		if err := fn(c); err != nil {
			return err
		}
	}
	return nil
}

func ChangeMode(ctx context.Context, pool *pgxpool.Pool, cfg *config.Config) error {
	return applyMode(ctx, pool, cfg, false)
}

func applyMode(ctx context.Context, pool *pgxpool.Pool, cfg *config.Config, initialize bool) error {
	if pool == nil {
		return errors.New("missing collaboration authority")
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if err := configureModeTx(ctx, pool, tx, cfg, initialize); err != nil {
			return err
		}
		if initialize {
			return configureNext(ctx, tx, cfg)
		}
		return nil
	})
}

func applyModeTx(ctx context.Context, pool *pgxpool.Pool, tx pgx.Tx, cfg *config.Config) error {
	return configureModeTx(ctx, pool, tx, cfg, false)
}

func (c *command) seedPilot(raw string) error {
	if raw == "" || raw == "*" || c.mode != "off" || c.inviteEpoch != 1 || c.incarnation != 1 {
		return nil
	}
	users := []uuid.UUID{}
	for _, part := range strings.Split(raw, ",") {
		u, err := uuid.Parse(part)
		if err != nil || u == uuid.Nil || u.String() != part {
			return errors.New("invalid work pilot")
		}
		users = append(users, u)
	}
	if _, err := c.tx.Exec(c.ctx, "LOCK TABLE public.users IN SHARE MODE"); err != nil {
		return err
	}
	tag, err := c.tx.Exec(c.ctx, "UPDATE work_mode SET pilot_users=$1 WHERE singleton AND pilot_users IS NULL", users)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	_, err = c.tx.Exec(c.ctx, `UPDATE work_accounts SET pilot=false,eligible=false
 WHERE pilot AND NOT (user_id=ANY($1::uuid[]))`, users)
	return err
}

func configureModeTx(ctx context.Context, pool *pgxpool.Pool, tx pgx.Tx, cfg *config.Config, initialize bool) error {
	if cfg == nil || pool == nil {
		return errors.New("missing collaboration authority")
	}
	desired := cfg.WorkItemsMode
	if desired == "" {
		desired = "off"
	}
	if desired != "on" && desired != "off" && desired != "drain" && desired != "blocked" {
		return errors.New("invalid collaboration mode")
	}
	if cfg.WorkP1SourcesEnabled && (!cfg.WorkSourcesEnabled || cfg.AgentSharingMode != "on") {
		return errors.New("invalid collaboration source mode")
	}
	if desired != "off" && cfg.WorkBindingSecret == "" && cfg.EffectiveRuntimeMasterSecret() == "" {
		return errors.New("missing collaboration binding secret")
	}
	c := &command{ctx: ctx, tx: tx, pool: pool, cfg: cfg, realm: "work"}
	if err := c.loadMode(" FOR UPDATE", true); err != nil {
		return err
	}
	var verified, ready bool
	if err := tx.QueryRow(ctx, "SELECT verified,ready FROM work_mode WHERE singleton").Scan(&verified, &ready); err != nil {
		return err
	}
	if !verified || !ready {
		return errors.New("collaboration account and recovery checks required")
	}
	if desired == "on" {
		if err := cfg.ValidateWorkFlowMode(); err != nil {
			return err
		}
		if err := c.seedPilot(cfg.WorkPilotUsers); err != nil {
			return err
		}
	}
	if initialize && (c.modeEpoch != 1 || c.mode != "off" || c.incarnation != 1) {
		return nil
	}
	if c.mode == "blocked" && desired != "blocked" && desired != "drain" {
		return errors.New("blocked collaboration must reopen in drain")
	}
	if desired == "off" && c.mode != "off" {
		if c.mode != "drain" {
			return errors.New("collaboration drain required")
		}
		if err := governanceCheckDrain(ctx, tx); err != nil {
			return err
		}
	}
	ext := cfg.WorkFeatureModes()
	sources := cfg.WorkSourcesEnabled && desired == "on"
	p1 := sources && cfg.WorkP1SourcesEnabled && cfg.AgentSharingMode == "on"
	notices := cfg.WorkNoticesEnabled && (desired == "on" || desired == "drain")
	if c.mode == desired && c.sources == sources && c.p1Sources == p1 && c.notices == notices && bytes.Equal(canonical(ext), canonical(c.extensions)) {
		return nil
	}
	if _, e := tx.Exec(ctx, `UPDATE work_mode SET mode=$1,sources_enabled=$2,p1_sources_enabled=$3,notices_enabled=$4,extensions=$5 WHERE singleton`, desired, sources, p1, notices, ext); e != nil {
		return e
	}
	return c.governanceModeChanged()
}

func (h *Handler) Prepare(ctx context.Context) error {
	if h.pool == nil || h.cfg == nil {
		return fmt.Errorf("collaboration authority unavailable")
	}
	var ready bool
	if err := h.pool.QueryRow(ctx, "SELECT ready FROM work_mode WHERE singleton").Scan(&ready); err != nil {
		return err
	}
	if !ready {
		if e := BackfillAccounts(ctx, h.pool); e != nil {
			return e
		}
	}
	return applyMode(ctx, h.pool, h.cfg, true)
}

func (c *command) identity() M {
	until := c.now.Add(24 * time.Hour)
	stamp := fmt.Sprint(until.UnixMicro())
	window := stamp + "." + c.digest("window", []any{c.realm, c.actor, c.epoch, c.incarnation, stamp})
	return M{"schema": 1, "account_ref": c.accountRef, "deployment": c.deployment, "intent_window": window, "window_expires_at": until, "login_version": c.loginVersion}
}
func (c *command) capabilities() (M, error) {
	v := c.identity()
	v["mode"] = c.mode
	features := []string{"items"}
	for _, name := range []string{"notices", "sources", "p1_sources", "parts", "files", "consensus", "sessions", "interactions", "flows", "plans", "rosters"} {
		if c.feature(name) != "disabled" {
			features = append(features, name)
		}
	}
	v["features"] = features
	allowed := []string{}
	for name, a := range actions {
		if c.enabled(a) {
			allowed = append(allowed, name)
		}
	}
	sort.Strings(allowed)
	v["allowed_actions"] = allowed
	return v, nil
}
func (c *command) authenticate() error {
	var userValid, outsidePilot bool
	var version int64
	err := c.tx.QueryRow(c.ctx, `SELECT a.epoch,a.eligible AND a.pilot AND NOT a.erased AND a.invalidated_at IS NULL,
 a.applicant_ref,u.token_version,u.disabled_at IS NULL AND u.deleted_at IS NULL,NOT a.pilot AND NOT a.erased
 FROM users u JOIN work_accounts a ON u.id=a.user_id WHERE a.user_id=$1 FOR SHARE OF u,a`, c.actor).Scan(&c.epoch, &c.eligible, &c.accountRef, &version, &userValid, &outsidePilot)
	if errors.Is(err, pgx.ErrNoRows) {
		return fail(401, "signed_out")
	}
	if err != nil {
		return err
	}
	if !userValid || version != c.loginVersion {
		return fail(401, "signed_out")
	}
	if !c.eligible && !(c.realm == "access" && c.kind == "access.terms") {
		if outsidePilot {
			if c.realm == "next" && c.kind == "capabilities" {
				return nil
			}
			return c.personalAccess()
		}
		return fail(404, "unavailable")
	}
	return nil
}
