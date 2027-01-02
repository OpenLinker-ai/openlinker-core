package collaboration

import (
	"context"
	"errors"
	"maps"
	"sort"
	"strings"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/jackc/pgx/v5"
)

type nextPolicy struct {
	deskScopes                                 *bool
	deskEmptyEstimate                          bool
	modes                                      map[string]string
	versions                                   map[string]int64
	control, member                            int64
	initialized, eligible, synthetic, coherent bool
}

func nextTables(ctx context.Context, tx pgx.Tx) (bool, error) {
	var ok bool
	err := tx.QueryRow(ctx, "SELECT to_regclass('public.work_next_control') IS NOT NULL").Scan(&ok)
	return ok, err
}

func nextList(raw string) []string {
	if raw == "" {
		return []string{}
	}
	values := strings.Split(raw, ",")
	sort.Strings(values)
	return values
}

func configureNext(ctx context.Context, tx pgx.Tx, cfg *config.Config) error {
	if cfg.WorkNextFeatures == "" {
		return nil
	}
	if err := cfg.ValidateCollaboration(); err != nil {
		return err
	}
	installed, err := nextTables(ctx, tx)
	if err != nil {
		return err
	}
	if !installed {
		return errors.New("collaboration next migrations required")
	}
	var all, initialized bool
	if err = tx.QueryRow(ctx, "SELECT initialized,all_users FROM work_next_control WHERE singleton FOR UPDATE").Scan(&initialized, &all); err != nil {
		return err
	}
	raw := cfg.WorkNextPilotUsers
	if raw == "" {
		return nil
	}
	var original []string
	if err = tx.QueryRow(ctx, "SELECT pilot_users::text[] FROM work_mode WHERE singleton FOR SHARE").Scan(&original); err != nil {
		return err
	}
	sort.Strings(original)
	if cfg.WorkPilotUsers == "" || cfg.WorkPilotUsers == "*" && original != nil || cfg.WorkPilotUsers != "*" && strings.Join(original, ",") != strings.Join(nextList(cfg.WorkPilotUsers), ",") {
		return errors.New("work pilot must match active authority")
	}
	if raw == "*" && cfg.WorkPilotUsers != "*" {
		return errors.New("next pilot exceeds work authority")
	}
	if !initialized {
		if cfg.WorkItemsMode != "on" {
			return errors.New("initial collaboration next policy requires work items on")
		}
		if raw != "*" {
			subjects := nextList(raw)
			n, e := tx.Exec(ctx, `INSERT INTO work_next_members(user_id,enabled)
    SELECT user_id,true FROM work_accounts WHERE user_id::text=ANY($1::text[]) AND pilot AND eligible AND NOT erased`, subjects)
			if e != nil {
				return e
			}
			if n.RowsAffected() != int64(len(subjects)) {
				return errors.New("next pilot contains unknown or ineligible users")
			}
		}
		if _, err = tx.Exec(ctx, "UPDATE work_next_control SET initialized=true,all_users=$1 WHERE singleton", raw == "*"); err != nil {
			return err
		}
		modes := cfg.WorkNextModes()
		_, err = tx.Exec(ctx, `UPDATE work_next_policies SET mode=$1::jsonb->>feature WHERE mode IS DISTINCT FROM ($1::jsonb->>feature)`, modes)
		return err
	}
	if raw == "*" {
		if !all {
			return errors.New("next pilot expansion requires governance approval")
		}
		return nil
	}
	var enrolled []string
	if err = tx.QueryRow(ctx, "SELECT COALESCE(array_agg(user_id::text ORDER BY user_id),'{}') FROM work_next_members WHERE enabled").Scan(&enrolled); err != nil {
		return err
	}
	if all || strings.Join(enrolled, ",") != strings.Join(nextList(raw), ",") {
		return errors.New("next pilot must match active authority")
	}
	return nil
}

func (c *command) nextPilotDigest() string {
	return c.digest("next.protocol.2.pilot", []any{nextList(c.cfg.WorkPilotUsers), nextList(c.cfg.WorkNextPilotUsers)})
}

func (h *Handler) NextInstanceID() string { return h.nextID }

func (h *Handler) WithNextInstance(instance string) *Handler {
	if isID(instance) {
		h.nextID = instance
	}
	return h
}

func (h *Handler) nextEnlist(ctx context.Context) error {
	if h.cfg == nil || h.pool == nil || h.life == nil {
		return nil
	}
	var reg nextRegistration
	err := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		ok, e := nextTables(ctx, tx)
		if e != nil || !ok {
			return e
		}
		if e = workauthority.CheckWrite(ctx, tx); e != nil {
			return e
		}
		c := &command{ctx: ctx, tx: tx, cfg: h.cfg, pool: h.pool}
		if e = c.loadMode(" FOR UPDATE", true); e != nil {
			return e
		}
		var initialized bool
		if e = tx.QueryRow(ctx, "SELECT initialized FROM work_next_control WHERE singleton").Scan(&initialized); e != nil || !initialized {
			return e
		}
		reg.deployment, reg.epoch = c.deployment, c.controlEpoch
		e = tx.QueryRow(ctx, `INSERT INTO work_next_instances(instance_id,protocol,features,pilot_digest)
   VALUES($1,2,$2,$3) ON CONFLICT(instance_id) DO NOTHING RETURNING started_at`, h.nextID, h.cfg.WorkNextModes(), c.nextPilotDigest()).Scan(&reg.started)
		if errors.Is(e, pgx.ErrNoRows) {
			return errors.New("collaboration instance identity is unavailable")
		}
		return e
	})
	if err == nil {
		h.life.registration = reg
	}
	return err
}

func (h *Handler) nextRefresh(ctx context.Context) error {
	reg := h.life.registration
	if reg.started.IsZero() {
		return h.nextEnlist(ctx)
	}
	c := &command{cfg: h.cfg, deployment: reg.deployment}
	return pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		if e := workauthority.CheckWrite(ctx, tx); e != nil {
			return e
		}
		tag, err := tx.Exec(ctx, `UPDATE work_next_instances SET heartbeat_at=clock_timestamp()
    WHERE instance_id=$1 AND retired_at IS NULL AND heartbeat_at<=clock_timestamp()
      AND protocol=2 AND features=$2 AND pilot_digest=$3 AND started_at=$4
      AND EXISTS(SELECT 1 FROM work_mode WHERE singleton AND deployment=$5 AND control_epoch=$6 AND verified)`, h.nextID, h.cfg.WorkNextModes(), c.nextPilotDigest(), reg.started, reg.deployment, reg.epoch)
		if err == nil && tag.RowsAffected() != 1 {
			return errors.New("collaboration instance identity is unavailable")
		}
		return err
	})
}

func (h *Handler) nextHeartbeat(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			step, cancel := context.WithTimeout(ctx, 3*time.Second)
			_ = h.nextRefresh(step)
			cancel()
		}
	}
}

func (c *command) nextLogin() string {
	if c.http == nil {
		return ""
	}
	p := auth.PrincipalFrom(c.http)
	if !p.WebSession() || p.UserID.String() != c.actor {
		return ""
	}
	if p.LoginRef != "" {
		return c.digest("next.page.login", []any{c.actor, c.epoch, c.loginVersion, c.incarnation, p.LoginRef, p.LoginGeneration, p.LoginSite})
	}
	return c.digest("next.page.legacy", []any{c.actor, c.epoch, c.loginVersion, c.incarnation, c.http.Request().Header.Get("Authorization")})
}

func restrictNext(a, b string) string {
	if a == "disabled" || b == "disabled" {
		return "disabled"
	}
	if a == "on" && b == "on" {
		return "on"
	}
	if (a == "on" || a == "finishing") && (b == "on" || b == "finishing") {
		return "finishing"
	}
	return "disabled"
}

func (c *command) loadNextPolicy() error {
	if c.nextState != nil {
		return nil
	}
	if c.cfg == nil || c.tx == nil {
		return fail(503, "missing_authority")
	}
	state := &nextPolicy{modes: map[string]string{}, versions: map[string]int64{}, coherent: true}
	if c.realm != "next" {
		ok, e := nextTables(c.ctx, c.tx)
		if e != nil {
			return e
		}
		if !ok {
			c.nextState = state
			return nil
		}
	}
	var all bool
	if e := c.tx.QueryRow(c.ctx, `SELECT initialized,all_users,synthetic,generation FROM work_next_control WHERE singleton FOR SHARE`).Scan(&state.initialized, &all, &state.synthetic, &state.control); e != nil {
		return e
	}
	if !state.initialized {
		c.nextState = state
		return nil
	}
	state.eligible = c.actor == "" || c.eligible
	batch := new(pgx.Batch)
	if c.realm == "next" && (c.kind == "/desk" || strings.HasPrefix(c.kind, "/desk/")) {
		state.deskScopes = new(bool)
		batch.Queue(`SELECT to_regclass('public.work_session_scopes') IS NOT NULL, EXISTS (
 SELECT FROM pg_catalog.pg_class WHERE oid IN ('work_items'::regclass,'work_terms'::regclass)
 AND reltuples=0 AND relpages>0)`).QueryRow(func(row pgx.Row) error {
			return row.Scan(state.deskScopes, &state.deskEmptyEstimate)
		})
	}
	if c.actor != "" {
		batch.Queue("SELECT enabled,generation FROM work_next_members WHERE user_id=$1 FOR SHARE", c.actor).QueryRow(func(row pgx.Row) error {
			var grant bool
			if err := row.Scan(&grant, &state.member); errors.Is(err, pgx.ErrNoRows) {
				grant = all
			} else if err != nil {
				return err
			}
			raw := c.cfg.WorkNextPilotUsers
			state.eligible = state.eligible && grant && (raw == "*" || strings.Contains(","+raw+",", ","+c.actor+","))
			return nil
		})
	}
	var minVersion int64
	batch.Queue(`SELECT feature,mode,generation,config_version,required_protocol FROM work_next_policies ORDER BY feature FOR SHARE`).Query(func(rows pgx.Rows) error {
		for rows.Next() {
			var feature, mode string
			var generation, version int64
			var required int
			if err := rows.Scan(&feature, &mode, &generation, &version, &required); err != nil {
				return err
			}
			if required > 2 {
				state.coherent = false
			}
			minVersion = max(minVersion, version)
			state.versions[feature] = generation
			state.modes[feature] = restrictNext(mode, c.cfg.WorkNextFeature(feature))
		}
		return rows.Err()
	})
	configured := c.cfg.WorkNextModes()
	pilot := c.nextPilotDigest()
	known, active := false, false
	batch.Queue(`SELECT instance_id::text,protocol,features,config_version,pilot_digest,
  heartbeat_at>clock_timestamp()-interval '30 seconds' AND heartbeat_at<=clock_timestamp()
  FROM work_next_instances WHERE retired_at IS NULL ORDER BY instance_id`).Query(func(rows pgx.Rows) error {
		if len(state.modes) != len(configured) {
			return fail(503, "incomplete_policy")
		}
		for rows.Next() {
			var instance, digest string
			var modes map[string]string
			var version int64
			var protocol int
			var fresh bool
			if err := rows.Scan(&instance, &protocol, &modes, &version, &digest, &fresh); err != nil {
				return err
			}
			if !fresh || version < minVersion || protocol != 2 || digest != pilot {
				state.coherent = false
			}
			active = true
			if instance == c.nextInstance {
				known = maps.Equal(configured, modes) && digest == pilot && protocol == 2
			}
			for name, mode := range state.modes {
				state.modes[name] = restrictNext(mode, modes[name])
			}
		}
		return rows.Err()
	})
	if err := c.tx.SendBatch(c.ctx, batch).Close(); err != nil {
		return err
	}
	state.coherent = state.coherent && active && (c.nextInstance == "" || known)
	if c.nextInstance != "" && !known {
		return fail(503, "instance_unavailable")
	}
	if c.mode != "on" || !c.cfg.WorkItemsOn() {
		for name, mode := range state.modes {
			if c.mode == "drain" && c.cfg.WorkItemsOn() {
				state.modes[name] = restrictNext(mode, "finishing")
			} else {
				state.modes[name] = "disabled"
			}
		}
	}
	if !state.synthetic && state.modes["required_checks"] != "on" {
		state.modes["regression"] = restrictNext(state.modes["regression"], "finishing")
	}
	for _, feature := range []string{"fresh_sessions", "proposal_files"} {
		state.modes[feature] = restrictNext(state.modes[feature], c.feature("sessions"))
	}
	state.modes["proposal_files"] = restrictNext(state.modes["proposal_files"], c.feature("files"))
	state.modes["annotations"] = restrictNext(state.modes["annotations"], c.feature("parts"))
	if !c.notices || nextDeviceAvailable == nil || !nextDeviceAvailable(c) {
		state.modes["push"] = restrictNext(state.modes["push"], "finishing")
	}
	for name, mode := range state.modes {
		if mode != "on" {
			continue
		}
		for p := config.WorkNextParent(name); p != ""; p = config.WorkNextParent(p) {
			if state.modes[p] != "on" {
				state.modes[name] = "finishing"
				break
			}
		}
	}
	c.nextState = state
	return nil
}

func (c *command) nextMode(feature string) string {
	if c.loadNextPolicy() != nil || !c.nextState.coherent || !c.nextState.eligible {
		return "disabled"
	}
	if v := c.nextState.modes[feature]; v != "" {
		return v
	}
	return "disabled"
}

func (c *command) nextAllowed(r *nextRule) bool {
	if r == nil || r.action.perform == nil || r.guard == nil {
		return false
	}
	mode := c.nextMode(r.action.feature)
	return mode == "on" || mode == "finishing" && r.finish
}

func (c *command) nextGenerations(feature string) M {
	v := M{"incarnation": c.incarnation, "control": c.nextState.control, "member": c.nextState.member, "eligibility": c.epoch, "mode": c.mode}
	for f := feature; f != ""; f = config.WorkNextParent(f) {
		v[f] = c.nextState.versions[f]
	}
	return v
}

func (c *command) nextCapabilities() (M, error) {
	state := c.nextState
	if !state.initialized {
		return nil, fail(503, "not_initialized")
	}
	if err := c.resample(); err != nil {
		return nil, err
	}
	features, routes := M{}, M{}
	for feature, generation := range state.versions {
		allowed := []string{}
		for kind, r := range nextRules {
			if r.action.feature == feature && c.nextAllowed(r) {
				allowed = append(allowed, kind)
				routes[kind] = M{"method": r.action.method, "path": r.template}
			}
		}
		sort.Strings(allowed)
		mode := c.nextMode(feature)
		features[feature] = M{"mode": mode, "generation": generation, "can_read": state.eligible && state.coherent && mode != "disabled", "allowed_kinds": allowed, "limits": M{}}
	}
	return M{"schema": 2, "deployment_ref": c.digest("next.deployment", c.deployment),
		"actor_epoch":  c.digest("next.actor", []any{c.actor, c.epoch, c.incarnation, c.loginVersion, state.member}),
		"policy_epoch": c.digest("next.policy", []any{state.control, state.versions, state.modes, c.modeEpoch}),
		"server_time":  c.now, "features": features, "routes": routes, "limits": M{"page_size": 20, "max_page_size": 100},
		"intent_window": M{"ref": c.nextWindow(c.now, c.incarnation), "starts_at": c.now, "ends_at": c.now.Add(24 * time.Hour)}}, nil
}
