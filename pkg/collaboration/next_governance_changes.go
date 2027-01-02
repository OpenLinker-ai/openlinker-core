package collaboration

import (
	"errors"

	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

func (a *governanceSession) nextChange(input M, action string) (M, error) {
	p, err := a.approval(input, action)
	if err != nil {
		return nil, err
	}
	catalog, err := a.inventoryCatalog()
	if err != nil || catalog.version < 119 {
		return nil, fail(503, "incomplete_inventory")
	}
	if err = catalog.lock(a.ctx, a.tx); err != nil {
		return nil, err
	}
	if err = a.verifyNextRecords(catalog); err != nil {
		return nil, err
	}
	if err = a.resample(); err != nil {
		return nil, err
	}
	if !governanceWindow(p.statement, a.now) {
		return nil, fail(403, "evidence_rejected")
	}
	c := nextAdminChange{action: action, caseRef: p.caseRef, incarnation: a.incarnation, modeEpoch: a.modeEpoch, reviewer: p.reviewer, statement: p.digest}
	var result M
	switch action {
	case "next-mode":
		result, err = a.nextModeChange(p, &c)
	case "next-member":
		result, err = a.nextMemberChange(p, &c)
	case "next-native":
		result, err = a.nextNativeChange(p, &c)
	case "next-delegation":
		result, err = a.nextDelegationChange(p, &c)
	case "next-retire":
		result, err = a.nextRetirement(p, &c)
	default:
		return nil, fail(400, "invalid_input")
	}
	if err != nil {
		return nil, err
	}
	if err = a.resample(); err != nil {
		return nil, err
	}
	if !governanceWindow(p.statement, a.now) {
		return nil, fail(403, "evidence_rejected")
	}
	if err = a.recordNextChange(c); err != nil {
		return nil, err
	}
	result["incarnation"], result["mode_epoch"] = a.incarnation, a.modeEpoch
	return result, nil
}

func nextOwnerVersion(feature string) int64 {
	switch feature {
	case "desk":
		return 122
	case "handover":
		return 124
	case "tracking":
		return 125
	case "regression":
		return 126
	case "required_checks":
		return 127
	case "snapshots":
		return 128
	case "fresh_sessions":
		return 129
	case "proposal_files":
		return 130
	case "annotations":
		return 131
	case "push":
		return 133
	default:
		return 0
	}
}

func (a *governanceSession) nextModeChange(p governanceApproval, c *nextAdminChange) (M, error) {
	scope := p.scope
	c.feature, c.to, c.prior = str(scope, "feature"), str(scope, "mode"), num(scope, "generation")
	if !exact(scope, "feature", "mode", "generation") || c.prior < 1 || c.prior >= maxInteger ||
		(c.to != "on" && c.to != "finishing" && c.to != "disabled") || nextOwnerVersion(c.feature) == 0 {
		return nil, fail(400, "invalid_input")
	}
	var generation int64
	var initialized bool
	if err := a.tx.QueryRow(a.ctx, `SELECT p.mode,p.generation,c.initialized FROM public.work_next_policies p
	  CROSS JOIN public.work_next_control c WHERE p.feature=$1 AND c.singleton FOR UPDATE OF p,c`, c.feature).Scan(
		&c.from, &generation, &initialized); err != nil {
		return nil, fail(503, "incomplete_inventory")
	}
	if c.prior != generation {
		return nil, fail(409, "old_generation")
	}
	if !initialized || c.from == c.to || c.from == "disabled" && c.to == "finishing" {
		return nil, fail(409, "mode_rejected")
	}
	if c.to == "on" {
		if a.mode != "on" || a.catalog.version < nextOwnerVersion(c.feature) {
			return nil, fail(409, "mode_rejected")
		}
		for parent := config.WorkNextParent(c.feature); parent != ""; parent = config.WorkNextParent(parent) {
			var enabled bool
			if err := a.tx.QueryRow(a.ctx, `SELECT mode='on' FROM public.work_next_policies WHERE feature=$1 FOR UPDATE`, parent).Scan(&enabled); err != nil || !enabled {
				return nil, fail(409, "mode_rejected")
			}
		}
	}
	if c.to == "disabled" {
		if err := a.checkNextDrain(c.feature); err != nil {
			return nil, err
		}
	}
	if err := a.tx.QueryRow(a.ctx, `UPDATE public.work_next_policies SET mode=$2 WHERE feature=$1 AND generation=$3
	 RETURNING generation`, c.feature, c.to, c.prior).Scan(&c.generation); err != nil {
		return nil, fail(409, "old_generation")
	}
	if err := a.resample(); err != nil {
		return nil, err
	}
	if c.to == "on" {
		inventory, err := a.catalog.inventory(a.ctx, a.tx, a.now, p.reviewer)
		if err != nil {
			return nil, err
		}
		if inventory.missing != 0 || obj(inventory.report, "instances")["ready"] != true {
			return nil, fail(409, "mode_rejected")
		}
	}
	if c.to == "disabled" {
		if err := a.checkNextDrain(c.feature); err != nil {
			return nil, err
		}
	}
	c.scope = a.digest("next-admin-feature-v1", c.feature)
	return M{"feature": c.feature, "mode": c.to, "generation": c.generation}, nil
}

func (a *governanceSession) checkNextDrain(feature string) error {
	if err := a.resample(); err != nil {
		return err
	}
	balance, err := a.catalog.inventory(a.ctx, a.tx, a.now, nil)
	if err != nil {
		return err
	}
	if !balance.drained(feature) {
		return fail(409, "drain_incomplete")
	}
	return nil
}

func (a *governanceSession) nextMemberChange(p governanceApproval, c *nextAdminChange) (M, error) {
	scope := p.scope
	user, epoch := str(scope, "user_id"), num(scope, "epoch")
	c.prior = num(scope, "generation")
	enable, ok := scope["enabled"].(bool)
	if !exact(scope, "user_id", "epoch", "generation", "enabled") || !isID(user) || !ok || epoch < 1 || epoch > maxInteger || c.prior < 0 || c.prior >= maxInteger {
		return nil, fail(400, "invalid_input")
	}
	var currentEpoch, generation int64
	var eligible, previous, initialized bool
	if err := a.tx.QueryRow(a.ctx, `SELECT a.epoch,a.eligible AND a.pilot AND NOT a.erased,c.all_users,c.initialized
	 FROM public.work_accounts a CROSS JOIN public.work_next_control c WHERE a.user_id=$1 AND c.singleton FOR UPDATE OF a,c`, user).
		Scan(&currentEpoch, &eligible, &previous, &initialized); err != nil {
		return nil, fail(409, "old_generation")
	}
	if epoch != currentEpoch {
		return nil, fail(409, "old_generation")
	}
	if !initialized || enable && (!eligible || a.mode != "on") {
		return nil, fail(409, "mode_rejected")
	}
	var enabled bool
	err := a.tx.QueryRow(a.ctx, `SELECT enabled,generation FROM public.work_next_members WHERE user_id=$1 FOR UPDATE`, user).Scan(&enabled, &generation)
	if err == nil {
		previous = enabled
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if c.prior != generation {
		return nil, fail(409, "old_generation")
	}
	if previous == enable {
		return nil, fail(409, "mode_rejected")
	}
	if generation == 0 {
		err = a.tx.QueryRow(a.ctx, `INSERT INTO public.work_next_members(user_id,enabled) VALUES($1,$2) RETURNING generation`, user, enable).Scan(&c.generation)
	} else {
		err = a.tx.QueryRow(a.ctx, `UPDATE public.work_next_members SET enabled=$2 WHERE user_id=$1 AND generation=$3 RETURNING generation`, user, enable, c.prior).Scan(&c.generation)
	}
	if err != nil {
		return nil, fail(409, "old_generation")
	}
	c.scope = a.digest("next-admin-member-v1", user)
	c.from, c.to = "enabled", "disabled"
	if enable {
		c.from, c.to = "disabled", "enabled"
		inventory, err := a.catalog.inventory(a.ctx, a.tx, a.now, p.reviewer)
		if err != nil {
			return nil, err
		}
		if inventory.missing != 0 || obj(inventory.report, "instances")["ready"] != true {
			return nil, fail(409, "mode_rejected")
		}
	}
	return M{"enabled": enable, "generation": c.generation}, nil
}
