package collaboration

import (
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

const (
	delegationSlotLimit = 500
	delegationCostLimit = 1_000_000_000
)

func (a *governanceSession) nextDelegationChange(p governanceApproval, c *nextAdminChange) (M, error) {
	if a.catalog.version < 135 {
		return nil, fail(503, "incomplete_inventory")
	}
	c.prior = num(p.scope, "generation")
	if c.prior < 0 || c.prior >= maxInteger {
		return nil, fail(400, "invalid_input")
	}
	switch str(p.scope, "kind") {
	case "policy":
		return a.nextDelegationPolicy(p, c)
	case "pilot":
		return a.nextDelegationPilot(p, c)
	case "target":
		return a.nextDelegationTarget(p, c)
	default:
		return nil, fail(400, "invalid_input")
	}
}

func delegationWithin(value, limit int64) bool { return value >= 1 && value <= limit }

func (a *governanceSession) delegationReady(reviewer string) error {
	if a.mode != "on" {
		return fail(409, "mode_rejected")
	}
	inventory, err := a.catalog.inventory(a.ctx, a.tx, a.now, reviewer)
	if err != nil {
		return err
	}
	if inventory.missing != 0 || obj(inventory.report, "instances")["ready"] != true {
		return fail(409, "mode_rejected")
	}
	return nil
}

func (a *governanceSession) delegationDrained() error {
	if err := a.resample(); err != nil {
		return err
	}
	inventory, err := a.catalog.inventory(a.ctx, a.tx, a.now, nil)
	if err != nil {
		return err
	}
	if inventory.missing != 0 || inventory.blocks["delegation"] != 0 {
		return fail(409, "drain_incomplete")
	}
	return nil
}

func delegationOutcome(c *nextAdminChange, generation int64) error {
	if generation != c.prior {
		return fail(409, "old_generation")
	}
	if c.from == c.to {
		return fail(409, "mode_rejected")
	}
	return nil
}

func delegationStored(c *nextAdminChange, err error) error {
	if err != nil {
		return err
	}
	if c.generation != c.prior+1 {
		return fail(409, "old_generation")
	}
	return nil
}

func (a *governanceSession) lockDelegationPolicy() error {
	var generation int64
	err := a.tx.QueryRow(a.ctx, `SELECT generation FROM public.runtime_delegation_policy WHERE deployment_id=$1 FOR UPDATE`, a.deployment).Scan(&generation)
	if errors.Is(err, pgx.ErrNoRows) {
		return fail(409, "mode_rejected")
	}
	return err
}

func (a *governanceSession) nextDelegationPolicy(p governanceApproval, c *nextAdminChange) (M, error) {
	s := p.scope
	mode := str(s, "mode")
	limits := [6]int64{}
	for i, name := range []string{"max_parallel", "global_slots", "user_slots", "global_cost", "user_cost", "parent_cost"} {
		limits[i] = num(s, name)
	}
	if !exact(s, "kind", "mode", "generation", "max_parallel", "global_slots", "user_slots", "global_cost", "user_cost", "parent_cost") ||
		mode != "on" && mode != "finishing" && mode != "disabled" ||
		!delegationWithin(limits[0], 4) || !delegationWithin(limits[1], delegationSlotLimit) || !delegationWithin(limits[2], limits[1]) ||
		!delegationWithin(limits[3], maxInteger) || !delegationWithin(limits[4], limits[3]) || !delegationWithin(limits[5], limits[4]) {
		return nil, fail(400, "invalid_input")
	}
	described := func(mode string, v [6]int64) string {
		return fmt.Sprintf("%s:%d:%d:%d:%d:%d:%d", mode, v[0], v[1], v[2], v[3], v[4], v[5])
	}
	previous, stored, generation := "disabled", [6]int64{}, int64(0)
	err := a.tx.QueryRow(a.ctx, `SELECT mode,max_parallel,global_slots,user_slots,global_cost,user_cost,parent_cost,generation
 FROM public.runtime_delegation_policy WHERE deployment_id=$1 FOR UPDATE`, a.deployment).
		Scan(&previous, &stored[0], &stored[1], &stored[2], &stored[3], &stored[4], &stored[5], &generation)
	c.from, c.to = described(previous, stored), described(mode, limits)
	if errors.Is(err, pgx.ErrNoRows) {
		c.from = "none"
	} else if err != nil {
		return nil, err
	}
	if err = delegationOutcome(c, generation); err != nil {
		return nil, err
	}
	if previous == "disabled" && mode == "finishing" {
		return nil, fail(409, "mode_rejected")
	}
	if mode == "on" {
		if err = a.delegationReady(p.reviewer); err != nil {
			return nil, err
		}
	}
	if generation == 0 {
		err = a.tx.QueryRow(a.ctx, `INSERT INTO public.runtime_delegation_policy(deployment_id,mode,max_parallel,global_slots,user_slots,global_cost,user_cost,parent_cost)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING RETURNING generation`,
			a.deployment, mode, limits[0], limits[1], limits[2], limits[3], limits[4], limits[5]).Scan(&c.generation)
	} else {
		err = a.tx.QueryRow(a.ctx, `UPDATE public.runtime_delegation_policy SET mode=$2,max_parallel=$3,global_slots=$4,user_slots=$5,global_cost=$6,user_cost=$7,parent_cost=$8
 WHERE deployment_id=$1 AND generation=$9 RETURNING generation`,
			a.deployment, mode, limits[0], limits[1], limits[2], limits[3], limits[4], limits[5], generation).Scan(&c.generation)
	}
	if err = delegationStored(c, delegationMissed(err)); err != nil {
		return nil, err
	}
	if mode == "disabled" {
		if err = a.delegationDrained(); err != nil {
			return nil, err
		}
	}
	c.scope = a.digest("next-admin-delegation-policy-v1", a.deployment)
	return M{"kind": "policy", "mode": mode, "generation": c.generation}, nil
}

func delegationMissed(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return fail(409, "old_generation")
	}
	return err
}

func delegationState(enabled bool) string {
	if enabled {
		return "enabled"
	}
	return "disabled"
}

func (a *governanceSession) nextDelegationPilot(p governanceApproval, c *nextAdminChange) (M, error) {
	s := p.scope
	user, epoch, parallel := str(s, "user_id"), num(s, "epoch"), num(s, "max_parallel")
	enable, valid := s["enabled"].(bool)
	if !exact(s, "kind", "user_id", "epoch", "generation", "enabled", "max_parallel") || !isID(user) || !valid ||
		epoch < 0 || epoch > maxInteger || !delegationWithin(parallel, 4) {
		return nil, fail(400, "invalid_input")
	}
	var active bool
	var current int64
	err := a.tx.QueryRow(a.ctx, `SELECT u.disabled_at IS NULL AND u.deleted_at IS NULL AND (w.user_id IS NULL OR NOT w.erased AND w.invalidated_at IS NULL),
 coalesce(w.epoch,0) FROM public.users u LEFT JOIN public.work_accounts w ON w.user_id=u.id WHERE u.id=$1 FOR SHARE OF u`, user).Scan(&active, &current)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fail(409, "mode_rejected")
	}
	if err != nil {
		return nil, err
	}
	if current != epoch {
		return nil, fail(409, "old_generation")
	}
	if err = a.lockDelegationPolicy(); err != nil {
		return nil, err
	}
	var enabled bool
	var stored, generation int64
	err = a.tx.QueryRow(a.ctx, `SELECT enabled,max_parallel,generation FROM public.runtime_delegation_pilots WHERE deployment_id=$1 AND user_id=$2 FOR UPDATE`,
		a.deployment, user).Scan(&enabled, &stored, &generation)
	c.from, c.to = fmt.Sprintf("%s:%d", delegationState(enabled), stored), fmt.Sprintf("%s:%d", delegationState(enable), parallel)
	if errors.Is(err, pgx.ErrNoRows) {
		c.from = "none"
	} else if err != nil {
		return nil, err
	}
	if err = delegationOutcome(c, generation); err != nil {
		return nil, err
	}
	if !enable && (!enabled || stored != parallel) || enable && !active {
		return nil, fail(409, "mode_rejected")
	}
	if enable {
		if err = a.delegationReady(p.reviewer); err != nil {
			return nil, err
		}
	}
	if generation == 0 {
		err = a.tx.QueryRow(a.ctx, `INSERT INTO public.runtime_delegation_pilots(deployment_id,user_id,enabled,max_parallel) VALUES($1,$2,true,$3) RETURNING generation`,
			a.deployment, user, parallel).Scan(&c.generation)
	} else {
		err = a.tx.QueryRow(a.ctx, `UPDATE public.runtime_delegation_pilots SET enabled=$3,max_parallel=$4 WHERE deployment_id=$1 AND user_id=$2 AND generation=$5 RETURNING generation`,
			a.deployment, user, enable, parallel, generation).Scan(&c.generation)
	}
	if err = delegationStored(c, delegationMissed(err)); err != nil {
		return nil, err
	}
	c.scope = a.digest("next-admin-delegation-pilot-v1", user)
	return M{"kind": "pilot", "enabled": enable, "generation": c.generation}, nil
}

func (a *governanceSession) nextDelegationTarget(p governanceApproval, c *nextAdminChange) (M, error) {
	s := p.scope
	parent, target, operator := str(s, "parent_agent_id"), str(s, "target_agent_id"), str(s, "operator_id")
	native, cost := num(s, "native_generation"), num(s, "cost_units")
	enable, valid := s["enabled"].(bool)
	if !exact(s, "kind", "parent_agent_id", "target_agent_id", "operator_id", "native_generation", "cost_units", "generation", "enabled") ||
		!isID(parent) || !isID(target) || !isID(operator) || parent == target || !valid ||
		!delegationWithin(native, maxInteger) || !delegationWithin(cost, delegationCostLimit) {
		return nil, fail(400, "invalid_input")
	}
	var usable bool
	err := a.tx.QueryRow(a.ctx, `WITH pair AS MATERIALIZED (
  SELECT id,creator_id,connection_mode='runtime' AND NOT browser_execution_profile AND lifecycle_status='active' AS active
  FROM public.agents WHERE id=ANY(ARRAY[$1,$2]::uuid[]) ORDER BY id FOR SHARE
 ) SELECT count(*)=2 AND bool_and(p.active AND u.disabled_at IS NULL AND u.deleted_at IS NULL)
 AND bool_and(p.id<>$2 OR p.creator_id=$3) FROM pair p JOIN public.users u ON u.id=p.creator_id`, parent, target, operator).Scan(&usable)
	if err != nil {
		return nil, err
	}
	var proven bool
	err = a.tx.QueryRow(a.ctx, `SELECT enabled AND operator_id=$2 AND generation=$3 FROM public.runtime_native_bindings WHERE agent_id=$1 FOR SHARE`,
		target, operator, native).Scan(&proven)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if err = a.lockDelegationPolicy(); err != nil {
		return nil, err
	}
	var enabled, same bool
	var storedNative, storedCost, generation int64
	err = a.tx.QueryRow(a.ctx, `SELECT readonly_verified,coalesce(native_generation,0),cost_units,generation,operator_id=$4
 FROM public.runtime_delegation_targets WHERE deployment_id=$1 AND parent_agent_id=$2 AND target_agent_id=$3 FOR UPDATE`,
		a.deployment, parent, target, operator).Scan(&enabled, &storedNative, &storedCost, &generation, &same)
	describe := func(enabled bool, native, cost int64) string {
		if native == 0 {
			return fmt.Sprintf("%s:%d", delegationState(enabled), cost)
		}
		return fmt.Sprintf("%s:%d:%d", delegationState(enabled), native, cost)
	}
	c.from, c.to = describe(enabled, storedNative, storedCost), describe(enable, native, cost)
	if errors.Is(err, pgx.ErrNoRows) {
		c.from = "none"
	} else if err != nil {
		return nil, err
	}
	if err = delegationOutcome(c, generation); err != nil {
		return nil, err
	}
	if !enable && (!enabled || !same || storedNative != native || storedCost != cost) || enable && (!usable || !proven) {
		return nil, fail(409, "mode_rejected")
	}
	if enable {
		var siblings int
		if err = a.tx.QueryRow(a.ctx, `SELECT count(*) FROM public.runtime_delegation_targets
 WHERE deployment_id=$1 AND parent_agent_id=$2 AND target_agent_id<>$3 AND readonly_verified`, a.deployment, parent, target).Scan(&siblings); err != nil {
			return nil, err
		}
		if siblings >= 32 {
			return nil, fail(409, "mode_rejected")
		}
		if err = a.delegationReady(p.reviewer); err != nil {
			return nil, err
		}
	}
	if generation == 0 {
		err = a.tx.QueryRow(a.ctx, `INSERT INTO public.runtime_delegation_targets(deployment_id,parent_agent_id,target_agent_id,operator_id,readonly_verified,native_generation,cost_units)
 VALUES($1,$2,$3,$4,true,$5,$6) RETURNING generation`, a.deployment, parent, target, operator, native, cost).Scan(&c.generation)
	} else {
		err = a.tx.QueryRow(a.ctx, `UPDATE public.runtime_delegation_targets SET operator_id=$4,readonly_verified=$5,native_generation=$6,cost_units=$7
 WHERE deployment_id=$1 AND parent_agent_id=$2 AND target_agent_id=$3 AND generation=$8 RETURNING generation`,
			a.deployment, parent, target, operator, enable, native, cost, generation).Scan(&c.generation)
	}
	if err = delegationStored(c, delegationMissed(err)); err != nil {
		return nil, err
	}
	c.scope = a.digest("next-admin-delegation-target-v1", M{"parent": parent, "target": target})
	return M{"kind": "target", "enabled": enable, "generation": c.generation}, nil
}
