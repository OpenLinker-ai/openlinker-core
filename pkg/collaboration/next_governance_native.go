package collaboration

import (
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
)

func (a *governanceSession) nextNativeChange(p governanceApproval, c *nextAdminChange) (M, error) {
	if a.catalog.version < 129 {
		return nil, fail(503, "incomplete_inventory")
	}
	scope := p.scope
	agent, operator, binding := str(scope, "agent_id"), str(scope, "operator_id"), str(scope, "native_binding")
	hash, qualified := strings.CutPrefix(binding, "native_binding.v1.")
	c.prior = num(scope, "generation")
	enable, valid := scope["enabled"].(bool)
	if !exact(scope, "agent_id", "operator_id", "native_binding", "generation", "enabled") ||
		!isID(agent) || !isID(operator) || !qualified || !governanceHash(hash) || !valid || c.prior < 0 || c.prior >= maxInteger {
		return nil, fail(400, "invalid_input")
	}
	if enable {
		var allowed bool
		err := a.tx.QueryRow(a.ctx, `SELECT a.connection_mode='runtime' AND NOT a.browser_execution_profile AND a.lifecycle_status='active'
   AND u.disabled_at IS NULL AND u.deleted_at IS NULL FROM public.agents a JOIN public.users u ON u.id=a.creator_id
   WHERE a.id=$1 AND a.creator_id=$2 FOR SHARE OF u,a`, agent, operator).Scan(&allowed)
		if err != nil || !allowed {
			return nil, fail(409, "mode_rejected")
		}
	}
	var previous bool
	var generation int64
	var owner, current string
	err := a.tx.QueryRow(a.ctx, `SELECT operator_id::text,native_binding,generation,enabled FROM public.runtime_native_bindings WHERE agent_id=$1 FOR UPDATE`, agent).Scan(&owner, &current, &generation, &previous)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if generation != c.prior || generation != 0 && owner != operator || !enable && binding != current {
		return nil, fail(409, "old_generation")
	}
	if previous == enable {
		return nil, fail(409, "mode_rejected")
	}
	if generation == 0 {
		err = a.tx.QueryRow(a.ctx, `INSERT INTO public.runtime_native_bindings(agent_id,operator_id,native_binding,enabled)
   VALUES($1,$2,$3,true) RETURNING generation`, agent, operator, binding).Scan(&c.generation)
	} else {
		err = a.tx.QueryRow(a.ctx, `UPDATE public.runtime_native_bindings SET native_binding=$3,enabled=$4
   WHERE agent_id=$1 AND operator_id=$2 AND generation=$5 RETURNING generation`, agent, operator, binding, enable, generation).Scan(&c.generation)
	}
	if err != nil || c.generation != c.prior+1 {
		return nil, fail(409, "old_generation")
	}
	c.scope = a.digest("next-admin-native-v1", M{"agent": agent, "operator": operator})
	c.from, c.to = "enabled", "disabled"
	if enable {
		c.from, c.to = "disabled", "enabled"
	}
	return M{"enabled": enable, "generation": c.generation}, nil
}
