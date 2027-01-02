package collaboration

import (
	"bytes"
	"context"
	"errors"
	"slices"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/jackc/pgx/v5"
)

func checkBackground(h *Handler, ctx context.Context, tx pgx.Tx, instance string) (*command, error) {
	if e := workauthority.CheckWrite(ctx, tx); e != nil {
		return nil, fail(503, "recovery_unverified")
	}
	c := &command{ctx: ctx, tx: tx, pool: h.pool, cfg: h.cfg, runtime: h.runtime, realm: "next", kind: "check.reconcile", nextInstance: instance}
	if e := c.loadMode(" FOR SHARE", false); e != nil {
		return nil, e
	}
	if !c.cfg.WorkItemsOn() || c.mode != "on" && c.mode != "drain" {
		return nil, fail(404, "unavailable")
	}
	return c, nil
}

func checkAssume(c *command, actor string, epoch int64) error {
	c.actor, c.epoch = actor, epoch
	err := c.tx.QueryRow(c.ctx, `SELECT a.applicant_ref,a.eligible AND a.pilot AND NOT a.erased AND a.invalidated_at IS NULL AND u.disabled_at IS NULL AND u.deleted_at IS NULL
 FROM work_accounts a JOIN users u ON u.id=a.user_id WHERE a.user_id=$1 AND a.epoch=$2 FOR SHARE OF a,u`, actor, epoch).Scan(&c.accountRef, &c.eligible)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	c.nextState = nil
	return c.loadNextPolicy()
}

func checkAuthority(ctx context.Context, h *Handler, instance string, x *checkConnection, cat *checkCatalog, actor, principal string, epoch int64, claim *checkClaim) error {
	inst := cat.installations[x.provider]
	in := M{"link_ref": x.link, "actor_ref": principal, "installation": x.installation, "credential_ref": x.credential, "scope_epoch": x.scope}
	verified, e := checkRemoteObject(ctx, str(inst, "identity_endpoint")+"/v1/identity/verify", checkSecret(inst, "identity_env"), in)
	if e != nil {
		var unavailable *checkRemoteError
		if claim != nil && errors.As(e, &unavailable) {
			return unavailable
		}
		return fail(503, "check_authority_unknown")
	}
	expires, err := checkTime(str(verified, "expires_at"))
	grants, invalid := checkResourceGrants(verified, inst, cat)
	revoke := err != nil || invalid != nil || str(verified, "actor_ref") != principal || str(verified, "link_ref") != x.link || num(verified, "installation") != x.installation || str(verified, "subject") != x.subject || str(verified, "credential_ref") != x.credential || str(verified, "evidence_ref") != x.evidence || num(verified, "scope_epoch") != x.scope
	return pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		c, e := checkBackground(h, ctx, tx, instance)
		if e != nil {
			return e
		}
		if e = checkAssume(c, actor, epoch); e != nil {
			return e
		}
		current, e := checkCatalogLoad(c.cfg)
		if e != nil {
			return e
		}
		if !bytes.Equal(canonical(inst), canonical(current.installations[x.provider])) {
			return fail(409, "connection_changed")
		}
		var version int64
		e = tx.QueryRow(ctx, `SELECT version FROM work_check_connections WHERE id=$1 AND actor=$2 AND epoch=$3 AND deployment=$4 AND incarnation=$5 AND revoked_at IS NULL FOR UPDATE`, x.id, actor, epoch, c.deployment, c.incarnation).Scan(&version)
		if errors.Is(e, pgx.ErrNoRows) {
			return nil
		}
		if e != nil {
			return e
		}
		if version != x.version {
			return fail(409, "connection_changed")
		}
		if e = c.resample(); e != nil {
			return e
		}
		if revoke || !c.now.Before(expires) || !c.eligible {
			return checkDisconnect(c, x.id, version)
		}
		if c.nextMode("tracking") == "disabled" {
			return fail(503, "check_authority_unknown")
		}
		if _, e = tx.Exec(ctx, "UPDATE work_check_connections SET verified_at=$2,expires_at=LEAST(expires_at,$3) WHERE id=$1", x.id, c.now, expires); e != nil {
			return e
		}
		for target, purposes := range x.grants {
			removed := []string{}
			for p := range purposes {
				if !slices.Contains(grants[target], p) {
					removed = append(removed, p)
				}
			}
			if len(removed) == 0 {
				continue
			}
			tag, e := tx.Exec(ctx, `UPDATE work_connection_grants SET revoked_at=$3 WHERE connection_ref=$1 AND target_ref=$2 AND purpose=ANY($4::text[]) AND revoked_at IS NULL`, x.id, target, c.now, removed)
			if e != nil {
				return e
			}
			if tag.RowsAffected() == 0 {
				continue
			}
			if e = checkNarrow(c, x.id, target, removed); e != nil {
				return e
			}
		}
		if _, e = tx.Exec(ctx, "UPDATE work_connection_grants SET verified_at=$2,expires_at=LEAST(expires_at,$3) WHERE connection_ref=$1 AND revoked_at IS NULL", x.id, c.now, expires); e != nil {
			return e
		}
		if expires.Before(x.expires) {
			return checkRevokeBindings(c, x.id)
		}
		if claim != nil {
			return tx.QueryRow(ctx, `SELECT EXISTS(
 SELECT FROM work_check_targets t JOIN work_check_groups g ON g.id=t.group_id
 JOIN work_connection_grants a ON a.connection_ref=g.connection_ref AND a.target_ref=t.target_ref
 WHERE t.id=$1 AND g.connection_ref=$2 AND g.ended_at IS NULL AND g.binding_epoch=$3 AND t.generation=$4
 AND t.lease_generation=$5 AND t.lease_until>clock_timestamp() AND a.purpose='read' AND a.revoked_at IS NULL AND a.expires_at>clock_timestamp()
 )`, claim.Target, x.id, claim.binding, claim.version, claim.lease).Scan(&claim.authorized)
		}
		return nil
	})
}

func checkNarrow(c *command, connection, target string, purposes []string) error {
	read := slices.Contains(purposes, "read")
	execute := false
	for _, p := range checkPurposes("execute") {
		if slices.Contains(purposes, p) {
			execute = true
			break
		}
	}
	if !read && !execute {
		return nil
	}
	rows, e := c.tx.Query(c.ctx, `SELECT g.id::text,g.required FROM work_check_groups g WHERE g.ended_at IS NULL AND g.connection_ref=$1
 AND (g.required OR $3) AND ($2::uuid IS NULL OR EXISTS(SELECT FROM work_check_targets t WHERE t.group_id=g.id AND t.target_ref=$2)) ORDER BY g.id FOR UPDATE`, connection, nullableID(target), read)
	if e != nil {
		return e
	}
	type entry struct {
		ID       string
		Required bool
	}
	groups, e := pgx.CollectRows(rows, pgx.RowToStructByPos[entry])
	if e != nil {
		return e
	}
	for _, g := range groups {
		if g.Required {
			if e = checkUnbind(c, g.ID, "scope_changed"); e != nil {
				return e
			}
		} else {
			if _, e = c.tx.Exec(c.ctx, `UPDATE work_target_contacts m SET remind_at=NULL FROM work_check_targets t WHERE m.target_id=t.id AND t.group_id=$1
 AND ($2::uuid IS NULL OR t.target_ref=$2) AND m.remind_at IS NOT NULL`, g.ID, nullableID(target)); e != nil {
				return e
			}
			if _, e = c.tx.Exec(c.ctx, `UPDATE work_check_targets SET freshness='unauthorized',generation=generation+1,lease_generation=lease_generation+1,
 lease_until=NULL,dirty_seq=dirty_seq+1 WHERE group_id=$1 AND ($2::uuid IS NULL OR target_ref=$2)`, g.ID, nullableID(target)); e != nil {
				return e
			}
			if e = checkBump(c, g.ID); e != nil {
				return e
			}
		}
	}
	return nil
}

func checkRevokeBindings(c *command, connection string) error {
	return checkNarrow(c, connection, "", []string{"read"})
}

func checkUnbind(c *command, group, reason string) error {
	if e := checkClearReminders(c, group, ""); e != nil {
		return e
	}
	if e := checkStopGroup(c, group, reason); e != nil {
		return e
	}
	if _, e := c.tx.Exec(c.ctx, `UPDATE work_check_groups SET binding_digest=NULL,binding_epoch=binding_epoch+1,connection_ref=NULL,lead_term=NULL,revision=revision+1 WHERE id=$1 AND required`, group); e != nil {
		return e
	}
	if _, e := c.tx.Exec(c.ctx, `DELETE FROM work_check_previews WHERE group_id=$1`, group); e != nil {
		return e
	}
	_, e := c.tx.Exec(c.ctx, `UPDATE work_check_targets SET freshness='unauthorized',generation=generation+1,lease_generation=lease_generation+1,lease_until=NULL,dirty_seq=dirty_seq+1 WHERE group_id=$1`, group)
	return e
}

func checkPreflight(c *command) error {
	h := &Handler{cfg: c.cfg, pool: c.pool, runtime: c.runtime, nextID: c.nextInstance}
	var x *checkConnection
	var cat *checkCatalog
	var principal, group string
	var epoch int64
	e := pgx.BeginFunc(c.ctx, c.pool, func(tx pgx.Tx) error {
		b, e := checkBackground(h, c.ctx, tx, c.nextInstance)
		if e != nil {
			return e
		}
		b.actor, b.loginVersion = c.actor, c.loginVersion
		if e = b.authenticate(); e != nil {
			return e
		}
		if e = b.loadNextPolicy(); e != nil {
			return e
		}
		if b.nextMode("tracking") == "disabled" {
			return fail(404, "unavailable")
		}
		connection := str(c.input, "connection_ref")
		switch c.kind {
		case "tracking.create":
			if !isID(str(c.input, "preview_ref")) {
				return fail(422, "invalid_preview")
			}
			e = tx.QueryRow(c.ctx, `SELECT COALESCE(data->>'connection_ref','') FROM work_check_previews WHERE id=$1 AND actor=$2 AND epoch=$3 AND purpose='tracking' AND used_at IS NULL`, c.input["preview_ref"], c.actor, b.epoch).Scan(&connection)
		case "required.publish":
			if !isID(str(c.input, "preview_ref")) {
				return fail(422, "invalid_preview")
			}
			e = tx.QueryRow(c.ctx, `SELECT COALESCE(settings->>'connection_ref','') FROM work_required_previews WHERE preview_ref=$1 AND actor=$2 AND epoch=$3 AND used_at IS NULL`, c.input["preview_ref"], c.actor, b.epoch).Scan(&connection)
		case "required.assembly", "required.edit", "required.consent", "required.preview", "required.submit":
			if !isID(str(c.input, "proof_ref")) {
				return fail(422, "invalid_proof")
			}
			e = tx.QueryRow(c.ctx, `SELECT group_id::text FROM work_regression_runs WHERE proof_ref=$1 AND actor=$2 AND epoch=$3 AND applicable`, c.input["proof_ref"], c.actor, b.epoch).Scan(&group)
		case "regression.preview", "regression.start", "tracking.acknowledge":
			group = str(c.target, "group_id")
		}
		if errors.Is(e, pgx.ErrNoRows) {
			return nil
		}
		if e != nil {
			return e
		}
		if group != "" {
			if !isID(group) {
				return fail(404, "unavailable")
			}
			e = tx.QueryRow(c.ctx, `SELECT g.connection_ref::text FROM work_check_groups g JOIN work_terms t ON g.lead_term=t.id AND t.ended_at IS NULL
   WHERE g.id=$1 AND t.user_id=$2 AND t.epoch=$3 AND g.connection_ref IS NOT NULL AND g.ended_at IS NULL`, group, c.actor, b.epoch).Scan(&connection)
			if errors.Is(e, pgx.ErrNoRows) {
				return nil
			}
			if e != nil {
				return e
			}
		}
		if !isID(connection) {
			return nil
		}
		cat, e = checkCatalogLoad(b.cfg)
		if e != nil {
			return e
		}
		x, e = loadCheckConnection(b, cat, connection)
		if e != nil {
			return e
		}
		epoch = b.epoch
		principal = b.digest("checks.external_actor", []any{b.actor, b.epoch})
		return nil
	})
	if e != nil || x == nil {
		return e
	}
	if e = checkAuthority(c.ctx, h, c.nextInstance, x, cat, c.actor, principal, epoch, nil); e != nil {
		return e
	}
	if group != "" && c.kind != "tracking.acknowledge" {
		return h.checkDueTargets(c.ctx, c.nextInstance, group, 8, true)
	}
	return nil
}

func init() {
	for _, kind := range []string{"tracking.preview", "tracking.create", "tracking.acknowledge", "required.policy", "required.publish", "required.eligibility", "required.take", "required.recheck", "required.bind", "regression.preview", "regression.start", "required.assembly", "required.edit", "required.consent", "required.preview", "required.submit"} {
		nextPreflight(kind, checkPreflight)
	}
}
