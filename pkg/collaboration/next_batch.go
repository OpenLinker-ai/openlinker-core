package collaboration

import (
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

func init() {
	deskSource("delegation", deskDelegations)
}

func deskDelegations(c *command, q deskQuery) ([]deskAction, string, error) {
	limit := min(100, max(1, q.Limit))
	args := pgx.NamedArgs{
		"actor": c.actor, "epoch": c.epoch, "token": c.loginVersion, "deployment": c.deployment,
		"incarnation": c.incarnation, "control": c.controlEpoch, "now": c.now, "residual": q.Purpose != "desk",
	}
	query := `SELECT a.launch_intent::text,a.preview_ref::text,coalesce(a.parent_run_id::text,''),a.state,
		a.policy_generation,a.pilot_generation,a.revision,coalesce(b.revision,0),
		coalesce(a.consumed_at,a.authorized_at),a.expires_at,a.finish_by,b.checked_at,v.current_grant,
		(a.state IN ('closed','expired','revoked') OR b.sealed_at IS NOT NULL OR a.finish_by<=@now OR v.needs_stop OR
		 EXISTS(SELECT FROM runtime_delegation_slots s WHERE s.batch_ref=b.batch_ref AND s.state IN ('unknown','stop_requested')))
		FROM runtime_delegation_authorizations a
		LEFT JOIN runs r ON r.id=a.parent_run_id AND r.user_id=a.actor_id AND r.agent_id=a.parent_agent_id
		LEFT JOIN runtime_delegation_batches b ON b.preview_ref=a.preview_ref AND b.parent_run_id=r.id
			AND b.parent_attempt_id=a.parent_attempt_id AND b.authorization_ref=a.authorization_ref
		CROSS JOIN LATERAL (
			SELECT a.account_epoch=@epoch AND a.token_version=@token AND a.incarnation=@incarnation AND a.control_epoch=@control
				AND EXISTS(SELECT FROM runtime_delegation_policy p JOIN runtime_delegation_pilots m USING(deployment_id)
					WHERE p.deployment_id=a.deployment_id AND m.user_id=a.actor_id AND m.enabled AND p.mode='on'
					AND m.generation=a.pilot_generation AND p.generation=a.policy_generation) AS current_grant,
				EXISTS(SELECT FROM runtime_delegation_capacity k LEFT JOIN runs child ON child.id=k.child_run_id
					WHERE k.active AND k.parent_run_id=r.id AND k.parent_attempt_id=a.parent_attempt_id
					AND k.deployment_id=a.deployment_id AND k.actor_id=a.actor_id
					AND (k.kind='single' AND (r.status<>'running' OR child.status IS DISTINCT FROM 'running'
						OR a.state<>'consumed') OR b.finished_at IS NOT NULL)) AS needs_stop
		) v
		WHERE a.actor_id=@actor AND a.deployment_id=@deployment
		AND ((@residual AND v.current_grant AND a.state='authorized' AND a.expires_at>@now)
		 OR (r.id IS NOT NULL AND (v.current_grant OR @residual) AND (v.needs_stop OR b.finished_at IS NULL
			AND (b.batch_ref IS NOT NULL OR a.state='consumed' AND r.status='running'))))`
	if len(q.Keys) != 0 {
		for _, key := range q.Keys {
			if !isID(key) {
				return nil, "", fail(404, "unavailable")
			}
		}
		query += " AND a.launch_intent=ANY(@keys::uuid[]) ORDER BY a.launch_intent"
		args["keys"] = q.Keys
	} else {
		if q.After != "" {
			if !isID(q.After) {
				return nil, "", fail(400, "invalid_query")
			}
			query += " AND a.launch_intent>@after"
			args["after"] = q.After
		}
		query += " ORDER BY a.launch_intent LIMIT @limit"
		args["limit"] = limit + 1
	}
	rows, err := q.firstRows(c, query, args)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	out := make([]deskAction, 0)
	var next string
	for rows.Next() {
		if len(q.Keys) == 0 && len(out) == limit {
			next = out[len(out)-1].Key
			break
		}
		var intent, preview, run, state string
		var policy, pilot, revision, group int64
		var since, expiry, finish time.Time
		var checked *time.Time
		var current, verify bool
		if err = rows.Scan(&intent, &preview, &run, &state, &policy, &pilot, &revision, &group, &since, &expiry, &finish, &checked, &current, &verify); err != nil {
			return nil, "", err
		}
		a := deskAction{Key: intent, Occurrence: fmt.Sprintf("%s.%d.%d.%s", preview, policy, pilot, state),
			Version: fmt.Sprintf("%d.%d", revision, group), Role: "owner", Lane: "waiting", Kind: "delegation_wait",
			Route: "delegation", Object: intent, Target: M{"intent_id": intent}, Since: since.UTC(), Due: finish.UTC(),
			Reason: "delegation_pending", Disposition: "original"}
		if state == "authorized" {
			a.Lane, a.Kind, a.Reason = "mine", "delegation_revoke", "authorization_active"
			a.Hard, a.Due, a.NextCheck = expiry.UTC(), expiry.UTC(), expiry.UTC()
			a.Allowed = []string{"revoke"}
		} else if verify || !current {
			a.Lane, a.Kind, a.Reason = "verify", "delegation_verify", "execution_unknown"
			a.Verify = M{"realm": "runtime", "run_ref": run, "last_checked_at": nil, "allowed": []string{"lookup"}}
			if !current {
				a.Occurrence += fmt.Sprintf(".residual.%d.%d.%d", c.loginVersion, c.incarnation, c.controlEpoch)
				a.Disposition, a.Allowed, a.Due = "specialist", []string{"lookup"}, time.Time{}
				a.Verify = M{"realm": "runtime", "op_ref": intent, "last_checked_at": nil, "allowed": a.Allowed}
			}
			if checked != nil {
				a.Verify["last_checked_at"] = checked.UTC()
			}
		}
		out = append(out, a)
	}
	return out, next, rows.Err()
}
