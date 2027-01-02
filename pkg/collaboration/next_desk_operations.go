package collaboration

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func init() {
	deskSource("operations", deskOperations)
	deskSource("interactions", deskInteractions)
}

func deskOperations(c *command, q deskQuery) ([]deskAction, string, error) {
	rows, err := q.firstRows(c, `WITH pending AS(
 SELECT op_ref,realm,kind,issued_at,admit_until,target,item_id FROM work_operations WHERE user_id=$1 AND epoch=$2 AND state='open'
 AND issued_at<=$3 AND admit_until>$3 AND retain_until>$3 AND incarnation=$4
 AND mode_epoch=CASE realm WHEN 'work' THEN $5::bigint ELSE $6::bigint END
 UNION ALL
 SELECT op_ref,'next',kind,issued_at,admit_until,target,item_id FROM work_next_operations WHERE user_id=$1 AND epoch=$2
 AND state='open' AND issued_at<=$3 AND admit_until>$3 AND retain_until>$3 AND incarnation=$4 AND deployment=$7)
 SELECT op_ref::text,realm,kind,issued_at,admit_until,target FROM pending
 WHERE (item_id IS NULL OR EXISTS(SELECT FROM work_items i WHERE i.id=pending.item_id AND i.cleared_at IS NULL
 AND (i.body_until IS NULL OR i.body_until>$3) AND (i.hold_until IS NULL OR i.hold_until>$3)))
 AND ($8::uuid[] IS NULL AND ($9::uuid IS NULL OR op_ref>$9) OR op_ref=ANY($8)) ORDER BY op_ref LIMIT $10`,
		c.actor, c.epoch, c.now, c.incarnation, c.modeEpoch, c.controlEpoch, c.deployment, q.Keys, deskAfter(q), max(q.Limit, len(q.Keys)))
	if err != nil {
		return nil, "", err
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (deskAction, error) {
		var a deskAction
		var realm, kind string
		var target M
		if err := row.Scan(&a.Key, &realm, &kind, &a.Since, &a.Hard, &target); err != nil {
			return a, err
		}
		a.Occurrence, a.Version, a.Kind, a.Role, a.Lane, a.Route, a.Object = realm+"."+a.Key, "1", "operation", "operator", "verify", "operation", a.Key
		a.Allowed = []string{"lookup", "settle"}
		a.Target = M{"op_ref": a.Key, "realm": realm}
		a.Verify = M{"op_ref": a.Key, "realm": realm, "last_checked_at": nil, "allowed": a.Allowed}
		a.Reason = "pending_receipt"
		a.covers, a.command = deskOperationTarget(target), kind
		return a, nil
	})
	if err != nil {
		return nil, "", err
	}
	return deskNextRows(q, out)
}

func deskMaskOperations(rows deskRows) {
	pending := map[string][]string{}
	for _, r := range rows {
		if r.source == "operations" && r.covers != "" {
			pending[r.covers] = append(pending[r.covers], r.command)
		}
	}
	if len(pending) == 0 {
		return
	}
	for ref, r := range rows {
		if r.source == "operations" || r.Lane == "waiting" {
			continue
		}
		for _, key := range []string{r.ref, deskOperationTarget(r.targetView())} {
			for _, kind := range pending[key] {
				if slices.Contains(r.Allowed, kind) {
					delete(rows, ref)
				}
			}
		}
	}
}

type deskAPRKey struct {
	Unsettled bool
	Key       *interaction.PendingKey
}

func deskInteractions(c *command, q deskQuery) ([]deskAction, string, error) {
	disabled := c.feature("interactions") == "disabled"
	if disabled {
		if q.Purpose == "desk" {
			return nil, "", nil
		}
		var residual, unknown bool
		if err := c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT FROM interaction_requests WHERE actor_id=$1
 AND (status='pending' AND deadline>$2 OR status='answered') AND closed_reason IS NULL),
 EXISTS(SELECT FROM interaction_requests WHERE actor_id=$1 AND status='execution_unknown')`, c.actor, c.now).Scan(&residual, &unknown); err != nil {
			return nil, "", err
		}
		if residual {
			return nil, "", fail(503, "source_unavailable")
		}
		if !unknown {
			return nil, "", nil
		}
	}
	if c.runtime == nil {
		return nil, "", fail(503, "source_unavailable")
	}
	actor, err := uuid.Parse(c.actor)
	if err != nil {
		return nil, "", err
	}
	cursor := deskAPRKey{}
	if q.After != "" {
		data, err := base64.RawURLEncoding.DecodeString(q.After)
		if err != nil || json.Unmarshal(data, &cursor) != nil {
			return nil, "", fail(409, "invalid_cursor")
		}
	}
	if disabled {
		cursor.Unsettled = true
	}
	var ids []uuid.UUID
	for _, key := range q.Keys {
		v, err := uuid.Parse(key)
		if err != nil {
			return nil, "", fail(404, "unavailable")
		}
		ids = append(ids, v)
	}
	next := ""
	var records []interaction.PendingRef
	var after *interaction.PendingKey
	if len(ids) > 0 {
		if !disabled {
			records, err = c.runtime.PendingInteractionsByID(c.ctx, c.tx, actor, ids, c.now)
			if err != nil {
				return nil, "", err
			}
		}
		more, _, err := c.runtime.UnsettledInteractions(c.ctx, c.tx, actor, nil, len(ids), ids, c.now)
		if err != nil {
			return nil, "", err
		}
		records = append(records, more...)
	} else {
		if !cursor.Unsettled {
			records, after, err = c.runtime.PendingInteractions(c.ctx, c.tx, actor, cursor.Key, q.Limit, c.now)
		} else {
			records, after, err = c.runtime.UnsettledInteractions(c.ctx, c.tx, actor, cursor.Key, q.Limit, nil, c.now)
		}
		if err != nil {
			return nil, "", err
		}
		if after != nil || !cursor.Unsettled {
			next = base64.RawURLEncoding.EncodeToString(canonical(deskAPRKey{Unsettled: cursor.Unsettled || after == nil, Key: after}))
		}
	}
	actions := make([]deskAction, 0, len(records))
	for _, v := range records {
		if disabled && v.Status != "execution_unknown" {
			continue
		}
		key := v.ID.String()
		a := deskAction{Key: key, Occurrence: fmt.Sprintf("%s.%s.%d", key, v.Status, v.ActorGeneration), Version: fmt.Sprint(v.PolicyVersion),
			Kind: v.Kind, Lane: "mine", Role: "approver", Route: "interaction", Object: key, Since: v.CreatedAt, Hard: v.Deadline,
			Target: M{"request_ref": key}, Allowed: []string{"lookup"}}
		switch v.Status {
		case "pending":
			if v.Kind == "approval" {
				a.Allowed = append(a.Allowed, "approve", "deny")
			} else {
				a.Allowed = append(a.Allowed, "answer", "deny")
			}
		case "answered":
			a.Kind, a.Lane, a.Reason, a.Hard = "wait_acknowledgement", "waiting", "confirmation_pending", time.Time{}
		case "execution_unknown":
			a.Kind, a.Lane, a.Reason, a.Hard = "verify_execution", "verify", "execution_unknown", time.Time{}
			a.Disposition = "specialist"
			a.Verify = M{"realm": "interaction", "allowed": a.Allowed, "last_checked_at": nil}
		default:
			continue
		}
		actions = append(actions, a)
	}
	return actions, next, nil
}
