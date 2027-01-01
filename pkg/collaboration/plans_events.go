package collaboration

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PlanDelivery struct {
	ConnectionID  string
	DeliveryID    string
	ObjectRef     string
	OccurredAt    *time.Time
	SourceVersion *int64
	ContentDigest string
	Regression    bool
}

func (d PlanDelivery) SigningBytes() ([]byte, error) {
	if !isID(d.ConnectionID) || !validText(d.DeliveryID, 128) || !validText(d.ObjectRef, 128) ||
		(d.SourceVersion != nil && *d.SourceVersion < 0) || len(d.ContentDigest) != 64 || strings.ToLower(d.ContentDigest) != d.ContentDigest {
		return nil, fail(422, "invalid_event")
	}
	if _, e := hex.DecodeString(d.ContentDigest); e != nil {
		return nil, fail(422, "invalid_event")
	}
	var instant any
	if d.OccurredAt != nil {
		if d.OccurredAt.Year() < 1 || d.OccurredAt.Year() > 9999 || d.OccurredAt.Nanosecond()%1000 != 0 {
			return nil, fail(422, "invalid_event")
		}
		instant = d.OccurredAt.UTC().Format(time.RFC3339Nano)
	}
	return canonical([]any{"openlinker/plan-delivery/v1", d.ConnectionID, d.DeliveryID, d.ObjectRef, instant, d.SourceVersion, d.ContentDigest, d.Regression}), nil
}

func ReceivePlanDelivery(ctx context.Context, pool *pgxpool.Pool, d PlanDelivery, signature []byte) (string, error) {
	return receivePlanDelivery(ctx, pool, nil, d, signature)
}

func receivePlanDelivery(ctx context.Context, pool *pgxpool.Pool, tx pgx.Tx, d PlanDelivery, signature []byte) (string, error) {
	data, e := d.SigningBytes()
	if e != nil {
		return "", e
	}
	if len(signature) != ed25519.SignatureSize {
		return "", fail(404, "unavailable")
	}
	envelope := sha256.Sum256(data)
	content, _ := hex.DecodeString(d.ContentDigest)
	var receipt string
	receive := func(tx pgx.Tx) error {
		c := &command{ctx: ctx, tx: tx, pool: pool}
		if e := c.loadMode(" FOR SHARE", false); e != nil {
			return e
		}
		if c.mode != "on" || c.feature("plans") != "on" {
			return fail(404, "unavailable")
		}
		var public []byte
		var owner string
		var epoch int64
		var until time.Time
		e := tx.QueryRow(ctx, `SELECT s.public_key,s.owner_id::text,s.owner_epoch,s.expires_at FROM work_plan_connections s
		 JOIN work_plan_objects o ON o.connection_id=s.id WHERE s.id=$1 AND o.object_ref=$2
		 AND s.revoked_at IS NULL AND o.revoked_at IS NULL AND s.created_at<=clock_timestamp() AND o.approved_at<=clock_timestamp() FOR SHARE OF s,o`, d.ConnectionID, d.ObjectRef).Scan(&public, &owner, &epoch, &until)
		if e != nil {
			return e
		}
		if len(public) != ed25519.PublicKeySize || !ed25519.Verify(public, data, signature) {
			return fail(404, "unavailable")
		}
		if _, e = planCheckAccount(c, owner, epoch, false); e != nil {
			return e
		}
		if e = c.resample(); e != nil {
			return e
		}
		if !c.now.Before(until) {
			return fail(404, "unavailable")
		}
		e = tx.QueryRow(ctx, `INSERT INTO work_plan_deliveries(connection_id,delivery_id,object_ref,occurred_at,source_version,content_digest,envelope_digest,regression,received_at)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(connection_id,delivery_id) DO NOTHING RETURNING id::text`,
			d.ConnectionID, d.DeliveryID, d.ObjectRef, d.OccurredAt, d.SourceVersion, content, envelope[:], d.Regression, c.now).Scan(&receipt)
		if errors.Is(e, pgx.ErrNoRows) {
			var digest []byte
			e = tx.QueryRow(ctx, "SELECT id::text,envelope_digest FROM work_plan_deliveries WHERE connection_id=$1 AND delivery_id=$2 FOR SHARE", d.ConnectionID, d.DeliveryID).Scan(&receipt, &digest)
			if e != nil {
				return e
			}
			if !bytes.Equal(envelope[:], digest) {
				return fail(409, "delivery_conflict")
			}
			return nil
		}
		if e != nil {
			return e
		}
		_, e = tx.Exec(ctx, `INSERT INTO work_plan_jobs(plan_id,source,binding_id,delivery_ref,planned_at,due_at,created_at,next_try)
		 SELECT b.plan_id,'external',b.id,$1,$2,$3,$3,$3
		 FROM work_plan_bindings b JOIN work_plans p ON p.id=b.plan_id
		 WHERE b.connection_id=$4 AND b.object_ref=$5 AND b.ended_at IS NULL
		  AND p.owner_id=$6 AND p.owner_epoch=$7 AND p.goal='draft' AND p.deleted_at IS NULL AND p.enabled AND p.incarnation=$8
		 ORDER BY p.id`, receipt, d.OccurredAt, c.now, d.ConnectionID, d.ObjectRef, owner, epoch, c.incarnation)
		return e
	}
	if tx == nil {
		e = pgx.BeginFunc(ctx, pool, receive)
	} else {
		e = receive(tx)
	}
	if e != nil {
		return "", e
	}
	return receipt, nil
}

func planCanBind(c *command, p *workPlan) error {
	var until time.Time
	e := c.tx.QueryRow(c.ctx, `SELECT s.expires_at FROM work_plan_connections s JOIN work_plan_objects o ON o.connection_id=s.id
		WHERE s.id=$1 AND o.object_ref=$2 AND s.owner_id=$3 AND s.owner_epoch=$4 AND s.revoked_at IS NULL AND o.revoked_at IS NULL AND s.created_at<=clock_timestamp() AND o.approved_at<=clock_timestamp()
		FOR SHARE OF s,o`, str(c.input, "connection_id"), str(c.input, "object_ref"), p.Owner, p.Epoch).Scan(&until)
	if e != nil {
		return e
	}
	if e = c.resample(); e != nil {
		return e
	}
	if !c.now.Before(until) {
		return fail(404, "unavailable")
	}
	return nil
}

func planBindingWrite(c *command, p *workPlan) (M, error) {
	var bid string
	if c.kind == "plan.bind" {
		if e := planCanBind(c, p); e != nil {
			return nil, e
		}
		bid = id()
		tag, e := c.tx.Exec(c.ctx, `INSERT INTO work_plan_bindings(id,plan_id,connection_id,object_ref,bound_at)
		 VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, bid, p.ID, str(c.input, "connection_id"), str(c.input, "object_ref"), c.now)
		if e != nil {
			return nil, e
		}
		if tag.RowsAffected() != 1 {
			return nil, fail(409, "already_bound")
		}
	} else {
		bid = str(c.target, "binding_id")
		tag, e := c.tx.Exec(c.ctx, `UPDATE work_plan_bindings SET ended_at=$3,high_version=NULL,high_digest=NULL
		 WHERE plan_id=$1 AND id=$2 AND ended_at IS NULL`, p.ID, bid, c.now)
		if e != nil {
			return nil, e
		}
		if tag.RowsAffected() != 1 {
			return nil, fail(404, "unavailable")
		}
		_, e = c.tx.Exec(c.ctx, `UPDATE work_plan_jobs SET processed_at=$3,status='ignored',reason='unbound'
		 WHERE plan_id=$1 AND binding_id=$2 AND processed_at IS NULL`, p.ID, bid, c.now)
		if e != nil {
			return nil, e
		}
	}
	_, e := c.tx.Exec(c.ctx, "UPDATE work_plans SET revision=revision+1,updated_at=$2 WHERE id=$1", p.ID, c.now)
	if e != nil {
		return nil, e
	}
	p.Revision++
	result := p.result()
	delete(result, "enabled")
	result["binding_id"] = bid
	return result, nil
}

func planConnections(c *command) (M, error) {
	if e := planQueries(c, false); e != nil {
		return nil, e
	}
	pid := c.query.Get("plan_id")
	if pid != "" {
		p, e := planLoad(c, pid, false)
		if e != nil {
			return nil, e
		}
		if p.Goal != "draft" || p.Replaced {
			return nil, fail(404, "unavailable")
		}
	}
	return planPage(c, `SELECT jsonb_build_object('connection_id',s.id,'object_ref',o.object_ref,'label',o.label)
	 FROM work_plan_connections s JOIN work_plan_objects o ON o.connection_id=s.id
	 WHERE s.owner_id=$1 AND s.owner_epoch=$2 AND s.revoked_at IS NULL AND o.revoked_at IS NULL AND s.created_at<=clock_timestamp() AND o.approved_at<=clock_timestamp() AND s.expires_at>clock_timestamp()
	 AND NOT EXISTS(SELECT 1 FROM work_plan_bindings b WHERE b.plan_id=$3 AND b.connection_id=s.id
	    AND b.object_ref=o.object_ref AND b.ended_at IS NULL)
	 ORDER BY s.id,o.object_ref`, c.actor, c.epoch, planOptional(pid))
}

const planBindingSources = `
 FROM work_plan_bindings b JOIN work_plan_connections s ON s.id=b.connection_id
 JOIN work_plan_objects o ON o.connection_id=s.id AND o.object_ref=b.object_ref `

const planBindingLive = `
 WHERE b.plan_id=$1 AND b.ended_at IS NULL AND s.owner_id=$2 AND s.owner_epoch=$3
 AND s.revoked_at IS NULL AND o.revoked_at IS NULL AND s.created_at<=clock_timestamp() AND o.approved_at<=clock_timestamp() AND s.expires_at>clock_timestamp() `

func planBindings(c *command) (M, error) {
	p, e := planLoad(c, str(c.target, "plan_id"), false)
	if e != nil {
		return nil, e
	}
	if e = planQueries(c, false); e != nil {
		return nil, e
	}
	return planPage(c, `SELECT jsonb_build_object('binding_id',b.id,'connection_id',b.connection_id,'object_ref',o.object_ref,'label',o.label)`+planBindingSources+planBindingLive+
		`ORDER BY b.bound_at DESC,b.id`, p.ID, c.actor, c.epoch)
}

func planEvents(c *command) (M, error) {
	p, e := planLoad(c, str(c.target, "plan_id"), false)
	if e != nil {
		return nil, e
	}
	if e = planQueries(c, false); e != nil {
		return nil, e
	}
	return planPage(c, `SELECT jsonb_build_object('event_ref',j.id,'status',j.status,'period_key',j.period_key,'received_at',j.created_at)`+planBindingSources+
		`JOIN work_plan_jobs j ON b.id=j.binding_id AND b.plan_id=j.plan_id`+planBindingLive+
		`AND j.created_at>clock_timestamp()-interval '720 hours' ORDER BY j.created_at DESC,j.id`, p.ID, c.actor, c.epoch)
}

func (j *planJob) checkDelivery(c *command, p *workPlan) (string, error) {
	if p.Goal != "draft" {
		return "unmapped", nil
	}
	var bound, approved, until time.Time
	var high *int64
	var last []byte
	var regression bool
	e := c.tx.QueryRow(c.ctx, `SELECT b.bound_at,o.approved_at,s.expires_at,b.high_version,b.high_digest,d.source_version,d.content_digest,d.regression
	 FROM work_plan_bindings b JOIN work_plan_connections s ON s.id=b.connection_id
	 JOIN work_plan_objects o ON o.connection_id=s.id AND o.object_ref=b.object_ref
	 JOIN work_plan_deliveries d ON d.id=$1 AND d.connection_id=b.connection_id AND d.object_ref=b.object_ref
	 WHERE b.id=$2 AND b.plan_id=$3 AND b.ended_at IS NULL AND s.owner_id=$4 AND s.owner_epoch=$5
	  AND s.revoked_at IS NULL AND o.revoked_at IS NULL AND s.created_at<=clock_timestamp() AND o.approved_at<=clock_timestamp() AND d.occurred_at IS NOT DISTINCT FROM $6::timestamptz
	 FOR UPDATE OF b FOR SHARE OF o,s,d`, j.Delivery, j.Binding, p.ID, p.Owner, p.Epoch, j.At).Scan(&bound, &approved, &until, &high, &last, &j.SourceVersion, &j.Digest, &regression)
	if errors.Is(e, pgx.ErrNoRows) {
		return "unmapped", nil
	}
	if e != nil {
		return "", e
	}
	if e = c.resample(); e != nil {
		return "", e
	}
	if !c.now.Before(until) {
		return "unmapped", nil
	}
	j.PermissionEnd = until
	if j.At == nil || j.SourceVersion == nil || regression {
		return "needs_check", nil
	}
	if j.At.Before(bound) || j.At.Before(approved) {
		return "unmapped", nil
	}
	if high != nil {
		if *j.SourceVersion < *high {
			return "old_version", nil
		}
		if *j.SourceVersion == *high {
			if !bytes.Equal(last, j.Digest) {
				return "needs_check", nil
			}
			return "duplicate", nil
		}
	}
	return "", nil
}
