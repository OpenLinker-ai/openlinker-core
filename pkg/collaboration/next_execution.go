package collaboration

import (
	"bytes"
	"context"
	"crypto/hmac"
	"errors"
)

func (c *command) nextBound(r *nextRule) (*nextOp, error) {
	o, e := c.nextGet("key_digest", c.digest("next.key.v2", c.rawKey), true)
	if e != nil {
		return nil, e
	}
	if !hmac.Equal([]byte(o.fingerprint), []byte(c.nextFingerprint(r, o.versions))) {
		return nil, fail(409, "key_conflict")
	}
	c.opRef, c.itemID, c.termID = o.ref, o.item, o.term
	return o, nil
}

func (c *command) nextPrepareRemote(rule *nextRule) error {
	probe := *c
	tx, e := c.pool.Begin(c.ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback(context.Background())
	probe.tx = tx
	if e = probe.nextAuthorize(); e != nil {
		return e
	}
	o, e := probe.nextBound(rule)
	if e != nil {
		return e
	}
	if o.state != "open" || !probe.nextAllowed(rule) || !bytes.Equal(canonical(o.versions), canonical(probe.nextGenerations(o.feature))) {
		return nil
	}
	if e = tx.Rollback(c.ctx); e != nil {
		return e
	}
	probe.tx = nil
	for _, fn := range rule.preflight {
		if e = fn(&probe); e != nil {
			return e
		}
	}
	c.metadata = probe.metadata
	return nil
}

func (c *command) nextExecute() (M, error) {
	r := nextRules[c.kind]
	o, e := c.nextBound(r)
	if e != nil {
		return nil, e
	}
	switch o.state {
	case "committed":
		return c.nextVisible(o)
	case "rejected":
		return nil, &problem{status: o.status, reason: o.reason, ticket: "rejected"}
	case "closed_unused":
		status := 409
		if o.reason == "expired" {
			status = 410
		}
		return nil, &problem{status: status, reason: o.reason, ticket: "closed_unused"}
	}
	if !c.nextState.coherent {
		return nil, fail(503, "instance_unavailable")
	}
	if !c.nextAllowed(r) {
		return nil, fail(403, "command_unavailable")
	}
	if !bytes.Equal(canonical(o.versions), canonical(c.nextGenerations(o.feature))) {
		return nil, fail(409, "generation_changed")
	}
	outer := c.tx
	sp, e := outer.Begin(c.ctx)
	if e != nil {
		return nil, e
	}
	task := *c
	task.tx = sp
	view, e := task.nextApply(r, o)
	if e == nil {
		if err := sp.Commit(c.ctx); err != nil {
			return nil, err
		}
		c.postCommit = task.postCommit
		c.status = r.action.status
		return view, nil
	}
	if err := sp.Rollback(c.ctx); err != nil {
		return nil, err
	}
	if task.normalized || errors.Is(e, errNormalized) {
		c.normalizedIDs = task.normalizedIDs
		return nil, errNormalized
	}
	p := knownProblem(e)
	if p == nil || p.status >= 500 || p.status == 429 || p.status == 401 {
		return nil, e
	}
	if err := c.resample(); err != nil {
		return nil, err
	}
	if !c.now.Before(o.admit) {
		_, err := outer.Exec(c.ctx, "UPDATE work_next_operations SET state='closed_unused',reason='expired' WHERE op_ref=$1 AND state='open'", o.ref)
		if err != nil {
			return nil, err
		}
		c.commitError = true
		return nil, &problem{status: 410, reason: "expired", ticket: "closed_unused"}
	}
	if _, err := outer.Exec(c.ctx, `UPDATE work_next_operations SET state='rejected',reason=$2,status=$3
   WHERE op_ref=$1 AND state='open'`, o.ref, p.reason, p.status); err != nil {
		return nil, err
	}
	c.commitError = true
	return nil, &problem{status: p.status, reason: p.reason, ticket: "rejected"}
}

func (c *command) nextApply(r *nextRule, o *nextOp) (M, error) {
	result, e := r.action.perform(c)
	if c.normalized {
		return nil, errNormalized
	}
	if e != nil {
		return nil, e
	}
	minimal := M{}
	for _, key := range r.result {
		value, ok := result[key]
		if !ok || c.onceFields[key] {
			return nil, fail(503, "invalid_receipt")
		}
		minimal[key] = value
	}
	for key := range result {
		if _, ok := minimal[key]; !ok && !c.onceFields[key] {
			return nil, fail(503, "unexpected_result")
		}
	}
	if e = c.finishChanges(); e != nil {
		return nil, e
	}
	c.nextMetricCommitted(minimal)
	if e = c.resample(); e != nil {
		return nil, e
	}
	for _, fn := range nextFinals {
		if e = fn(c); e != nil {
			return nil, e
		}
	}
	if e = c.resample(); e != nil {
		return nil, e
	}
	if !c.now.Before(o.admit) {
		return nil, fail(410, "expired")
	}
	tag, e := c.tx.Exec(c.ctx, `UPDATE work_next_operations SET state='committed',result=$2,status=$3,item_id=$4,term_id=$5
  WHERE op_ref=$1 AND state='open' AND admit_until>clock_timestamp()`, o.ref, minimal, r.action.status, nullableID(c.itemID), nullableID(c.termID))
	if e != nil {
		return nil, e
	}
	if tag.RowsAffected() != 1 {
		return nil, fail(410, "expired")
	}
	o.state, o.status, o.result = "committed", r.action.status, result
	return o.view(c), nil
}

func (c *command) sweepNext() error {
	for _, q := range []string{
		`DELETE FROM work_next_operations WHERE op_ref IN (SELECT op_ref FROM work_next_operations WHERE retain_until<=$1 ORDER BY retain_until,op_ref LIMIT 500 FOR UPDATE SKIP LOCKED)`,
		`UPDATE work_next_operations SET state='closed_unused',reason='expired' WHERE op_ref IN (SELECT op_ref FROM work_next_operations WHERE admit_until<=$1 AND state='open' ORDER BY admit_until,op_ref LIMIT 500 FOR UPDATE SKIP LOCKED)`,
		`DELETE FROM work_next_previews WHERE preview_ref IN (SELECT preview_ref FROM work_next_previews WHERE expires_at<=$1 ORDER BY expires_at,preview_ref LIMIT 500 FOR UPDATE SKIP LOCKED)`,
	} {
		if _, e := c.tx.Exec(c.ctx, q, c.now); e != nil {
			return e
		}
	}
	return nil
}
