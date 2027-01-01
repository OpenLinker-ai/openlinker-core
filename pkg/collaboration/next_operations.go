package collaboration

import (
	"crypto/hmac"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type nextOp struct {
	ref, kind, feature, condition, item, term, nonce, fingerprint, state, reason string
	stamp, issued, admit, retain                                                 time.Time
	incarnation                                                                  int64
	status                                                                       int
	target, versions, result                                                     M
}

const nextOpSelect = `SELECT op_ref::text, COALESCE(kind,''),COALESCE(feature,''),COALESCE(condition,''),
 COALESCE(item_id::text,''),COALESCE(term_id::text,''),COALESCE(client_nonce::text,''),COALESCE(fingerprint,''),
 state,COALESCE(reason,''),window_start,issued_at,admit_until,retain_until,incarnation,COALESCE(status,0),target,generations,result
 FROM work_next_operations WHERE deployment=$1 AND user_id=$2 AND epoch=$3 AND retain_until>$4`

func scanNextOp(row pgx.Row) (*nextOp, error) {
	o := &nextOp{}
	err := row.Scan(&o.ref, &o.kind, &o.feature, &o.condition, &o.item, &o.term, &o.nonce, &o.fingerprint,
		&o.state, &o.reason, &o.stamp, &o.issued, &o.admit, &o.retain, &o.incarnation, &o.status, &o.target, &o.versions, &o.result)
	return o, err
}

func (c *command) nextWindow(start time.Time, incarnation int64) string {
	s := strconv.FormatInt(start.UnixMicro(), 10)
	return s + "_" + c.digest("next.window.v2", []any{c.actor, c.epoch, incarnation, s})
}

func (c *command) nextWindowStart(intent string) (time.Time, string, error) {
	ref, nonce, ok := strings.Cut(intent, ".")
	raw, _, found := strings.Cut(ref, "_")
	us, err := strconv.ParseInt(raw, 10, 64)
	if !ok || !found || !isID(nonce) || err != nil || us <= 0 {
		return time.Time{}, "", fail(400, "invalid_intent")
	}
	stamp := time.UnixMicro(us).UTC()
	if !hmac.Equal([]byte(ref), []byte(c.nextWindow(stamp, c.incarnation))) {
		return time.Time{}, "", fail(404, "unavailable")
	}
	if stamp.After(c.now) || !c.now.Before(stamp.Add(day)) {
		return time.Time{}, "", fail(409, "window_closed")
	}
	return stamp, nonce, nil
}

func (c *command) nextIntentKey(intent string) string {
	return c.digest("next.intent.v2", []any{c.actor, c.epoch, intent})
}

func (c *command) nextFingerprint(r *nextRule, versions M) string {
	return c.digest("next.binding.v2", []any{2, c.realm, c.actor, c.epoch, c.kind, r.action.method, r.template, c.target, c.condition, c.input, versions})
}

func (c *command) nextGet(field, ref string, lock bool) (*nextOp, error) {
	var clause string
	switch field {
	case "op_ref":
		if !isID(ref) {
			return nil, fail(404, "unavailable")
		}
		clause = " AND op_ref=$5"
	case "key_digest":
		clause = " AND key_digest=$5"
	case "intent_id":
		clause = " AND intent_id=$5"
	default:
		return nil, fail(400, "invalid_lookup")
	}
	if lock {
		clause += " FOR UPDATE"
	}
	o, e := scanNextOp(c.tx.QueryRow(c.ctx, nextOpSelect+clause, c.deployment, c.actor, c.epoch, c.now, ref))
	if e != nil {
		return nil, e
	}
	if e = c.nextOperationSource(o, false); e != nil {
		return nil, e
	}
	if e = c.resample(); e != nil {
		return nil, e
	}
	if !c.now.Before(o.retain) {
		return nil, fail(404, "unavailable")
	}
	o.expire(c)
	return o, nil
}

func (o *nextOp) expire(c *command) {
	if o.state != "open" {
		return
	}
	if o.incarnation != c.incarnation {
		o.state, o.reason = "closed_unused", "restored"
	} else if !c.now.Before(o.admit) {
		o.state, o.reason = "closed_unused", "expired"
	}
}

func (o *nextOp) view(c *command) M {
	var intent, kind any
	if o.kind != "" {
		kind = o.kind
		intent = c.nextWindow(o.stamp, o.incarnation) + "." + o.nonce
	}
	result := M{"intent_id": intent, "op_ref": o.ref, "kind": kind, "state": o.state, "issued_at": o.issued.UTC(), "admit_until": o.admit.UTC(), "retain_until": o.retain.UTC()}
	if o.state == "committed" {
		result["result"] = o.result
	}
	if o.status > 0 {
		result["status"] = o.status
	}
	if o.reason != "" {
		result["reason"] = o.reason
	}
	return result
}

func (c *command) nextVisible(o *nextOp) (M, error) {
	if o.state == "committed" {
		rule := nextRules[o.kind]
		if rule == nil || rule.guard == nil {
			return nil, fail(503, "handler_unavailable")
		}
		probe := *c
		probe.input, probe.kind, probe.action, probe.target, probe.condition = nil, o.kind, rule.action, o.target, o.condition
		probe.itemID, probe.termID, probe.opRef = o.item, o.term, o.ref
		sp, e := c.tx.Begin(c.ctx)
		if e != nil {
			return nil, e
		}
		probe.tx = sp
		e = rule.guard(&probe, o.result)
		if rollback := sp.Rollback(c.ctx); rollback != nil {
			return nil, rollback
		}
		if e != nil {
			return nil, e
		}
	}
	return o.view(c), nil
}

func nextShape(c *command, r *nextRule) error {
	if !validTarget(r.action, c.target) || !exact(c.input, r.input...) {
		return fail(400, "invalid_shape")
	}
	if !conditionOK(r.action.prefix, c.condition) || c.condition != "" && strings.HasSuffix(c.condition, "0") && len(c.condition) == 2 {
		return fail(400, "invalid_condition")
	}
	if c.kind == "proposal.chunk" {
		_, err := nextDescriptor(obj(c.input, "descriptor"), str(c.target, "index"))
		return err
	}
	return nil
}

func (c *command) nextIssue() (M, error) {
	request := c.input
	if !exact(request, "schema", "intent_id", "kind", "target", "condition", "input") || num(request, "schema") != 2 {
		return nil, fail(400, "invalid_ticket")
	}
	r := nextRules[str(request, "kind")]
	if r == nil {
		return nil, fail(400, "invalid_kind")
	}
	c.kind, c.action, c.target, c.condition, c.input = r.action.kind, r.action, obj(request, "target"), str(request, "condition"), obj(request, "input")
	if (request["condition"] == nil) != (r.action.prefix == "") {
		return nil, fail(400, "invalid_condition")
	}
	if err := nextShape(c, r); err != nil {
		return nil, err
	}
	return c.nextByIntent(str(request, "intent_id"), r, false)
}

func (c *command) nextByIntent(intent string, r *nextRule, settle bool) (M, error) {
	if len(intent) > 192 || !opaquePattern.MatchString(intent) {
		return nil, fail(400, "invalid_intent")
	}
	digest := c.nextIntentKey(intent)
	if e := c.lockSubject("next.intent.v2", digest); e != nil {
		return nil, e
	}
	o, e := c.nextGet("intent_id", digest, true)
	if e == nil {
		if settle {
			return c.nextClose(o)
		}
		if o.kind == "" {
			return nil, &problem{status: 409, reason: "ticket_closed", ticket: "closed_unused"}
		}
		if !hmac.Equal([]byte(o.fingerprint), []byte(c.nextFingerprint(r, o.versions))) {
			return nil, fail(409, "intent_conflict")
		}
		return c.nextVisible(o)
	}
	if !errors.Is(e, pgx.ErrNoRows) {
		return nil, e
	}
	if !c.nextState.coherent {
		return nil, fail(503, "instance_unavailable")
	}
	if !c.nextState.eligible {
		return nil, fail(404, "unavailable")
	}
	stamp, nonce, e := c.nextWindowStart(intent)
	if e != nil {
		return nil, e
	}
	o = &nextOp{ref: id(), stamp: stamp, incarnation: c.incarnation, state: "closed_unused", reason: "settled_before_issue", target: M{}, versions: M{}}
	var key, keyHash, fp string
	if !settle {
		if !c.nextAllowed(r) {
			return nil, fail(403, "command_unavailable")
		}
		c.opRef = o.ref
		o.kind, o.feature, o.condition, o.nonce, o.state, o.reason = c.kind, r.action.feature, c.condition, nonce, "open", ""
		o.versions = c.nextGenerations(o.feature)
		fp = c.nextFingerprint(r, o.versions)
		o.target = c.target
		if r.admission != nil {
			if err := r.admission(c); err != nil {
				return nil, err
			}
		}
		sp, err := c.tx.Begin(c.ctx)
		if err != nil {
			return nil, err
		}
		check := *c
		check.tx = sp
		err = r.guard(&check, nil)
		if closeErr := sp.Rollback(c.ctx); closeErr != nil {
			return nil, closeErr
		}
		if check.normalized {
			c.normalizedIDs = check.normalizedIDs
			return nil, errNormalized
		}
		if err != nil {
			if problem := knownProblem(err); r.admission != nil && problem != nil && problem.status >= 400 && problem.status < 500 && problem.status != 401 && problem.status != 429 {
				c.commitError = true
			}
			return nil, err
		}
		o.item, o.term = check.itemID, check.termID
		if r.issued != nil {
			if err := r.issued(c); err != nil {
				return nil, err
			}
		}
		key = randomKey()
		keyHash = c.digest("next.key.v2", key)
	}
	if settle || r.finish {
		scope := "next.finish."
		if settle {
			scope = "next.settle."
		}
		e = c.limit(scope+strconv.FormatInt(c.epoch, 10), c.actor, time.Minute, 120)
	} else {
		e = c.admitOrdinaryTicket()
	}
	if e != nil {
		return nil, e
	}
	if e = c.nextOperationSource(o, true); e != nil {
		return nil, e
	}
	if _, _, e = c.nextWindowStart(intent); e != nil {
		return nil, e
	}
	o.issued, o.admit, o.retain = c.now, c.now.Add(day), c.now.Add(30*day)
	tag, e := c.tx.Exec(c.ctx, `INSERT INTO work_next_operations
  (op_ref,deployment,user_id,epoch,incarnation,intent_id,window_start,client_nonce,kind,feature,target,condition,item_id,term_id,
  key_digest,fingerprint,generations,state,reason,issued_at,admit_until,retain_until)
  VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22)
  ON CONFLICT (deployment,user_id,epoch,intent_id) DO NOTHING`,
		o.ref, c.deployment, c.actor, c.epoch, c.incarnation, digest, stamp, nullableID(o.nonce), nullableID(o.kind), nullableID(o.feature), o.target, nullableID(o.condition), nullableID(o.item), nullableID(o.term),
		nullableID(keyHash), nullableID(fp), o.versions, o.state, nullableID(o.reason), o.issued, o.admit, o.retain)
	if e != nil {
		return nil, e
	}
	if tag.RowsAffected() != 1 {
		return nil, fail(409, "intent_conflict")
	}
	v := o.view(c)
	if !settle {
		v["key"] = key
		c.status = 201
	}
	return v, nil
}

func (c *command) nextClose(o *nextOp) (M, error) {
	if o.state == "open" {
		if _, err := c.tx.Exec(c.ctx, "UPDATE work_next_operations SET state='closed_unused',reason='settled' WHERE op_ref=$1 AND state='open'", o.ref); err != nil {
			return nil, err
		}
		o.state, o.reason = "closed_unused", "settled"
	}
	return c.nextVisible(o)
}

func (c *command) nextLookup(settle bool) (M, error) {
	if settle && !exact(c.input) {
		return nil, fail(400, "invalid_settlement")
	}
	if len(c.query) > 0 {
		return nil, fail(400, "invalid_lookup")
	}
	o, e := c.nextGet("op_ref", str(c.target, "op_ref"), settle)
	if e != nil {
		return nil, e
	}
	if settle {
		return c.nextClose(o)
	}
	return c.nextVisible(o)
}

func (c *command) nextSettleIntent() (M, error) {
	if !exact(c.input, "intent_id") {
		return nil, fail(400, "invalid_settlement")
	}
	return c.nextByIntent(str(c.input, "intent_id"), nil, true)
}

func (c *command) nextRecent() (M, error) {
	kind := c.query.Get("kind")
	if c.query.Has("kind") && nextRules[kind] == nil {
		return nil, fail(400, "invalid_kind")
	}
	if c.query.Has("intent_id") {
		for key := range c.query {
			if key != "intent_id" && key != "kind" {
				return nil, fail(400, "invalid_lookup")
			}
		}
		value := c.query.Get("intent_id")
		if !opaquePattern.MatchString(value) {
			return nil, fail(400, "invalid_lookup")
		}
		o, e := c.nextGet("intent_id", c.nextIntentKey(value), false)
		if e != nil {
			return nil, e
		}
		if kind != "" && kind != o.kind {
			return nil, fail(404, "unavailable")
		}
		return c.nextVisible(o)
	}
	for key := range c.query {
		if key != "recent" && key != "kind" && key != "cursor" && key != "limit" {
			return nil, fail(400, "invalid_lookup")
		}
	}
	if c.query.Get("recent") != "1" {
		return nil, fail(400, "invalid_lookup")
	}
	limit := 20
	if raw := c.query.Get("limit"); c.query.Has("limit") {
		n, e := strconv.Atoi(raw)
		if e != nil || n < 1 || n > 100 || strconv.Itoa(n) != raw {
			return nil, fail(400, "invalid_limit")
		}
		limit = n
	}
	stamp, ref := c.now, "ffffffff-ffff-ffff-ffff-ffffffffffff"
	if current := c.query.Get("cursor"); c.query.Has("cursor") {
		parts := strings.Split(current, ".")
		if len(parts) != 3 || !isID(parts[1]) {
			return nil, fail(400, "invalid_cursor")
		}
		us, e := strconv.ParseInt(parts[0], 10, 64)
		if e != nil || us <= 0 {
			return nil, fail(400, "invalid_cursor")
		}
		stamp, ref = time.UnixMicro(us).UTC(), parts[1]
		if !hmac.Equal([]byte(current), []byte(c.nextRecentCursor(stamp, ref, kind, limit))) {
			return nil, fail(404, "unavailable")
		}
	}
	page := []M{}
	var after any
	for len(page) < limit {
		rows, e := c.tx.Query(c.ctx, nextOpSelect+` AND ($5::text='' OR kind=$5) AND (issued_at,op_ref)<($6,$7) ORDER BY issued_at DESC,op_ref DESC LIMIT 101`,
			c.deployment, c.actor, c.epoch, c.now, kind, stamp, ref)
		if e != nil {
			return nil, e
		}
		ops := []*nextOp{}
		for rows.Next() {
			o, e := scanNextOp(rows)
			if e != nil {
				rows.Close()
				return nil, e
			}
			ops = append(ops, o)
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		for j, o := range ops {
			stamp, ref = o.issued, o.ref
			if e = c.nextOperationSource(o, false); e != nil {
				if p := knownProblem(e); p != nil && p.status == 404 {
					continue
				}
				return nil, e
			}
			o.expire(c)
			v, e := c.nextVisible(o)
			if e != nil {
				if problem := knownProblem(e); problem != nil && problem.status == 404 {
					continue
				}
				return nil, e
			}
			page = append(page, v)
			if len(page) == limit {
				if j+1 < len(ops) || len(ops) == 101 {
					after = c.nextRecentCursor(stamp, ref, kind, limit)
				}
				break
			}
		}
		if len(ops) < 101 {
			break
		}
	}
	return M{"items": page, "next": after}, nil
}

func (c *command) nextRecentCursor(stamp time.Time, ref, kind string, limit int) string {
	s := strconv.FormatInt(stamp.UnixMicro(), 10)
	return s + "." + ref + "." + c.digest("next.recent", []any{c.nextLogin(), kind, limit, c.nextState.control, c.nextState.member, c.nextState.versions, s, ref})
}
