package collaboration

import (
	"crypto/hmac"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type operation struct {
	OpRef                 string
	Intent                string
	Kind                  string
	Target                M
	Condition             string
	ItemID                string
	TermID                string
	CreateID              string
	Fingerprint           string
	ModeEpoch             int64
	Incarnation           int64
	State                 string
	Issued, Admit, Retain time.Time
	Result                M
	Status                int
	Reason                string
}

const operationSelect = `SELECT op_ref::text,intent_id,kind,target,COALESCE(condition,''),COALESCE(item_id::text,''),COALESCE(term_id::text,''),
 COALESCE(create_id::text,''),fingerprint,mode_epoch,incarnation,state,issued_at,admit_until,retain_until,result,COALESCE(status,0),COALESCE(reason,'')
 FROM work_operations WHERE realm=$1 AND user_id=$2 AND epoch=$3 AND retain_until>$4 `

func scanOperation(row pgx.Row) (*operation, error) {
	o := &operation{}
	e := row.Scan(&o.OpRef, &o.Intent, &o.Kind, &o.Target, &o.Condition, &o.ItemID, &o.TermID, &o.CreateID, &o.Fingerprint, &o.ModeEpoch,
		&o.Incarnation, &o.State, &o.Issued, &o.Admit, &o.Retain, &o.Result, &o.Status, &o.Reason)
	if e != nil {
		return nil, e
	}
	return o, nil
}

func (c *command) ticket(column, value string) (*operation, error) {
	var clause string
	switch column {
	case "op_ref":
		clause = " AND op_ref=$5"
	case "intent_id":
		clause = " AND intent_id=$5"
	case "key_digest":
		clause = " AND key_digest=$5"
	default:
		return nil, fail(404, "unavailable")
	}
	o, e := scanOperation(c.tx.QueryRow(c.ctx, operationSelect+clause+" FOR UPDATE", c.realm, c.actor, c.epoch, c.now, value))
	if e != nil {
		return nil, e
	}
	if e = c.resample(); e != nil {
		return nil, e
	}
	if !c.now.Before(o.Retain) {
		return nil, fail(404, "unavailable")
	}
	return o, c.expire(o)
}

func (c *command) ticketEpoch() int64 {
	if c.realm == "access" {
		return c.controlEpoch
	}
	return c.modeEpoch
}

func (c *command) expire(o *operation) error {
	if o.State != "open" {
		return nil
	}
	switch {
	case o.Incarnation != c.incarnation:
		o.Reason = "restored"
	case o.ModeEpoch != c.ticketEpoch():
		o.Reason = "mode_changed"
	case !c.now.Before(o.Admit):
		o.Reason = "expired"
	default:
		return nil
	}
	o.State = "closed_unused"
	_, e := c.tx.Exec(c.ctx, `UPDATE work_operations SET state='closed_unused',reason=$2 WHERE op_ref=$1 AND state='open'`, o.OpRef, o.Reason)
	return e
}

func (o *operation) view() M {
	m := M{"intent_id": o.Intent, "op_ref": o.OpRef, "kind": o.Kind, "state": o.State, "issued_at": o.Issued.UTC(), "admit_until": o.Admit.UTC(), "retain_until": o.Retain.UTC()}
	if o.CreateID != "" {
		m["create_id"] = o.CreateID
	}
	if o.Reason != "" {
		m["reason"] = o.Reason
	}
	if o.Status != 0 {
		m["status"] = o.Status
	}
	if o.State == "committed" {
		m["result"] = o.Result
	}
	return m
}

func (c *command) recognize(o *operation) error {
	c.kind = o.Kind
	c.action = actions[o.Kind]
	c.opRef = o.OpRef
	c.target = o.Target
	c.condition = o.Condition
	c.itemID = o.ItemID
	c.termID = o.TermID
	if c.action == nil || c.realm == "access" && o.Kind != "access.end" || c.realm != "access" && o.Kind == "access.end" {
		return fail(404, "unavailable")
	}
	if c.personalOnly {
		return c.personalPlanTarget(o.Kind, o.Target)
	}
	return nil
}
func (c *command) guard(result M) error {
	if g := guards[c.kind]; g != nil {
		return g(c, result)
	}
	if itemID := str(c.target, "item_id"); itemID != "" {
		i, e := c.myItem(itemID)
		if e != nil {
			return e
		}
		if i.cleared(c.now) {
			return fail(404, "unavailable")
		}
		if c.termID != "" {
			t := i.byTerm(c.termID)
			if t == nil || t.UserID != c.actor || t.Epoch != c.epoch {
				return fail(404, "unavailable")
			}
		}
	}
	return nil
}
func (o *operation) receiptOnly() bool {
	if o.Kind == "term.end" || o.Kind == "access.end" {
		return o.State != "open"
	}
	if o.State != "committed" {
		return false
	}
	switch o.Kind {
	case "preference.set", "notice.read", "notice.range":
		return true
	case "item.cancel":
		return str(o.Result, "item_code") == ""
	}
	return false
}

func (c *command) authorized(o *operation) error {
	if e := c.recognize(o); e != nil {
		return e
	}
	if c.feature(c.action.feature) == "disabled" {
		return fail(404, "unavailable")
	}
	c.input = M{}
	if o.State == "committed" && o.receiptOnly() {
		if o.Kind == "preference.set" {
			o.Result = M{"outcome": "saved"}
		}
		return nil
	}
	if o.Kind == "item.create" && o.State != "committed" && o.ItemID == "" {
		return nil
	}
	if o.Kind == "offer.apply" && o.State != "committed" {
		return nil
	}
	if err := c.guard(o.Result); err != nil {
		if knownProblem(err) != nil {
			return fail(404, "unavailable")
		}
		return err
	}
	return nil
}

func (c *command) ticketView(o *operation) (M, error) {
	if e := c.authorized(o); e != nil {
		return nil, e
	}
	m := o.view()
	if o.receiptOnly() {
		return m, nil
	}
	if o.Kind != "offer.apply" && o.Kind != "item.create" && len(o.Target) > 0 {
		m["target"] = o.Target
		if o.Condition != "" {
			m["condition"] = o.Condition
		}
	}
	if i := c.loaded[o.ItemID]; i != nil && !i.cleared(c.now) {
		m["item_code"] = i.Code
		if t := i.byTerm(o.TermID); t != nil {
			m["term_code"] = t.Code
		}
	}
	return m, nil
}

func (c *command) windowOK(intent string) bool {
	parts := strings.Split(intent, ".")
	if len(parts) != 3 || !isID(parts[2]) {
		return false
	}
	n, e := strconv.ParseInt(parts[0], 10, 64)
	if e != nil || n <= 0 {
		return false
	}
	end := time.UnixMicro(n)
	if !c.now.Before(end) || end.After(c.now.Add(day)) {
		return false
	}
	signature := c.digest("window", []any{c.realm, c.actor, c.epoch, c.incarnation, parts[0]})
	return hmac.Equal([]byte(parts[1]), []byte(signature))
}

func (c *command) binding() string {
	body := c.input
	if c.kind == "item.create" && exact(body, "create_id", "draft") || c.kind == "item.edit" && exact(body, "draft") {
		d := obj(body, "draft")
		if _, e := validateDraft(d); e == nil {
			body = M{"draft": initialDraft(d)}
			if c.kind == "item.create" {
				body["create_id"] = c.input["create_id"]
			}
		}
	}
	return c.digest("operation.n1", []any{1, c.realm, c.actor, c.epoch, c.kind, c.action.method, c.action.path, c.target, c.condition, body})
}

func validTarget(a *action, m M) bool {
	if !exact(m, a.params...) {
		return false
	}
	for _, k := range a.params {
		s := str(m, k)
		if !opaquePattern.MatchString(s) {
			return false
		}
		if (strings.HasSuffix(k, "_id") || k == "term_ref") && !isID(s) {
			return false
		}
	}
	return true
}

func (c *command) sign() (M, error) {
	in := c.input
	if !exact(in, "schema", "intent_id", "kind", "target", "condition", "input") || num(in, "schema") != 1 {
		return nil, fail(422, "invalid_schema")
	}
	intent := str(in, "intent_id")
	c.kind = str(in, "kind")
	a := actions[c.kind]
	if a == nil || c.realm == "access" && a.kind != "access.end" || c.realm == "work" && a.kind == "access.end" {
		return nil, fail(404, "unavailable")
	}
	c.action = a
	c.target = obj(in, "target")
	c.input = obj(in, "input")
	c.condition = str(in, "condition")
	if c.input == nil || len(intent) > 512 || intent == "" || !validTarget(a, c.target) || !conditionOK(a.prefix, c.condition) || a.prefix == "" && in["condition"] != nil {
		return nil, fail(422, "invalid_operation")
	}
	if len(canonical(c.input)) > maxInput {
		return nil, fail(413, "too_large")
	}
	if err := c.lockSubject("ticket."+c.realm, c.actor); err != nil {
		return nil, err
	}
	old, err := c.ticket("intent_id", intent)
	if err == nil {
		if old.CreateID != "" && c.kind == "item.create" && exact(c.input, "create_id", "draft") && c.input["create_id"] == nil {
			c.input["create_id"] = old.CreateID
		}
		cmp := c.binding()
		result, e := c.ticketView(old)
		if e != nil {
			return nil, e
		}
		if !hmac.Equal([]byte(old.Fingerprint), []byte(cmp)) {
			return nil, fail(409, "intent_conflict")
		}
		c.status = 200
		return result, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if !c.enabled(a) {
		return nil, fail(404, "unavailable")
	}
	if !c.windowOK(intent) {
		return nil, fail(410, "window_expired")
	}
	if e := c.commandShape(); e != nil {
		return nil, e
	}
	if c.kind == "offer.apply" || c.kind == "offer.verify" {
		return c.countedAttempt("intent."+c.kind, 10, func() (M, error) { return c.issueTicket(intent) })
	}
	return c.issueTicket(intent)
}

func (c *command) issueTicket(intent string) (M, error) {
	var err error
	if err = c.guard(nil); err != nil {
		return nil, err
	}
	if err = c.admitIntent(); err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if !c.windowOK(intent) {
		return nil, fail(410, "window_expired")
	}
	o := &operation{OpRef: id(), Intent: intent, Kind: c.kind, Target: c.target, Condition: c.condition, ModeEpoch: c.ticketEpoch(), Incarnation: c.incarnation,
		State: "open", Issued: c.now, Admit: c.now.Add(day), Retain: c.now.Add(30 * day)}
	if c.kind == "item.create" {
		o.CreateID = str(c.input, "create_id")
		if o.CreateID == "" {
			o.CreateID = id()
			if _, err = c.tx.Exec(c.ctx, `INSERT INTO work_creations(create_id,user_id,epoch,created_at,deadline) VALUES($1,$2,$3,$4,$5)`, o.CreateID, c.actor, c.epoch, c.now, o.Retain); err != nil {
				return nil, err
			}
			c.input["create_id"] = o.CreateID
		}
	}
	key := randomKey()
	_, err = c.tx.Exec(c.ctx, `INSERT INTO work_operations(op_ref,realm,user_id,epoch,intent_id,kind,target,condition,item_id,term_id,create_id,
 key_digest,fingerprint,mode_epoch,incarnation,issued_at,admit_until,retain_until,reserved)
 VALUES($1,$2,$3,$4,$5,$6,$7,NULLIF($8,''),$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)`, o.OpRef, c.realm, c.actor, c.epoch, intent, c.kind, c.target, c.condition,
		nullableID(c.itemID), nullableID(c.termID), nullableID(o.CreateID), c.digest("key", key), c.binding(), o.ModeEpoch, o.Incarnation, o.Issued, o.Admit, o.Retain, c.necessary())
	if err != nil {
		var pg *pgconn.PgError
		if errors.As(err, &pg) && pg.Code == "23505" {
			return nil, fail(409, "intent_conflict")
		}
		return nil, err
	}
	m := o.view()
	m["key"] = key
	c.status = 201
	return m, nil
}

func nullableID(s string) any {
	if s == "" {
		return nil
	}
	return s
}
func randomKey() string {
	var b [32]byte
	_, _ = rand.Read(b[:])
	return base64.RawURLEncoding.EncodeToString(b[:])
}

func (c *command) envelope(result M, replayed bool) M {
	return M{"schema": 1, "op_ref": c.opRef, "kind": c.kind, "state": "committed", "replayed": replayed, "result": result}
}

func (c *command) execute() (M, error) {
	o, err := c.ticket("key_digest", c.digest("key", c.rawKey))
	if err != nil {
		return nil, err
	}
	bound := c.binding()
	input := c.input
	if !hmac.Equal([]byte(o.Fingerprint), []byte(bound)) {
		if e := c.authorized(o); e != nil {
			return nil, e
		}
		return nil, fail(409, "key_conflict")
	}
	if e := c.recognize(o); e != nil {
		return nil, e
	}
	if o.State != "open" {
		if err = c.authorized(o); err != nil {
			return nil, err
		}
		switch o.State {
		case "committed":
			c.status = 200
			return c.envelope(o.Result, true), nil
		case "rejected":
			return nil, &problem{status: o.Status, reason: o.Reason, ticket: o.State}
		default:
			p := &problem{status: 409, reason: "ticket_closed", ticket: "closed_unused"}
			if o.Reason == "expired" {
				p.status = 410
				p.reason = "ticket_expired"
			}
			c.commitError = true
			return nil, p
		}
	}
	if !c.enabled(c.action) {
		return nil, fail(404, "unavailable")
	}
	c.input = input
	if err = c.commandShape(); err != nil {
		return nil, err
	}
	c.status = c.action.status
	if c.kind == "offer.apply" || c.kind == "offer.verify" {
		if err = c.limit(c.kind, c.actor, time.Minute, 10); err != nil {
			return nil, err
		}
	}
	tx := c.tx
	sp, e := tx.Begin(c.ctx)
	if e != nil {
		return nil, e
	}
	c.tx = sp
	result, err := c.perform(o)
	c.tx = tx
	if err != nil {
		if e = sp.Rollback(c.ctx); e != nil {
			return nil, e
		}
		p := knownProblem(err)
		if errors.Is(err, errNormalized) || p == nil || p.status >= 500 || p.status == 429 {
			return nil, err
		}
		c.changed = nil
		if p.status < 400 || p.status == 404 && o.ItemID == "" {
			return nil, err
		}
		if p.reason == "ticket_expired" {
			_, e = tx.Exec(c.ctx, `UPDATE work_operations SET state='closed_unused',reason='expired' WHERE op_ref=$1`, o.OpRef)
			p.ticket = "closed_unused"
		} else {
			_, e = tx.Exec(c.ctx, `UPDATE work_operations SET state='rejected',reason=$2,status=$3 WHERE op_ref=$1`, o.OpRef, p.reason, p.status)
			if p.status != 404 {
				p.ticket = "rejected"
			}
		}
		if e != nil {
			return nil, e
		}
		c.commitError = true
		return nil, p
	}
	if e = sp.Commit(c.ctx); e != nil {
		return nil, e
	}
	return c.envelope(result, false), nil
}

func (c *command) perform(o *operation) (M, error) {
	if err := c.guard(nil); err != nil {
		return nil, err
	}
	if c.normalized {
		return nil, errNormalized
	}
	if err := c.resample(); err != nil {
		return nil, err
	}
	if !c.now.Before(o.Admit) {
		return nil, fail(410, "ticket_expired")
	}
	if c.previouslyNormalized && c.action.prefix == "J" {
		if i := c.loaded[c.itemID]; i != nil && c.condition != c.revision(i) {
			return nil, fail(409, "normalized")
		}
	}
	if err := c.admitBusiness(); err != nil {
		return nil, err
	}
	result, err := c.action.perform(c)
	if err != nil {
		return nil, err
	}
	if c.normalized {
		return nil, errNormalized
	}
	if result == nil {
		return nil, fail(503, "incomplete_operation")
	}
	c.metadata = result
	if e := c.finishChanges(); e != nil {
		return nil, e
	}
	c.changed = nil
	if err = c.charge(); err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if !c.now.Before(o.Admit) {
		return nil, fail(410, "ticket_expired")
	}
	keep := M{}
	for k, v := range result {
		if !c.onceFields[k] && k != "fragment" && k != "confirmation" && k != "disclosure" && k != "token" && k != "check_code" {
			keep[k] = v
		}
	}
	tag, e := c.tx.Exec(c.ctx, `UPDATE work_operations SET state='committed',status=$2,result=$3,item_id=$4,term_id=$5 WHERE op_ref=$1 AND state='open'`, o.OpRef, c.status, keep, nullableID(c.itemID), nullableID(c.termID))
	if e != nil {
		return nil, e
	}
	if tag.RowsAffected() != 1 {
		return nil, fail(503, "incomplete_operation")
	}
	return result, nil
}
func (c *command) lookup(settle bool) (M, error) {
	ref := str(c.target, "op_ref")
	if !isID(ref) {
		return nil, fail(404, "unavailable")
	}
	o, e := c.ticket("op_ref", ref)
	if e != nil {
		return nil, e
	}
	if e = c.authorized(o); e != nil {
		return nil, e
	}
	if settle && o.State == "open" {
		if _, e = c.tx.Exec(c.ctx, `UPDATE work_operations SET state='closed_unused',reason='settled' WHERE op_ref=$1`, ref); e != nil {
			return nil, e
		}
		o.State = "closed_unused"
		o.Reason = "settled"
	}
	return c.ticketView(o)
}
func (c *command) recent() (M, error) {
	q := c.query
	rows, e := c.tx.Query(c.ctx, operationSelect+`AND ($5='' OR intent_id=$5) AND ($6='' OR op_ref::text=$6) AND ($7='' OR kind=$7)
 AND ($8='' OR item_id IN (SELECT id FROM work_items WHERE item_code=$8)) ORDER BY issued_at DESC,op_ref DESC`,
		c.realm, c.actor, c.epoch, c.now, q.Get("intent_id"), q.Get("op_ref"), q.Get("kind"), q.Get("item_code"))
	if e != nil {
		return nil, e
	}
	items, e := pgx.CollectRows(rows, func(r pgx.CollectableRow) (*operation, error) { return scanOperation(r) })
	if e != nil {
		return nil, e
	}
	result := []M{}
	for _, o := range items {
		if o.State == "open" && !c.now.Before(o.Admit) {
			o.State = "closed_unused"
			o.Reason = "expired"
		}
		if q.Get("item_code") != "" && o.receiptOnly() {
			continue
		}
		entry, err := c.ticketView(o)
		if err == nil {
			result = append(result, entry)
			continue
		}
		if p := knownProblem(err); p == nil || p.status != 404 {
			return nil, err
		}
	}
	c.kind = "operations.recent"
	return c.page(result)
}
