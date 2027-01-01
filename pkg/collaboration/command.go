package collaboration

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"hash"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

type command struct {
	nextBinary           []byte
	nextState            *nextPolicy
	nextInstance         string
	ctx                  context.Context
	tx                   pgx.Tx
	actor                string
	epoch                int64
	now                  time.Time
	kind                 string
	target               M
	input                M
	condition            string
	mode                 string
	authority            *workPolicy
	incarnation          int64
	modeEpoch            int64
	inviteEpoch          int64
	controlEpoch         int64
	opRef                string
	query                url.Values
	http                 echo.Context
	pool                 *pgxpool.Pool
	runtime              *runtime.Service
	cfg                  *config.Config
	notices              bool
	sources              bool
	p1Sources            bool
	deployment           string
	realm                string
	accountRef           string
	loginVersion         int64
	extensions           map[string]string
	itemID               string
	termID               string
	onceFields           map[string]bool
	status               int
	changed              map[string]*item
	loaded               map[string]*item
	normalized           bool
	normalizedIDs        map[string]bool
	previouslyNormalized bool
	commitError          bool
	normalizing          bool
	eligible             bool
	personalOnly         bool
	action               *action
	rawKey               string
	metadata             M
	unchanged            bool
	deliveryExtraBytes   int64
	required             *requiredContext
	skipSchedule         bool
	postCommit           []func()
}

func (c *command) afterCommit(fn func()) {
	if fn != nil {
		c.postCommit = append(c.postCommit, fn)
	}
}

type action struct {
	kind, method, path string
	status             int
	prefix, feature    string
	perform            func(*command) (M, error)
	params             []string
}

type readEndpoint struct {
	path, feature string
	read          func(*command) (M, error)
}
type binaryEndpoint struct {
	method, path, feature string
	handle                func(*command) error
}

var (
	actions           = map[string]*action{}
	reads             []readEndpoint
	binaries          []binaryEndpoint
	guards            = map[string]func(*command, M) error{}
	drainAllowed      = map[string]bool{}
	finishingAllowed  = map[string]bool{}
	publishHooks      []func(*command, *item) error
	deliveryCallbacks []func(*command, *item, M, string) (M, error)
	decisionCallbacks []func(*command, *item, string) error
	changeCallbacks   []func(*command, *item, string) error
	beforeChange      func(*command, *item, string) error
	tickCallbacks     []func(*command) error
	modeCallbacks     []func(*command) error
)

func addAction(kind, method, path string, status int, prefix, feature string, fn func(*command) (M, error)) {
	if actions[kind] != nil || fn == nil || kind == "" {
		panic("duplicate or invalid collaboration action: " + kind)
	}
	a := &action{kind: kind, method: method, path: path, status: status, prefix: prefix, feature: feature, perform: fn}
	for _, s := range strings.Split(path, "/") {
		if strings.HasPrefix(s, ":") {
			a.params = append(a.params, s[1:])
		}
	}
	actions[kind] = a
}
func addRead(path, feature string, fn func(*command) (M, error)) {
	reads = append(reads, readEndpoint{path, feature, fn})
}
func addBinary(method, path, feature string, fn func(*command) error) {
	binaries = append(binaries, binaryEndpoint{method, path, feature, fn})
}
func addGuard(kind string, fn func(*command, M) error) {
	if guards[kind] != nil {
		panic("duplicate collaboration guard: " + kind)
	}
	guards[kind] = fn
}
func allowDrain(kinds ...string) {
	for _, kind := range kinds {
		drainAllowed[kind] = true
	}
}
func allowFinishing(kinds ...string) {
	for _, kind := range kinds {
		finishingAllowed[kind] = true
	}
}
func onPublish(fn func(*command, *item) error) { publishHooks = append(publishHooks, fn) }
func onDelivery(fn func(*command, *item, M, string) (M, error)) {
	deliveryCallbacks = append(deliveryCallbacks, fn)
}
func onDecision(fn func(*command, *item, string) error) {
	decisionCallbacks = append(decisionCallbacks, fn)
}
func onChange(fn func(*command, *item, string) error) { changeCallbacks = append(changeCallbacks, fn) }
func onTick(fn func(*command) error)                  { tickCallbacks = append(tickCallbacks, fn) }
func onMode(fn func(*command) error)                  { modeCallbacks = append(modeCallbacks, fn) }
func (c *command) bind(itemID, termID string)         { c.itemID, c.termID = itemID, termID }
func (c *command) once(keys ...string) {
	if c.onceFields == nil {
		c.onceFields = map[string]bool{}
	}
	for _, key := range keys {
		c.onceFields[key] = true
	}
}
func (c *command) feature(name string) string {
	if name == "" {
		return "on"
	}
	if name == "notices" && c.notices || name == "sources" && c.sources || name == "p1_sources" && c.p1Sources {
		return "on"
	}
	if v := c.extensions[name]; v == "on" || v == "finishing" {
		if name == "flows" && c.extensions["sessions"] != "on" {
			return "finishing"
		}
		return v
	}
	return "disabled"
}
func (c *command) enabled(a *action) bool {
	if a == nil {
		return false
	}
	if a.kind == "access.end" {
		return c.realm == "access"
	}
	if c.realm == "access" || c.mode != "on" && (c.mode != "drain" || !drainAllowed[a.kind]) {
		return false
	}
	v := c.feature(a.feature)
	return v == "on" || v == "finishing" && finishingAllowed[a.kind]
}
func (c *command) match(prefix string, v int64) error {
	if c.condition != prefix+strconv.FormatInt(v, 10) {
		return fail(409, "stale_revision")
	}
	return nil
}
func (c *command) revision(i *item) string { return "J" + strconv.FormatInt(i.Revision, 10) }
func (c *command) resample() error {
	var t time.Time
	if e := c.tx.QueryRow(c.ctx, "SELECT clock_timestamp()").Scan(&t); e != nil {
		return e
	}
	return c.acceptSample(t)
}
func (c *command) acceptSample(t time.Time) error {
	if !c.now.IsZero() && t.Before(c.now) {
		return fail(503, "clock_unavailable")
	}
	c.now = t.UTC()
	return nil
}
func (c *command) digestMAC(purpose string) hash.Hash {
	secret := ""
	if c.cfg != nil {
		secret = c.cfg.WorkBindingSecret
		if secret == "" {
			secret = c.cfg.EffectiveRuntimeMasterSecret()
		}
	}
	master := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(master, "openlinker/work/v1\x00%s\x00%s", c.deployment, purpose)
	return hmac.New(sha256.New, master.Sum(nil))
}
func (c *command) digest(purpose string, v any) string {
	h := c.digestMAC(purpose)
	h.Write(canonical(v))
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil))
}
func (c *command) deliveryHooks(i *item, draft M, deliveryID string) (M, error) {
	deps := []any{}
	out := M{"files": []any{}, "contributions": []any{}}
	for _, fn := range deliveryCallbacks {
		v, e := fn(c, i, draft, deliveryID)
		if e != nil {
			return nil, e
		}
		if x, ok := v["dependencies"]; ok {
			deps = append(deps, x)
		}
		for _, k := range []string{"files", "contributions"} {
			if a, ok := v[k]; ok && a != nil {
				out[k] = a
			}
		}
	}
	out["dependencies"] = deps
	return out, nil
}
func (c *command) decisionHooks(i *item, deliveryID string) error {
	for _, fn := range decisionCallbacks {
		if e := fn(c, i, deliveryID); e != nil {
			return e
		}
	}
	return nil
}
func (c *command) onItem(i *item, event string) error {
	if beforeChange != nil {
		if e := beforeChange(c, i, event); e != nil {
			return e
		}
	}
	defer c.applyAuthority()()
	for _, fn := range changeCallbacks {
		if e := fn(c, i, event); e != nil {
			return e
		}
	}
	return nil
}

func (c *command) finishChanges() error {
	if r := c.required; r != nil && r.originalKind != "" && !c.normalizing {
		kind, metadata := c.kind, c.metadata
		c.kind, c.metadata = r.originalKind, r.originalMetadata
		defer func() { c.kind, c.metadata = kind, metadata }()
	}
	keys := make([]string, 0, len(c.changed))
	for k := range c.changed {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		i := c.changed[k]
		if i.ClearedAt != nil {
			continue
		}
		kind := c.kind
		if c.normalizing || kind == "" {
			kind = "normalized"
		}
		var delivery, termID any
		if c.metadata != nil && str(c.metadata, "item_id") == i.ID && isID(str(c.metadata, "delivery_id")) {
			delivery = c.metadata["delivery_id"]
		}
		if c.itemID == i.ID && isID(c.termID) {
			termID = c.termID
		}
		if _, e := c.tx.Exec(c.ctx, `INSERT INTO work_events(item_id,seq,kind,term_id,delivery_id,created_at) VALUES($1,$2,$3,$4,$5,$6)`, i.ID, i.Revision, kind, termID, delivery, c.now); e != nil {
			return e
		}
		if e := c.onItem(i, kind); e != nil {
			return e
		}
	}
	return nil
}
func (c *command) changedItem(i *item) {
	if c.changed == nil {
		c.changed = map[string]*item{}
	}
	c.changed[i.ID] = i
}
func (c *command) bump(i *item) error {
	if old, ok := c.changed[i.ID]; ok {
		i.Revision = old.Revision
		return nil
	}
	if e := c.tx.QueryRow(c.ctx, `UPDATE work_items SET revision=revision+1,updated_at=$2 WHERE id=$1 RETURNING revision`, i.ID, c.now).Scan(&i.Revision); e != nil {
		return e
	}
	i.UpdatedAt = c.now
	c.changedItem(i)
	return nil
}
