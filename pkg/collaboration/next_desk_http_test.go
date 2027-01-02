package collaboration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

type deskProbe struct {
	*workFixture
	servers [2]*httptest.Server
	h       *Handler
	timing  deskLoadTimings
}

func TestNextDeskInboxActorScopeAndLockPG(t *testing.T) {
	d := newDeskProbe(t)
	_, _, row := d.preparation(time.Time{})
	id := str(obj(row, "target"), "action_ref")
	require.NotEmpty(t, id)
	require.NoError(t, d.h.Tick(t.Context()))
	tx, err := d.p.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	query := func(actor string, epoch int64, visible bool) {
		t.Helper()
		args := pgx.NamedArgs{"ref": id, "actor": d.users[actor], "epoch": epoch, "now": time.Now().UTC(), "mode": "on", "invite": int64(1), "consensus": true}
		for _, q := range []string{`SELECT e.id::text FROM work_inbox_entries e ` + inboxJoins + ` WHERE e.id=@ref AND ` + inboxVisible + ` FOR UPDATE OF e`, `SELECT e.id::text ` + inboxNoticeJoin + ` WHERE e.id=@ref AND ` + inboxVisible + ` FOR UPDATE OF n`} {
			var result string
			err := tx.QueryRow(t.Context(), q, args).Scan(&result)
			if !visible {
				require.ErrorIs(t, err, pgx.ErrNoRows)
				continue
			}
			require.NoError(t, err)
			require.Equal(t, id, result)
		}
	}
	query("b", 1, true)
	query("a", 1, false)
	query("b", 2, false)
	for _, q := range []string{"SELECT 1 FROM work_inbox_entries WHERE id=$1 FOR UPDATE NOWAIT", "SELECT 1 FROM work_notices WHERE entry_id=$1 FOR UPDATE NOWAIT"} {
		_, err = d.p.Exec(t.Context(), q, id)
		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		require.Equal(t, "55P03", pgErr.Code)
	}
	_, err = d.p.Exec(t.Context(), "SELECT 1 FROM work_accounts WHERE user_id=$1 FOR UPDATE NOWAIT", d.users["b"])
	require.NoError(t, err)
	_, err = tx.Exec(t.Context(), "UPDATE work_accounts SET pilot=false,eligible=false WHERE user_id=$1", d.users["b"])
	require.NoError(t, err)
	query("b", 1, false)
}

func TestNextDeskOccurrenceIdentityRejectsRewrite(t *testing.T) {
	d := newDeskProbe(t)
	id, _, row := d.preparation(time.Now().UTC().Add(25 * time.Hour))
	_, err := d.p.Exec(t.Context(), "UPDATE work_inbox_entries SET source_id=gen_random_uuid() WHERE item_id=$1 AND kind='prepare'", id)
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "23514", pgErr.Code)
	require.Equal(t, row["action_ref"], d.action("b", "mine", "prepare")["action_ref"])
}

func newDeskProbe(t *testing.T) *deskProbe {
	t.Helper()
	return newConfiguredDeskProbe(t, nil, nil)
}

func newDeskLoadProbe(t *testing.T, tracer pgx.QueryTracer) *deskProbe {
	t.Helper()
	return newConfiguredDeskProbe(t, tracer, map[string]string{
		"WORK_EXTENSIONS":    "consensus:on,flows:on,sessions:on,rosters:on",
		"AGENT_SHARING_MODE": "on", "WORK_NOTICES_ENABLED": "false",
	})
}

func newConfiguredDeskProbe(t *testing.T, tracer pgx.QueryTracer, overrides map[string]string) *deskProbe {
	t.Helper()
	dsn := deskTestDatabase(t)
	f := inboxHTTPFixture(t)
	d := &deskProbe{workFixture: f}
	var deployment string
	require.NoError(t, f.p.QueryRow(t.Context(), "SELECT deployment FROM work_mode WHERE singleton").Scan(&deployment))
	settings := map[string]string{
		"DATABASE_URL": dsn, "JWT_SECRET": f.cfg.JWTSecret, "WORK_BINDING_SECRET": f.cfg.WorkBindingSecret,
		"WORK_ITEMS_MODE": "on", "WORK_PILOT_USERS": "*", "WORK_EXTENSIONS": "consensus:on,rosters:on,plans:on",
		"WORK_NEXT_FEATURES": "desk:on,handover:on", "WORK_NEXT_PILOT_USERS": "*", "WORK_DEPLOYMENT_ID": deployment,
		"WORK_NOTICES_ENABLED": "true", "FRONTEND_URL": "https://desk.example.test",
	}
	for k, v := range overrides {
		settings[k] = v
	}
	for k, v := range settings {
		t.Setenv(k, v)
	}
	conf, err := config.Load()
	require.NoError(t, err)
	*f.cfg = *conf
	require.NoError(t, ChangeMode(t.Context(), f.p, f.cfg))
	service := f.p
	if tracer != nil {
		cfg := f.p.Config()
		cfg.ConnConfig.Tracer = tracer
		service, err = pgxpool.NewWithConfig(t.Context(), cfg)
		require.NoError(t, err)
		t.Cleanup(service.Close)
	}
	for i := range d.servers {
		api := echo.New()
		api.HTTPErrorHandler = func(err error, c echo.Context) {
			if !c.Response().Committed {
				_ = httpx.SendError(c, err)
			}
		}
		h := NewHandler(service, f.cfg, nil)
		require.NoError(t, h.Prepare(t.Context()))
		h.Register(api.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(f.cfg.JWTSecret, auth.NewDBUserStatusChecker(service)))
		ctx, cancel := context.WithCancel(t.Context())
		h.Start(ctx)
		t.Cleanup(func() {
			cancel()
			_, err := f.p.Exec(context.Background(), "UPDATE work_next_instances SET retired_at=GREATEST(clock_timestamp(),started_at) WHERE instance_id=$1 AND retired_at IS NULL", h.NextInstanceID())
			require.NoError(t, err)
		})
		serve := http.Handler(api)
		if os.Getenv("DESK_RUN_LOAD") == "1" {
			serve = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				api.ServeHTTP(w, r.WithContext(WithDeskObserver(r.Context(), d.timing.record)))
			})
		}
		d.servers[i] = httptest.NewServer(serve)
		d.servers[i].Client().Timeout = 4 * time.Second
		t.Cleanup(d.servers[i].Close)
		d.h = h
	}
	if d.count("SELECT count(*) FROM pg_catalog.pg_class WHERE relname='work_next_policies'") != 0 {
		d.exec("UPDATE work_next_policies SET mode='on' WHERE feature IN ('desk','handover') AND mode<>'on'")
	}
	return d
}

func (d *deskProbe) exec(sql string, args ...any) {
	d.t.Helper()
	_, err := d.p.Exec(d.t.Context(), sql, args...)
	require.NoError(d.t, err)
}

func (d *deskProbe) count(sql string, args ...any) int {
	d.t.Helper()
	var n int
	require.NoError(d.t, d.p.QueryRow(d.t.Context(), sql, args...).Scan(&n))
	return n
}

type deskWire struct {
	status int
	data   M
	err    error
}

func (d *deskProbe) request(i int, who, path, key, condition string, input M) deskWire {
	server := d.servers[i]
	method := http.MethodGet
	var payload []byte
	if input != nil {
		method = http.MethodPost
		payload = canonical(input)
	}
	req, err := http.NewRequestWithContext(d.t.Context(), method, server.URL+"/api/v1/collaboration/next"+path, bytes.NewReader(payload))
	if err != nil {
		return deskWire{err: err}
	}
	req.Header.Set("Authorization", "Bearer "+d.tokens[who])
	req.Header.Set("X-Collaboration-Schema", "2")
	req.Header.Set("Origin", "https://desk.example.test")
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if condition != "" {
		req.Header.Set("If-Match", fmt.Sprintf("%q", condition))
	}
	resp, err := server.Client().Do(req)
	if err != nil {
		return deskWire{err: err}
	}
	defer resp.Body.Close()
	r := deskWire{status: resp.StatusCode}
	r.err = json.NewDecoder(resp.Body).Decode(&r.data)
	if resp.StatusCode < 300 && !strings.Contains(resp.Header.Get("Cache-Control"), "no-store") {
		r.err = fmt.Errorf("missing private cache policy")
	}
	return r
}

func (d *deskProbe) check(path string, r deskWire, expected ...int) M {
	d.t.Helper()
	require.NoError(d.t, r.err, path)
	require.Contains(d.t, expected, r.status, "%s: %v", path, r.data["error"])
	return r.data
}

func (d *deskProbe) read(who, path string, expected ...int) M {
	d.t.Helper()
	if len(expected) == 0 {
		expected = []int{200}
	}
	return d.check(path, d.request(0, who, path, "", "", nil), expected...)
}

func (d *deskProbe) issue(who, kind string, row, input M, expected ...int) M {
	d.t.Helper()
	window := obj(d.read(who, "/capabilities?schema=2"), "intent_window")
	require.NotEmpty(d.t, str(window, "ref"))
	field := "action_ref"
	if kind == "desk.read" {
		field = "notice_ref"
	}
	payload := M{"schema": 2, "kind": kind, "intent_id": str(window, "ref") + "." + uuid.NewString(), "target": M{field: row[field]}, "condition": row["revision"], "input": input}
	if len(expected) == 0 {
		expected = []int{201}
	}
	return d.check(kind, d.request(0, who, "/operations", "", "", payload), expected...)
}

func (d *deskProbe) post(i int, who, kind string, row, input, ticket M) deskWire {
	path := "/desk/actions/" + str(row, "action_ref") + "/" + strings.TrimPrefix(kind, "desk.")
	if kind == "desk.read" {
		path = "/desk/notices/" + str(row, "notice_ref") + "/read"
	}
	return d.request(i, who, path, str(ticket, "key"), str(row, "revision"), input)
}

func (d *deskProbe) write(who, kind string, row, input M) M {
	d.t.Helper()
	ticket := d.issue(who, kind, row, input)
	first := d.check(kind, d.post(1, who, kind, row, input, ticket), 200)
	require.Equal(d.t, "committed", first["state"])
	require.Equal(d.t, ticket["op_ref"], first["op_ref"])
	again := d.check(kind, d.post(0, who, kind, row, input, ticket), 200)
	require.Equal(d.t, first["result"], again["result"])
	return obj(first, "result")
}

func deskTestRows(page M) []M {
	rows := []M{}
	for _, group := range list(page, "groups") {
		for _, item := range list(group.(M), "actions") {
			rows = append(rows, item.(M))
		}
	}
	return rows
}

func (d *deskProbe) action(who, lane, kind string) M {
	d.t.Helper()
	page := d.read(who, "/desk?lane="+lane)
	require.Equal(d.t, true, page["complete"], "%v", page["coverage"])
	for _, row := range deskTestRows(page) {
		if row["kind"] == kind {
			require.Equal(d.t, lane, row["lane"])
			require.True(d.t, isID(str(row, "action_ref")))
			require.Regexp(d.t, "^D[1-9][0-9]*$", row["revision"])
			detail := d.read(who, "/desk/actions/"+str(row, "action_ref"))
			require.Equal(d.t, row["revision"], detail["revision"])
			return detail
		}
	}
	d.t.Fatalf("missing %s for %s in %s", kind, who, lane)
	return nil
}

func TestNextDeskReadScopeAndOriginalNineHTTP(t *testing.T) {
	d := newDeskProbe(t)
	item, owner := inboxHTTPPublish(d.workFixture, M{})
	row := d.action("a", "mine", "fill_seat")
	require.False(t, row["can_snooze"].(bool))
	require.Equal(t, item, obj(row, "target")["item_id"])
	d.read("b", "/desk/actions/"+str(row, "action_ref"), 404)
	for _, q := range []string{"?lane=all", "?lane=mine&lane=mine", "?limit=101", "?limit=0", "?limit=01", "?user_id=" + d.users["a"], "?source=all", "?role=unknown", "?due="} {
		d.read("a", "/desk"+q, 400, 422)
	}
	verify := func(who string, kinds ...string) {
		t.Helper()
		orig := d.get(who, "/actions?view=all")
		page := d.read(who, "/desk?source=work")
		require.Equal(t, true, page["complete"])
		got := map[string]string{}
		views := map[string]M{}
		for _, a := range deskTestRows(page) {
			got[str(obj(a, "target"), "action_ref")] = str(a, "kind")
			views[str(obj(a, "target"), "action_ref")] = a
			require.Equal(t, a, d.read(who, "/desk/actions/"+str(a, "action_ref")))
		}
		want := map[string]string{}
		for _, group := range list(orig, "items") {
			for _, a := range list(group.(M), "actions") {
				v := a.(M)
				want[str(v, "action_id")] = str(v, "kind")
				row := views[str(v, "action_id")]
				require.NotNil(t, row)
				for k, field := range obj(v, "subject_ref") {
					require.Equal(t, field, obj(row, "target")[k], "%s %s", v["kind"], k)
				}
				permitted := list(v, "allowed_actions")
				if row["can_snooze"] == true {
					permitted = append(permitted, "desk.snooze")
				}
				require.Equal(t, permitted, list(row, "allowed_actions"))
			}
		}
		require.Equal(t, want, got)
		values := []string{}
		for _, kind := range got {
			values = append(values, kind)
		}
		require.ElementsMatch(t, kinds, values)
	}
	verify("a", "fill_seat", "fill_seat")
	path := "/items/" + item
	offer := d.act("a", "offer.issue", path+"/offers", M{"item_id": item}, "J2", M{"owner_term": owner, "slot": "L", "incumbent": nil, "reason_code": "vacancy", "replace": nil}, 201)
	oid := str(offer, "offer_id")
	d.act("b", "offer.apply", "/offers/apply", M{}, "", M{"token": offer["fragment"]}, 200)
	verify("a", "verify_offer", "fill_seat")
	pending := d.get("b", "/offers/"+oid)
	d.act("a", "offer.verify", "/offers/"+oid+"/verify", M{"offer_id": oid}, "F2", M{"owner_term": owner, "slot": "L", "applicant_ref": pending["applicant_ref"], "check_code": pending["check_code"]}, 200)
	verify("b", "accept_offer")
	candidate := d.action("b", "mine", "accept_offer")
	require.NotContains(t, string(canonical(candidate)), item)
	require.NotContains(t, string(canonical(candidate)), owner)
	details := d.get("b", "/offers/"+oid)
	lead := str(d.act("b", "offer.accept", "/offers/"+oid+"/accept", M{"offer_id": oid}, "F3", M{"slot": "L", "brief_ref": details["brief_ref"], "effects_ref": details["effects_ref"]}, 200), "term_id")
	inboxHTTPAppoint(d.workFixture, item, owner, "R1", "c")
	verify("b", "prepare")
	initial := d.action("b", "mine", "prepare")
	d.exec("DELETE FROM work_desk_page_sessions WHERE user_id=$1", d.users["b"])
	d.exec("DELETE FROM work_desk_refs WHERE user_id=$1", d.users["b"])
	require.Equal(t, initial, d.action("b", "mine", "prepare"))
	for _, mode := range []string{"ask_owner", "record"} {
		b := d.act("b", "blocker.open", path+"/blockers", M{"item_id": item}, str(d.get("b", path), "revision"), M{"lead_term": lead, "kind": "material", "mode": mode, "text": "核对签收条件"}, 201)
		target := M{"item_id": item, "blocker_id": b["blocker_id"]}
		bp := path + "/blockers/" + str(b, "blocker_id")
		if mode == "ask_owner" {
			verify("a", "answer")
			verify("b")
			wait := d.action("b", "waiting", "wait_answer")
			require.NotNil(t, wait["recipient_ref"])
			b = d.act("a", "blocker.answer", bp+"/answer", target, str(b, "revision"), M{"owner_term": owner, "lead_term": lead, "blocker_version": b["version"], "text": "按原件核对"}, 200)
			d.read("b", "/desk/actions/"+str(wait, "action_ref"), 404)
			verify("b", "check_answer")
		} else {
			verify("b", "follow_up")
		}
		d.act("b", "blocker.resolve", bp+"/resolve", target, str(b, "revision"), M{"owner_term": owner, "lead_term": lead, "blocker_version": b["version"]}, 200)
		verify("b", "prepare")
		resumed := d.action("b", "mine", "prepare")
		require.NotEqual(t, initial["action_ref"], resumed["action_ref"])
		d.read("b", "/desk/actions/"+str(initial, "action_ref"), 404)
		initial = resumed
	}
	delivered, criteria := inboxHTTPDeliver(d.workFixture, item, lead)
	verify("c", "review")
	review := str(delivered, "review_id")
	reviewPath := path + "/reviews/" + review
	reviewDetail := d.get("c", reviewPath)
	d.act("c", "review.decide", reviewPath+"/decision", M{"item_id": item, "review_id": review}, str(d.get("c", path), "revision"), M{"base": reviewDetail["base"], "decision": M{"outcome": "changes_requested", "criterion_ids": criteria, "reason": "更新材料"}}, 200)
	verify("b", "revise")
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_desk_occurrences WHERE user_id=$1 AND ended_at IS NULL AND kind='revise'", d.users["b"]))
}

func TestNextDeskConsensusNoVoteLeakHTTP(t *testing.T) {
	d := newDeskProbe(t)
	item, owner := inboxHTTPPublish(d.workFixture, M{"review_mode": "unanimous", "reviewer_count": 2})
	lead := inboxHTTPAppoint(d.workFixture, item, owner, "L", "b")
	inboxHTTPAppoint(d.workFixture, item, owner, "R1", "c")
	inboxHTTPAppoint(d.workFixture, item, owner, "R2", "d")
	result, ids := inboxHTTPDeliver(d.workFixture, item, lead)
	round := str(result, "round_id")
	path := "/items/" + item + "/rounds/" + round
	l := d.action("b", "waiting", "wait_review")
	require.Nil(t, l["recipient_ref"])
	require.NotContains(t, l["allowed_actions"], "desk.remind")
	before := d.action("d", "mine", "review")
	c := d.action("c", "mine", "review")
	for _, user := range []string{"c", "d"} {
		review := d.action(user, "mine", "review")
		require.Equal(t, round, obj(review, "target")["round_id"])
		require.Equal(t, []any{"round.vote"}, list(review, "allowed_actions"))
		require.Equal(t, review, d.read(user, "/desk/actions/"+str(review, "action_ref")))
		orig := d.get(user, "/actions?view=all")
		action := list(list(orig, "items")[0].(M), "actions")[0].(M)
		require.Equal(t, round, obj(action, "subject_ref")["round_id"])
		require.Equal(t, action["allowed_actions"], review["allowed_actions"])
		detail := d.get(user, path)
		d.act(user, "round.vote", path+"/votes", M{"item_id": item, "round_id": round}, "V1", M{"base": detail["base"], "decision": M{"outcome": "accepted", "criterion_ids": ids, "reason": nil}}, 200)
		if user == "c" {
			require.Equal(t, l, d.action("b", "waiting", "wait_review"))
			require.Equal(t, before, d.action("d", "mine", "review"))
			d.read("c", "/desk/actions/"+str(c, "action_ref"), 404)
			require.Nil(t, d.action("c", "waiting", "wait_review")["recipient_ref"])
		}
	}
	for _, who := range []string{"a", "b", "c", "d"} {
		for _, lane := range []string{"mine", "waiting"} {
			require.Empty(t, deskTestRows(d.read(who, "/desk?lane="+lane)))
		}
	}
	require.Equal(t, 2, d.count("SELECT count(*) FROM review_votes WHERE round_id=$1", round))
}

func TestNextDeskNoItemLocksAndSourceIsolationHTTP(t *testing.T) {
	d := newDeskProbe(t)
	item, _ := inboxHTTPPublish(d.workFixture, M{})
	tx, err := d.p.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(t.Context(), "SELECT id FROM work_items WHERE id=$1 FOR UPDATE", item)
	require.NoError(t, err)
	page := d.read("a", "/desk")
	require.Equal(t, true, page["complete"])
	require.EqualValues(t, 2, obj(page, "shown")["actions"])
	require.NoError(t, tx.Rollback(t.Context()))
	tx, err = d.p.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(t.Context(), "LOCK TABLE work_operations IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	start := time.Now()
	partial := d.read("a", "/desk")
	require.Less(t, time.Since(start), 2*time.Second)
	require.Equal(t, false, partial["complete"])
	require.Nil(t, partial["counts"])
	require.Nil(t, partial["lane_counts"])
	require.EqualValues(t, 2, obj(partial, "shown")["actions"])
	require.NoError(t, tx.Rollback(t.Context()))
	require.Equal(t, true, d.read("a", "/desk")["complete"])
	d.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", d.users["a"])
	d.read("a", "/desk", 401, 403, 404)
	d.read("a", "/handover", 401, 403, 404)
}

func TestNextDeskRestrictedSourcesAreOpaqueHTTP(t *testing.T) {
	d := newDeskProbe(t)
	page := d.read("a", "/desk")
	require.True(t, page["complete"].(bool))
	coverage := map[string]string{}
	for _, raw := range list(page, "coverage") {
		row := raw.(M)
		coverage[str(row, "source")] = str(row, "state")
	}
	for _, name := range []string{"access", "sessions", "flows", "inclusions", "interactions", "checks", "snapshots", "devices", "personal"} {
		require.NotContains(t, coverage, name)
	}
	require.Equal(t, "ready", coverage["work"])
	duty := d.read("a", "/handover")
	checks := map[string]string{}
	for _, raw := range list(duty, "coverage") {
		row := raw.(M)
		checks[str(row, "source")] = str(row, "state")
	}
	require.Equal(t, "not_applicable", checks["flows"])
	require.True(t, duty["cleared"].(bool))
	tx, err := d.p.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(t.Context(), "LOCK TABLE work_stages IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	require.True(t, d.read("a", "/desk")["complete"].(bool))
	unknown := d.read("a", "/handover")
	require.False(t, unknown["cleared"].(bool))
	require.False(t, unknown["complete"].(bool))
}

func TestNextDeskPagesNoResetOrCrossLoginHTTP(t *testing.T) {
	d := newDeskProbe(t)
	for range 21 {
		inboxHTTPPublish(d.workFixture, M{})
	}
	page := d.read("a", "/desk?lane=mine")
	require.Len(t, list(page, "groups"), 20)
	require.EqualValues(t, 21, obj(page, "counts")["groups"])
	require.EqualValues(t, 42, obj(page, "counts")["actions"])
	require.EqualValues(t, 40, obj(page, "shown")["actions"])
	cursor := url.QueryEscape(str(page, "next"))
	require.NotEmpty(t, cursor)
	path := "/desk?lane=mine&cursor=" + cursor
	d.read("b", path, 409)
	d.read("a", path+"&role=O", 409)
	d.read("a", strings.Replace(path, "mine", "waiting", 1), 409)
	first := d.read("a", path)
	require.Len(t, list(first, "groups"), 1)
	require.Nil(t, first["next"])
	last := list(first, "groups")[0].(M)
	for range 3 {
		inboxHTTPPublish(d.workFixture, M{})
		tail := d.read("a", path)
		require.Equal(t, page["as_of"], tail["as_of"])
		require.Equal(t, last, list(tail, "groups")[0])
		require.Nil(t, tail["counts"])
		require.Nil(t, tail["lane_counts"])
	}
	previous := d.tokens["a"]
	token, err := auth.GenerateTokenWithVersion(d.users["a"], d.cfg.JWTSecret, 2*time.Hour, 0)
	require.NoError(t, err)
	d.tokens["a"] = token
	d.read("a", path, 409)
	d.tokens["a"] = previous
	for range 11 {
		d.read("a", "/desk")
	}
	require.LessOrEqual(t, d.count("SELECT count(*) FROM work_desk_page_sessions WHERE user_id=$1", d.users["a"]), 10)
	d.read("a", path, 409)
}

func TestNextDeskExactSourceTimeoutPG(t *testing.T) {
	d := newDeskProbe(t)
	item, owner := inboxHTTPPublish(d.workFixture, M{})
	lead := inboxHTTPAppoint(d.workFixture, item, owner, "L", "b")
	path := "/items/" + item
	q := d.act("b", "blocker.open", path+"/blockers", M{"item_id": item}, str(d.get("b", path), "revision"), M{"lead_term": lead, "kind": "material", "mode": "ask_owner", "text": "核对材料"}, 201)
	target := M{"item_id": item, "blocker_id": q["blocker_id"]}
	before := d.action("b", "waiting", "wait_answer")
	d.act("a", "blocker.answer", path+"/blockers/"+str(q, "blocker_id")+"/answer", target, str(q, "revision"), M{"owner_term": owner, "lead_term": lead, "blocker_version": q["version"], "text": "完成"}, 200)
	d.read("b", "/desk/actions/"+str(before, "action_ref"), 404)
	d.action("b", "mine", "check_answer")
	require.NoError(t, d.h.Tick(t.Context()))
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_inbox_entries WHERE item_id=$1 AND kind='check_answer'", item))
	require.Zero(t, d.count("SELECT count(*) FROM work_inbox_entries WHERE item_id=$1 AND kind='prepare'", item))
}

func TestNextDeskConcurrentLoginSnapshotBudgetHTTP(t *testing.T) {
	d := newDeskProbe(t)
	for range 2 {
		inboxHTTPPublish(d.workFixture, M{})
	}
	pagePath := "/desk?limit=1"
	var oldest string
	for range 9 {
		cursor := str(d.read("a", pagePath), "next")
		require.NotEmpty(t, cursor)
		if oldest == "" {
			oldest = cursor
		}
	}
	tx, err := d.p.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(t.Context(), `SELECT pg_advisory_xact_lock(hashtextextended('desk.pages.'||user_id::text||'.'||site_digest,846375))
 FROM work_desk_page_sessions WHERE user_id=$1 LIMIT 1`, d.users["a"])
	require.NoError(t, err)
	results := make(chan deskWire, 2)
	for i := range 2 {
		go func() { results <- d.request(i, "a", pagePath, "", "", nil) }()
	}
	require.Eventually(t, func() bool {
		return d.count("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event='advisory' AND state='active'") >= 2
	}, 800*time.Millisecond, 5*time.Millisecond)
	require.NoError(t, tx.Rollback(t.Context()))
	cursors := []string{}
	for range 2 {
		r := d.check(pagePath, <-results, 200)
		cursor := str(r, "next")
		require.NotEmpty(t, cursor)
		require.NotContains(t, cursors, cursor)
		cursors = append(cursors, cursor)
	}
	require.Equal(t, 10, d.count("SELECT count(*) FROM work_desk_page_sessions WHERE user_id=$1", d.users["a"]))
	d.read("a", pagePath+"&cursor="+oldest, 409)
	for _, cursor := range cursors {
		require.Len(t, list(d.read("a", pagePath+"&cursor="+cursor), "groups"), 1)
	}
}

func TestNextDeskOperationLookupHTTP(t *testing.T) {
	d := newDeskProbe(t)
	ticket, _ := d.ticket("a", "item.create", M{}, "", M{"create_id": nil, "draft": workTestDraft()})
	op := str(ticket, "op_ref")
	verify := d.action("a", "verify", "operation")
	require.Equal(t, op, obj(verify, "verify")["op_ref"])
	require.Equal(t, "work", obj(verify, "verify")["realm"])
	require.NotContains(t, string(canonical(verify)), str(ticket, "key"))
	require.Empty(t, deskTestRows(d.read("b", "/desk?lane=verify")))
	d.send("a", http.MethodPost, "/operations/"+op+"/settle", M{}, "", "", 200)
	d.read("a", "/desk/actions/"+str(verify, "action_ref"), 404)
}

func TestNextDeskMigrationRefusesHistoryPG(t *testing.T) {
	d := newDeskProbe(t)
	inboxHTTPPublish(d.workFixture, M{})
	d.read("a", "/desk")
	d.read("a", "/handover")
	for _, name := range []string{"122_work_desk", "123_work_preferences", "124_work_handover"} {
		t.Run(name, func(t *testing.T) {
			body, err := os.ReadFile("../../migrations/" + name + ".down.sql")
			require.NoError(t, err)
			conn, err := d.p.Acquire(t.Context())
			require.NoError(t, err)
			defer conn.Release()
			defer conn.Exec(context.Background(), "ROLLBACK")
			_, err = conn.Exec(t.Context(), string(body), pgx.QueryExecModeSimpleProtocol)
			var pe *pgconn.PgError
			require.ErrorAs(t, err, &pe)
			require.Equal(t, "55000", pe.Code)
		})
	}
}
