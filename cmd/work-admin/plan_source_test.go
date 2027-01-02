package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http/httptest"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

type planSourceFixture struct {
	*adminFixture
	handler                   *collaboration.Handler
	api                       *echo.Echo
	owner, other, object, jwt string
	registration              doc
	adapter                   ed25519.PrivateKey
}

func (f *adminFixture) planSource() *planSourceFixture {
	f.t.Helper()
	f.invoke("mode", f.update("on", doc{"extensions": doc{"plans": "on"}}), true)
	f.mode()
	f.localMode, f.localFeatures, f.localID = "on", "plans:on", f.deployment
	cfg := &config.Config{JWTSecret: uuid.NewString(), WorkBindingSecret: f.secret, WorkItemsMode: "on", WorkExtensions: "plans:on"}
	p := &planSourceFixture{adminFixture: f, jwt: cfg.JWTSecret, owner: f.user(), other: f.user(), object: "private-raw-project", api: echo.New(), handler: collaboration.NewHandler(f.db, cfg, nil)}
	p.handler.Register(p.api.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(cfg.JWTSecret, auth.NewDBUserStatusChecker(f.db)))
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(f.t, err)
	p.adapter = key
	p.registration = doc{"deployment": f.deployment, "mode_epoch": f.modeEpoch, "incarnation": f.incarnation, "registration_id": uuid.NewString(),
		"user_id": p.owner, "account_ref": p.web(p.owner, "/capabilities", nil, "", "", 200)["account_ref"], "object_ref": p.object,
		"label": "private-raw-label", "ed25519": base64.StdEncoding.EncodeToString(pub), "expires_at": p.now().Add(24 * time.Hour)}
	f.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for _, q := range []string{
			"DELETE FROM work_plan_jobs WHERE plan_id IN (SELECT id FROM work_plans WHERE owner_id=$1)",
			"DELETE FROM work_plan_occurrences WHERE plan_id IN (SELECT id FROM work_plans WHERE owner_id=$1)",
			"DELETE FROM work_plans WHERE owner_id=$1",
			"DELETE FROM work_plan_deliveries WHERE connection_id IN (SELECT id FROM work_plan_connections WHERE owner_id=$1)",
			"DELETE FROM work_plan_connections WHERE owner_id=$1",
			"DELETE FROM work_items WHERE owner_id=$1",
			"DELETE FROM work_operations WHERE user_id=$1",
			"DELETE FROM work_limits WHERE subject=$1",
			"DELETE FROM work_usage WHERE user_id=$1",
			"DELETE FROM work_snapshots WHERE user_id=$1",
		} {
			for _, u := range []string{p.owner, p.other} {
				_, e := f.db.Exec(ctx, q, u)
				require.NoError(f.t, e)
			}
		}
	})
	return p
}

func (p *planSourceFixture) now() time.Time {
	var now time.Time
	require.NoError(p.t, p.db.QueryRow(p.ctx, "SELECT clock_timestamp()").Scan(&now))
	return now.UTC()
}

func (p *planSourceFixture) web(user, path string, body doc, key, condition string, status int) doc {
	p.t.Helper()
	var version int64
	require.NoError(p.t, p.db.QueryRow(p.ctx, "SELECT token_version FROM users WHERE id=$1", user).Scan(&version))
	token, err := auth.GenerateTokenWithVersion(user, p.jwt, time.Hour, version)
	require.NoError(p.t, err)
	method := "GET"
	if body != nil {
		method = "POST"
	}
	req := httptest.NewRequest(method, "/api/v1/collaboration"+path, bytes.NewReader(encoded(p.t, body)))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("X-Collaboration-Schema", "1")
		req.Header.Set("Idempotency-Key", key)
	}
	if condition != "" {
		req.Header.Set("If-Match", `"`+condition+`"`)
	}
	rec := httptest.NewRecorder()
	p.api.ServeHTTP(rec, req)
	require.Equal(p.t, status, rec.Code, path)
	var v doc
	require.NoError(p.t, json.Unmarshal(rec.Body.Bytes(), &v))
	return v
}

func (p *planSourceFixture) act(kind, path string, target, body doc, condition string) doc {
	p.t.Helper()
	var match any
	if condition != "" {
		match = condition
	}
	window := p.web(p.owner, "/capabilities", nil, "", "", 200)["intent_window"].(string)
	ticket := p.web(p.owner, "/operations", doc{"schema": 1, "intent_id": window + "." + uuid.NewString(), "kind": kind, "target": target, "input": body, "condition": match}, "", "", 201)
	return p.web(p.owner, path, body, ticket["key"].(string), condition, 201)["result"].(doc)
}

func (p *planSourceFixture) bind(connection string) string {
	p.t.Helper()
	draft := doc{"title": "private-raw", "criteria": []doc{{"text": "check"}}, "due_at": nil, "due_zone": nil, "external_ref": nil}
	zone := "UTC"
	if p.now().Hour() >= 22 || p.now().Hour() < 2 {
		zone = "Asia/Singapore"
	}
	plan := p.act("plan.create", "/plans", doc{}, doc{"name": "local", "calendar": "day", "zone": zone, "goal": "draft",
		"rule": doc{"local_time": "23:59", "day": 1, "template": draft}}, "")
	pid := plan["plan_id"].(string)
	p.act("plan.bind", "/plans/"+pid+"/bindings", doc{"plan_id": pid}, doc{"connection_id": connection, "object_ref": p.object}, plan["revision"].(string))
	return pid
}

func (p *planSourceFixture) register() string {
	p.t.Helper()
	row := p.invoke("plan-register", p.registration, true)
	require.Len(p.t, row, 1)
	id := row["connection_id"].(string)
	require.Equal(p.t, id, uuid.MustParse(id).String())
	return id
}

func (p *planSourceFixture) revoke(id string) doc {
	return doc{"deployment": p.deployment, "mode_epoch": p.modeEpoch, "incarnation": p.incarnation, "user_id": p.owner, "connection_id": id, "object_ref": p.object}
}

func (p *planSourceFixture) delivery(id string) collaboration.PlanDelivery {
	version, at := int64(1), p.now()
	return collaboration.PlanDelivery{ConnectionID: id, ObjectRef: p.object, DeliveryID: uuid.NewString(), ContentDigest: checksum([]byte("private-raw-content")), OccurredAt: &at, SourceVersion: &version}
}

func (p *planSourceFixture) sign(d collaboration.PlanDelivery) doc {
	p.t.Helper()
	data, e := d.SigningBytes()
	require.NoError(p.t, e)
	return doc{"deployment": p.deployment, "mode_epoch": p.modeEpoch, "incarnation": p.incarnation,
		"event": doc{"connection_id": d.ConnectionID, "object_ref": d.ObjectRef, "delivery_id": d.DeliveryID,
			"content_digest": d.ContentDigest, "occurred_at": d.OccurredAt, "source_version": d.SourceVersion, "regression": d.Regression},
		"signature": base64.StdEncoding.EncodeToString(ed25519.Sign(p.adapter, data))}
}

func testPlanSources(f *adminFixture) {
	t := f.t
	p := f.planSource()
	connection := p.register()
	require.Equal(t, connection, p.register())
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_plan_connections WHERE owner_id=$1", p.owner))
	require.Len(t, p.web(p.owner, "/plan-connections", nil, "", "", 200)["items"], 1)
	require.Empty(t, p.web(p.other, "/plan-connections", nil, "", "", 200)["items"])
	unmapped := p.sign(p.delivery(connection))
	received := p.invoke("plan-deliver", unmapped, true)
	require.Len(t, received, 1)
	require.NotEmpty(t, received["receipt"])
	pid := p.bind(connection)
	require.Equal(t, received, p.invoke("plan-deliver", unmapped, true))
	require.Zero(t, f.count("SELECT count(*) FROM work_plan_jobs WHERE plan_id=$1", pid))
	d := p.delivery(connection)
	event := p.sign(d)
	receipt := p.invoke("plan-deliver", event, true)
	require.Equal(t, receipt, p.invoke("plan-deliver", event, true))
	signed, err := d.SigningBytes()
	require.NoError(t, err)
	same, err := collaboration.ReceivePlanDelivery(f.ctx, f.db, d, ed25519.Sign(p.adapter, signed))
	require.NoError(t, err)
	require.Equal(t, receipt["receipt"], same)
	d.ContentDigest = checksum([]byte("different"))
	require.Equal(t, "delivery_conflict", p.invoke("plan-deliver", p.sign(d), false)["error"])
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_plan_jobs WHERE plan_id=$1 AND processed_at IS NULL", pid))
	require.Zero(t, f.count("SELECT count(*) FROM work_items WHERE owner_id=$1", p.owner))
	require.NoError(t, p.handler.Tick(f.ctx))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_items WHERE owner_id=$1 AND state='draft' AND published_at IS NULL", p.owner))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_plan_occurrences WHERE plan_id=$1 AND source='external' AND run_id IS NULL", pid))
	pending := p.sign(p.delivery(connection))
	p.invoke("plan-deliver", pending, true)
	p.invoke("plan-revoke", p.revoke(connection), true)
	p.invoke("plan-revoke", p.revoke(connection), true)
	require.Empty(t, p.web(p.owner, "/plan-connections", nil, "", "", 200)["items"])
	require.Empty(t, p.web(p.owner, "/plans/"+pid+"/bindings", nil, "", "", 200)["items"])
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_plan_jobs WHERE plan_id=$1 AND status='ignored' AND processed_at IS NOT NULL", pid))
	require.Zero(t, f.count("SELECT count(*) FROM work_plan_bindings WHERE plan_id=$1 AND ended_at IS NULL", pid))
	p.invoke("plan-deliver", pending, false)
	p.invoke("plan-register", p.registration, false)
	require.NoError(t, p.handler.Tick(f.ctx))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_items WHERE owner_id=$1 AND state='draft'", p.owner))
}

func testPlanLimits(f *adminFixture) {
	t := f.t
	p := f.planSource()
	reject := func(action string, docIn doc, bad map[string]any) {
		t.Helper()
		for field, val := range bad {
			m := copyDoc(docIn)
			m[field] = val
			p.invoke(action, m, false)
		}
	}
	reject("plan-register", p.registration, doc{
		"user_id": p.other, "account_ref": uuid.NewString(), "expires_at": p.now(), "object_ref": "    ", "label": "",
		"registration_id": "bad", "incarnation": f.incarnation + 1, "deployment": uuid.NewString(), "mode_epoch": f.modeEpoch - 1,
		"ed25519": base64.StdEncoding.EncodeToString(f.keys["governance"].Public().(ed25519.PublicKey)), "plan_id": uuid.NewString(),
	})
	reject("plan-register", p.registration, doc{"ed25519": "AAAA", "expires_at": p.now().Add(31 * 24 * time.Hour)})
	old := f.localID
	f.localID = uuid.NewString()
	p.invoke("plan-register", p.registration, false)
	f.localID = old
	f.localFeatures = "plans:on,plans:disabled"
	p.invoke("plan-register", p.registration, false)
	f.localFeatures = "plans:on"
	require.Zero(t, f.count("SELECT count(*) FROM work_plan_connections WHERE owner_id=$1", p.owner))
	connection := p.register()
	reject("plan-register", p.registration, doc{"object_ref": "private-raw-other", "label": "changed", "expires_at": p.now().Add(time.Hour)})
	revoke := p.revoke(connection)
	reject("plan-revoke", revoke, doc{"object_ref": "unrelated", "user_id": p.other, "mode_epoch": 0, "connection_id": uuid.NewString(), "caller": p.owner})
	d := p.delivery(connection)
	for _, mode := range [][2]string{{"", "plans:on"}, {"on", ""}, {"drain", "plans:on"}, {"on", "plans:finishing"}, {"on", "plans:disabled"}} {
		f.localMode, f.localFeatures = mode[0], mode[1]
		p.invoke("plan-deliver", p.sign(d), false)
	}
	f.localMode, f.localFeatures = "on", "plans:on"
	reject("plan-deliver", p.sign(d), doc{"signature": base64.StdEncoding.EncodeToString(make([]byte, 64)), "incarnation": f.incarnation + 1, "deployment": uuid.NewString(), "mode_epoch": f.modeEpoch - 1, "user_id": p.owner})
	for k, v := range (doc{"object_ref": "unrelated", "source_version": 2, "occurred_at": "bad", "regression": 1, "content_digest": "bad", "body": "private-raw", "delivery_id": nil}) {
		msg := p.sign(d)
		msg["event"].(doc)[k] = v
		p.invoke("plan-deliver", msg, false)
	}
	wrong := d
	wrong.ObjectRef = "private-raw-other"
	p.invoke("plan-deliver", p.sign(wrong), false)
	require.Zero(t, f.count("SELECT count(*) FROM work_plan_deliveries WHERE connection_id=$1", connection))
	noTime := d
	noTime.SourceVersion, noTime.OccurredAt = nil, nil
	p.invoke("plan-deliver", p.sign(noTime), true)
	f.invoke("mode", f.update("on", doc{"extensions": doc{"plans": "finishing"}}), true)
	f.mode()
	p.invoke("plan-deliver", p.sign(p.delivery(connection)), false)
	f.invoke("mode", f.update("on", doc{"extensions": doc{"plans": "on"}}), true)
	f.mode()
	f.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", p.owner)
	p.invoke("plan-deliver", p.sign(p.delivery(connection)), false)
	f.exec("UPDATE users SET disabled_at=NULL WHERE id=$1", p.owner)
	p.invoke("plan-deliver", p.sign(p.delivery(connection)), false)
	p.registration["mode_epoch"] = f.modeEpoch
	p.registration["registration_id"] = uuid.NewString()
	p.invoke("plan-register", p.registration, false)
	f.invoke("mode", doc{"mode": "blocked"}, true)
	f.mode()
	f.localMode, f.localFeatures = "", ""
	p.invoke("plan-revoke", p.revoke(connection), true)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_plan_connections WHERE id=$1 AND revoked_at IS NOT NULL", connection))
}

func testPlanRecovery(f *adminFixture) {
	t := f.t
	p := f.planSource()
	connection := p.register()
	pid := p.bind(connection)
	event := p.sign(p.delivery(connection))
	p.invoke("plan-deliver", event, true)
	first := f.isolateSource()
	f.mode()
	p.invoke("plan-deliver", p.sign(p.delivery(connection)), false)
	caseRef := uuid.NewString()
	begin := f.statement("restore-begin", caseRef, f.restoreScope(first))
	f.invoke("restore-begin", f.signed(begin, "recovery", "reviewer"), true)
	require.Zero(t, f.count("SELECT count(*) FROM work_plan_connections WHERE id=$1 AND revoked_at IS NULL", connection))
	require.Zero(t, f.count("SELECT count(*) FROM work_plan_objects WHERE connection_id=$1 AND revoked_at IS NULL", connection))
	require.Zero(t, f.count("SELECT count(*) FROM work_plan_bindings WHERE plan_id=$1 AND ended_at IS NULL", pid))
	require.Zero(t, f.count("SELECT count(*) FROM work_plan_jobs WHERE plan_id=$1 AND processed_at IS NULL", pid))
	f.exec("UPDATE work_plan_connections SET revoked_at=NULL WHERE id=$1", connection)
	f.invoke("restore-check", nil, false)
	f.exec("UPDATE work_plan_connections SET revoked_at=clock_timestamp() WHERE id=$1", connection)
	checks := f.invoke("restore-check", nil, true)
	finish := f.statement("restore-finish", caseRef, f.finishScope(begin, checks))
	f.invoke("restore-finish", f.signed(finish, "recovery", "reviewer"), true)
	f.invoke("mode", f.update("on", doc{"extensions": doc{"plans": "on"}}), true)
	f.mode()
	p.invoke("plan-deliver", event, false)
	p.invoke("plan-register", p.registration, false)
	p.registration["mode_epoch"], p.registration["incarnation"] = f.modeEpoch, f.incarnation
	fresh := p.register()
	require.NotEqual(t, connection, fresh)
	event["mode_epoch"], event["incarnation"] = f.modeEpoch, f.incarnation
	p.invoke("plan-deliver", event, false)
	event["event"].(doc)["connection_id"] = fresh
	p.invoke("plan-deliver", event, false)
	require.NoError(t, p.handler.Tick(f.ctx))
	require.Zero(t, f.count("SELECT count(*) FROM work_items WHERE owner_id=$1", p.owner))
}

func testPlanRace(f *adminFixture) {
	t := f.t
	p := f.planSource()
	other := copyDoc(p.registration)
	other["label"] = "private-raw-edited"
	f.compete(2, "plan-register", [2][]byte{encoded(t, p.registration), encoded(t, other)}, "connection_conflict")
	var connection string
	require.NoError(t, f.db.QueryRow(f.ctx, "SELECT id::text FROM work_plan_connections WHERE owner_id=$1", p.owner).Scan(&connection))
	pid := p.bind(connection)
	d := p.delivery(connection)
	first := encoded(t, p.sign(d))
	d.ContentDigest = checksum([]byte("other"))
	f.compete(2, "plan-deliver", [2][]byte{first, encoded(t, p.sign(d))}, "delivery_conflict")
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_plan_jobs WHERE plan_id=$1", pid))
	input := encoded(t, p.sign(p.delivery(connection)))
	type response struct {
		out, diagnostic string
		err             error
	}
	done := make(chan response, 1)
	go func() {
		out, diagnostic, err := f.call("plan-deliver", input)
		done <- response{out, diagnostic, err}
	}()
	p.invoke("plan-revoke", p.revoke(connection), true)
	result := <-done
	if result.err != nil {
		require.Empty(t, result.out)
		require.JSONEq(t, `{"error":"unavailable"}`, result.diagnostic)
	} else {
		require.Empty(t, result.diagnostic)
		require.Contains(t, result.out, "receipt")
	}
	require.NoError(t, p.handler.Tick(f.ctx))
	require.Zero(t, f.count("SELECT count(*) FROM work_plan_jobs WHERE plan_id=$1 AND processed_at IS NULL", pid))
	require.Zero(t, f.count("SELECT count(*) FROM work_items WHERE owner_id=$1", p.owner))
}
