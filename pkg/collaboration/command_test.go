package collaboration

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

type workFixture struct {
	t      *testing.T
	p      *pgxpool.Pool
	api    *echo.Echo
	cfg    *config.Config
	users  map[string]string
	tokens map[string]string
}

func fixtureWork(t *testing.T) *workFixture {
	t.Helper()
	p := workTestPool(t)
	cfg := &config.Config{JWTSecret: uuid.NewString(), WorkItemsMode: "on", WorkPilotUsers: "*", WorkBindingSecret: uuid.NewString(), WorkExtensions: "consensus:on"}
	f := &workFixture{t, p, echo.New(), cfg, map[string]string{}, map[string]string{}}
	f.api.HTTPErrorHandler = func(err error, c echo.Context) {
		if !c.Response().Committed {
			_ = httpx.SendError(c, err)
		}
	}
	for _, name := range []string{"a", "b", "c", "d"} {
		u := uuid.NewString()
		_, err := p.Exec(t.Context(), "INSERT INTO users(id,email,display_name,password_hash) VALUES($1,$2,$3,'synthetic')", u, u+"@example.invalid", name)
		require.NoError(t, err)
		f.users[name] = u
		f.tokens[name], err = auth.GenerateTokenWithVersion(u, cfg.JWTSecret, time.Hour, 0)
		require.NoError(t, err)
	}
	require.NoError(t, BackfillAccounts(t.Context(), p))
	require.NoError(t, ChangeMode(t.Context(), p, cfg))
	handler := NewHandler(p, cfg, nil)
	handler.Register(f.api.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(cfg.JWTSecret, auth.NewDBUserStatusChecker(p)))
	return f
}

func (f *workFixture) send(name, method, path string, m M, key, condition string, want int) M {
	f.t.Helper()
	var payload []byte
	if m != nil {
		payload = canonical(m)
	}
	req := httptest.NewRequest(method, "/api/v1/collaboration"+path, bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+f.tokens[name])
	if key != "" {
		req.Header.Set("X-Collaboration-Schema", "1")
		req.Header.Set("Idempotency-Key", key)
	}
	if condition != "" {
		req.Header.Set("If-Match", `"`+condition+`"`)
	}
	rec := httptest.NewRecorder()
	f.api.ServeHTTP(rec, req)
	require.Equal(f.t, want, rec.Code, "%s %s: %s", method, path, rec.Body.String())
	require.Contains(f.t, rec.Header().Get("Cache-Control"), "no-store")
	var result M
	require.NoError(f.t, json.Unmarshal(rec.Body.Bytes(), &result))
	return result
}

func (f *workFixture) get(name, path string) M { return f.send(name, "GET", path, nil, "", "", 200) }
func (f *workFixture) ticket(name, kind string, target M, condition string, input M) (M, M) {
	f.t.Helper()
	prefix, win := "", "/capabilities"
	if kind == "access.end" {
		prefix, win = "/access", "/access/terms"
	}
	w := str(f.get(name, win), "intent_window")
	var cond any
	if condition != "" {
		cond = condition
	}
	m := M{"intent_id": w + "." + uuid.NewString(), "schema": 1, "kind": kind, "target": target, "condition": cond, "input": input}
	return f.send(name, "POST", prefix+"/operations", m, "", "", 201), m
}
func (f *workFixture) act(name, kind, path string, target M, condition string, input M, want int) M {
	f.t.Helper()
	ticket, _ := f.ticket(name, kind, target, condition, input)
	method := "POST"
	if kind == "item.edit" {
		method = "PATCH"
	}
	if kind == "item.create" {
		input["create_id"] = ticket["create_id"]
	}
	if kind == "preference.set" {
		method = "PUT"
	}
	result := f.send(name, method, path, input, str(ticket, "key"), condition, want)
	if want >= 400 {
		return result
	}
	require.Equal(f.t, ticket["op_ref"], result["op_ref"])
	require.Equal(f.t, "committed", result["state"])
	return obj(result, "result")
}

func workTestDraft() M {
	return M{"title": "三仓巡检", "criteria": []any{M{"text": "覆盖三个仓"}, M{"text": "失败项复测"}}, "due_at": nil, "due_zone": nil, "external_ref": nil}
}
func TestWorkTicketRecoveryBindingAndSettlement(t *testing.T) {
	f := fixtureWork(t)
	input := M{"create_id": nil, "draft": workTestDraft()}
	ticket, issue := f.ticket("a", "item.create", M{}, "", input)
	dupe := f.send("a", "POST", "/operations", issue, "", "", 200)
	require.Equal(t, ticket["op_ref"], dupe["op_ref"])
	require.NotContains(t, dupe, "key")
	bad := workTestDraft()
	bad["title"] = "换一项"
	issue["input"] = M{"create_id": nil, "draft": bad}
	f.send("a", "POST", "/operations", issue, "", "", 409)
	input["create_id"] = ticket["create_id"]
	key := str(ticket, "key")
	f.send("a", "POST", "/items", M{"create_id": ticket["create_id"], "draft": bad}, key, "", 409)
	f.send("b", "POST", "/items", input, key, "", 404)
	first := f.send("a", "POST", "/items", input, key, "", 201)
	second := f.send("a", "POST", "/items", input, key, "", 200)
	require.Equal(t, true, second["replayed"])
	require.Equal(t, first["result"], second["result"])
	itemID := str(obj(first, "result"), "item_id")
	f.send("b", "GET", "/items/"+itemID, nil, "", "", 404)
	f.send("a", "GET", "/items/"+itemID, nil, "", "", 200)
	require.Equal(t, "committed", f.send("a", "POST", "/operations/"+str(ticket, "op_ref")+"/settle", M{}, "", "", 200)["state"])
	f.act("a", "item.edit", "/items/"+itemID, M{"item_id": itemID}, "J1", M{"draft": bad}, 200)
	located := f.act("a", "item.create", "/items", M{}, "", input, 200)
	require.Equal(t, "located", located["outcome"])
	require.Equal(t, "J2", located["revision"])
	f.act("a", "item.create", "/items", M{}, "", M{"create_id": ticket["create_id"], "draft": bad}, 409)
	hold, _ := f.ticket("a", "item.edit", M{"item_id": itemID}, "J2", M{"draft": workTestDraft()})
	closed := f.send("a", "POST", "/operations/"+str(hold, "op_ref")+"/settle", M{}, "", "", 200)
	require.Equal(t, "closed_unused", closed["state"])
	f.send("a", "PATCH", "/items/"+itemID, M{"draft": workTestDraft()}, str(hold, "key"), "J2", 409)
	var stored string
	require.NoError(t, f.p.QueryRow(t.Context(), "SELECT jsonb_agg(t)::text FROM work_operations t WHERE user_id=$1", f.users["a"]).Scan(&stored))
	for _, s := range []string{key, "三仓巡检", "换一项"} {
		require.False(t, strings.Contains(stored, s))
	}
}

func TestWorkModeFencesTicketsAndFreezesOldOwner(t *testing.T) {
	f := fixtureWork(t)
	ctx := t.Context()
	ticket, _ := f.ticket("a", "item.create", M{}, "", M{"create_id": nil, "draft": workTestDraft()})
	f.cfg.WorkItemsMode = "drain"
	require.NoError(t, ChangeMode(ctx, f.p, f.cfg))
	f.cfg.WorkItemsMode = "on"
	require.NoError(t, ChangeMode(ctx, f.p, f.cfg))
	f.send("a", "POST", "/items", M{"create_id": ticket["create_id"], "draft": workTestDraft()}, str(ticket, "key"), "", 409)
	x := f.act("a", "item.create", "/items", M{}, "", M{"create_id": nil, "draft": workTestDraft()}, 201)
	path := "/items/" + str(x, "item_id")
	_, err := f.p.Exec(ctx, "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.users["a"])
	require.NoError(t, err)
	_, err = f.p.Exec(ctx, "UPDATE users SET disabled_at=NULL WHERE id=$1", f.users["a"])
	require.NoError(t, err)
	f.send("a", "GET", path, nil, "", "", 404)
	f.send("a", "GET", "/operations/"+str(ticket, "op_ref"), nil, "", "", 404)
	require.NoError(t, NewHandler(f.p, f.cfg, nil).Tick(ctx))
	var frozen bool
	require.NoError(t, f.p.QueryRow(ctx, "SELECT frozen_at IS NOT NULL FROM work_items WHERE id=$1", x["item_id"]).Scan(&frozen))
	require.True(t, frozen)
}

func TestWorkNoSessionOrProxyCannotEnter(t *testing.T) {
	f := fixtureWork(t)
	h := NewHandler(f.p, f.cfg, nil)
	for _, source := range []auth.PrincipalSource{"", auth.SourceGRPC, auth.SourceRuntimeProxy, auth.SourceUserToken} {
		e := echo.New()
		h.Register(e.Group("/api/v1"), func(next echo.HandlerFunc) echo.HandlerFunc {
			return func(c echo.Context) error {
				var v int64
				auth.SetPrincipal(c, &auth.AuthPrincipal{Source: source, AuthMethod: auth.AuthMethodJWT, UserID: uuid.MustParse(f.users["a"]), UserStatusVerified: true, JWTTokenVersion: &v})
				return next(c)
			}
		})
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/collaboration/capabilities", nil).WithContext(context.Background()))
		require.Equal(t, 403, rec.Code)
	}
}

func TestWorkRestartDoesNotReopenDrainedDeployment(t *testing.T) {
	f := fixtureWork(t)
	h := NewHandler(f.p, f.cfg, nil)
	require.NoError(t, h.Prepare(t.Context()))
	paused := *f.cfg
	paused.WorkItemsMode = "drain"
	require.NoError(t, ChangeMode(t.Context(), f.p, &paused))
	t.Cleanup(func() { require.NoError(t, ChangeMode(context.Background(), f.p, f.cfg)) })
	read := func() (string, int64) {
		var m string
		var epoch int64
		require.NoError(t, f.p.QueryRow(t.Context(), "SELECT mode,mode_epoch FROM work_mode WHERE singleton").Scan(&m, &epoch))
		return m, epoch
	}
	_, epoch := read()
	require.NoError(t, h.Prepare(t.Context()))
	mode, check := read()
	require.Equal(t, "drain", mode)
	require.Equal(t, epoch, check)
	require.Equal(t, "drain", f.get("a", "/capabilities")["mode"])
	require.NoError(t, h.Tick(t.Context()))
}
