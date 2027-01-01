package collaboration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func deskSourceServers(t *testing.T, pool *pgxpool.Pool, rt *runtime.Service) [2]http.Handler {
	t.Helper()
	cfg, err := config.Load()
	require.NoError(t, err)
	var servers [2]http.Handler
	for n := range servers {
		h := collaboration.NewHandler(pool, cfg, rt)
		require.NoError(t, h.Prepare(t.Context()))
		api := echo.New()
		api.HTTPErrorHandler = func(err error, c echo.Context) {
			if !c.Response().Committed {
				_ = httpx.SendError(c, err)
			}
		}
		h.Register(api.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(cfg.JWTSecret, auth.NewDBUserStatusChecker(pool)))
		ctx, cancel := context.WithCancel(t.Context())
		h.Start(ctx)
		t.Cleanup(func() {
			cancel()
			_, err := pool.Exec(context.Background(), "UPDATE work_next_instances SET retired_at=GREATEST(clock_timestamp(),started_at) WHERE instance_id=$1 AND retired_at IS NULL", h.NextInstanceID())
			require.NoError(t, err)
		})
		servers[n] = api
	}
	return servers
}

func deskSourcesSetup(t *testing.T, env string) {
	t.Helper()
	dsn := os.Getenv("DESK_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("DESK_TEST_DATABASE_URL requires a disposable local PostgreSQL test database")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	require.True(t, strings.HasSuffix(cfg.ConnConfig.Database, "_test"))
	host := cfg.ConnConfig.Host
	require.True(t, host == "::1" || host == "127.0.0.1" || strings.HasPrefix(host, "/"))
	t.Setenv(env, dsn)
	t.Setenv("WORK_NEXT_FEATURES", "desk:on,handover:on")
	t.Setenv("WORK_NEXT_PILOT_USERS", "*")
	pool, err := pgxpool.New(t.Context(), dsn)
	require.NoError(t, err)
	defer pool.Close()
	var exists bool
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT to_regclass('work_next_policies') IS NOT NULL").Scan(&exists))
	if exists {
		_, err = pool.Exec(t.Context(), `UPDATE work_next_policies SET mode='on' WHERE feature IN ('desk','handover') AND mode<>'on';
       UPDATE work_next_control SET initialized=true,all_users=true WHERE singleton AND NOT initialized`)
		require.NoError(t, err)
	}
}

func deskSourceRead(t *testing.T, h http.Handler, token, site, path string, want int) flowJSON {
	t.Helper()
	req := httptest.NewRequest("GET", "/api/v1/collaboration/next"+path, nil)
	req.Header.Set("X-Collaboration-Schema", "2")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Origin", "https://"+site+".example.test")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	require.Equal(t, want, rec.Code, "%s: %s", path, rec.Body.String())
	var result flowJSON
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
	if want == 200 {
		require.Contains(t, rec.Header().Get("Cache-Control"), "no-store")
	}
	return result
}

func deskSourceActions(page flowJSON) []flowJSON {
	out := []flowJSON{}
	for _, g := range page["groups"].([]any) {
		for _, a := range g.(flowJSON)["actions"].([]any) {
			out = append(out, a.(flowJSON))
		}
	}
	return out
}

func TestNextDeskFlowActorAndReadOnlyHTTP(t *testing.T) {
	deskSourcesSetup(t, "WORK_FLOW_TEST_DATABASE_URL")
	p := newFlowProbe(t)
	api := deskSourceServers(t, p.pool, p.runtime)
	d := p.start(2)
	list := func(who, lane string) []flowJSON {
		t.Helper()
		response := deskSourceRead(t, api[0], p.tokens[who], "flows", "/desk?source=flows&lane="+lane, 200)
		require.Equal(t, true, response["complete"], response["coverage"])
		require.NotContains(t, fmt.Sprint(response), "private-")
		return deskSourceActions(response)
	}
	assert := func(who, lane, kind string) flowJSON {
		t.Helper()
		items := list(who, lane)
		require.Len(t, items, 1)
		require.Equal(t, kind, items[0]["kind"])
		return items[0]
	}
	tx, err := p.pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(t.Context(), "SELECT id FROM workflows WHERE id=$1 FOR UPDATE", p.wf)
	require.NoError(t, err)
	_, err = tx.Exec(t.Context(), "SELECT id FROM agents WHERE id=$1 FOR UPDATE", p.agent)
	require.NoError(t, err)
	initial := assert("L", "mine", "confirm")
	require.NoError(t, tx.Rollback(t.Context()))
	require.Contains(t, initial["allowed_actions"], "gate.confirm")
	require.Equal(t, false, initial["can_snooze"])
	require.Empty(t, list("R1", "mine"))
	require.Empty(t, list("O", "mine"))
	p.count(0, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
	p.write(p.confirm(d, 0), 200)
	d = p.drive(0)
	assert("L", "mine", "plan")
	p.write(p.question(d, 1), 201)
	d = p.detail()
	question := assert("R1", "mine", "answer")
	require.Contains(t, question["allowed_actions"], "gate.answer")
	require.Empty(t, list("L", "mine"))
	assert("L", "waiting", "wait_gate")
	p.write(p.answer(d, 1, "select"), 200)
	p.count(1, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
	require.Empty(t, list("R1", "mine"))
	second := assert("L", "mine", "confirm")
	require.NotEqual(t, initial["action_ref"], second["action_ref"])
	require.NotEqual(t, question["action_ref"], second["action_ref"])
	deskSourceRead(t, api[1], p.tokens["R1"], "flows", "/desk/actions/"+question["action_ref"].(string), 404)
	p.write(flowWrite{"R1", "session.leave", "/session-invitations/" + p.member + "/leave", "G3", flowJSON{"member_id": p.member}, flowJSON{}}, 200)
	require.Empty(t, list("L", "mine"))
	p.count(1, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
}

func TestNextDeskFlowPauseOrderHTTP(t *testing.T) {
	deskSourcesSetup(t, "WORK_FLOW_TEST_DATABASE_URL")
	p := newFlowProbe(t)
	api := deskSourceServers(t, p.pool, p.runtime)
	d := p.start(1)
	p.write(p.control(d, "pause", 0), 200)
	for _, row := range []struct{ state, lane, next string }{
		{"ready_for_executor", "mine", "resume"}, {"launching", "waiting", "wait_execution"},
		{"reconciling", "verify", "verify_execution"}, {"stopping", "waiting", "wait_stop"},
	} {
		p.exec("UPDATE work_flows SET status=$1,paused=($1<>'stopping') WHERE id=$2", row.state, p.flow)
		items := deskSourceActions(deskSourceRead(t, api[0], p.tokens["L"], "flows", "/desk?source=flows&lane="+row.lane, 200))
		require.Len(t, items, 1)
		require.Equal(t, row.next, items[0]["kind"])
		if row.lane != "mine" {
			require.NotContains(t, items[0]["allowed_actions"], "flow.resume")
		}
	}
	p.count(0, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
}

func TestNextDeskInclusionAuthorOnlyHTTP(t *testing.T) {
	deskSourcesSetup(t, "PARTS_TEST_DATABASE_URL")
	c := b1Start(t)
	api := deskSourceServers(t, c.pool, nil)
	parent := c.parent(2)
	c.submitChild(parent, "D", 0, true)
	c.submitChild(parent, "H", 1, true)
	c.write(c.assembly(parent, 0, 1), 201)
	c.request(parent, 0, 1)
	read := func(user, path string, status int) b1JSON {
		t.Helper()
		view := deskSourceRead(t, api[0], c.tokens[user], "parts", path, status)
		if user == "D" || user == "H" {
			content := fmt.Sprint(view)
			for _, term := range []string{"parent-witness", "private-", strings.TrimPrefix(parent, "/items/"), "audience", c.users["B"]} {
				require.NotContains(t, content, term)
			}
		}
		return view
	}
	waiting := deskSourceActions(read("B", "/desk?source=inclusions&lane=waiting", 200))
	require.Len(t, waiting, 2)
	require.Empty(t, deskSourceActions(read("C", "/desk?source=inclusions", 200)))
	for _, who := range []string{"D", "H"} {
		actions := deskSourceActions(read(who, "/desk?source=inclusions", 200))
		require.Len(t, actions, 1)
		require.Equal(t, "inclusion", actions[0]["route_kind"])
		require.Equal(t, false, actions[0]["can_snooze"])
		path := "/desk/actions/" + actions[0]["action_ref"].(string)
		read(who, path, 200)
		read("C", path, 404)
		w := c.consent(who, "agree")
		c.write(w, 200)
		read(who, path, 404)
		require.Empty(t, deskSourceActions(read(who, "/desk?source=inclusions", 200)))
	}
	require.Empty(t, deskSourceActions(read("B", "/desk?source=inclusions&lane=waiting", 200)))
}
