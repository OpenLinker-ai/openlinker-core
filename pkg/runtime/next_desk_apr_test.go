package runtime_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestNextDeskInteractionAPRRealPages(t *testing.T) {
	dsn := os.Getenv("DESK_APR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires a disposable local PostgreSQL 16 database for workbench and APR")
	}
	db, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	require.True(t, strings.HasSuffix(db.ConnConfig.Database, "_test"))
	require.True(t, strings.HasPrefix(db.ConnConfig.Host, "/") || db.ConnConfig.Host == "127.0.0.1" || db.ConnConfig.Host == "::1")
	t.Setenv("TEST_DATABASE_URL", dsn)
	leases := runtime.DefaultRuntimeLeaseConfig()
	leases.LeaseTTL = 2 * time.Minute
	f := newInteractionLeaseFixture(t, leases, interaction.Feature, interaction.QuestionFeature, interaction.SandboxToolFeature)
	t.Cleanup(func() {
		users := []uuid.UUID{f.owner, f.caller, f.other}
		for _, query := range []string{
			"DELETE FROM work_inbox_users WHERE user_id=ANY($1::uuid[])",
			"DELETE FROM work_invalidations WHERE user_id=ANY($1::uuid[])",
			"DELETE FROM work_accounts WHERE user_id=ANY($1::uuid[])",
		} {
			_, e := f.pool.Exec(context.Background(), query, users)
			require.NoError(t, e)
		}
	})
	var deployment string
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT deployment FROM work_mode WHERE singleton").Scan(&deployment))
	for key, value := range map[string]string{
		"DATABASE_URL": dsn, "WORK_ITEMS_MODE": "on", "WORK_PILOT_USERS": "*", "WORK_EXTENSIONS": "interactions:on,sessions:on,flows:on",
		"WORK_NOTICES_ENABLED": "false",
		"WORK_DEPLOYMENT_ID":   deployment, "WORK_BINDING_SECRET": "desk-apr-test-binding-32-synthetic",
		"WORK_NEXT_FEATURES": "desk:on,handover:on", "WORK_NEXT_PILOT_USERS": "*",
		"FRONTEND_URL": "https://desk.example.test", "JWT_SECRET": presenceJWTSecret,
	} {
		t.Setenv(key, value)
	}
	cfg, err := config.Load()
	require.NoError(t, err)
	require.NoError(t, collaboration.BackfillAccounts(t.Context(), f.pool))
	require.NoError(t, collaboration.ChangeMode(t.Context(), f.pool, cfg))
	h := collaboration.NewHandler(f.pool, cfg, f.svc)
	require.NoError(t, h.Prepare(t.Context()))
	h.Register(f.echo.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(cfg.JWTSecret, auth.NewDBUserStatusChecker(f.pool)))
	ctx, cancel := context.WithCancel(t.Context())
	h.Start(ctx)
	t.Cleanup(func() {
		cancel()
		_, err := f.pool.Exec(context.Background(), "UPDATE work_next_instances SET retired_at=GREATEST(clock_timestamp(),started_at) WHERE instance_id=$1 AND retired_at IS NULL", h.NextInstanceID())
		require.NoError(t, err)
	})
	aprSQL(t, f, "UPDATE work_next_policies SET mode='on' WHERE feature IN ('desk','handover') AND mode<>'on'")
	web := aprServe(t, f.echo)
	read := func(token, path string, status int) aprJSON {
		t.Helper()
		req := web.request(token, "GET", "/api/v1/collaboration/next"+path, nil)
		req.Header.Set("Origin", cfg.FrontendURL)
		req.Header.Set("X-Collaboration-Schema", "2")
		reply := web.send(req)
		require.NoError(t, reply.err)
		require.Equal(t, status, reply.code, string(reply.data))
		require.Contains(t, reply.header.Get("Cache-Control"), "no-store")
		for _, hidden := range []string{"private arguments sentinel", "private_apr_tool", "private reply sentinel", "args_binding", "9007199254740993", "attempt_identity", "prompt"} {
			require.NotContains(t, string(reply.data), hidden)
		}
		return decodePresenceObject(t, reply.data)
	}
	f.enable(true, "fixed", "ask", "owner")
	for i := range 101 {
		if i%32 == 0 {
			f.start(true)
		}
		for _, args := range []aprJSON{interactionQuestion(), aprTool()} {
			msg := f.submit(args)
			msg["remaining_ms"] = 120000
			web.worker(f, msg, 200)
		}
		if i == 0 {
			deskThreeActions(t, f, web, read)
		}
	}
	aprSQL(t, f, "UPDATE interaction_requests SET deadline=(SELECT min(deadline) FROM interaction_requests)")
	for _, actor := range []uuid.UUID{f.owner, f.caller} {
		token := presenceJWT(t, actor)
		independent := web.pageAll(token, "/pending-page", 100)
		require.Len(t, independent, 101)
		expected, decision := "approval", "approve"
		if actor == f.caller {
			expected, decision = "question", "answer"
		}
		byID := map[string]aprJSON{}
		path := "/desk?source=interactions&limit=100"
		for page := 0; ; page++ {
			require.Less(t, page, 2)
			out := read(token, path, 200)
			require.True(t, out["complete"].(bool), out["coverage"])
			require.EqualValues(t, 101, out["counts"].(aprJSON)["actions"])
			for _, raw := range out["groups"].([]any) {
				group := raw.(aprJSON)
				rows := group["actions"].([]any)
				require.Len(t, rows, 1)
				row := rows[0].(aprJSON)
				require.Equal(t, expected, row["kind"])
				require.Contains(t, row["allowed_actions"], decision)
				require.Contains(t, row["allowed_actions"], "deny")
				id := row["target"].(aprJSON)["request_ref"].(string)
				require.NotContains(t, byID, id)
				byID[id] = row
			}
			if out["next"] == nil {
				break
			}
			path = "/desk?source=interactions&limit=100&cursor=" + out["next"].(string)
		}
		require.Len(t, byID, 101)
		for _, row := range independent {
			require.Contains(t, byID, row["id"])
		}
		ref := independent[100]["id"].(string)
		action := "/desk/actions/" + byID[ref]["action_ref"].(string)
		require.Equal(t, byID[ref], read(token, action, 200))
		read(presenceJWT(t, f.other), action, 404)
		detail := web.web(token, "GET", "/"+ref, nil, 200)
		if expected == "approval" {
			require.Equal(t, "private arguments sentinel", detail["arguments"].(aprJSON)["text"])
		}
		web.web(token, "POST", "/"+ref+"/answer", aprAnswer(detail, decision), 200)
		read(token, action, 404)
		current := read(token, "/desk?source=interactions&lane=waiting", 200)
		require.True(t, current["complete"].(bool), current["coverage"])
		require.Len(t, current["groups"], 1)
		waiting := current["groups"].([]any)[0].(aprJSON)["actions"].([]any)[0].(aprJSON)
		require.Equal(t, "wait_acknowledgement", waiting["kind"])
		require.Equal(t, []any{"lookup"}, waiting["allowed_actions"])
		require.Equal(t, ref, waiting["target"].(aprJSON)["request_ref"])
		require.NotEqual(t, byID[ref]["action_ref"], waiting["action_ref"])
		require.Equal(t, "pending", web.web(token, "GET", "/"+ref+"/receipt", nil, 200)["ack_state"])
	}
	aprSQL(t, f, "UPDATE work_accounts SET pilot=false,eligible=false WHERE user_id=$1", f.caller)
	caller := presenceJWT(t, f.caller)
	read(caller, "/desk?source=interactions", 404)
	require.Len(t, web.pageAll(caller, "/pending-page", 100), 100)
	require.Len(t, web.pageAll(caller, "/receipts", 100), 1)
}
