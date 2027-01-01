package collaboration_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

func TestPlansHTTPAuthorCanVerifyOnlyOwnInclusion(t *testing.T) {
	dsn := os.Getenv("PLANS_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set PLANS_TEST_DATABASE_URL to a disposable PostgreSQL 16 database")
	}
	cfg := &config.Config{JWTSecret: uuid.NewString(), WorkItemsMode: "on", WorkPilotUsers: "*", WorkBindingSecret: uuid.NewString(), WorkExtensions: "parts:on,consensus:on,plans:on,rosters:on"}
	c := &b1Client{t: t, cfg: cfg, tokens: map[string]string{}, users: map[string]string{}, window: map[string]string{}}
	ctx := t.Context()
	for i := range c.servers {
		pool, e := pgxpool.New(ctx, dsn)
		require.NoError(t, e)
		t.Cleanup(pool.Close)
		if i == 0 {
			c.pool = pool
		}
		c.servers[i] = echo.New()
		collaboration.NewHandler(pool, cfg, nil).Register(c.servers[i].Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(cfg.JWTSecret, auth.NewDBUserStatusChecker(pool)))
	}
	var mode string
	var ext []byte
	var ready bool
	require.NoError(t, c.pool.QueryRow(ctx, "select mode,extensions,ready from work_mode where singleton").Scan(&mode, &ext, &ready))
	var epoch int64
	var at time.Time
	e := c.pool.QueryRow(ctx, "update work_mode set mode='on',extensions=$1,ready=true where singleton returning mode_epoch,clock_timestamp()", cfg.WorkFeatureModes()).Scan(&epoch, &at)
	require.NoError(t, e)
	t.Logf("plans_fixture mode_epoch=%d db_time=%s features=%s", epoch, at.UTC().Format(time.RFC3339Nano), cfg.WorkExtensions)
	t.Cleanup(func() {
		_, err := c.pool.Exec(context.Background(), "update work_mode set mode=$1,extensions=$2,ready=$3 where singleton", mode, ext, ready)
		require.NoError(t, err)
	})
	for _, name := range []string{"A", "B", "C", "D", "E"} {
		uid := uuid.NewString()
		var version int64
		require.NoError(t, c.pool.QueryRow(ctx, "insert into users(id,email,display_name,password_hash) values($1,$2,$3,'synthetic') returning token_version", uid, uid+"@example.invalid", name).Scan(&version))
		c.users[name] = uid
		c.tokens[name], e = auth.GenerateTokenWithVersion(uid, cfg.JWTSecret, time.Hour, version)
		require.NoError(t, e)
		c.window[name] = c.get(name, "/capabilities", 200)["intent_window"].(string)
	}
	parent := c.parent(1)
	c.submitChild(parent, "D", 0, true)
	c.write(c.assembly(parent, 0), 201)
	c.request(parent, 0)
	permission := b1Row(c.get("D", "/inclusions?view=mine", 200), "items", 0)["inclusion_id"].(string)
	check := func(actor, status string, version int) {
		t.Helper()
		rows := c.get(actor, "/my/transition", 200)["items"].([]any)
		found := 0
		for _, v := range rows {
			row := v.(b1JSON)
			if row["category"] != "inclusion" {
				continue
			}
			found++
			require.Len(t, row, 5)
			require.Equal(t, "self", row["responsible"])
			require.Equal(t, status, row["status"])
			require.Equal(t, fmt.Sprintf("%s.v%d", permission, version), row["reference"])
		}
		if status == "" {
			require.Zero(t, found)
		} else {
			require.Equal(t, 1, found)
		}
	}
	check("D", "holder_action", 1)
	for _, actor := range []string{"A", "B", "C", "E"} {
		check(actor, "", 0)
	}
	c.write(c.consent("D", "agree"), 200)
	check("D", "valid", 2)
	c.write(c.consent("D", "revoke"), 200)
	check("D", "ended", 3)
	cfg.WorkExtensions = "plans:on,rosters:on"
	check("D", "", 0)
	cfg.WorkExtensions = "parts:on,consensus:on,plans:on,rosters:on"
	_, e = c.pool.Exec(ctx, "update work_accounts set eligible=false,pilot=false where user_id=$1", c.users["D"])
	require.NoError(t, e)
	_, e = c.pool.Exec(ctx, "update work_accounts set eligible=true,pilot=true where user_id=$1", c.users["D"])
	require.NoError(t, e)
	check("D", "", 0)
}

func TestPlansHTTPFlowTransitionRestrictedToCurrentExecutor(t *testing.T) {
	dsn := os.Getenv("PLANS_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set PLANS_TEST_DATABASE_URL to a disposable PostgreSQL 16 database")
	}
	pool, e := pgxpool.New(t.Context(), dsn)
	require.NoError(t, e)
	t.Cleanup(pool.Close)
	var mode string
	var ext []byte
	var ready, verified, sources, joint, isolated bool
	require.NoError(t, pool.QueryRow(t.Context(), `select mode,extensions,ready,verified,sources_enabled,p1_sources_enabled,
		not exists(select 1 from runtime_cluster_members) and exists(select 1 from runtime_cluster_control where mode='hard_maintenance' and expected_replicas=1)
		and exists(select 1 from workflow_admission where state='open') from work_mode where singleton`).Scan(&mode, &ext, &ready, &verified, &sources, &joint, &isolated))
	require.True(t, isolated, "requires isolated and idle plans fixtures")
	t.Cleanup(func() {
		_, e := pool.Exec(context.Background(), "update work_mode set mode=$1,extensions=$2,ready=$3,verified=$4,sources_enabled=$5,p1_sources_enabled=$6 where singleton", mode, ext, ready, verified, sources, joint)
		require.NoError(t, e)
	})
	t.Setenv("WORK_FLOW_TEST_DATABASE_URL", dsn)
	p := newFlowProbe(t)
	var epoch int64
	var stamp time.Time
	require.NoError(t, pool.QueryRow(t.Context(), "select mode_epoch,clock_timestamp() from work_mode where singleton").Scan(&epoch, &stamp))
	t.Logf("plans_fixture mode_epoch=%d db_time=%s features=sessions:on,flows:on", epoch, stamp.UTC().Format(time.RFC3339Nano))
	view := p.start(1)
	check := func(actor, status string) {
		t.Helper()
		n := 0
		for _, raw := range p.get(actor, "/my/transition", 200)["items"].([]any) {
			row := raw.(flowJSON)
			if row["category"] != "flow" {
				continue
			}
			n++
			require.Len(t, row, 5)
			require.Equal(t, p.flow, row["reference"])
			require.Equal(t, "executor", row["responsible"])
			require.Equal(t, status, row["status"])
		}
		if status == "" {
			require.Zero(t, n)
		} else {
			require.Equal(t, 1, n)
		}
	}
	check("L", "holder_action")
	for _, actor := range []string{"O", "R1", "outsider"} {
		check(actor, "")
	}
	p.write(p.control(view, "cancel", 0), 200)
	check("L", "ended")
	p.exec("update work_mode set extensions=extensions-'sessions' where singleton")
	check("L", "")
}
