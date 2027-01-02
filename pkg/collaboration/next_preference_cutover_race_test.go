package collaboration

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
)

func preferenceClone(t *testing.T, admin *pgx.Conn, base url.URL) string {
	t.Helper()
	ctx := t.Context()
	name := "v6_preference_" + uuid.NewString() + "_test"
	quoted := pgx.Identifier{name}.Sanitize()
	template := pgx.Identifier{strings.TrimPrefix(base.Path, "/")}.Sanitize()
	_, err := admin.Exec(ctx, "CREATE DATABASE "+quoted+" TEMPLATE "+template)
	require.NoError(t, err)
	var oid uint32
	require.NoError(t, admin.QueryRow(ctx, "SELECT oid FROM pg_database WHERE datname=$1", name).Scan(&oid))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		var owned bool
		require.NoError(t, admin.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_database WHERE oid=$1 AND datname=$2)", oid, name).Scan(&owned))
		require.True(t, owned)
		require.Eventually(t, func() bool {
			var sessions int
			return admin.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE datid=$1", oid).Scan(&sessions) == nil && sessions == 0
		}, 5*time.Second, 5*time.Millisecond)
		_, err := admin.Exec(ctx, "DROP DATABASE "+quoted)
		require.NoError(t, err)
		var left int
		require.NoError(t, admin.QueryRow(ctx, "SELECT count(*) FROM pg_database WHERE oid=$1 OR datname=$2", oid, name).Scan(&left))
		require.Zero(t, left)
		t.Logf("isolated PG database oid=%d dropped", oid)
	})
	base.Path = "/" + name
	return base.String()
}

func preferenceRaceWrite(t *testing.T, f *workFixture, h *Handler, order, ref, key string, input M) int {
	t.Helper()
	ctx := t.Context()
	response := make(chan int, 1)
	result := make(chan error, 1)
	legacy := func() {
		req := httptest.NewRequest(http.MethodPut, "/api/v1/collaboration/preferences/"+ref, bytes.NewReader(canonical(input)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+f.tokens["a"])
		req.Header.Set("X-Collaboration-Schema", "1")
		req.Header.Set("Idempotency-Key", key)
		req.Header.Set("If-Match", `"P1"`)
		rec := httptest.NewRecorder()
		f.api.ServeHTTP(rec, req)
		response <- rec.Code
	}
	activate := func() { result <- h.Prepare(ctx) }
	if order == "free" {
		start, ready := make(chan struct{}), make(chan struct{}, 2)
		go func() { ready <- struct{}{}; <-start; legacy() }()
		go func() { ready <- struct{}{}; <-start; activate() }()
		<-ready
		<-ready
		close(start)
	} else {
		tx, err := f.p.Begin(ctx)
		require.NoError(t, err)
		defer tx.Rollback(context.Background())
		_, err = tx.Exec(ctx, "SELECT 1 FROM work_mode WHERE singleton FOR UPDATE")
		require.NoError(t, err)
		first, second := legacy, activate
		if order == "switch" {
			first, second = second, first
		}
		go first()
		preferenceBlockers(t, tx, 1)
		go second()
		preferenceBlockers(t, tx, 2)
		require.NoError(t, tx.Rollback(ctx))
	}
	code, err := <-response, <-result
	require.NoError(t, err)
	require.Contains(t, []int{200, 409}, code)
	return code
}

func preferenceSwitch(t *testing.T, dsn, order string) int {
	t.Helper()
	t.Setenv("INBOX_TEST_DATABASE_URL", dsn)
	f := inboxHTTPFixture(t)
	d := &deskProbe{workFixture: f}
	ctx := t.Context()
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_preference_policy WHERE singleton AND version=1"))
	item, owner := inboxHTTPPublish(f, M{})
	now := time.Now().UTC().Truncate(time.Second)
	d.exec("UPDATE work_items SET due_at=$1 WHERE id=$2", now.Add(23*time.Hour), item)
	inboxHTTPAppoint(f, item, owner, "L", "b")
	refs := map[string]string{}
	original := now.Add(time.Hour)
	later := now.Add(2 * time.Hour)
	for _, actor := range []string{"a", "b"} {
		action := inboxTestAction(t, f.get(actor, "/actions"), map[string]string{"a": "R1", "b": "L"}[actor])
		ref := str(action, "action_id")
		refs[actor] = ref
		input := M{"type": "snooze", "action_ref": ref, "value": original.Format(time.RFC3339)}
		f.act(actor, "preference.set", "/preferences/"+ref, M{"subject": ref}, "P0", input, 200)
		require.Equal(t, 1, d.count("SELECT count(*) FROM work_inbox_entries WHERE id=$1 AND snooze_until=$2 AND preference_policy=1 AND snooze_version=1", ref, original))
	}
	ref := refs["a"]
	input := M{"type": "snooze", "action_ref": ref, "value": later.Format(time.RFC3339)}
	ticket, _ := f.ticket("a", "preference.set", M{"subject": ref}, "P1", input)
	cfg := *f.cfg
	cfg.AgentSharingMode = "off"
	cfg.WorkNextFeatures = "desk:on,handover:on"
	cfg.WorkNextPilotUsers = "*"
	cfg.FrontendURL = "https://desk.example.test"
	require.NoError(t, f.p.QueryRow(ctx, "SELECT deployment FROM work_mode WHERE singleton").Scan(&cfg.WorkDeploymentID))
	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	h := NewHandler(pool, &cfg, nil)
	code := preferenceRaceWrite(t, f, h, order, ref, str(ticket, "key"), input)
	expected, version, state := original, 2, "closed_unused"
	if code == 200 {
		expected, version, state = later, 3, "committed"
	}
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state=$2", ticket["op_ref"], state))
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_preference_policy WHERE singleton AND version=2 AND switched_at IS NOT NULL"))
	for _, actor := range []string{"a", "b"} {
		want, v := expected, version
		if actor == "b" {
			want, v = original, 2
		}
		ref := refs[actor]
		require.Equal(t, 1, d.count("SELECT count(*) FROM work_inbox_entries WHERE id=$1 AND preference_policy=2 AND requested_until=$2 AND snooze_version=$3 AND snooze_until IS NULL AND snooze_at IS NULL", ref, want, v))
		if actor == "b" {
			require.Equal(t, 0, d.count("SELECT count(*) FROM work_outbox WHERE entry_id=$1 AND level=0", ref))
			require.Equal(t, 1, d.count("SELECT count(*) FROM work_outbox WHERE entry_id=$1 AND level=1 AND run_at=semantic_at AND completed_at IS NULL", ref))
		} else {
			require.Equal(t, 1, d.count(`SELECT count(*) FROM work_outbox o CROSS JOIN work_preference_policy p
   WHERE o.entry_id=$1 AND o.level=0 AND o.completed_at IS NULL AND o.claim_ref IS NULL AND o.claim_until IS NULL
    AND o.run_at=GREATEST(o.semantic_at,p.switched_at)`, ref))
		}
		read := f.get(actor, "/preferences/"+ref)
		require.EqualValues(t, v, read["preference_version"])
		require.Nil(t, read["value"])
		require.Equal(t, ref, inboxTestAction(t, f.get(actor, "/actions"), map[string]string{"a": "R1", "b": "L"}[actor])["action_id"])
	}
	require.NoError(t, h.Prepare(ctx))
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_inbox_entries WHERE id=$1 AND requested_until=$2 AND snooze_version=$3 AND snooze_until IS NULL", ref, expected, version))
	api := echo.New()
	h.Register(api.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(cfg.JWTSecret, auth.NewDBUserStatusChecker(pool)))
	active, stop := context.WithCancel(ctx)
	h.StartManaged(active)
	t.Cleanup(func() {
		stop()
		end, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, h.Retire(end))
	})
	d.servers[0] = httptest.NewServer(api)
	t.Cleanup(d.servers[0].Close)
	d.servers[0].Client().Timeout = 4 * time.Second
	for _, actor := range []string{"a", "b"} {
		row := d.action(actor, "mine", map[string]string{"a": "fill_seat", "b": "prepare"}[actor])
		require.Equal(t, refs[actor], obj(row, "target")["action_ref"])
		require.False(t, row["can_snooze"].(bool))
		require.Nil(t, row["effective_until"])
		require.EqualValues(t, map[string]int{"a": version, "b": 2}[actor], row["preference_version"])
		require.Contains(t, row, "requested_until")
		require.Nil(t, row["requested_until"])
		require.NotContains(t, row["allowed_actions"], "desk.snooze")
		require.Equal(t, 1, d.count("SELECT count(*) FROM work_inbox_entries WHERE id=$1 AND requested_until=$2 AND snooze_until IS NULL", refs[actor], map[string]time.Time{"a": expected, "b": original}[actor]))
	}
	t.Logf("legacy status=%d state=%s P%d effective=nil version=2 original=2 desk=2", code, state, version)
	return code
}

func TestNextPreferenceCutoverRaceHTTP(t *testing.T) {
	dsn := os.Getenv("DESK_CUTOVER_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires local migrated DESK_CUTOVER_TEST_DATABASE_URL with CREATEDB")
	}
	base, err := url.Parse(dsn)
	require.NoError(t, err)
	require.Contains(t, []string{"postgres", "postgresql"}, base.Scheme)
	for name := range base.Query() {
		require.Contains(t, []string{"sslmode", "host", "port"}, name)
	}
	require.Equal(t, "disable", base.Query().Get("sslmode"))
	cfg, err := pgx.ParseConfig(dsn)
	require.NoError(t, err)
	require.True(t, strings.HasSuffix(cfg.Database, "_cutover_test") && base.Path == "/"+cfg.Database && len(cfg.Fallbacks) == 0)
	require.True(t, strings.HasPrefix(cfg.Host, "/") || cfg.Host == "localhost" || net.ParseIP(cfg.Host).IsLoopback())
	cfg.Database = "postgres"
	admin, err := pgx.ConnectConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close(context.Background())) })
	counts := map[int]int{}
	for n := -2; n < 100; n++ {
		order, name := "free", fmt.Sprintf("race_%03d", n)
		if n == -2 {
			order, name = "legacy", "legacy"
		}
		if n == -1 {
			order, name = "switch", "switch"
		}
		if !t.Run(name, func(t *testing.T) {
			code := preferenceSwitch(t, preferenceClone(t, admin, *base), order)
			if order == "legacy" {
				require.Equal(t, 200, code)
			} else if order == "switch" {
				require.Equal(t, 409, code)
			} else {
				counts[code]++
			}
		}) {
			return
		}
	}
	require.Equal(t, 100, counts[200]+counts[409])
	t.Logf("controlled=legacy,switch simultaneous=100 legacy_first=%d switch_first=%d", counts[200], counts[409])
}
