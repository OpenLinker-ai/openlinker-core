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
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

func newPlanGovernanceProbes(t *testing.T) (*flowProbe, *b1Client) {
	t.Helper()
	dsn := os.Getenv("PLANS_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires a disposable Core PostgreSQL 16 database via PLANS_TEST_DATABASE_URL")
	}
	pool, err := pgxpool.New(t.Context(), dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	var mode string
	var extensions []byte
	var ready, verified, sources, joint, isolated bool
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT mode,extensions,ready,verified,sources_enabled,p1_sources_enabled,
       NOT EXISTS(SELECT 1 FROM runtime_cluster_members)
       AND EXISTS(SELECT 1 FROM runtime_cluster_control WHERE mode='hard_maintenance' AND expected_replicas=1)
       AND EXISTS(SELECT 1 FROM workflow_admission WHERE state='open') FROM work_mode WHERE singleton`).
		Scan(&mode, &extensions, &ready, &verified, &sources, &joint, &isolated))
	require.True(t, isolated, "requires idle, dedicated plans fixtures")
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `UPDATE work_mode SET mode=$1,extensions=$2,ready=$3,verified=$4,sources_enabled=$5,p1_sources_enabled=$6 WHERE singleton`,
			mode, extensions, ready, verified, sources, joint)
		require.NoError(t, err)
	})
	t.Setenv("WORK_FLOW_TEST_DATABASE_URL", dsn)
	p := newFlowProbe(t)
	cfg, err := config.Load()
	require.NoError(t, err)
	cfg.WorkExtensions = "plans:on,rosters:on,sessions:on,flows:on,parts:on,consensus:on"
	p.exec("UPDATE work_mode SET extensions=$1 WHERE singleton", cfg.WorkFeatureModes())
	b := &b1Client{t: t, pool: p.pool, cfg: cfg, users: map[string]string{}, tokens: map[string]string{}, window: map[string]string{}}
	for n := range p.api {
		api := echo.New()
		api.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
		db := []*pgxpool.Pool{pool, p.pool}[n]
		collaboration.NewHandler(db, cfg, p.runtime).Register(api.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(cfg.JWTSecret, auth.NewDBUserStatusChecker(db)))
		b.servers[n], p.api[n] = api, api
	}
	user := uuid.NewString()
	var version int64
	require.NoError(t, pool.QueryRow(t.Context(), `INSERT INTO users(id,email,display_name,password_hash) VALUES($1,$2,'Author','fixture') RETURNING token_version`, user, user+"@example.invalid").Scan(&version))
	p.users["author"] = user
	p.tokens["author"], err = auth.GenerateTokenWithVersion(user, cfg.JWTSecret, time.Hour, version)
	require.NoError(t, err)
	for name, actor := range map[string]string{"A": "O", "B": "L", "C": "R1", "D": "author", "E": "outsider"} {
		p.windows[actor] = p.get(actor, "/capabilities", 200)["intent_window"].(string)
		b.users[name], b.tokens[name], b.window[name] = p.users[actor], p.tokens[actor], p.windows[actor]
	}
	roster := p.write(flowWrite{"outsider", "roster.create", "/rosters", "", flowJSON{}, flowJSON{"name": "验收名册"}}, 201)
	rid := roster["roster_id"].(string)
	path := "/rosters/" + rid
	for _, who := range []string{"O", "L", "R1", "author"} {
		ref := p.get(who, "/capabilities", 200)["account_ref"]
		issued := p.write(flowWrite{"outsider", "roster.invite", path + "/invitations", roster["revision"].(string), flowJSON{"roster_id": rid}, flowJSON{"account_ref": ref}}, 201)
		mid := issued["membership_id"].(string)
		roster = p.write(flowWrite{who, "roster.accept", path + "/members/" + mid + "/accept", issued["revision"].(string), flowJSON{"roster_id": rid, "membership_id": mid}, flowJSON{}}, 200)
	}
	require.Len(t, p.get("outsider", path+"/members", 200)["items"], 5)
	require.Equal(t, "insufficient", p.get("outsider", path+"/stats", 200)["status"])
	return p, b
}

func TestPlansGovernanceHTTPManagerCannotConsentOrLaunch(t *testing.T) {
	p, b := newPlanGovernanceProbes(t)
	parent := b.parent(1)
	b.submitChild(parent, "D", 0, true)
	b.write(b.assembly(parent, 0), 201)
	b.request(parent, 0)
	for _, action := range []string{"agree", "revoke"} {
		own := b.consent("D", action)
		manager := own
		manager.actor = "E"
		b.write(manager, 404)
		b.write(own, 200)
	}
	require.Empty(t, b.get("E", "/inclusions?view=mine", 200)["items"])
	deny := func(w flowWrite) {
		t.Helper()
		w.actor = "outsider"
		p.write(w, 404)
	}
	deny(p.create(2))
	view := p.start(2)
	p.get("outsider", p.root()+"/flows/"+p.flow, 404)
	deny(p.control(view, "cancel", 0))
	deny(p.confirm(view, 0))
	p.count(0, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
	p.write(p.confirm(view, 0), 200)
	view = p.drive(0)
	deny(p.question(view, 1))
	p.write(p.question(view, 1), 201)
	view = p.detail()
	gate := flowGateAt(view, 1)
	p.get("outsider", fmt.Sprint("/gates/", gate["gate_id"]), 404)
	deny(p.answer(view, 1, "select"))
	require.Equal(t, "waiting_decision", p.detail()["status"])
	p.write(p.answer(view, 1, "select"), 200)
	view = p.detail()
	deny(p.confirm(view, 1))
	p.count(1, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
	p.write(p.confirm(view, 1), 200)
	require.Equal(t, "completed", p.drive(1)["status"])
	p.count(2, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1 AND status='success'", p.wf)
	for _, row := range p.get("outsider", "/my/transition", 200)["items"].([]any) {
		require.Equal(t, "roster", row.(flowJSON)["category"])
	}
	t.Log("Y30-c 同名册的管理员不能代作者同意或撤销，不能代建流程、取消、出题、答复或放行，原执行人两段均完成")
}
