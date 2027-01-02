package collaboration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

type checkProbe struct {
	*shareProbe
	lab                           *checkLab
	connection, group, route, who string
}

func TestNextTrackingMergeMethodsHTTP(t *testing.T) {
	for _, method := range []string{"merge", "squash", "rebase"} {
		t.Run(method, func(t *testing.T) {
			p := newCheckProbe(t, true)
			p.track()
			p.lab.set(0, func(r *checkLabTarget) { r.method = method; r.state = "merged" })
			p.poll()
			a := p.targetRows()[0].(reviewJSON)
			require.Equal(t, "merged", a["state"])
			require.Equal(t, "passed", a["checks"])
			require.NotEmpty(t, a["merge_commit"])
			if method != "merge" {
				p.lab.change("unverified_merge")
				p.poll()
				require.NotEqual(t, "current", p.targetRows()[0].(reviewJSON)["freshness"])
			}
		})
	}
}

func isolatedCheckDatabase(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("CHECKS_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("CHECKS_TEST_DATABASE_URL must select an isolated migrated PostgreSQL 16 test database")
	}
	cfg, e := pgxpool.ParseConfig(dsn)
	require.NoError(t, e)
	require.True(t, strings.HasSuffix(cfg.ConnConfig.Database, "_git_test") || strings.HasSuffix(cfg.ConnConfig.Database, "_checks_test"))
	require.True(t, cfg.ConnConfig.Host == "127.0.0.1" || strings.HasPrefix(cfg.ConnConfig.Host, "/"))
	return dsn
}

func newCheckProbe(t *testing.T, private bool) *checkProbe {
	t.Helper()
	t.Setenv("REVIEWS_TEST_DATABASE_URL", isolatedCheckDatabase(t))
	t.Setenv("WORK_NEXT_PILOT_USERS", "*")
	t.Setenv("WORK_NEXT_FEATURES", "desk:on,tracking:on,regression:on,required_checks:on,handover:on")
	lab := newCheckLab(t)
	var base *reviewProbe
	if private {
		base = newReviewProbeMode(t, 1, true)
	} else {
		base = newReviewAccountsMode(t, []string{"O", "L", "L2", "R1"}, true)
	}
	p := &checkProbe{shareProbe: &shareProbe{reviewProbe: base, windows: map[string]string{}}, lab: lab, who: "L"}
	p.exec("UPDATE work_mode SET verified=true,extensions=$1 WHERE singleton", p.cfg.WorkFeatureModes())
	if p.installed("work_next_policies") {
		p.exec("UPDATE work_next_control SET initialized=true,all_users=true,synthetic=true WHERE singleton")
		p.exec("UPDATE work_next_policies SET mode='on' WHERE feature IN ('desk','tracking','regression','required_checks','handover')")
	}
	return p
}

func (p *checkProbe) trackPreview(ref string) reviewWrite {
	return reviewWrite{p.who, "tracking.preview", p.path + "/check-previews", "J1", reviewJSON{"item_id": p.item}, reviewJSON{"connection_ref": ref, "rule_ref": p.lab.rule, "targets": p.lab.targets[:2]}}
}
func (p *checkProbe) track() {
	p.t.Helper()
	p.connection = p.lab.connect(p.reviewProbe, p.who)
	preview := p.actNext(p.trackPreview(p.connection), 201)
	require.Len(p.t, preview["display"].(reviewJSON)["targets"], 2)
	create := reviewWrite{p.who, "tracking.create", p.path + "/check-groups", "J1", reviewJSON{"item_id": p.item}, reviewJSON{"preview_ref": preview["preview_ref"]}}
	out := p.actNext(create, 201)
	p.setGroup(out["group_id"].(string))
	p.noDisclosure(create, 409, 410)
}
func (p *checkProbe) setGroup(ref string) { p.group = ref; p.route = "/check-groups/" + ref }
func (p *checkProbe) groupRead() reviewJSON {
	p.t.Helper()
	return p.read(p.who, p.route, 200)
}
func (p *checkProbe) targetRows() []any {
	p.t.Helper()
	return p.rows(p.who, p.route+"/targets")
}
func (p *checkProbe) groupAction(kind, path string, body reviewJSON) reviewWrite {
	p.t.Helper()
	return reviewWrite{p.who, kind, p.route + "/" + path, p.groupRead()["X"].(string), reviewJSON{"group_id": p.group}, body}
}
func (p *checkProbe) poll() {
	p.t.Helper()
	p.exec("UPDATE work_check_targets SET next_check_at=clock_timestamp()-interval '1 second' WHERE group_id=$1", p.group)
	p.lab.drain(p.reviewProbe)
}
func (p *checkProbe) checkHook(i int) {
	p.t.Helper()
	require.Equal(p.t, 202, p.lab.hook(p.reviewProbe, p.connection, uuid.NewString(), i, "pull_request", true))
}
func (p *checkProbe) ack(target reviewJSON, remind any) reviewWrite {
	p.t.Helper()
	return p.groupAction("tracking.acknowledge", "acknowledge", reviewJSON{"target_ref": target["target_ref"], "observation_ref": target["observation_ref"], "remind_at": remind})
}

func TestNextTrackingG01G07G08V08HTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	p.lab.set(1, func(r *checkLabTarget) { r.outcome = "pending" })
	require.Empty(t, p.rows("L", "/connections?purpose=read"))
	p.noDisclosure(p.trackPreview(uuid.NewString()), 404, 409)
	other := p.lab.connect(p.reviewProbe, "outside")
	p.noDisclosure(p.trackPreview(other), 404, 409)
	p.track()
	p.read("outside", p.route, 404)
	p.read("O", p.route, 404)
	p.read("R1", p.route+"/runs", 404)
	require.Empty(t, p.rows("O", p.path+"/checks"))
	require.Equal(t, false, p.read("L", p.path+"/checks", 200)["required"])
	require.Equal(t, "syncing", p.targetRows()[0].(reviewJSON)["freshness"])
	p.lab.drain(p.reviewProbe)
	rows := p.targetRows()
	require.Len(t, rows, 2)
	a, b := rows[0].(reviewJSON), rows[1].(reviewJSON)
	require.Equal(t, "passed", a["checks"])
	require.True(t, a["can_acknowledge"].(bool))
	require.Equal(t, "pending", b["checks"])
	require.False(t, b["can_acknowledge"].(bool))
	wrong := p.ack(a, nil)
	wrong.input["target_ref"] = b["target_ref"]
	p.noDisclosure(wrong, 409, 404)
	ok := p.ack(a, checkClock(time.Now().Add(time.Hour)))
	p.raceNext(ok, ok)
	p.poll()
	next := p.targetRows()[0].(reviewJSON)
	require.Equal(t, a["observation_ref"], next["observation_ref"])
	require.True(t, next["contacted"].(bool))
	require.False(t, next["can_acknowledge"].(bool))
	p.count(1, "SELECT count(*) FROM work_target_contacts WHERE group_id=$1", p.group)
	p.exec("UPDATE work_target_contacts SET remind_at=clock_timestamp()-interval '1 second',contacted_at=clock_timestamp()-interval '1 hour' WHERE group_id=$1", p.group)
	require.Equal(t, true, p.targetRows()[0].(reviewJSON)["can_acknowledge"])
	p.actNext(p.ack(next, nil), 200)
	p.count(2, "SELECT count(*) FROM work_target_contacts WHERE group_id=$1", p.group)
	p.lab.set(1, func(r *checkLabTarget) { r.outcome = "success" })
	p.lab.merge()
	p.poll()
	require.Equal(t, true, p.groupRead()["ended"])
	require.NotContains(t, p.groupRead(), "manifest_ref")
	p.count(0, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1", p.group)
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND revision=1 AND state='working'", p.item)
	require.Equal(t, 0, p.lab.count("/v1/create-or-get"))
}

func TestNextTrackingLinksScopesHTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	s := p.lab
	p.read("L", "/connections?purpose=bogus", 400)
	p.read("L", "/rules?unknown=true", 400)
	path, in := s.link(p.reviewProbe, "L")
	s.linkPost(p.reviewProbe, "outside", path, in, 404)
	x := s.linkPost(p.reviewProbe, "L", path, in, 200)
	s.linkPost(p.reviewProbe, "L", path, in, 409)
	p.count(1, "SELECT count(*) FROM work_check_connections WHERE actor=$1", p.user["L"])
	s.scopes = "read"
	read := s.connect(p.reviewProbe, "R1")
	require.Len(t, p.rows("R1", "/connections?purpose=read"), 1)
	require.Empty(t, p.rows("R1", "/connections?purpose=execute"))
	require.Empty(t, p.rows("R1", "/connections?purpose=configure"))
	require.Empty(t, p.rows("R1", "/providers"))
	p.noDisclosure(p.trackPreview(read), 404, 409)
	s.linkPost(p.reviewProbe, "outside", "/"+x["connection_ref"].(string)+"/disconnect", reviewJSON{"version": 1}, 404)
	s.revoke(p.reviewProbe, "L", x["connection_ref"].(string))
	s.revoke(p.reviewProbe, "L", x["connection_ref"].(string))
	require.Empty(t, p.rows("L", "/connections?purpose=read"))
	p.noDisclosure(p.trackPreview(x["connection_ref"].(string)), 404, 409)
	path, in = s.link(p.reviewProbe, "L")
	s.change("different_actor")
	s.linkPost(p.reviewProbe, "L", path, in, 403)
	require.Empty(t, p.rows("L", "/connections?purpose=read"))
}

func TestNextTrackingG02G03X66HTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	p.track()
	p.poll()
	s := p.lab
	a := p.targetRows()[0].(reviewJSON)
	old := p.ack(a, nil)
	delivery := uuid.NewString()
	require.Equal(t, 403, s.hook(p.reviewProbe, p.connection, delivery, 0, "pull_request", false))
	require.Equal(t, 422, s.hook(p.reviewProbe, p.connection, delivery, 0, "issues", true))
	for range 2 {
		require.Equal(t, 202, s.hook(p.reviewProbe, p.connection, delivery, 0, "pull_request", true))
	}
	p.count(1, "SELECT count(*) FROM work_check_receipts WHERE connection_ref=$1", p.connection)
	p.count(1, "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND dirty_seq>covered_seq", p.group)
	require.Equal(t, false, p.targetRows()[0].(reviewJSON)["can_acknowledge"])
	require.Equal(t, true, p.targetRows()[1].(reviewJSON)["can_acknowledge"])
	p.noDisclosure(old, 409)
	gate, release := s.blockAt("/repos/fixtures/alpha/pulls/11/reviews")
	done := make(chan error, 1)
	go func() { done <- s.pump(p.reviewProbe) }()
	select {
	case <-gate:
	case <-time.After(5 * time.Second):
		t.Fatal("no independent GitHub read")
	}
	p.checkHook(0)
	s.set(0, func(r *checkLabTarget) { r.outcome = "failure"; r.attempt++ })
	p.exec("UPDATE work_check_targets SET lease_until=clock_timestamp()-interval '1 second' WHERE group_id=$1", p.group)
	p.poll()
	release()
	require.NoError(t, <-done)
	current := p.targetRows()[0].(reviewJSON)
	require.Equal(t, "failed", current["checks"])
	require.NotEqual(t, a["observation_ref"], current["observation_ref"])
	s.set(0, func(r *checkLabTarget) { r.head = fmt.Sprintf("%040x", 77); r.attempt++; r.outcome = "pending" })
	s.change("rename")
	p.poll()
	require.Equal(t, "pending", p.targetRows()[0].(reviewJSON)["checks"])
	p.count(1, "SELECT count(*) FROM work_check_observations WHERE id=$1", a["observation_ref"])
	p.lab.revoke(p.reviewProbe, p.who, p.connection)
	require.Equal(t, "unauthorized", p.targetRows()[0].(reviewJSON)["freshness"])
	require.NotContains(t, p.targetRows()[0].(reviewJSON), "alias")
	p.actNext(p.groupAction("tracking.end", "end", reviewJSON{"reason": "manual"}), 200)
	require.Equal(t, true, p.groupRead()["ended"])
}

func TestNextTrackingG04G05G06HTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	p.track()
	p.lab.set(0, func(r *checkLabTarget) { r.state = "merged" })
	for _, gap := range []string{"app", "head", "page", "reviews", "skipped", "cancelled", "neutral"} {
		p.lab.set(1, func(r *checkLabTarget) {
			r.gap = gap
			r.outcome = "success"
			if gap == "skipped" || gap == "cancelled" || gap == "neutral" {
				r.outcome = gap
			}
		})
		p.poll()
		rows := p.targetRows()
		require.Equal(t, "merged", rows[0].(reviewJSON)["state"])
		require.NotEqual(t, "passed", rows[1].(reviewJSON)["checks"], gap)
		require.Equal(t, false, rows[1].(reviewJSON)["can_acknowledge"], gap)
	}
	p.lab.set(0, func(r *checkLabTarget) { r.attempt++; r.outcome = "failure" })
	for _, state := range []string{"draft", "closed_unmerged", "open"} {
		p.lab.set(1, func(r *checkLabTarget) { r.gap = ""; r.outcome = "success"; r.state = state })
		p.poll()
		rows := p.targetRows()
		require.Equal(t, "merged", rows[0].(reviewJSON)["state"])
		require.Equal(t, "failed", rows[0].(reviewJSON)["checks"])
		require.Equal(t, state, rows[1].(reviewJSON)["state"])
		require.Equal(t, state == "open", rows[1].(reviewJSON)["can_acknowledge"])
	}
	p.lab.set(1, func(r *checkLabTarget) { r.branch = "elsewhere" })
	p.poll()
	require.Equal(t, false, p.targetRows()[1].(reviewJSON)["can_acknowledge"])
	p.lab.set(1, func(r *checkLabTarget) { r.branch = "main" })
	p.lab.change("limited")
	p.poll()
	p.count(2, "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND next_check_at>clock_timestamp()+interval '10 seconds'", p.group)
	p.lab.change("")
	p.poll()
	p.exec("UPDATE work_connection_grants SET revoked_at=clock_timestamp() WHERE connection_ref=$1 AND target_ref=$2 AND purpose='read'", p.connection, p.lab.targets[0])
	rows := p.targetRows()
	require.NotContains(t, rows[0].(reviewJSON), "head")
	require.True(t, rows[1].(reviewJSON)["can_acknowledge"].(bool))
	p.actNext(p.groupAction("tracking.refresh", "refresh", reviewJSON{}), 200)
}

func TestNextTrackingZ02PG(t *testing.T) {
	p := newCheckProbe(t, true)
	p.track()
	preview := p.actNext(p.trackPreview(p.connection), 201)
	p.exec("UPDATE work_next_policies SET mode='finishing' WHERE feature='tracking'")
	p.exec("UPDATE work_next_policies SET mode='on' WHERE feature='tracking'")
	p.noDisclosure(reviewWrite{p.who, "tracking.create", p.path + "/check-groups", "J1", reviewJSON{"item_id": p.item}, reviewJSON{"preview_ref": preview["preview_ref"]}}, 409, 410)
	p.count(1, "SELECT count(*) FROM work_check_groups WHERE item_id=$1", p.item)
}

func TestNextTrackingRegressionMigrationsPG(t *testing.T) {
	p := newCheckProbe(t, true)
	for _, name := range []string{"work_check_connections", "work_connection_grants", "work_check_policies", "work_check_groups", "work_check_targets", "work_check_receipts", "work_check_observations", "work_target_contacts", "work_dispatch_permits", "work_regression_runs", "work_regression_budgets", "work_regression_manifests", "work_regression_custody"} {
		p.count(1, "SELECT count(*) WHERE to_regclass('public.'||$1) IS NOT NULL", name)
	}
	p.track()
	p.downRejected("125_work_tracking")
	conn, e := p.pool.Acquire(t.Context())
	require.NoError(t, e)
	defer conn.Release()
	defer conn.Exec(context.Background(), "ROLLBACK")
	_, e = conn.Exec(t.Context(), "BEGIN;INSERT INTO work_regression_custody(business_key,provider_ref,authority_ref) VALUES(gen_random_uuid()::text,gen_random_uuid(),gen_random_uuid()::text);", pgx.QueryExecModeSimpleProtocol)
	require.NoError(t, e)
	body, e := os.ReadFile("../../migrations/126_work_regression.down.sql")
	require.NoError(t, e)
	_, e = conn.Exec(t.Context(), string(body), pgx.QueryExecModeSimpleProtocol)
	require.ErrorContains(t, e, "55000")
}

func TestNextTrackingInputAndReplayHTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	conn := p.lab.connect(p.reviewProbe, "L")
	for _, invalid := range []any{[]string{}, []string{p.lab.targets[0], p.lab.targets[0]}, []string{"https://outside.example.test/invalid"}, []reviewJSON{{"target_ref": p.lab.targets[0], "endpoint": "private"}}} {
		w := p.trackPreview(conn)
		w.input["targets"] = invalid
		p.noDisclosure(w, 422, 404)
	}
	w := p.trackPreview(conn)
	ticket := p.signed(w)
	preview := p.commit(w, ticket, 201)
	require.Contains(t, preview, "display")
	require.NotContains(t, p.commit(w, ticket, 200), "display")
	result := p.read("L", "/operations/"+ticket["op_ref"].(string), 200)
	j, e := json.Marshal(result)
	require.NoError(t, e)
	require.NotContains(t, string(j), conn)
	require.NotContains(t, string(j), "display")
	p.raceNext(reviewWrite{"L", "tracking.create", p.path + "/check-groups", "J1", reviewJSON{"item_id": p.item}, reviewJSON{"preview_ref": preview["preview_ref"]}}, reviewWrite{"L", "tracking.create", p.path + "/check-groups", "J1", reviewJSON{"item_id": p.item}, reviewJSON{"preview_ref": preview["preview_ref"]}})
}
