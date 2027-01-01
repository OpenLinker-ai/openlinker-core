package main

import (
	"encoding/base64"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestWorkAdminPostgres(t *testing.T) {
	if os.Getenv("GOVERNANCE_TEST_DATABASE_URL") == "" {
		t.Skip("requires a dedicated PostgreSQL 16 database with all work migrations")
	}
	bin := filepath.Join(t.TempDir(), "work-admin")
	output, err := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", bin, ".").CombinedOutput()
	require.NoError(t, err, string(output))
	for _, tc := range []struct {
		name string
		run  func(*adminFixture)
	}{
		{"authority", testAuthority},
		{"first_pilot", testFirstPilot},
		{"pilot", testPilot},
		{"capacity", testCapacity},
		{"capacity_evidence", testCapacityEvidence},
		{"pilot_race", testPilotRace},
		{"closure", testClosure},
		{"drain", testDrain},
		{"extension_debt", testExtensionDebt},
		{"execution_counts", testExecutionCounts},
		{"deletion_receipts", testDeletionReceipts},
		{"features", testFeatureUpdates},
		{"independent_interactions", testIndependentInteractions},
		{"features_race", testFeatureRace},
		{"plan_sources", testPlanSources},
		{"plan_limits", testPlanLimits},
		{"plan_race", testPlanRace},
		{"plan_recovery", testPlanRecovery},
		{"restore", testRestore},
		{"synchronous_restore", testSynchronousRestore},
		{"restore_fence", testRestoreFence},
		{"restore_many_flows", testRestoreManyFlows},
		{"restore_changed_facts", testRestoreChangedFacts},
		{"restore_files", testRestoreFiles},
		{"roster_reporting", testRosterReporting},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(newAdminFixture(t, bin)) })
	}
}

func testFirstPilot(f *adminFixture) {
	t := f.t
	f.exec(`WITH old AS (DELETE FROM work_mode RETURNING deployment,incarnation)
	INSERT INTO work_mode(deployment,incarnation,mode_epoch,ready,extensions)
	SELECT deployment,1,2,true,'{"interactions":"on"}'::jsonb FROM old`)
	f.mode()
	f.policy["incarnation"] = f.incarnation
	f.writePolicy(f.policy)
	f.pilotSeed = f.user()
	other := f.user()
	f.invoke("mode", doc{"mode": "on"}, true)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_accounts WHERE user_id=$1 AND eligible AND pilot", f.pilotSeed))
	for _, outside := range []string{other, f.user()} {
		require.Equal(t, 1, f.count("SELECT count(*) FROM work_accounts WHERE user_id=$1 AND NOT eligible AND NOT pilot", outside))
	}
}

func testCapacity(f *adminFixture) {
	t := f.t
	owner, u := f.user(), f.user()
	i := f.item(owner, "open")
	f.invoke("pilot-confirm", f.preview(u, "withdraw"), true)
	preview := f.preview(u, "enroll")
	const budget = int64(4 << 30)
	f.exec("INSERT INTO work_usage(item_id,user_id,bytes,reserved) VALUES($1,$2,$3,true),($1,$2,$4,false)", i, owner, budget, budget*8/10)
	for _, tc := range []struct {
		n      int64
		status string
	}{{budget * 8 / 10, "hold_enrollment"}, {budget * 9 / 10, "hold_creation"}, {budget, "hold_growth"}} {
		f.exec("UPDATE work_usage SET bytes=$2 WHERE item_id=$1 AND NOT reserved", i, tc.n)
		f.invoke("pilot-confirm", preview, false)
		usage := f.invoke("inventory", nil, true)["capacity"].(doc)
		require.Equal(t, tc.status, usage["pressure"])
		require.EqualValues(t, budget, usage["reserved_bytes"])
		require.EqualValues(t, tc.n, usage["ordinary_bytes"])
	}
	f.invoke("pilot-confirm", f.preview(owner, "withdraw"), true)
	f.exec("UPDATE work_usage SET bytes=$2 WHERE item_id=$1 AND NOT reserved", i, budget*8/10-1)
	f.invoke("pilot-confirm", f.preview(u, "enroll"), true)
	require.Equal(t, "normal", f.invoke("inventory", nil, true)["capacity"].(doc)["pressure"])
}

func testAuthority(f *adminFixture) {
	t := f.t
	f.invoke("inventory", nil, true)
	original := f.dsn
	conn, err := url.Parse(original)
	require.NoError(t, err)
	if conn.Scheme == "postgres" || conn.Scheme == "postgresql" {
		query := conn.Query()
		query.Set("role", "pg_read_all_data")
		conn.RawQuery = query.Encode()
		f.dsn = conn.String()
	} else {
		f.dsn += " role=pg_read_all_data"
	}
	f.invoke("inventory", nil, false)
	f.invoke("mode", doc{"mode": "drain"}, false)
	f.dsn = original
	f.status("on", true)
	for _, input := range []string{"{}", "null", "\"private-raw\"", "{", "{\"user_id\":3,\"user_id\":2}", "{} {}"} {
		f.invoke("pilot-impact", []byte(input), false)
	}
	f.invoke("inventory", doc{"user_id": uuid.NewString()}, false)
	f.invoke("mode", doc{"mode": "on", "pilot_users": "*"}, false)
	f.invoke("mode", doc{"mode": "unexpected"}, false)
	f.exec("UPDATE work_mode SET ready=false")
	f.invoke("inventory", nil, false)
	f.exec("UPDATE work_mode SET ready=true")
	mismatch := copyDoc(f.policy)
	mismatch["deployment"] = uuid.NewString()
	f.writePolicy(mismatch)
	require.Equal(t, "deployment_mismatch", f.invoke("inventory", nil, false)["error"])
	for k, v := range (doc{"system_identifier": "1", "timeline": f.timeline + 1}) {
		bad := copyDoc(f.policy)
		bad[k] = v
		f.writePolicy(bad)
		f.invoke("inventory", nil, false)
		f.invoke("mode", doc{"mode": "drain"}, false)
		f.status("on", true)
	}
	mismatch = copyDoc(f.policy)
	mismatch["incarnation"] = f.incarnation + 1
	f.writePolicy(mismatch)
	f.invoke("mode", doc{"mode": "drain"}, false)
	f.status("on", true)
	policyPath := filepath.Join(f.root, "trust.json")
	f.writePolicy(f.policy)
	require.NoError(t, os.Chmod(policyPath, 0644))
	f.invoke("inventory", nil, false)
	require.NoError(t, os.Chmod(policyPath, 0600))
	require.NoError(t, os.Chmod(f.root, 0755))
	f.invoke("inventory", nil, false)
	require.NoError(t, os.Chmod(f.root, 0700))
	require.NoError(t, os.Rename(policyPath, policyPath+".copy"))
	require.NoError(t, os.Symlink(policyPath+".copy", policyPath))
	f.invoke("inventory", nil, false)
	require.NoError(t, os.Remove(policyPath))
	require.NoError(t, os.Rename(policyPath+".copy", policyPath))
	aliases := copyDoc(f.policy)
	keys := append([]doc{}, f.policy["keys"].([]doc)...)
	keys[2] = copyDoc(keys[2])
	keys[2]["ed25519"] = keys[0]["ed25519"]
	aliases["keys"] = keys
	f.writePolicy(aliases)
	f.invoke("inventory", nil, false)
	f.writePolicy(f.policy)
	f.invoke("inventory", nil, true)
}

func (f *adminFixture) preview(u, action string) doc {
	input := doc{"user_id": u, "action": action}
	result := f.invoke("pilot-impact", input, true)
	input["confirmation"] = result["confirmation"]
	input["owner_freezes"] = result["owner_freezes"]
	return input
}

func testPilot(f *adminFixture) {
	t := f.t
	a, b, c := f.user(), f.user(), f.user()
	i := f.item(a, "open")
	f.term(i, a, "R1")
	f.item(a, "draft")
	f.item(a, "canceled")
	j := f.item(b, "working")
	f.term(j, a, "L")
	k := f.item(c, "open")
	f.offer(k, a)
	f.offer(i, nil)
	impact := f.invoke("pilot-impact", doc{"user_id": a, "action": "withdraw"}, true)
	require.EqualValues(t, 2, impact["owner_freezes"])
	require.EqualValues(t, 1, impact["frozen_drafts"])
	require.EqualValues(t, 5, impact["affected_items"])
	require.EqualValues(t, 5, impact["active_terms"])
	require.EqualValues(t, 2, impact["open_offers"])
	require.NotEmpty(t, impact["confirmation"])
	confirm := doc{"user_id": a, "action": "withdraw", "confirmation": impact["confirmation"], "owner_freezes": 2}
	for key, value := range (doc{"user_id": b, "action": "enroll", "confirmation": "private-raw", "owner_freezes": 0, "extra": true}) {
		bad := copyDoc(confirm)
		bad[key] = value
		f.invoke("pilot-confirm", bad, false)
	}
	delete(confirm, "owner_freezes")
	f.invoke("pilot-confirm", confirm, false)
	confirm["owner_freezes"] = 2
	f.exec("UPDATE work_terms SET version=2,ended_at=clock_timestamp(),to_seq=2 WHERE item_id=$1 AND slot='L'", j)
	f.term(j, a, "L")
	f.invoke("pilot-confirm", confirm, false)
	require.Zero(t, f.count("SELECT count(*) FROM work_invalidations WHERE user_id=$1", a))
	confirm = f.preview(a, "withdraw")
	f.invoke("mode", doc{"mode": "drain"}, true)
	f.invoke("pilot-confirm", confirm, false)
	f.invoke("mode", doc{"mode": "on"}, true)
	confirm = f.preview(a, "withdraw")
	result := f.invoke("pilot-confirm", confirm, true)
	require.Equal(t, "withdrawn", result["outcome"])
	f.invoke("pilot-confirm", confirm, false)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_accounts WHERE user_id=$1 AND NOT eligible AND NOT pilot AND epoch=2", a))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_invalidations WHERE user_id=$1 AND epoch=1 AND reason='withdrawn'", a))
	require.Equal(t, 1, f.count("SELECT count(*) FROM users WHERE id=$1 AND disabled_at IS NULL AND deleted_at IS NULL", a))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_accounts WHERE user_id=$1 AND eligible AND pilot AND epoch=1", b))
	f.invoke("pilot-impact", doc{"user_id": a, "action": "withdraw"}, false)
	f.invoke("pilot-confirm", f.preview(a, "enroll"), true)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_accounts WHERE user_id=$1 AND eligible AND pilot AND epoch=2", a))
	require.Zero(t, f.count("SELECT count(*) FROM work_terms t JOIN work_accounts a USING(user_id,epoch) WHERE t.user_id=$1", a))
	f.exec("UPDATE work_mode SET pilot_users=ARRAY[$1,$2,$3]::uuid[]", a, b, c)
	f.invoke("pilot-confirm", f.preview(b, "withdraw"), true)
	require.Zero(t, f.count("SELECT count(*) FROM work_mode WHERE $1=ANY(pilot_users)", b))
	f.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", b)
	f.invoke("pilot-confirm", f.preview(b, "enroll"), true)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_mode WHERE $1=ANY(pilot_users)", b))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_accounts WHERE user_id=$1 AND pilot AND NOT eligible AND epoch=2", b))
	f.exec("DELETE FROM users WHERE id=$1", c)
	f.invoke("pilot-impact", doc{"user_id": c, "action": "withdraw"}, false)
}

func testPilotRace(f *adminFixture) {
	t := f.t
	u := f.user()
	var wins [2]int
	for n := 0; n < 102; n++ {
		if n > 0 {
			f.invoke("pilot-confirm", f.preview(u, "enroll"), true)
		}
		input := encoded(t, f.preview(u, "withdraw"))
		winner := f.compete(n, "pilot-confirm", [2][]byte{input, input}, "stale_confirmation")
		if n >= 2 {
			wins[winner]++
		}
		require.Equal(t, n+1, f.count("SELECT count(*) FROM work_invalidations WHERE user_id=$1 AND reason='withdrawn'", u))
		require.Equal(t, n+2, f.count("SELECT epoch FROM work_accounts WHERE user_id=$1 AND NOT eligible", u))
	}
	t.Logf("2 ordered pairs and 100 concurrent pairs of confirmations. Winners in unordered pairs: left=%d right=%d", wins[0], wins[1])
}

func testClosure(f *adminFixture) {
	t := f.t
	o, l, r := f.user(), f.user(), f.user()
	i, q := f.review(o, l, r, false)
	accepted, acceptedQ := f.review(o, l, r, true)
	canceled := f.item(o, "canceled")
	job := f.job("25 hours")
	impact := f.invoke("close-impact", doc{"item_id": i}, true)
	require.EqualValues(t, 1, impact["revision"])
	require.NotContains(t, impact, "brief")
	scope := doc{"item_id": i, "revision": impact["revision"], "erase_proof": false}
	statement := f.statement("close", uuid.NewString(), scope)
	signed := f.signed(statement, "governance", "reviewer")
	for _, roles := range [][]string{{}, {"governance"}, {"governance", "governance"}, {"reviewer", "reviewer2"}, {"recovery", "reviewer"}, {"governance", "reviewer", "recovery"}} {
		f.invoke("close", f.signed(statement, roles...), false)
	}
	for key, value := range (doc{"mode_epoch": f.modeEpoch + 1, "deployment": uuid.NewString(), "incarnation": f.incarnation - 1,
		"issued_at": time.Now().Add(time.Hour).UTC(), "expires_at": "2000-01-01T00:00:00Z", "extra": true, "case_ref": "",
		"action": "restore-begin"}) {
		bad := copyDoc(statement)
		bad[key] = value
		f.invoke("close", f.signed(bad, "governance", "reviewer"), false)
	}
	for key, value := range (doc{"item_id": uuid.NewString(), "revision": 2, "erase_proof": "false", "extra": false}) {
		bad := copyDoc(statement)
		badScope := copyDoc(scope)
		badScope[key] = value
		bad["scope"] = badScope
		f.invoke("close", f.signed(bad, "governance", "reviewer"), false)
	}
	tampered := copyDoc(signed)
	tamperedScope := copyDoc(scope)
	tamperedScope["erase_proof"] = true
	tamperedStatement := copyDoc(statement)
	tamperedStatement["scope"] = tamperedScope
	tampered["statement"] = base64.StdEncoding.EncodeToString(encoded(t, tamperedStatement))
	f.invoke("close", tampered, false)
	duplicated := []byte(strings.Replace(string(encoded(t, statement)), `"erase_proof":false`, `"erase_proof":true,"erase_proof":false`, 1))
	f.invoke("close", f.signedRaw(duplicated, "governance", "reviewer"), false)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_reviews WHERE id=$1 AND status='pending'", q))
	f.invoke("mode", doc{"mode": "blocked"}, true)
	f.invoke("close", signed, false)
	occupied := uuid.NewString()
	file := filepath.Join(f.root, "close-"+occupied+".json")
	require.NoError(t, os.WriteFile(file, []byte("{}"), 0600))
	f.invoke("close", f.signed(f.statement("close", occupied, scope), "governance", "reviewer"), false)
	data, err := os.ReadFile(file)
	require.NoError(t, err)
	require.Equal(t, "{}", string(data))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_items WHERE id=$1 AND state='review' AND brief IS NOT NULL", i))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_reviews WHERE id=$1 AND status='pending'", q))
	statement = f.statement("close", uuid.NewString(), scope)
	signed = f.signed(statement, "governance", "reviewer")
	f.invoke("close", signed, true)
	f.invoke("close", signed, false)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_items WHERE id=$1 AND state='canceled' AND closure='governance_closed' AND brief IS NULL AND body_until<=clock_timestamp() AND hold_until>clock_timestamp()", i))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_reviews WHERE id=$1 AND status='void' AND void_reason='governance_closed'", q))
	require.Zero(t, f.count("SELECT count(*) FROM work_decisions WHERE item_id=$1", i))
	for _, item := range []string{accepted, canceled} {
		st := f.statement("close", uuid.NewString(), doc{"item_id": item, "revision": 1, "erase_proof": false})
		f.invoke("close", f.signed(st, "governance", "reviewer"), true)
		f.invoke("close", f.signed(st, "governance", "reviewer"), false)
	}
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_items WHERE id=$1 AND state='accepted' AND brief IS NULL AND closure='accepted'", accepted))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_decisions WHERE review_id=$1 AND outcome='accepted'", acceptedQ))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_items WHERE id=$1 AND state='canceled' AND closure='item_canceled' AND brief IS NULL", canceled))
	impact = f.invoke("close-impact", doc{"item_id": i}, true)
	scope = doc{"item_id": i, "revision": impact["revision"], "erase_proof": true}
	st := f.statement("close", uuid.NewString(), scope)
	f.invoke("close", f.signed(st, "governance", "reviewer"), true)
	require.Zero(t, f.count("SELECT count(*) FROM work_items WHERE id=$1", i))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_deletion_jobs WHERE id=$1 AND completed_at IS NULL", job))
	require.NotEmpty(t, f.auditFiles())
}

func (f *adminFixture) auditFiles() []string {
	paths, err := os.ReadDir(f.root)
	require.NoError(f.t, err)
	var out []string
	for _, entry := range paths {
		if entry.Name() == "trust.json" {
			continue
		}
		p := filepath.Join(f.root, entry.Name())
		info, err := entry.Info()
		require.NoError(f.t, err)
		require.EqualValues(f.t, 0, info.Mode().Perm()&0077)
		body, err := os.ReadFile(p)
		require.NoError(f.t, err)
		for _, s := range append(append([]string{"private-raw", f.secret}, f.items...), f.users...) {
			require.NotContains(f.t, string(body), s)
		}
		out = append(out, entry.Name())
	}
	return out
}

func testDrain(f *adminFixture) {
	t := f.t
	u := f.user()
	f.invoke("mode", doc{"mode": "off"}, false)
	f.invoke("mode", doc{"mode": "drain"}, true)
	f.item(u, "canceled")
	f.operation(u, "work", "committed")
	report := f.invoke("inventory", nil, true)
	require.Equal(t, true, report["drained"])
	for _, k := range []string{"drafts", "unfinished", "frozen", "offers", "tickets", "in_flight", "revocations", "inbound", "extensions", "stops", "unknown_executions", "pending_deletions", "overdue_deletions"} {
		require.Zero(t, category(t, report, k))
	}
	tx, err := f.db.Begin(f.ctx)
	require.NoError(t, err)
	defer tx.Rollback(f.ctx)
	_, err = tx.Exec(f.ctx, "SELECT singleton FROM work_mode WHERE singleton FOR SHARE")
	require.NoError(t, err)
	report = f.invoke("inventory", nil, true)
	require.Positive(t, category(t, report, "in_flight"))
	require.Equal(t, false, report["drained"])
	require.NoError(t, tx.Rollback(f.ctx))
	work := f.operation(u, "work", "open")
	access := f.operation(u, "access", "open")
	report = f.invoke("inventory", nil, true)
	require.Equal(t, 1, category(t, report, "tickets"))
	require.Equal(t, 1, category(t, report, "revocations"))
	f.invoke("mode", doc{"mode": "off"}, false)
	f.exec("UPDATE work_operations SET state='closed_unused' WHERE op_ref IN ($1,$2)", work, access)
	job := f.job("25 hours")
	report = f.invoke("inventory", nil, true)
	require.Equal(t, 1, category(t, report, "pending_deletions"))
	require.Equal(t, 1, category(t, report, "overdue_deletions"))
	f.exec("UPDATE work_deletion_jobs SET completed_at=clock_timestamp(),locator=NULL,receipt='sealed' WHERE id=$1", job)
	f.invoke("mode", doc{"mode": "off"}, true)
	f.status("off", true)
	f.invoke("mode", doc{"mode": "on"}, true)
	f.item(u, "draft")
	i := f.item(u, "open")
	f.offer(i, nil)
	z := f.item(u, "open")
	f.exec("UPDATE work_items SET frozen_at=clock_timestamp() WHERE id=$1", z)
	report = f.invoke("inventory", nil, true)
	require.Equal(t, 1, category(t, report, "offers"))
	require.Equal(t, 1, category(t, report, "drafts"))
	require.Equal(t, 1, category(t, report, "unfinished"))
	require.Equal(t, 1, category(t, report, "frozen"))
	require.GreaterOrEqual(t, report["categories"].(doc)["drafts"].(doc)["oldest_seconds"].(float64), 10800.0)
	f.invoke("mode", doc{"mode": "drain"}, true)
	f.invoke("mode", doc{"mode": "off"}, false)
	f.status("drain", true)
	f.invoke("mode", doc{"mode": "blocked"}, true)
	f.invoke("mode", doc{"mode": "on"}, false)
	f.status("blocked", true)
}

func testExtensionDebt(f *adminFixture) {
	t := f.t
	f.invoke("mode", doc{"mode": "drain"}, true)
	incident := uuid.NewString()
	f.exec("INSERT INTO work_flow_incidents(id,engine_id) VALUES ($1,gen_random_uuid())", incident)
	defer f.exec("DELETE FROM work_flow_incidents WHERE id=$1", incident)
	report := f.invoke("inventory", nil, true)
	require.Positive(t, category(t, report, "unknown_executions"))
	require.Equal(t, false, report["drained"])
	f.invoke("mode", doc{"mode": "off"}, false)
	f.exec("UPDATE work_flow_incidents SET engine_id=NULL,closed_at=clock_timestamp(),receipt=gen_random_uuid() WHERE id=$1", incident)
	u := f.user()
	i := f.item(u, "canceled")
	f.exec("INSERT INTO work_inbox_users(user_id,epoch) VALUES($1,1)", u)
	f.exec(`INSERT INTO work_inbox_entries(item_id,user_id,epoch,kind,slot,term_id,source_id,available_since,expires_at)
		SELECT item_id,user_id,epoch,'canceled','O',id,gen_random_uuid(),clock_timestamp()-interval '2 hours',clock_timestamp()+interval '1 day'
		FROM work_terms WHERE item_id=$1`, i)
	f.exec(`INSERT INTO work_outbox(entry_id,user_id,epoch,level,semantic_at,run_at,subscription_generation,platform_generation,incarnation)
		SELECT e.id,e.user_id,e.epoch,0,e.available_since,e.available_since,1,1,m.incarnation FROM work_inbox_entries e CROSS JOIN work_mode m WHERE e.item_id=$1`, i)
	report = f.invoke("inventory", nil, true)
	require.Equal(t, 1, category(t, report, "inbound"))
	f.invoke("mode", doc{"mode": "off"}, false)
	f.exec("UPDATE work_outbox SET completed_at=clock_timestamp(),outcome='unavailable' WHERE user_id=$1", u)
	f.invoke("mode", doc{"mode": "off"}, true)
	f.status("off", true)
}

func testExecutionCounts(f *adminFixture) {
	t := f.t
	f.planningFlow(f.user(), f.user())
	f.exec("UPDATE work_launches SET state='unknown',observed_at=clock_timestamp() WHERE state='reserved'")
	require.Equal(t, 1, category(t, f.invoke("inventory", nil, true), "unknown_executions"))
	f.exec("INSERT INTO work_stops(launch_id,status) SELECT id,'unknown' FROM work_launches")
	require.Equal(t, 1, category(t, f.invoke("inventory", nil, true), "unknown_executions"))
	for _, status := range []string{"unknown", "requested", "stopped"} {
		f.exec("INSERT INTO work_stops(launch_id,child_run_id,status) SELECT id,gen_random_uuid(),$1 FROM work_launches", status)
	}
	report := f.invoke("inventory", nil, true)
	require.Equal(t, 2, category(t, report, "unknown_executions"))
	require.Equal(t, 1, category(t, report, "stops"))
	require.Equal(t, false, report["drained"])
}

func testDeletionReceipts(f *adminFixture) {
	f.invoke("mode", doc{"mode": "drain"}, true)
	job := f.job("1 hour")
	for _, change := range []string{
		"SET locator=NULL", "SET completed_at=clock_timestamp()", "SET receipt=' '", "SET locator=gen_random_uuid(),receipt='recorded'",
	} {
		f.exec("UPDATE work_deletion_jobs "+change+" WHERE id=$1", job)
		f.invoke("inventory", nil, false)
		f.invoke("mode", doc{"mode": "off"}, false)
		f.status("drain", true)
	}
	f.exec("UPDATE work_deletion_jobs SET locator=NULL WHERE id=$1", job)
	require.Positive(f.t, category(f.t, f.invoke("inventory", nil, true), "deletion_receipts"))
	f.invoke("mode", doc{"mode": "off"}, true)
}
