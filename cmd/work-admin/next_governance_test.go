package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNextRecoveryControlPostgres(t *testing.T) {
	nextRecoverySuite(t, map[string]func(*nextRecoveryFixture){
		"administration": testNextGovernanceAdministration,
		"retire":         testNextGovernanceRetirement,
		"mode_race":      testNextGovernanceRace,
		"member":         testNextGovernanceMember,
		"schema":         testNextGovernanceSchema,
		"restore":        testNextGovernanceRestore,
		"evidence":       testNextGovernanceEvidence,
		"unproved":       testNextGovernanceUnproved,
	})
}

func (f *nextRecoveryFixture) generation(feature string) int {
	f.t.Helper()
	return f.count("SELECT generation FROM public.work_next_policies WHERE feature=$1", feature)
}

func (f *nextRecoveryFixture) change(feature, mode string) doc {
	f.t.Helper()
	return f.statement("next-mode", uuid.NewString(), doc{"feature": feature, "mode": mode, "generation": f.generation(feature)})
}

func (f *nextRecoveryFixture) approve(statement doc, allowed bool) doc {
	f.t.Helper()
	return f.invoke(statement["action"].(string), f.signed(statement, "governance", "reviewer"), allowed)
}

func (f *nextRecoveryFixture) instance(protocol int, heartbeat time.Duration) string {
	f.t.Helper()
	ref := uuid.NewString()
	f.exec(`INSERT INTO public.work_next_instances(instance_id,protocol,features,config_version,pilot_digest,heartbeat_at,started_at)
		SELECT $1,$2,jsonb_object_agg(feature,'on'::text),max(config_version),$3,
		clock_timestamp()-make_interval(secs=>$4),clock_timestamp()-interval '1 hour' FROM public.work_next_policies`,
		ref, protocol, checksum([]byte("recovery-pilot")), heartbeat.Seconds())
	return ref
}

func (f *nextRecoveryFixture) staffed() string {
	f.t.Helper()
	f.exec(`UPDATE public.work_next_control SET initialized=true,all_users=true WHERE singleton`)
	return f.instance(2, 0)
}

func testNextGovernanceAdministration(f *nextRecoveryFixture) {
	t := f.t
	f.staffed()
	f.exec(`UPDATE public.work_next_policies SET mode='on' WHERE feature='desk'`)
	old := f.operation(f.user(), "work", "open")
	generation := f.generation("desk")
	s := f.change("desk", "finishing")
	f.invoke("next-mode", f.signed(s, "recovery", "reviewer"), false)
	f.invoke("next-mode", f.signed(s, "reviewer", "reviewer2"), false)
	f.invoke("next-mode", s, false)
	for _, change := range []doc{{"feature": "private-raw"}, {"mode": "ready"}, {"generation": 0}, {"bypass": true}} {
		bad := copyDoc(s)
		scope := copyDoc(s["scope"].(doc))
		for k, v := range change {
			scope[k] = v
		}
		bad["scope"] = scope
		f.approve(bad, false)
	}
	require.Equal(t, generation, f.generation("desk"))
	got := f.approve(s, true)
	require.Equal(t, "finishing", got["mode"])
	require.EqualValues(t, generation+1, got["generation"])
	f.approve(s, false)
	require.Equal(t, 1, f.count("SELECT count(*) FROM public.work_next_admin_changes WHERE action='next-mode'"))
	require.Equal(t, 1, f.count("SELECT count(*) FROM public.work_operations WHERE op_ref=$1 AND state='open'", old))
	f.approve(f.change("desk", "disabled"), true)
	require.Equal(t, generation+2, f.generation("desk"))
	f.approve(f.change("handover", "on"), false)
	require.Equal(t, 0, f.count("SELECT count(*) FROM public.work_next_policies WHERE feature='handover' AND mode='on'"))
	require.Equal(t, 2, f.count("SELECT count(*) FROM public.work_next_admin_changes"))
}

func (f *nextRecoveryFixture) retirement(ref string) (doc, doc) {
	t := f.t
	t.Helper()
	var heartbeat, removed time.Time
	require.NoError(t, f.db.QueryRow(f.ctx, "SELECT heartbeat_at,clock_timestamp() FROM public.work_next_instances WHERE instance_id=$1", ref).Scan(&heartbeat, &removed))
	scope := doc{"instance_id": ref, "heartbeat_at": heartbeat.UTC().Format(time.RFC3339Nano), "removed_at": removed.UTC().Format(time.RFC3339Nano)}
	caseID := uuid.NewString()
	record := copyDoc(scope)
	record["deployment"], record["incarnation"], record["case_ref"] = f.deployment, f.incarnation, caseID
	receipts := doc{}
	for _, name := range []string{"api", "background", "internal", "console", "direct"} {
		receipts[name] = uuid.NewString()
	}
	record["receipts"] = receipts
	scope["withdrawal_sha256"] = checksum(encoded(t, record))
	return f.statement("next-retire", caseID, scope), record
}

func (f *nextRecoveryFixture) retireFile(s, record doc) {
	f.t.Helper()
	require.NoError(f.t, os.WriteFile(filepath.Join(f.root, "withdrawal-"+s["case_ref"].(string)+".json"), encoded(f.t, record), 0600))
}

func testNextGovernanceRetirement(f *nextRecoveryFixture) {
	t := f.t
	f.staffed()
	old := f.instance(1, 2*time.Minute)
	good := f.instance(2, 0)
	inventory := f.invoke("inventory", nil, true)["next"].(doc)
	require.EqualValues(t, 1, inventory["instances"].(doc)["incompatible"])
	require.EqualValues(t, 1, inventory["instances"].(doc)["expired"])
	require.EqualValues(t, 3, inventory["instances"].(doc)["serving"])
	f.approve(f.change("desk", "on"), false)
	s, record := f.retirement(old)
	f.approve(s, false)
	f.retireFile(s, record)
	f.invoke("next-retire", f.signed(s, "governance", "governance"), false)
	incomplete := copyDoc(record)
	incomplete["receipts"] = doc{"api": uuid.NewString()}
	s["scope"].(doc)["withdrawal_sha256"] = checksum(encoded(t, incomplete))
	f.retireFile(s, incomplete)
	f.approve(s, false)
	s["scope"].(doc)["withdrawal_sha256"] = checksum(encoded(t, record))
	f.retireFile(s, record)
	different := copyDoc(s)
	different["scope"] = copyDoc(s["scope"].(doc))
	different["scope"].(doc)["instance_id"] = good
	f.approve(different, false)
	require.Zero(t, f.count("SELECT count(*) FROM public.work_next_instances WHERE retired_at IS NOT NULL"))
	approved := f.approve(s, true)
	require.Equal(t, "retired", approved["outcome"])
	require.NotContains(t, string(encoded(t, approved)), old)
	require.Equal(t, 1, f.count("SELECT count(*) FROM public.work_next_instances WHERE retired_at IS NOT NULL AND instance_id=$1", old))
	f.approve(s, false)
	stale, proof := f.retirement(good)
	f.retireFile(stale, proof)
	f.exec("UPDATE public.work_next_instances SET heartbeat_at=clock_timestamp() WHERE instance_id=$1", good)
	f.approve(stale, false)
	require.Zero(t, f.count("SELECT count(*) FROM public.work_next_instances WHERE instance_id=$1 AND retired_at IS NOT NULL", good))
	report := f.invoke("inventory", nil, true)["next"].(doc)
	require.Zero(t, report["instances"].(doc)["incompatible"])
	require.Zero(t, report["instances"].(doc)["expired"])
	require.EqualValues(t, 2, report["instances"].(doc)["serving"])
}

func testNextGovernanceRace(f *nextRecoveryFixture) {
	t := f.t
	f.staffed()
	f.exec("UPDATE public.work_next_policies SET mode='on' WHERE feature='desk'")
	start := f.generation("desk")
	wins := [2]int{}
	for round := 0; round < 102; round++ {
		f.exec("UPDATE public.work_next_instances SET heartbeat_at=clock_timestamp() WHERE retired_at IS NULL")
		state := "finishing"
		if round%2 == 1 {
			state = "disabled"
		}
		if round%2 == 0 && round > 0 {
			f.exec("UPDATE public.work_next_policies SET mode='on' WHERE feature='desk'")
		}
		claim := [2][]byte{}
		for i := range claim {
			s := f.change("desk", state)
			claim[i] = encoded(t, f.signed(s, "governance", "reviewer"))
		}
		winner := f.compete(round, "next-mode", claim, "old_generation")
		if round >= 2 {
			wins[winner]++
		}
		require.Equal(t, round+1, f.count("SELECT count(*) FROM public.work_next_admin_changes WHERE action='next-mode'"))
	}
	require.Equal(t, start+152, f.generation("desk"))
	t.Logf("ordered=2 concurrent=100 first=%d second=%d", wins[0], wins[1])
}

func testNextGovernanceMember(f *nextRecoveryFixture) {
	t := f.t
	f.staffed()
	u := f.user()
	v := f.user()
	f.exec("INSERT INTO public.work_next_members(user_id,enabled) VALUES ($1,true),($2,true)", u, v)
	s := f.statement("next-member", uuid.NewString(), doc{"user_id": u, "enabled": false, "generation": 1, "epoch": 1})
	f.approve(s, true)
	f.approve(s, false)
	require.Equal(t, 1, f.count("SELECT count(*) FROM public.work_next_members WHERE user_id=$1 AND NOT enabled AND generation=2", u))
	require.Equal(t, 1, f.count("SELECT count(*) FROM public.work_next_members WHERE user_id=$1 AND enabled AND generation=1", v))
	next := f.statement("next-member", uuid.NewString(), doc{"user_id": u, "enabled": true, "generation": 2, "epoch": 1})
	f.exec("UPDATE public.users SET disabled_at=clock_timestamp() WHERE id=$1", u)
	f.approve(next, false)
	require.Zero(t, f.count("SELECT count(*) FROM public.work_next_members WHERE user_id=$1 AND enabled", u))
	found := f.invoke("inventory", nil, true)["next"].(doc)
	require.NotContains(t, string(encoded(t, found)), u)
}

func testNextGovernanceSchema(f *nextRecoveryFixture) {
	t := f.t
	require.GreaterOrEqual(t, f.version, 119)
	f.invoke("mode", doc{"mode": "drain"}, true)
	f.exec("ALTER TABLE public.work_next_admin_changes RENAME TO recovery_hidden")
	require.Equal(t, "incomplete_inventory", f.invoke("inventory", nil, false)["error"])
	f.invoke("mode", doc{"mode": "off"}, false)
	f.status("drain", true)
	f.exec("ALTER TABLE public.recovery_hidden RENAME TO work_next_admin_changes")
	f.exec("ALTER TABLE public.work_next_policies RENAME COLUMN generation TO hidden_generation")
	f.invoke("inventory", nil, false)
	f.exec("ALTER TABLE public.work_next_policies RENAME COLUMN hidden_generation TO generation")
	f.invoke("inventory", nil, true)
}

func testNextGovernanceRestore(f *nextRecoveryFixture) {
	t := f.t
	oldInstance := f.staffed()
	f.exec("UPDATE public.work_next_policies SET mode='on' WHERE feature='desk'")
	u := f.user()
	f.exec("INSERT INTO public.work_next_members(user_id,enabled) VALUES ($1,true)", u)
	old := f.generation("desk")
	checkpoint := f.checkpoint()
	isolation := f.invoke("restore-isolate", nil, true)
	f.begin(isolation, nil, false)
	f.begin(isolation, checkpoint, false)
	_, record := f.retirement(oldInstance)
	begin := f.beginStatement(isolation, checkpoint)
	record["case_ref"] = begin["case_ref"]
	proof := doc{"deployment": f.deployment, "incarnation": f.incarnation, "case_ref": begin["case_ref"], "withdrawals": []doc{record}}
	path := filepath.Join(f.root, "restore-withdrawal-"+begin["case_ref"].(string)+".json")
	for _, tamper := range []string{"missing", "receipt", "wrong_instance", "duplicate", "old_incarnation"} {
		changed := copyDoc(proof)
		item := copyDoc(record)
		changed["withdrawals"] = []doc{item}
		switch tamper {
		case "missing":
			changed["withdrawals"] = []doc{}
		case "receipt":
			item["receipts"] = doc{}
		case "wrong_instance":
			item["instance_id"] = uuid.NewString()
		case "duplicate":
			changed["withdrawals"] = []doc{item, item}
		case "old_incarnation":
			changed["incarnation"] = f.incarnation + 1
		}
		require.NoError(t, os.WriteFile(path, encoded(t, changed), 0600))
		begin["scope"].(doc)["withdrawal_sha256"] = checksum(encoded(t, changed))
		f.invoke("restore-begin", f.signed(begin, "recovery", "reviewer"), false)
	}
	require.NoError(t, os.WriteFile(path, encoded(t, proof), 0600))
	begin["scope"].(doc)["withdrawal_sha256"] = checksum(encoded(t, proof))
	f.invoke("restore-begin", f.signed(begin, "recovery", "reviewer"), true)
	f.status("blocked", false)
	require.Greater(t, f.generation("desk"), old)
	require.Zero(t, f.count("SELECT count(*) FROM public.work_next_policies WHERE mode='on'"))
	require.Zero(t, f.count("SELECT count(*) FROM public.work_next_members WHERE enabled"))
	require.Zero(t, f.count("SELECT count(*) FROM public.work_next_control WHERE all_users"))
	require.Zero(t, f.count("SELECT count(*) FROM public.work_next_instances WHERE retired_at IS NULL"))
	require.NoError(t, os.Rename(path, path+".absent"))
	f.invoke("restore-check", nil, false)
	require.NoError(t, os.Rename(path+".absent", path))
	f.finish(begin)
	f.status("drain", true)
	require.Zero(t, f.count("SELECT count(*) FROM public.work_next_policies WHERE mode='on'"))
}

func testNextGovernanceUnproved(f *nextRecoveryFixture) {
	isolation := f.invoke("restore-isolate", nil, true)
	f.begin(isolation, nil, false)
	f.invoke("restore-checkpoint", nil, false)
	f.invoke("restore-check", nil, false)
	f.status("blocked", false)
}

func testNextGovernanceEvidence(f *nextRecoveryFixture) {
	t := f.t
	f.staffed()
	f.exec("UPDATE public.work_next_policies SET mode='on' WHERE feature='desk'")
	s := f.change("desk", "finishing")
	f.approve(s, true)
	file := filepath.Join(f.root, "next-change-"+s["case_ref"].(string)+".json")
	raw, err := os.ReadFile(file)
	require.NoError(t, err)
	require.True(t, json.Valid(raw))
	for _, sensitive := range []string{"private-raw", "postgresql://", f.deployment, f.secret, "pilot_digest", "instance_id", "user_id"} {
		require.NotContains(t, strings.ToLower(string(raw)), strings.ToLower(sensitive))
	}
	f.invoke("inventory", nil, true)
	require.NoError(t, os.WriteFile(file, []byte(`{"record":"private-raw"}`), 0600))
	f.invoke("restore-checkpoint", nil, false)
	f.approve(f.change("desk", "disabled"), false)
	require.NoError(t, os.WriteFile(file, raw, 0600))
	f.invoke("inventory", nil, true)
	f.approve(f.change("desk", "disabled"), true)
}
