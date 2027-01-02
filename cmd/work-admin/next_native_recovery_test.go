package main

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNextRecoveryNativePostgres(t *testing.T) {
	nextRecoverySuite(t, map[string]func(*nextRecoveryFixture){
		"inventory": testNativeInventory,
		"checkpoint": func(f *nextRecoveryFixture) {
			a := f.nativeAgent(f.user(), false)
			checkpoint := f.checkpoint()
			f.rotateNativeProof(a)
			isolation := f.invoke("restore-isolate", nil, true)
			require.Equal(f.t, "unverified", isolation["source_state"])
			f.begin(isolation, checkpoint, false)
			f.invoke("restore-check", nil, false)
		},
		"isolation": func(f *nextRecoveryFixture) {
			a := f.nativeAgent(f.user(), true)
			checkpoint := f.checkpoint()
			isolation := f.invoke("restore-isolate", nil, true)
			require.Equal(f.t, "matched", isolation["source_state"])
			f.rotateNativeProof(a)
			f.begin(isolation, checkpoint, false)
			f.invoke("restore-check", nil, false)
		},
		"retained": func(f *nextRecoveryFixture) {
			a := f.nativeAgent(f.user(), false)
			checkpoint := f.checkpoint()
			isolation := f.invoke("restore-isolate", nil, true)
			begin := f.begin(isolation, checkpoint, true)
			f.invoke("restore-proof-sync", nil, true)
			checks := f.invoke("restore-check", nil, true)
			finish := f.statement("restore-finish", begin["case_ref"].(string), f.finishScope(begin, checks))
			f.rotateNativeProof(a)
			f.invoke("restore-check", nil, false)
			f.invoke("restore-finish", f.signed(finish, "recovery", "reviewer"), false)
			f.status("blocked", false)
		},
		"reopen":         testNativeRecovery,
		"missing_scope":  testNativeMissingScope,
		"missing_target": testNativeMissingTarget,
		"delegation":     testNativeDelegationRecovery,
	})
}

func (f *nextRecoveryFixture) nativeAgent(owner string, enabled bool) string {
	f.t.Helper()
	id := uuid.NewString()
	f.exec(`INSERT INTO agents(id,creator_id,slug,name,description,endpoint_url,connection_mode,price_per_call_cents)
	    VALUES($1,$2,$3,'Agent','Synthetic','openlinker-runtime://recovery','runtime',0)`, id, owner, "recovery-"+id)
	f.exec(`INSERT INTO runtime_native_bindings(agent_id,operator_id,native_binding,enabled)
	    VALUES($1,$2,'native_binding.v1.'||repeat('b',64),$3)`, id, owner, enabled)
	return id
}

func (f *nextRecoveryFixture) rotateNativeProof(agent string) {
	f.t.Helper()
	f.exec("UPDATE runtime_native_bindings SET native_binding='native_binding.v1.'||repeat('a',64) WHERE agent_id=$1", agent)
}

func (f *nextRecoveryFixture) nativeScope(agent string) {
	f.t.Helper()
	f.exec(`INSERT INTO work_sessions(owner_id,owner_epoch,agent_id,root_context_id,reserved,title)
	    SELECT operator_id,1,agent_id,'work-'||gen_random_uuid()::text,true,'Recovery'
	    FROM runtime_native_bindings WHERE agent_id=$1`, agent)
	f.exec(`INSERT INTO work_session_scopes(session_id,incarnation,node_id,credential_id,worker_id,isolation_ref,allow_files,native_generation)
	    SELECT s.id,m.incarnation,gen_random_uuid(),gen_random_uuid(),'recovery-worker','fixture',true,b.generation
	    FROM work_sessions s JOIN runtime_native_bindings b USING(agent_id) CROSS JOIN work_mode m WHERE b.agent_id=$1`, agent)
	require.Equal(f.t, 1, f.count("SELECT count(*) FROM work_session_scopes WHERE closed_at IS NULL"))
}

func testNativeInventory(f *nextRecoveryFixture) {
	t := f.t
	user := f.user()
	agent := f.nativeAgent(user, true)
	f.nativeAgent(user, false)
	withdrawn := f.nativeAgent(user, true)
	f.exec("UPDATE runtime_native_bindings SET enabled=false WHERE agent_id=$1", withdrawn)
	current := f.invoke("inventory", nil, true)
	for _, v := range []string{"native_binding.v1.", agent, withdrawn} {
		require.NotContains(t, string(encoded(t, current)), v)
	}
	p := current["next"].(doc)["packages"].(doc)["129"].(doc)
	require.EqualValues(t, 3, p["rows"])
	require.EqualValues(t, 1, p["active"])
	require.EqualValues(t, 2, p["retained"])
	require.EqualValues(t, 1, p["recovery_conflicts"])
	require.Zero(t, p["unresolved"])
	require.Zero(t, p["missing_evidence"])
	f.invoke("mode", doc{"mode": "drain"}, true)
	f.invoke("mode", doc{"mode": "off"}, true)
	f.status("off", true)
}

func testNativeRecovery(f *nextRecoveryFixture) {
	t := f.t
	user := f.user()
	a := f.nativeApproval()
	a.approve(a.ticket(0, true), true)
	live := a.agent
	stale := f.signed(a.ticket(2, true), "governance", "reviewer")
	idle := f.nativeAgent(user, false)
	revoked := f.nativeAgent(user, true)
	f.exec("UPDATE runtime_native_bindings SET enabled=false WHERE agent_id=$1", revoked)
	f.nativeScope(live)
	before := f.count("SELECT count(*) FROM runtime_native_bindings WHERE enabled")
	require.Equal(t, 1, before)
	var retained string
	query := "SELECT string_agg(to_jsonb(b)::text,',' ORDER BY agent_id) FROM runtime_native_bindings b WHERE agent_id IN ($1,$2)"
	require.NoError(t, f.db.QueryRow(f.ctx, query, idle, revoked).Scan(&retained))
	checkpoint := f.checkpoint()
	first := f.invoke("restore-isolate", nil, true)
	isolation := f.invoke("restore-isolate", nil, true)
	for _, shot := range []doc{first, isolation} {
		require.Equal(t, "matched", shot["source_state"])
	}
	f.begin(first, checkpoint, false)
	begin := f.begin(isolation, checkpoint, true)
	check := func() {
		t.Helper()
		require.Zero(t, f.count("SELECT count(*) FROM runtime_native_bindings WHERE enabled"))
		var after string
		require.NoError(t, f.db.QueryRow(f.ctx, query, idle, revoked).Scan(&after))
		require.Equal(t, retained, after)
		require.Equal(t, 1, f.count(`SELECT count(*) FROM work_session_scopes x JOIN work_sessions s ON x.session_id=s.id
		 JOIN runtime_native_bindings b ON s.agent_id=b.agent_id WHERE b.agent_id=$1 AND NOT b.enabled AND x.closed_at IS NOT NULL
		 AND x.native_generation=1 AND b.generation=2 AND b.native_binding=$2`, live, a.proof))
		require.Equal(t, 1, f.count("SELECT count(*) FROM work_next_admin_changes WHERE action='next-native'"))
	}
	check()
	f.finish(begin)
	check()
	p := f.inventoryPackage("129")
	require.EqualValues(t, 4, p["rows"])
	require.EqualValues(t, 4, p["retained"])
	require.Zero(t, p["active"])
	require.Zero(t, p["recovery_conflicts"])
	require.Zero(t, p["unresolved"])
	f.invoke("next-native", stale, false)
	a.approve(a.ticket(1, true), false)
	check()
	a.approve(a.ticket(2, true), true)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_next_admin_changes WHERE action='next-native' AND generation=3 AND incarnation=$1", f.incarnation))
	require.Equal(t, 1, f.count("SELECT count(*) FROM runtime_native_bindings WHERE enabled AND generation=3"))
	require.Zero(t, f.count("SELECT count(*) FROM work_session_scopes WHERE closed_at IS NULL"))
	require.Zero(t, f.inventoryPackage("129")["missing_evidence"])
}

func testNativeMissingScope(f *nextRecoveryFixture) {
	user := f.user()
	a := f.nativeAgent(user, true)
	f.rotateNativeProof(a)
	f.nativeScope(a)
	f.exec("UPDATE runtime_native_bindings SET enabled=false WHERE agent_id=$1", a)
	require.Zero(f.t, f.inventoryPackage("129")["missing_evidence"])
	f.exec("TRUNCATE runtime_native_bindings")
	require.EqualValues(f.t, 1, f.inventoryPackage("129")["missing_evidence"])
	f.exec("INSERT INTO runtime_native_bindings(agent_id,operator_id,native_binding) VALUES($1,$2,'native_binding.v1.'||repeat('a',64))", a, user)
	require.EqualValues(f.t, 1, f.inventoryPackage("129")["missing_evidence"])
	source := f.checkpoint()
	isolation := f.invoke("restore-isolate", nil, true)
	f.begin(isolation, source, true)
	f.invoke("restore-proof-sync", nil, true)
	f.invoke("restore-check", nil, false)
	f.status("blocked", false)
}

func (f *nextRecoveryFixture) nativeTarget() string {
	f.t.Helper()
	owner := f.user()
	parent := f.nativeAgent(owner, false)
	target := f.nativeAgent(owner, true)
	f.exec("INSERT INTO runtime_delegation_policy(deployment_id,mode) VALUES ('recovery-native','on'),('recovery-closed','disabled')")
	f.exec("INSERT INTO runtime_delegation_pilots(deployment_id,user_id) VALUES ('recovery-native',$1)", owner)
	f.exec(`INSERT INTO runtime_delegation_targets(deployment_id,parent_agent_id,target_agent_id,operator_id,readonly_verified,native_generation)
		VALUES ('recovery-native',$1,$2,$3,true,1), ('recovery-closed',$1,$2,$3,false,NULL)`, parent, target, owner)
	return target
}

func testNativeMissingTarget(f *nextRecoveryFixture) {
	t := f.t
	target := f.nativeTarget()
	f.exec("UPDATE runtime_native_bindings SET enabled=false WHERE agent_id=$1", target)
	require.Zero(t, f.inventoryPackage("134")["missing_evidence"])
	f.exec("TRUNCATE runtime_native_bindings")
	require.EqualValues(t, 1, f.inventoryPackage("134")["missing_evidence"])
	source := f.checkpoint()
	isolation := f.invoke("restore-isolate", nil, true)
	f.begin(isolation, source, true)
	f.invoke("restore-proof-sync", nil, true)
	f.invoke("restore-check", nil, false)
	f.status("blocked", false)
}

func testNativeDelegationRecovery(f *nextRecoveryFixture) {
	t := f.t
	target := f.nativeTarget()
	p := f.inventoryPackage("134")
	require.EqualValues(t, 5, p["rows"])
	require.EqualValues(t, 3, p["active"])
	require.EqualValues(t, 2, p["retained"])
	require.EqualValues(t, 3, p["recovery_conflicts"])
	require.Zero(t, p["unresolved"])
	require.Zero(t, p["missing_evidence"])
	checkpoint := f.checkpoint()
	isolation := f.invoke("restore-isolate", nil, true)
	begin := f.begin(isolation, checkpoint, true)
	check := func() {
		t.Helper()
		require.Equal(t, 1, f.count("SELECT count(*) FROM runtime_delegation_policy WHERE mode='finishing' AND generation=2"))
		require.Equal(t, 1, f.count("SELECT count(*) FROM runtime_delegation_policy WHERE mode='disabled' AND generation=1"))
		require.Equal(t, 1, f.count("SELECT count(*) FROM runtime_delegation_pilots WHERE NOT enabled AND generation=2"))
		require.Equal(t, 1, f.count("SELECT count(*) FROM runtime_delegation_targets WHERE NOT readonly_verified AND native_generation=1 AND generation=2"))
		require.Equal(t, 1, f.count("SELECT count(*) FROM runtime_delegation_targets WHERE NOT readonly_verified AND native_generation IS NULL AND generation=1"))
		require.Zero(t, f.count("SELECT count(*) FROM runtime_native_bindings WHERE enabled"))
	}
	check()
	f.finish(begin)
	check()
	p = f.inventoryPackage("134")
	require.EqualValues(t, 5, p["rows"])
	require.EqualValues(t, 5, p["retained"])
	require.Zero(t, p["active"])
	require.Zero(t, p["recovery_conflicts"])
	require.Zero(t, p["missing_evidence"])
	f.exec("UPDATE runtime_native_bindings SET enabled=true WHERE agent_id=$1", target)
	_, err := f.db.Exec(f.ctx, "UPDATE runtime_delegation_targets SET readonly_verified=true WHERE native_generation=1")
	require.Error(t, err)
	require.Zero(t, f.count("SELECT count(*) FROM runtime_delegation_targets WHERE readonly_verified"))
	f.exec("UPDATE runtime_delegation_targets SET readonly_verified=true,native_generation=3 WHERE native_generation=1")
	require.Equal(t, 1, f.count("SELECT count(*) FROM runtime_delegation_targets WHERE readonly_verified AND native_generation=3 AND generation=3"))
}
