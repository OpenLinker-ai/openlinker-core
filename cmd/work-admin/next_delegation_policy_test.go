package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

type delegationAdmission struct {
	*nextRecoveryFixture
	owner, parent, target string
}

func TestNextDelegationPolicyPostgres(t *testing.T) {
	nextRecoverySuite(t, map[string]func(*nextRecoveryFixture){
		"lifecycle": testDelegationPolicyLifecycle,
		"malformed": testDelegationPolicyMalformed,
		"pilot":     testDelegationPolicyPilot,
		"target":    testDelegationPolicyTarget,
		"unready":   testDelegationPolicyUnready,
		"draining":  testDelegationPolicyDraining,
		"race":      testDelegationPolicyRace,
		"evidence":  testDelegationPolicyEvidence,
		"reopen":    testDelegationPolicyReopen,
	})
}

func (f *nextRecoveryFixture) delegationAdmission() delegationAdmission {
	f.t.Helper()
	f.staffed()
	owner := f.user()
	return delegationAdmission{f, owner, f.nativeAgent(owner, false), f.nativeAgent(owner, true)}
}

func (d delegationAdmission) ticket(scope, change doc) doc {
	scope = copyDoc(scope)
	for k, v := range change {
		scope[k] = v
	}
	return d.statement("next-delegation", uuid.NewString(), scope)
}

func (d delegationAdmission) policy(generation int, mode string, change doc) doc {
	return d.ticket(doc{"kind": "policy", "mode": mode, "generation": generation, "max_parallel": 4, "global_slots": 8,
		"user_slots": 6, "global_cost": 100, "user_cost": 50, "parent_cost": 20}, change)
}

func (d delegationAdmission) pilot(generation int, enabled bool, change doc) doc {
	return d.ticket(doc{"kind": "pilot", "user_id": d.owner, "epoch": d.count("SELECT coalesce((SELECT epoch FROM work_accounts WHERE user_id=$1),0)", d.owner),
		"generation": generation, "enabled": enabled, "max_parallel": 2}, change)
}

func (d delegationAdmission) goal(generation int, enabled bool, change doc) doc {
	return d.ticket(doc{"kind": "target", "parent_agent_id": d.parent, "target_agent_id": d.target, "operator_id": d.owner,
		"native_generation": 1, "cost_units": 3, "generation": generation, "enabled": enabled}, change)
}

func (d delegationAdmission) rejects(ticket doc, code string) {
	d.t.Helper()
	require.Equal(d.t, code, d.approve(ticket, false)["error"])
}

func (d delegationAdmission) records() int {
	return d.count("SELECT count(*) FROM work_next_admin_changes WHERE action='next-delegation'")
}

func (d delegationAdmission) open() {
	d.t.Helper()
	d.approve(d.policy(0, "on", nil), true)
	d.approve(d.pilot(0, true, nil), true)
	d.approve(d.goal(0, true, nil), true)
}

func testDelegationPolicyLifecycle(f *nextRecoveryFixture) {
	t, d := f.t, f.delegationAdmission()
	d.rejects(d.pilot(0, true, nil), "mode_rejected")
	d.rejects(d.goal(0, true, nil), "mode_rejected")
	d.rejects(d.policy(0, "finishing", nil), "mode_rejected")
	first := d.policy(0, "on", nil)
	d.invoke("next-delegation", d.signed(first, "recovery", "reviewer"), false)
	d.invoke("next-delegation", d.signed(first, "governance"), false)
	d.invoke("next-delegation", d.signed(first, "governance", "governance"), false)
	require.Zero(t, d.count("SELECT count(*) FROM runtime_delegation_policy"))
	got := d.approve(first, true)
	require.Equal(t, "on", got["mode"])
	require.EqualValues(t, 1, got["generation"])
	d.approve(first, false)
	require.Equal(t, 1, d.count(`SELECT count(*) FROM runtime_delegation_policy WHERE deployment_id=$1 AND mode='on' AND max_parallel=4
		AND global_slots=8 AND user_slots=6 AND global_cost=100 AND user_cost=50 AND parent_cost=20 AND generation=1`, d.deployment))
	d.rejects(d.policy(1, "on", nil), "mode_rejected")
	d.rejects(d.policy(0, "on", doc{"user_cost": 49}), "old_generation")
	d.approve(d.policy(1, "on", doc{"user_cost": 49}), true)
	pilot := d.approve(d.pilot(0, true, nil), true)
	require.Equal(t, true, pilot["enabled"])
	target := d.approve(d.goal(0, true, nil), true)
	require.Equal(t, true, target["enabled"])
	require.Equal(t, 1, d.count(`SELECT count(*) FROM runtime_delegation_targets WHERE deployment_id=$1 AND parent_agent_id=$2 AND target_agent_id=$3
		AND operator_id=$4 AND readonly_verified AND native_generation=1 AND cost_units=3 AND generation=1`, d.deployment, d.parent, d.target, d.owner))
	require.Equal(t, 4, d.records())
	d.approve(d.goal(1, false, nil), true)
	d.approve(d.pilot(1, false, nil), true)
	d.approve(d.policy(2, "finishing", doc{"user_cost": 49}), true)
	d.approve(d.policy(3, "disabled", doc{"user_cost": 49}), true)
	d.rejects(d.policy(4, "finishing", doc{"user_cost": 49}), "mode_rejected")
	d.approve(d.policy(4, "on", nil), true)
	require.Equal(t, 9, d.records())
	require.Zero(t, d.inventoryPackage("134")["missing_evidence"])
}

func testDelegationPolicyMalformed(f *nextRecoveryFixture) {
	t, d := f.t, f.delegationAdmission()
	for _, change := range []doc{{"kind": "other"}, {"kind": nil}, {"mode": "ready"}, {"generation": -1}, {"generation": "0"}, {"extra": 1},
		{"max_parallel": 0}, {"max_parallel": 5}, {"global_slots": 501}, {"user_slots": 0}, {"user_slots": 9},
		{"global_cost": 0}, {"user_cost": 101}, {"parent_cost": 51}, {"user_cost": nil}} {
		d.rejects(d.policy(0, "on", change), "invalid_input")
	}
	d.approve(d.policy(0, "on", doc{"parent_cost": 1.5}), false)
	require.Zero(t, d.count("SELECT count(*) FROM runtime_delegation_policy"))
	d.approve(d.policy(0, "on", nil), true)
	for _, change := range []doc{{"user_id": "person"}, {"enabled": "true"}, {"max_parallel": 5}, {"epoch": -1}, {"extra": true}, {"mode": "on"}} {
		d.rejects(d.pilot(0, true, change), "invalid_input")
	}
	for _, change := range []doc{{"target_agent_id": d.parent}, {"operator_id": ""}, {"native_generation": 0}, {"cost_units": 0},
		{"cost_units": 1000000001}, {"enabled": 1}, {"native_binding": "native_binding.v1." + strings.Repeat("b", 64)}} {
		d.rejects(d.goal(0, true, change), "invalid_input")
	}
	require.Zero(t, d.count("SELECT (SELECT count(*) FROM runtime_delegation_pilots)+(SELECT count(*) FROM runtime_delegation_targets)"))
	require.Equal(t, 1, d.records())
}

func testDelegationPolicyPilot(f *nextRecoveryFixture) {
	d := f.delegationAdmission()
	d.approve(d.policy(0, "on", nil), true)
	d.rejects(d.pilot(0, false, nil), "mode_rejected")
	d.rejects(d.pilot(0, true, doc{"user_id": uuid.NewString()}), "mode_rejected")
	d.rejects(d.pilot(0, true, doc{"epoch": 77}), "old_generation")
	d.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", d.owner)
	d.rejects(d.pilot(0, true, nil), "mode_rejected")
	d.exec("UPDATE users SET disabled_at=NULL WHERE id=$1", d.owner)
	d.approve(d.pilot(0, true, nil), true)
	d.rejects(d.pilot(1, true, nil), "mode_rejected")
	d.rejects(d.pilot(1, false, doc{"max_parallel": 1}), "mode_rejected")
	d.approve(d.pilot(1, true, doc{"max_parallel": 1}), true)
	d.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", d.owner)
	d.approve(d.pilot(2, false, doc{"max_parallel": 1}), true)
	d.rejects(d.pilot(3, true, nil), "mode_rejected")
	require.Equal(d.t, 1, d.count("SELECT count(*) FROM runtime_delegation_pilots WHERE NOT enabled AND generation=3 AND max_parallel=1"))
}

func testDelegationPolicyTarget(f *nextRecoveryFixture) {
	d := f.delegationAdmission()
	d.approve(d.policy(0, "on", nil), true)
	other := d.user()
	foreign := d.nativeAgent(other, true)
	d.rejects(d.goal(0, false, nil), "mode_rejected")
	d.rejects(d.goal(0, true, doc{"native_generation": 2}), "mode_rejected")
	d.rejects(d.goal(0, true, doc{"operator_id": other}), "mode_rejected")
	d.rejects(d.goal(0, true, doc{"target_agent_id": foreign}), "mode_rejected")
	d.rejects(d.goal(0, true, doc{"parent_agent_id": uuid.NewString()}), "mode_rejected")
	d.exec("UPDATE agents SET lifecycle_status='disabled' WHERE id=$1", d.target)
	d.rejects(d.goal(0, true, nil), "mode_rejected")
	d.exec("UPDATE agents SET lifecycle_status='active' WHERE id=$1", d.target)
	d.exec("UPDATE agents SET lifecycle_status='disabled' WHERE id=$1", d.parent)
	d.rejects(d.goal(0, true, nil), "mode_rejected")
	d.exec("UPDATE agents SET lifecycle_status='active' WHERE id=$1", d.parent)
	d.approve(d.goal(0, true, doc{"target_agent_id": foreign, "operator_id": other}), true)
	d.approve(d.goal(0, true, nil), true)
	d.exec("UPDATE runtime_native_bindings SET enabled=false WHERE agent_id=$1", d.target)
	d.exec("UPDATE runtime_native_bindings SET enabled=true WHERE agent_id=$1", d.target)
	d.rejects(d.goal(1, true, doc{"cost_units": 4}), "mode_rejected")
	d.approve(d.goal(1, true, doc{"native_generation": 3}), true)
	d.rejects(d.goal(2, false, nil), "mode_rejected")
	d.rejects(d.goal(2, false, doc{"native_generation": 3, "cost_units": 9}), "mode_rejected")
	d.exec("UPDATE agents SET lifecycle_status='disabled' WHERE id=$1", d.target)
	d.approve(d.goal(2, false, doc{"native_generation": 3}), true)
	d.exec("UPDATE agents SET lifecycle_status='active' WHERE id=$1", d.target)
	for d.count("SELECT count(*) FROM runtime_delegation_targets WHERE readonly_verified") < 32 {
		d.exec(`INSERT INTO runtime_delegation_targets(deployment_id,parent_agent_id,target_agent_id,operator_id,readonly_verified,native_generation)
			VALUES($1,$2,$3,$4,true,1)`, d.deployment, d.parent, d.nativeAgent(d.owner, true), d.owner)
	}
	d.rejects(d.goal(3, true, doc{"native_generation": 3}), "mode_rejected")
	require.Equal(d.t, 1, d.count("SELECT count(*) FROM runtime_delegation_targets WHERE target_agent_id=$1 AND NOT readonly_verified AND generation=3", d.target))
}

func testDelegationPolicyUnready(f *nextRecoveryFixture) {
	d := f.delegationAdmission()
	d.exec("UPDATE work_next_instances SET heartbeat_at=clock_timestamp()-interval '50 minutes'")
	d.rejects(d.policy(0, "on", nil), "mode_rejected")
	d.exec("UPDATE work_next_instances SET heartbeat_at=clock_timestamp()")
	d.open()
	d.invoke("mode", doc{"mode": "drain"}, true)
	d.rejects(d.policy(1, "on", doc{"user_cost": 9, "parent_cost": 9}), "mode_rejected")
	d.rejects(d.pilot(1, true, doc{"max_parallel": 1}), "mode_rejected")
	d.rejects(d.goal(1, true, doc{"cost_units": 1}), "mode_rejected")
	d.approve(d.goal(1, false, nil), true)
	d.approve(d.pilot(1, false, nil), true)
	d.approve(d.policy(1, "disabled", nil), true)
}

func (d delegationAdmission) preview() {
	d.t.Helper()
	d.exec(`INSERT INTO runtime_delegation_authorizations(preview_ref,deployment_id,incarnation,control_epoch,actor_id,token_version,account_epoch,
		policy_generation,pilot_generation,parent_agent_id,parent_operator_id,launch_intent,plan_hash,launch_hash,machine_hash,min_parallel,max_parallel,
		slot_count,cost_cap,issued_at,expires_at,start_by,finish_by,state)
		SELECT gen_random_uuid(),$1,m.incarnation,m.control_epoch,$2,0,0,1,1,$3,$2,gen_random_uuid(),h,h,h,1,2,2,6,t,t+interval '4 minutes',
		t+interval '5 minutes',t+interval '1 hour','previewed' FROM work_mode m CROSS JOIN (SELECT decode(repeat('ab',32),'hex') h,clock_timestamp() t) x`,
		d.deployment, d.owner, d.parent)
}

func testDelegationPolicyDraining(f *nextRecoveryFixture) {
	d := f.delegationAdmission()
	d.open()
	d.preview()
	d.rejects(d.policy(1, "disabled", nil), "drain_incomplete")
	d.approve(d.policy(1, "finishing", nil), true)
	d.rejects(d.policy(2, "disabled", nil), "drain_incomplete")
	require.Equal(d.t, 1, d.count("SELECT count(*) FROM runtime_delegation_policy WHERE mode='finishing' AND generation=2"))
}

func testDelegationPolicyRace(f *nextRecoveryFixture) {
	d := f.delegationAdmission()
	for _, build := range []func() doc{
		func() doc { return d.policy(0, "on", nil) },
		func() doc { return d.pilot(0, true, nil) },
		func() doc { return d.goal(0, true, nil) },
	} {
		votes := [2][]byte{}
		for i := range votes {
			votes[i] = encoded(d.t, d.signed(build(), "governance", "reviewer"))
		}
		d.compete(2, "next-delegation", votes, "old_generation")
	}
	require.Equal(d.t, 3, d.records())
}

func testDelegationPolicyEvidence(f *nextRecoveryFixture) {
	t, d := f.t, f.delegationAdmission()
	d.approve(d.policy(0, "on", nil), true)
	d.approve(d.pilot(0, true, nil), true)
	claim := d.goal(0, true, nil)
	response := d.approve(claim, true)
	file := filepath.Join(d.root, "next-change-"+claim["case_ref"].(string)+".json")
	raw, err := os.ReadFile(file)
	require.NoError(t, err)
	for _, secret := range []string{d.owner, d.parent, d.target, d.deployment, d.secret} {
		require.NotContains(t, string(raw), secret)
		require.NotContains(t, string(encoded(t, response)), secret)
	}
	require.NoError(t, os.Remove(file))
	d.invoke("inventory", nil, false)
	d.approve(d.goal(1, false, nil), false)
	require.NoError(t, os.WriteFile(file, raw, 0600))
	d.approve(d.goal(1, false, nil), true)
	d.invoke("inventory", nil, true)
}

func testDelegationPolicyReopen(f *nextRecoveryFixture) {
	t, d := f.t, f.delegationAdmission()
	d.open()
	stale := d.signed(d.policy(2, "on", nil), "governance", "reviewer")
	d.exec("DELETE FROM work_next_instances")
	checkpoint := d.checkpoint()
	begin := d.begin(d.invoke("restore-isolate", nil, true), checkpoint, true)
	d.rejects(d.policy(2, "on", nil), "unverified")
	d.finish(begin)
	d.invoke("next-delegation", stale, false)
	d.rejects(d.policy(2, "on", nil), "mode_rejected")
	d.invoke("mode", doc{"mode": "on"}, true)
	d.staffed()
	d.approve(d.policy(2, "on", nil), true)
	d.approve(d.pilot(2, true, nil), true)
	d.rejects(d.goal(2, true, nil), "mode_rejected")
	native := "native_binding.v1." + strings.Repeat("b", 64)
	d.approve(d.statement("next-native", uuid.NewString(), doc{"agent_id": d.target, "operator_id": d.owner, "native_binding": native, "generation": 2, "enabled": true}), true)
	d.approve(d.goal(2, true, doc{"native_generation": 3}), true)
	require.Equal(t, 1, d.count(`SELECT count(*) FROM runtime_delegation_policy p JOIN runtime_delegation_pilots m USING(deployment_id)
		JOIN runtime_delegation_targets x USING(deployment_id) JOIN runtime_native_bindings b ON b.agent_id=x.target_agent_id AND b.generation=x.native_generation
		WHERE p.mode='on' AND m.enabled AND x.readonly_verified AND b.enabled AND p.generation=3 AND m.generation=3 AND x.generation=3`))
}
