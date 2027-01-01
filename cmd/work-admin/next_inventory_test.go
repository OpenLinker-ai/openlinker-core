package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNextRecoveryFactsPostgres(t *testing.T) {
	nextRecoverySuite(t, map[string]func(*nextRecoveryFixture){
		"GOV":       testNextInventoryOperations,
		"members":   testNextInventoryMembers,
		"version":   testNextInventoryVersion,
		"isolation": testNextInventoryIsolation,
		"receipts":  testNextInventoryReceipts,
		"desk":      testNextInventoryDesk,
		"handover":  testNextInventoryHandover,
	})
}

func testNextInventoryDesk(f *nextRecoveryFixture) {
	t := f.t
	u := f.user()
	i := f.item(u, "open")
	f.staffed()
	f.exec("UPDATE public.work_next_policies SET mode='on' WHERE feature='desk'")
	f.exec("INSERT INTO public.work_inbox_users(user_id,epoch) VALUES ($1,1) ON CONFLICT DO NOTHING", u)
	f.exec(`INSERT INTO public.work_inbox_entries(item_id,user_id,epoch,kind,slot,term_id,source_id,available_since)
	    SELECT item_id,user_id,epoch,'fill_seat','L',id,gen_random_uuid(),clock_timestamp()
	    FROM public.work_terms WHERE item_id=$1 AND slot='O'`, i)
	require.EqualValues(t, 1, f.inventoryPackage("122")["active"])
	require.Zero(t, f.inventoryPackage("122")["unresolved"])
	require.Zero(t, f.inventoryPackage("123")["missing_evidence"])
	f.exec(`WITH t AS (SELECT clock_timestamp() AS at)
	    INSERT INTO public.work_desk_preferences(action_ref,user_id,epoch,source,source_key,version,policy,requested_until,effective_until,updated_at)
	    SELECT gen_random_uuid(),$1,1,'agent','private-raw',1,2,at+interval '1 hour',at+interval '10 minutes',at FROM t`, u)
	pkg := f.inventoryPackage("122")
	require.EqualValues(t, 1, pkg["unresolved"])
	require.NotNil(t, pkg["oldest_at"])
	f.approve(f.change("desk", "finishing"), true)
	f.approve(f.change("desk", "disabled"), false)
	f.exec("UPDATE public.work_desk_preferences SET effective_until=NULL,requested_until=NULL,version=version+1")
	f.approve(f.change("desk", "disabled"), true)
	require.Zero(t, f.inventoryPackage("122")["unresolved"])
	f.exec("DELETE FROM public.work_desk_occurrences WHERE item_id=$1", i)
	require.Positive(t, f.inventoryPackage("122")["missing_evidence"])
	f.exec("TRUNCATE public.work_preference_policy")
	require.Equal(t, "incomplete_inventory", f.invoke("inventory", nil, false)["error"])
	require.Equal(t, "incomplete_inventory", f.invoke("restore-checkpoint", nil, false)["error"])
}

func testNextInventoryHandover(f *nextRecoveryFixture) {
	t := f.t
	u := f.user()
	f.item(u, "open")
	pkg := f.inventoryPackage("124")
	require.EqualValues(t, 1, pkg["rows"])
	require.Zero(t, pkg["unresolved"])
	f.exec("DELETE FROM public.work_handover_fences WHERE user_id=$1", u)
	pkg = f.inventoryPackage("124")
	require.EqualValues(t, 1, pkg["missing_evidence"])
	require.NotNil(t, pkg["oldest_at"])
}

func (f *nextRecoveryFixture) nextTicket(user, feature, state string) string {
	f.t.Helper()
	ref := uuid.NewString()
	f.exec(`WITH t AS (SELECT clock_timestamp() AS at)
		INSERT INTO public.work_next_operations(op_ref,deployment,user_id,epoch,incarnation,intent_id,window_start,client_nonce,
		kind,feature,key_digest,fingerprint,generations,state,issued_at,admit_until,retain_until,status,result)
		SELECT $1,m.deployment,a.user_id,a.epoch,m.incarnation,replace($1::uuid::text,'-','')||repeat('a',11),t.at,gen_random_uuid(),
		$2||'.test',$2,replace($1::uuid::text,'-','')||repeat('b',11),repeat('a',43),'{"mode":1}', $4,t.at,
		t.at+interval '10 minutes',t.at+interval '2 days',CASE WHEN $4='committed' THEN 200 END,
		CASE WHEN $4='committed' THEN '{"secret":"private-raw"}'::jsonb END
		FROM public.work_mode m,public.work_accounts a,t WHERE a.user_id=$3`, ref, feature, user, state)
	return ref
}

func (f *nextRecoveryFixture) inventoryPackage(name string) doc {
	f.t.Helper()
	report := f.invoke("inventory", nil, true)["next"].(doc)
	packages := report["packages"].(doc)
	require.Contains(f.t, packages, name)
	return packages[name].(doc)
}

func testNextInventoryOperations(f *nextRecoveryFixture) {
	t := f.t
	f.staffed()
	u := f.user()
	f.exec("UPDATE public.work_next_policies SET mode='on' WHERE feature IN ('desk','tracking','push')")
	open := f.nextTicket(u, "tracking", "open")
	closed := f.nextTicket(u, "tracking", "committed")
	other := f.nextTicket(u, "push", "open")
	pkg := f.inventoryPackage("119")
	require.EqualValues(t, 2, pkg["unresolved"])
	require.EqualValues(t, 2, pkg["pending"])
	require.NotNil(t, pkg["oldest_at"])
	f.approve(f.change("tracking", "finishing"), true)
	require.Equal(t, 1, f.count("SELECT count(*) FROM public.work_next_operations WHERE op_ref=$1 AND state='closed_unused'", open))
	require.Equal(t, 1, f.count("SELECT count(*) FROM public.work_next_operations WHERE op_ref=$1 AND state='open'", other))
	require.Equal(t, 1, f.count("SELECT count(*) FROM public.work_next_operations WHERE op_ref=$1 AND state='committed'", closed))
	f.approve(f.change("tracking", "disabled"), true)
	f.exec("UPDATE public.work_next_operations SET deployment=gen_random_uuid() WHERE op_ref=$1", closed)
	pkg = f.inventoryPackage("119")
	require.Positive(t, pkg["missing_evidence"])
	f.approve(f.change("tracking", "on"), false)
	f.exec("UPDATE public.work_next_operations SET deployment=(SELECT deployment FROM public.work_mode WHERE singleton) WHERE op_ref=$1", closed)
	f.approve(f.change("desk", "finishing"), true)
	require.Zero(t, f.inventoryPackage("119")["unresolved"])
}

func testNextInventoryMembers(f *nextRecoveryFixture) {
	t := f.t
	f.staffed()
	u := f.user()
	v := f.user()
	f.exec("UPDATE public.work_next_policies SET mode='on' WHERE feature='desk'")
	f.nextTicket(u, "desk", "open")
	f.nextTicket(v, "desk", "open")
	s := f.statement("next-member", uuid.NewString(), doc{"user_id": u, "enabled": false, "generation": 0, "epoch": 1})
	f.approve(s, true)
	require.Equal(t, 1, f.count("SELECT count(*) FROM public.work_next_members WHERE user_id=$1 AND NOT enabled AND generation=1", u))
	require.Equal(t, 1, f.count("SELECT count(*) FROM public.work_next_operations WHERE user_id=$1 AND state='closed_unused'", u))
	require.Equal(t, 1, f.count("SELECT count(*) FROM public.work_next_operations WHERE user_id=$1 AND state='open'", v))
	for _, epoch := range []int{0, 2} {
		f.approve(f.statement("next-member", uuid.NewString(), doc{"user_id": u, "enabled": true, "generation": 1, "epoch": epoch}), false)
	}
	f.approve(f.statement("next-member", uuid.NewString(), doc{"user_id": u, "enabled": true, "generation": 1, "epoch": 1}), true)
	require.Zero(t, f.count("SELECT count(*) FROM public.work_next_operations WHERE user_id=$1 AND state='open'", u))
}

func testNextInventoryVersion(f *nextRecoveryFixture) {
	t := f.t
	f.exec("UPDATE public.work_next_control SET initialized=true WHERE singleton")
	f.approve(f.change("desk", "on"), false)
	instance := f.instance(2, 0)
	f.exec("UPDATE public.work_next_instances SET features=features-'desk' WHERE instance_id=$1", instance)
	f.approve(f.change("desk", "on"), false)
	f.exec("UPDATE public.work_next_instances SET features=jsonb_set(features,'{desk}','\"on\"') WHERE instance_id=$1", instance)
	other := f.instance(2, 0)
	f.exec("UPDATE public.work_next_instances SET pilot_digest='private-raw' WHERE instance_id=$1", other)
	f.approve(f.change("desk", "on"), false)
	f.exec("UPDATE public.work_next_instances SET pilot_digest=(SELECT pilot_digest FROM public.work_next_instances WHERE instance_id=$1) WHERE instance_id=$2", instance, other)
	if f.version >= 122 {
		f.approve(f.change("desk", "on"), true)
	}
	f.exec("ALTER TABLE public.work_next_policies DISABLE TRIGGER work_next_policy_change")
	f.exec("DELETE FROM public.work_next_policies WHERE feature='annotations'")
	f.exec("ALTER TABLE public.work_next_policies ENABLE TRIGGER work_next_policy_change")
	f.invoke("inventory", nil, false)
	f.invoke("mode", doc{"mode": "drain"}, true)
	f.invoke("mode", doc{"mode": "off"}, false)
	require.Equal(t, 9, f.count("SELECT count(*) FROM public.work_next_policies"))
}

func testNextInventoryIsolation(f *nextRecoveryFixture) {
	t := f.t
	u := f.user()
	f.nextTicket(u, "desk", "open")
	committed := f.nextTicket(u, "desk", "committed")
	first := f.checkpoint()
	isolation := f.invoke("restore-isolate", nil, true)
	f.begin(isolation, first, true)
	require.Zero(t, f.count("SELECT count(*) FROM public.work_next_operations WHERE state='open'"))
	report := f.invoke("restore-check", nil, true)
	reviewer := report["next"].(doc)["packages"].(doc)["119"].(doc)["reviewer"]
	require.Len(t, reviewer, 43)
	f.exec("DELETE FROM public.work_next_operations WHERE op_ref=$1", committed)
	f.invoke("restore-check", nil, false)
	f.status("blocked", false)
}

func testNextInventoryReceipts(f *nextRecoveryFixture) {
	t := f.t
	f.staffed()
	first, second := f.instance(1, time.Minute), f.instance(1, time.Minute)
	a, one := f.retirement(first)
	b, two := f.retirement(second)
	f.retireFile(a, one)
	f.approve(a, true)
	two["receipts"] = one["receipts"]
	b["scope"].(doc)["withdrawal_sha256"] = checksum(encoded(t, two))
	f.retireFile(b, two)
	f.approve(b, false)
	receipt := filepath.Join(f.root, "withdrawal-"+a["case_ref"].(string)+".json")
	require.NoError(t, os.WriteFile(receipt, []byte(strings.Repeat("x", 9)), 0600))
	f.invoke("inventory", nil, false)
	f.invoke("restore-checkpoint", nil, false)
}
