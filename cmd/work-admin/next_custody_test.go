package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNextRecoveryChecksPostgres(t *testing.T) {
	nextRecoverySuite(t, map[string]func(*nextRecoveryFixture){
		"tracking": testInventoryTracking,
		"budget":   testInventoryBudget,
		"proof":    testInventoryProofLoss,
		"custody":  testInventoryCustody,
	})
}

func (f *nextRecoveryFixture) group() (string, string, string) {
	f.t.Helper()
	item := f.item(f.user(), "working")
	lead := f.term(item, f.user(), "L")
	policy, group := uuid.NewString(), uuid.NewString()
	f.exec("INSERT INTO public.work_check_policies(id,item_id,required,fingerprint,settings) VALUES ($1,$2,false,'private-raw','{}')", policy, item)
	f.exec("INSERT INTO public.work_check_groups(id,item_id,required,policy_ref,lead_term) VALUES ($1,$2,false,$3,$4)", group, item, policy, lead)
	return group, item, policy
}

func testInventoryTracking(f *nextRecoveryFixture) {
	t := f.t
	f.staffed()
	group, _, _ := f.group()
	f.exec("UPDATE public.work_next_policies SET mode='on' WHERE feature IN ('desk','tracking')")
	pkg := f.inventoryPackage("125")
	require.Positive(t, pkg["unresolved"])
	require.Zero(t, pkg["missing_evidence"])
	f.approve(f.change("tracking", "finishing"), true)
	f.approve(f.change("tracking", "disabled"), false)
	f.exec("UPDATE public.work_check_groups SET ended_at=clock_timestamp(),end_reason='closed' WHERE id=$1", group)
	require.Zero(t, f.inventoryPackage("125")["unresolved"])
	f.approve(f.change("tracking", "disabled"), true)
}

func testInventoryBudget(f *nextRecoveryFixture) {
	t := f.t
	g, i, p := f.group()
	f.exec(`INSERT INTO public.work_regression_budgets(group_id,item_id,policy_ref,budget_key,vector_digest,configuration,checkouts)
	 VALUES($1,$2,$3,'private-raw','private-raw','private-raw','[]')`, g, i, p)
	require.Zero(t, f.inventoryPackage("126")["unresolved"])
	for _, change := range []string{"reserved=1,last_seq=1", "reserved=0,used=1,last_seq=1", "used=0,last_seq=3"} {
		f.exec("UPDATE public.work_regression_budgets SET "+change+" WHERE group_id=$1", g)
		require.Positive(t, f.inventoryPackage("126")["missing_evidence"])
	}
	f.exec("UPDATE public.work_regression_budgets SET last_seq=0 WHERE group_id=$1", g)
	require.Zero(t, f.inventoryPackage("126")["missing_evidence"])
}

func testInventoryProofLoss(f *nextRecoveryFixture) {
	t := f.t
	f.exec("INSERT INTO public.work_proof_guards(scope_id) VALUES ('external:synthetic')")
	f.exec("INSERT INTO public.work_proof_sources(scope_id,external,gaps) VALUES('external:synthetic',true,true)")
	f.exec(`INSERT INTO public.work_proof_losses(scope_id,source_generation,seq,reason,effective_at,confirmed_at)
	 VALUES('external:synthetic',1,1,'proof_error',clock_timestamp()-interval '1 second',clock_timestamp())`)
	require.Positive(t, f.inventoryPackage("127")["unresolved"])
	f.exec("UPDATE public.work_proof_losses SET applied_at=clock_timestamp()")
	f.exec("UPDATE public.work_proof_sources SET covered_through=statement_timestamp(),last_observed_at=statement_timestamp(),gaps=false,contiguous_seq=1")
	require.Zero(t, f.inventoryPackage("127")["unresolved"])
}

func testInventoryCustody(f *nextRecoveryFixture) {
	t := f.t
	ref, provider := uuid.NewString(), uuid.NewString()
	key, authority := "private-raw-key", "private-raw-control"
	f.exec(`INSERT INTO public.work_regression_custody(business_key,provider_ref,authority_ref,escalated_at,detached_at)
	 VALUES($1,$2,$3,clock_timestamp(),clock_timestamp())`, key, provider, authority)
	before := f.inventoryPackage("126")
	require.EqualValues(t, 1, before["unknown"])
	require.EqualValues(t, 1, before["unresolved"])
	scope := doc{"business_key_sha256": checksum([]byte(key)), "provider_sha256": checksum([]byte(provider)),
		"authority_sha256": checksum([]byte(authority)), "remote_sha256": nil}
	received := f.statement("custody-received", ref, scope)
	proof := f.signed(received, "recovery", "reviewer")
	file := filepath.Join(f.root, "custody-received-"+ref+".json")
	register := func(proof doc) doc {
		return f.statement("next-custody", ref, doc{"receipt_sha256": checksum(encoded(t, proof))})
	}
	s := register(proof)
	f.approve(s, false)
	invalid := f.signed(received, "governance", "reviewer")
	require.NoError(t, os.WriteFile(file, encoded(t, invalid), 0600))
	f.approve(register(invalid), false)
	bad := copyDoc(received)
	bad["issued_at"] = time.Now().UTC().Add(-time.Hour * 2).Format(time.RFC3339Nano)
	stale := f.signed(bad, "recovery", "reviewer")
	require.NoError(t, os.WriteFile(file, encoded(t, stale), 0600))
	f.approve(register(stale), false)
	require.NoError(t, os.WriteFile(file, encoded(t, proof), 0600))
	f.exec("UPDATE public.work_regression_custody SET authority_ref='different'")
	f.approve(s, false)
	f.exec("UPDATE public.work_regression_custody SET authority_ref=$1", authority)
	result := f.approve(s, true)
	require.Equal(t, "received", result["outcome"])
	require.NotContains(t, string(encoded(t, result)), ref)
	require.Equal(t, 1, f.count("SELECT count(*) FROM public.work_regression_custody WHERE receipt_ref=$1 AND cleared_at IS NULL", ref))
	f.approve(s, false)
	pkg := f.inventoryPackage("126")
	require.EqualValues(t, 1, pkg["unresolved"])
	require.Zero(t, pkg["missing_evidence"])
	require.Zero(t, pkg["recovery_conflicts"])
	require.NoError(t, os.Rename(file, file+".absent"))
	f.invoke("inventory", nil, false)
	f.invoke("restore-checkpoint", nil, false)
	require.NoError(t, os.Rename(file+".absent", file))
	require.NoError(t, os.WriteFile(file, encoded(t, invalid), 0600))
	f.invoke("inventory", nil, false)
	require.NoError(t, os.WriteFile(file, encoded(t, proof), 0600))
	f.exec("UPDATE public.work_regression_custody SET authority_ref='changed'")
	f.invoke("inventory", nil, false)
	f.exec("UPDATE public.work_regression_custody SET authority_ref=$1,remote_ref='remote-discovered-later'", authority)
	require.EqualValues(t, 1, f.inventoryPackage("126")["unresolved"])
	f.exec("UPDATE public.work_regression_custody SET cleared_at=clock_timestamp() WHERE receipt_ref=$1", ref)
	require.Zero(t, f.inventoryPackage("126")["unresolved"])
}
