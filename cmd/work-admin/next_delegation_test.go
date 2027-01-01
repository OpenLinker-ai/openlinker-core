package main

import (
	"bufio"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNextRecoveryDelegationPostgres(t *testing.T) {
	if os.Getenv("GOVERNANCE_RECOVERY_TEST_DATABASE_URL") == "" {
		t.Skip("requires independent recovery template")
	}
	bin := filepath.Join(t.TempDir(), "runtime-fixture")
	output, err := exec.CommandContext(t.Context(), "go", "test", "-p=1", "-c", "-o", bin, "../../pkg/runtime").CombinedOutput()
	require.NoError(t, err, string(output))
	nextRecoverySuite(t, map[string]func(*nextRecoveryFixture){
		"repeat":         func(f *nextRecoveryFixture) { f.testDelegationDuplicate(bin) },
		"post_lock":      func(f *nextRecoveryFixture) { f.testDelegationPostLock(bin, false) },
		"post_lock_file": func(f *nextRecoveryFixture) { f.testDelegationPostLock(bin, true) },
		"unsigned_release": func(f *nextRecoveryFixture) {
			f.delegationWorker(bin, "slot")
			f.exec("UPDATE runtime_delegation_capacity SET active=false,released_at=clock_timestamp() WHERE active")
			require.Equal(f.t, "evidence_unavailable", f.invoke("inventory", nil, false)["error"])
			f.invoke("restore-checkpoint", nil, false)
		},
		"single": func(f *nextRecoveryFixture) { f.testDelegationCertificate(bin, "single") },
		"natural_binding": func(f *nextRecoveryFixture) {
			f.delegationWorker(bin, "natural")
			f.invoke("inventory", nil, true)
			f.exec("UPDATE runtime_delegation_capacity SET parent_attempt_id=(SELECT id FROM run_attempts WHERE run_id=child_run_id ORDER BY offer_no LIMIT 1) WHERE kind='single'")
			require.Equal(f.t, "evidence_unavailable", f.invoke("inventory", nil, false)["error"])
		},
		"ordinary": func(f *nextRecoveryFixture) {
			f.delegationWorker(bin, "ordinary")
			require.Equal(f.t, 1, f.count("SELECT count(*) FROM runtime_delegation_capacity WHERE kind='single' AND NOT active AND released_at IS NOT NULL AND consumed_units=1 AND returned_units=0"))
			require.Equal(f.t, 1, f.count("SELECT count(*) FROM run_attempts WHERE outcome='lease_expired' AND accepted_at IS NOT NULL"))
			state := f.inventoryPackage("135")
			require.Zero(f.t, state["unknown"])
			require.Positive(f.t, state["retained"])
			f.checkpoint()
			f.exec("UPDATE runtime_delegation_capacity SET parent_attempt_id=(SELECT id FROM run_attempts WHERE run_id=child_run_id ORDER BY offer_no LIMIT 1) WHERE kind='single'")
			require.Equal(f.t, "evidence_unavailable", f.invoke("inventory", nil, false)["error"])
		},
		"legacy_single": func(f *nextRecoveryFixture) {
			f.delegationWorker(bin, "legacy_single")
			receipt := f.delegationReceipt()
			require.Len(f.t, receipt["attempts"], 2)
			approval := f.delegationApproval(receipt)
			f.approve(approval, true)
			f.invoke("inventory", nil, true)
			f.approve(approval, false)
		},
		"unsigned_single": func(f *nextRecoveryFixture) {
			f.delegationWorker(bin, "single")
			f.exec("UPDATE runtime_delegation_capacity SET active=false,released_at=clock_timestamp() WHERE active AND kind='single'")
			require.Equal(f.t, "evidence_unavailable", f.invoke("inventory", nil, false)["error"])
		},
		"missing_attempt": func(f *nextRecoveryFixture) {
			f.delegationWorker(bin, "single")
			approval := f.delegationApproval(f.delegationReceipt())
			f.exec("UPDATE runtime_delegation_authorizations SET parent_attempt_id=NULL WHERE state='consumed'")
			require.Equal(f.t, "evidence_rejected", f.approve(approval, false)["error"])
			require.Equal(f.t, 1, f.count("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
		},
		"slot":    func(f *nextRecoveryFixture) { f.testDelegationCertificate(bin, "slot") },
		"running": func(f *nextRecoveryFixture) { f.testDelegationCertificate(bin, "running") },
		"cli": func(f *nextRecoveryFixture) {
			request := f.statement("next-delegation-stop", uuid.NewString(), doc{"receipt_sha256": checksum([]byte("missing"))})
			for _, input := range []doc{request, f.signed(request, "governance", "reviewer"), f.signed(request, "recovery", "reviewer")} {
				require.Equal(f.t, "evidence_rejected", f.invoke("next-delegation-stop", input, false)["error"])
			}
		},
		"orphan": func(f *nextRecoveryFixture) {
			require.NoError(f.t, os.WriteFile(filepath.Join(f.root, "delegation-cleared-"+uuid.NewString()+".json"), encoded(f.t, doc{"bypass": true}), 0600))
			require.Equal(f.t, "evidence_unavailable", f.invoke("inventory", nil, false)["error"])
		},
		"fence": func(f *nextRecoveryFixture) {
			f.delegationWorker(bin, "fence")
			require.Equal(f.t, 1, f.count("SELECT count(*) FROM runtime_delegation_waiters"))
			checkpoint := f.checkpoint()
			isolation := f.invoke("restore-isolate", nil, true)
			f.begin(isolation, checkpoint, true)
			require.Zero(f.t, f.count("SELECT count(*) FROM runtime_delegation_waiters"))
			require.Equal(f.t, 2, f.count("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
		},
	})
}

func (f *nextRecoveryFixture) delegationWorker(bin, scene string) func() {
	t := f.t
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(f.ctx), 90*time.Second)
	cmd := exec.CommandContext(ctx, bin, "-test.run=^TestRuntimeDelegationAdminFixture$", "-test.v")
	cmd.Env = append(os.Environ(), "DELEGATION_ADMIN_FIXTURE_URL="+f.dsn, "DELEGATION_ADMIN_SCENE="+scene)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	cmd.Stderr = cmd.Stdout
	require.NoError(t, cmd.Start())
	ready := make(chan struct{})
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			if scanner.Text() == "DELEGATION_READY" {
				close(ready)
			}
		}
	}()
	var clear bool
	stop := sync.OnceFunc(func() {
		defer cancel()
		if clear {
			_, _ = io.WriteString(stdin, "1")
		}
		_ = stdin.Close()
		<-drained
		if err := cmd.Wait(); err != nil {
			t.Errorf("delegation runtime fixture %s: %v", scene, err)
		}
	})
	t.Cleanup(stop)
	select {
	case <-ready:
	case <-drained:
		t.Fatal("runtime fixture stopped before preparation")
	case <-time.After(20 * time.Second):
		t.Fatal("runtime fixture did not prepare delegation records")
	}
	f.mode()
	return func() { clear = true; stop() }
}
