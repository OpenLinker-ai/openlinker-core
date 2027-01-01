package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (f *nextRecoveryFixture) delegationApproval(claim doc) doc {
	ref := uuid.NewString()
	receipt := f.signed(f.statement("delegation-stopped", ref, claim), "recovery", "reviewer")
	raw := encoded(f.t, receipt)
	require.NoError(f.t, os.WriteFile(filepath.Join(f.root, "delegation-stopped-"+ref+".json"), raw, 0600))
	return f.statement("next-delegation-stop", ref, doc{"receipt_sha256": checksum(raw)})
}

func (f *nextRecoveryFixture) testDelegationDuplicate(bin string) {
	t := f.t
	done := f.delegationWorker(bin, "double")
	first := f.delegationReceipt()
	f.approve(f.delegationApproval(first), true)
	second := f.delegationReceipt()
	require.NotEqual(t, first["work_ref"], second["work_ref"])
	for _, key := range []string{"receipt_ref", "termination_sha256"} {
		t.Run(key, func(t *testing.T) {
			fresh := f.delegationReceipt()
			fresh["attempts"].([]doc)[0][key] = first["attempts"].([]doc)[0][key]
			require.Equal(t, "evidence_rejected", f.approve(f.delegationApproval(fresh), false)["error"])
			require.Equal(t, 1, f.count("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
		})
	}
	f.approve(f.delegationApproval(second), true)
	require.Zero(t, f.inventoryPackage("135")["unknown"])
	done()
}

func (f *nextRecoveryFixture) testDelegationPostLock(bin string, replace bool) {
	t := f.t
	done := f.delegationWorker(bin, "slot")
	scope := f.delegationReceipt()
	gate, err := f.db.Begin(t.Context())
	require.NoError(t, err)
	defer gate.Rollback(context.Background())
	var owner int
	require.NoError(t, gate.QueryRow(t.Context(), "SELECT pg_backend_pid() FROM runtime_delegation_capacity WHERE work_ref=$1 FOR UPDATE", scope["work_ref"]).Scan(&owner))
	s := f.delegationApproval(scope)
	issued, err := time.Parse(time.RFC3339Nano, s["issued_at"].(string))
	require.NoError(t, err)
	deadline := issued.Add(2800 * time.Millisecond)
	if !replace {
		s["expires_at"] = deadline.Format(time.RFC3339Nano)
	}
	raw := encoded(t, f.signed(s, "governance", "reviewer"))
	rejected := make(chan string, 1)
	go func() { _, diagnostic, _ := f.call("next-delegation-stop", raw); rejected <- diagnostic }()
	require.Eventually(t, func() bool {
		return f.count("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid)) AND application_name='openlinker-work-admin'", owner) == 1
	}, 2300*time.Millisecond, 15*time.Millisecond)
	if replace {
		require.NoError(t, os.WriteFile(filepath.Join(f.root, "delegation-stopped-"+s["case_ref"].(string)+".json"), []byte("{}"), 0600))
	} else {
		require.Eventually(t, func() bool { return f.count("SELECT count(*) WHERE clock_timestamp()>=$1", deadline) == 1 }, 3*time.Second, 30*time.Millisecond)
	}
	require.NoError(t, gate.Rollback(t.Context()))
	require.Contains(t, <-rejected, "evidence_rejected")
	require.Equal(t, 1, f.count("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
	f.approve(f.delegationApproval(scope), true)
	done()
}
