package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (f *nextRecoveryFixture) delegationReceipt() doc {
	t := f.t
	t.Helper()
	var work, parent, parentAttempt, child, terminal string
	require.NoError(t, f.db.QueryRow(f.ctx, `SELECT c.work_ref,c.parent_run_id,c.parent_attempt_id,c.child_run_id,coalesce(r.terminal_event_id,gen_random_uuid())
   FROM runtime_delegation_capacity c JOIN runs r ON r.id=c.child_run_id WHERE c.active`).Scan(&work, &parent, &parentAttempt, &child, &terminal))
	rows, err := f.db.Query(f.ctx, `SELECT id,node_id,runtime_session_id,lease_id,runtime_worker_id,fencing_token
  FROM run_attempts WHERE run_id=$1 AND accepted_at IS NOT NULL ORDER BY offer_no`, child)
	require.NoError(t, err)
	defer rows.Close()
	var attempts []doc
	for rows.Next() {
		var id, node, session, lease, worker string
		var fence int64
		require.NoError(t, rows.Scan(&id, &node, &session, &lease, &worker, &fence))
		receipt := uuid.NewString()
		attempts = append(attempts, doc{"attempt_id": id, "node_id": node, "runtime_session_id": session, "lease_id": lease, "worker_sha256": checksum([]byte(worker)), "fencing_token": fence, "receipt_ref": receipt, "termination_sha256": checksum([]byte("isolated-control-" + receipt))})
	}
	require.NoError(t, rows.Err())
	require.NotEmpty(t, attempts)
	var now time.Time
	require.NoError(t, f.db.QueryRow(f.ctx, "SELECT clock_timestamp()").Scan(&now))
	return doc{"work_ref": work, "parent_run_id": parent, "parent_attempt_id": parentAttempt, "child_run_id": child, "terminal_event_id": terminal, "observed_at": now.UTC().Format(time.RFC3339Nano), "state": "stopped", "attempts": attempts}
}

func (f *nextRecoveryFixture) testDelegationCertificate(bin, scene string) {
	t := f.t
	t.Helper()
	done := f.delegationWorker(bin, scene)
	scope := f.delegationReceipt()
	work := scope["work_ref"].(string)
	id := uuid.NewString()
	receiptFile := filepath.Join(f.root, "delegation-stopped-"+id+".json")
	auditFile := filepath.Join(f.root, "delegation-cleared-"+work+".json")
	approval := func(physical doc, first, reviewer string) doc {
		t.Helper()
		receipt := f.signed(physical, first, reviewer)
		require.NoError(t, os.WriteFile(receiptFile, encoded(t, receipt), 0600))
		return f.statement("next-delegation-stop", id, doc{"receipt_sha256": checksum(encoded(t, receipt))})
	}
	physical := f.statement("delegation-stopped", id, scope)
	signed := approval(physical, "recovery", "reviewer")
	if scene == "running" {
		require.Equal(t, "evidence_rejected", f.approve(signed, false)["error"])
		require.Equal(t, 1, f.count("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
		return
	}
	inventory := f.inventoryPackage("135")
	require.Positive(t, inventory["unknown"])
	require.Positive(t, inventory["unresolved"])
	if scene == "single" {
		require.Len(t, scope["attempts"], 2)
	} else {
		require.Len(t, scope["attempts"], 1)
	}
	for _, key := range []string{"work_ref", "parent_run_id", "parent_attempt_id", "child_run_id", "terminal_event_id", "state", "observed_at", "attempt_id", "node_id", "runtime_session_id", "lease_id", "worker_sha256", "fencing_token", "receipt_ref", "termination_sha256", "attempts", "bypass"} {
		t.Run(key, func(t *testing.T) {
			bad := copyDoc(scope)
			list := append([]doc{}, scope["attempts"].([]doc)...)
			list[0] = copyDoc(list[0])
			bad["attempts"] = list
			switch key {
			case "state":
				bad[key] = "unconfirmed"
			case "observed_at":
				bad[key] = time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)
			case "attempts":
				bad[key] = list[1:]
			case "attempt_id", "node_id", "runtime_session_id", "lease_id":
				list[0][key] = uuid.NewString()
			case "fencing_token":
				list[0][key] = list[0][key].(int64) + 1
			case "worker_sha256":
				list[0][key] = checksum([]byte("wrong-worker"))
			case "receipt_ref", "termination_sha256":
				list[0][key] = ""
			default:
				bad[key] = uuid.NewString()
			}
			a := approval(f.statement("delegation-stopped", id, bad), "recovery", "reviewer")
			require.Equal(t, "evidence_rejected", f.approve(a, false)["error"])
		})
	}
	for _, key := range []string{"mode_epoch", "incarnation", "deployment", "case_ref", "expires_at"} {
		v := copyDoc(physical)
		switch key {
		case "mode_epoch", "incarnation":
			v[key] = int64(9999999)
		case "expires_at":
			v[key] = time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)
		default:
			v[key] = uuid.NewString()
		}
		f.approve(approval(v, "recovery", "reviewer"), false)
	}
	f.approve(approval(physical, "governance", "reviewer"), false)
	f.approve(approval(physical, "recovery", "reviewer2"), false)
	signed = approval(physical, "recovery", "reviewer")
	f.invoke("next-delegation-stop", f.signed(signed, "recovery", "reviewer"), false)
	f.invoke("next-delegation-stop", f.signed(signed, "governance", "recovery"), false)
	require.Equal(t, 1, f.count("SELECT count(*) FROM runtime_delegation_capacity WHERE active AND work_ref=$1", work))
	require.NoFileExists(t, auditFile)
	raw := encoded(t, f.signed(signed, "governance", "reviewer"))
	type outcome struct {
		out, stderr string
		err         error
	}
	var wg sync.WaitGroup
	results := make([]outcome, 2)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i].out, results[i].stderr, results[i].err = f.call("next-delegation-stop", raw)
		}()
	}
	wg.Wait()
	ok := 0
	for _, r := range results {
		require.NotContains(t, r.out+r.stderr, work)
		require.NotContains(t, r.out+r.stderr, id)
		require.NotContains(t, r.out+r.stderr, "private-raw")
		if r.err == nil {
			ok++
			var output doc
			require.NoError(t, json.Unmarshal([]byte(r.out), &output))
			require.Equal(t, "cleared", output["outcome"])
		} else {
			require.Contains(t, r.stderr, "evidence_rejected")
		}
	}
	require.Equal(t, 1, ok)
	require.Equal(t, 1, f.count("SELECT count(*) FROM runtime_delegation_capacity WHERE work_ref=$1 AND consumed_units=cost_units AND returned_units=0 AND NOT active AND released_at IS NOT NULL", work))
	f.approve(signed, false)
	require.Zero(t, f.inventoryPackage("135")["unknown"])
	if scene == "slot" {
		require.Equal(t, 1, f.count("SELECT count(*) FROM runtime_delegation_slots WHERE work_ref=$1 AND state='failed'", work))
		require.Equal(t, 1, f.count("SELECT count(*) FROM runs WHERE id=$1 AND error_code='STOP_UNCONFIRMED'", scope["child_run_id"]))
	} else {
		require.Equal(t, 1, f.count("SELECT count(*) FROM runs WHERE id=$1 AND status='success'", scope["child_run_id"]))
	}
	for _, file := range []string{receiptFile, auditFile} {
		original, err := os.ReadFile(file)
		require.NoError(t, err)
		require.False(t, strings.Contains(string(original), "private-raw"))
		require.NoError(t, os.Rename(file, file+".missing"))
		f.invoke("inventory", nil, false)
		f.invoke("restore-checkpoint", nil, false)
		require.NoError(t, os.Rename(file+".missing", file))
		require.NoError(t, os.WriteFile(file, []byte("{}"), 0600))
		f.invoke("inventory", nil, false)
		require.NoError(t, os.WriteFile(file, original, 0600))
		f.invoke("inventory", nil, true)
	}
	done()
}
