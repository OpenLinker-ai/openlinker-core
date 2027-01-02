package main

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func testCapacityEvidence(f *adminFixture) {
	t := f.t
	owner, lead, reviewer := f.user(), f.user(), f.user()
	item, _ := f.review(owner, lead, reviewer, false)
	f.exec(`INSERT INTO work_previews(item_id,lead_term,revision,mode_epoch,bindings,expires_at)
    SELECT $1,t.id,1,m.mode_epoch,'试',clock_timestamp()+d FROM work_terms t CROSS JOIN work_mode m
    CROSS JOIN unnest(ARRAY[interval '5 minutes',interval '-1 hour']) d WHERE t.item_id=$1 AND t.slot='L'`, item)
	snapshot := uuid.NewString()
	f.snapshots = append(f.snapshots, snapshot)
	f.exec(`INSERT INTO work_snapshots(id,user_id,epoch,query_digest,item_refs,incarnation,created_at,expires_at)
    SELECT $1,$2,1,'private-raw','[]',incarnation,clock_timestamp(),clock_timestamp()+interval '5 minutes' FROM work_mode`, snapshot, owner)
	f.exec(`INSERT INTO work_inbox_snapshots(id,login_digest,mode_epoch,version,is_notice,high_water,notice_view)
    VALUES($1,'private-raw',1,1,false,0,'')`, snapshot)
	f.exec(`INSERT INTO work_inbox_segments(snapshot_id,segment,refs) VALUES($1,0,'["private-raw"]')`, snapshot)
	f.exec(`INSERT INTO work_inbox_pages(snapshot_id,scanned,notice_ids) VALUES($1,1,'{}')`, snapshot)
	f.operation(owner, "work", "open")
	f.exec("UPDATE work_operations SET reserved=true WHERE op_ref=$1", f.operation(lead, "access", "open"))
	f.operation(reviewer, "work", "committed")
	f.job("1 hour")
	retained := f.count("SELECT count(*) FROM work_deletion_jobs WHERE completed_at IS NOT NULL")
	f.exec("UPDATE work_deletion_jobs SET completed_at=clock_timestamp(),locator=NULL,receipt='sealed' WHERE id=$1", f.job("2 hours"))
	f.exec("INSERT INTO work_usage(item_id,user_id,bytes,reserved) VALUES($1,$2,21,true),($1,$2,100,false)", item, owner)
	inventory := f.invoke("inventory", nil, true)
	sampledAt, err := time.Parse(time.RFC3339Nano, inventory["as_of"].(string))
	require.NoError(t, err)
	report := inventory["capacity"].(doc)
	require.Equal(t, false, report["physical_verified"])
	require.Equal(t, true, report["inventory_complete"])
	require.EqualValues(t, 100, report["ordinary_bytes"])
	require.EqualValues(t, 21, report["reserved_bytes"])
	require.EqualValues(t, 1<<20-21, report["remaining_delivery_bytes"])
	for key, fields := range map[string]doc{
		"previews":       {"rows": 2, "unexpired_unused": 1, "binding_bytes": 6},
		"snapshots":      {"rows": 1, "unexpired": 1, "inbox_rows": 1, "segments": 1, "pages": 1},
		"tickets":        {"rows": 3, "ordinary_open": 1, "control_open": 1, "committed": 1},
		"receipts":       {"deliveries": 1, "decisions": 0, "deletions": retained + 1, "pending_deletions": 1},
		"files":          {"reserved_bytes": 0, "chunk_bytes": 0, "unfilled_bytes": 0, "deployment_limit_bytes": int64(4 << 30)},
		"events":         {"outbox_pending": 0},
		"control_counts": {"exit": 3, "closure": 1, "delete": 2, "decision": 2, "vote": 2},
	} {
		counts := report[key].(doc)
		for field, want := range fields {
			require.EqualValues(t, want, counts[field], "%s.%s", key, field)
		}
		if key != "control_counts" {
			require.Positive(t, counts["allocated_bytes"])
		}
	}
	require.Positive(t, report["tickets"].(doc)["result_bytes"])
	require.Positive(t, report["receipts"].(doc)["reference_bytes"])
	const budget = int64(20<<30) + 1
	const control = budget/10 + 1
	const growth = int64(8<<30) + (1 << 20) - 121
	input := doc{"deployment": f.deployment, "mode_epoch": f.modeEpoch, "incarnation": f.incarnation,
		"source": "drill", "observed_at": inventory["as_of"], "evidence_sha256": checksum([]byte("private-raw")),
		"write_budget_bytes": budget, "free_bytes": control + growth, "reserved_control_bytes": control, "write_amplification_milli": 1000,
		"worst_case_bytes": doc{"exit": 11, "closure": 20, "delete": 30, "decision": 40, "vote": 50}}
	f.localID = uuid.NewString()
	require.Equal(t, "deployment_mismatch", f.invoke("capacity-check", input, false)["error"])
	f.localID = f.deployment
	tx, err := f.db.Begin(f.ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(f.ctx, `SELECT pg_advisory_xact_lock(hashtextextended('openlinker/work-admin/'||current_database(),0))
	 FROM work_mode WHERE singleton FOR UPDATE`)
	require.NoError(t, err)
	check := f.invoke("capacity-check", input, true)
	require.NoError(t, tx.Rollback(f.ctx))
	checkedAt, err := time.Parse(time.RFC3339Nano, check["as_of"].(string))
	require.NoError(t, err)
	require.False(t, checkedAt.Before(sampledAt))
	require.LessOrEqual(t, checkedAt.Sub(sampledAt), 5*time.Minute)
	require.Equal(t, "drill", check["source"])
	require.Equal(t, false, check["physical_verified"])
	require.Equal(t, false, check["admission_granted"])
	require.EqualValues(t, control, check["control_min_bytes"])
	require.EqualValues(t, 293, check["control_workload_bytes"])
	require.EqualValues(t, growth, check["required_growth_bytes"])
	for _, tc := range []struct {
		k      string
		v      any
		reason string
	}{
		{"reserved_control_bytes", control - 1, "capacity_limit"},
		{"free_bytes", control + growth - 1, "capacity_limit"},
		{"write_amplification_milli", 1001, "capacity_limit"},
		{"write_amplification_milli", 999, "invalid_input"},
		{"write_amplification_milli", int64(1<<53 - 1), "invalid_input"},
		{"free_bytes", budget + 1, "invalid_input"},
		{"source", "verified", "invalid_input"},
		{"unexpected", true, "invalid_input"},
		{"evidence_sha256", strings.Repeat("0", 64), "invalid_input"},
		{"deployment", uuid.NewString(), "deployment_mismatch"},
		{"mode_epoch", f.modeEpoch + 1, "old_generation"},
		{"incarnation", f.incarnation + 1, "old_generation"},
		{"observed_at", sampledAt.Add(-6 * time.Minute).Format(time.RFC3339Nano), "evidence_rejected"},
		{"observed_at", checkedAt.Add(30 * time.Second).Format(time.RFC3339Nano), "evidence_rejected"},
		{"observed_at", checkedAt.Add(6 * time.Minute).Format(time.RFC3339Nano), "evidence_rejected"},
		{"worst_case_bytes", doc{"exit": 11, "closure": 20, "delete": 30, "decision": 40}, "invalid_input"},
		{"worst_case_bytes", doc{"exit": 11, "closure": 20, "delete": 30, "decision": 40, "vote": 0}, "invalid_input"},
		{"worst_case_bytes", doc{"exit": int64(1<<53 - 1), "closure": 20, "delete": 30, "decision": 40, "vote": 1}, "invalid_input"},
	} {
		bad := copyDoc(input)
		bad[tc.k] = tc.v
		require.Equal(t, tc.reason, f.invoke("capacity-check", bad, false)["error"], tc.k)
	}
	input["source"] = "measurement"
	input["free_bytes"] = budget
	input["write_amplification_milli"] = 1001
	input["worst_case_bytes"].(doc)["exit"] = 1 << 30
	require.Equal(t, "capacity_limit", f.invoke("capacity-check", input, false)["error"])
	input["reserved_control_bytes"] = int64(3<<30) + 260
	check = f.invoke("capacity-check", input, true)
	require.Equal(t, false, check["physical_verified"])
	require.Equal(t, false, check["admission_granted"])
	require.EqualValues(t, int64(3<<30)+260, check["control_min_bytes"])
	require.EqualValues(t, (growth*1001+999)/1000, check["required_growth_bytes"])
	for _, tc := range []struct {
		reserved bool
		used     int64
		field    string
	}{
		{true, 1<<20 + 1, "delivery_items_over_limit"},
		{false, 8<<20 + 1, "ordinary_items_over_limit"},
		{false, 128<<20 + 1, "accounts_over_limit"},
	} {
		f.exec("UPDATE work_usage SET bytes=$1 WHERE item_id=$2 AND reserved=$3", tc.used, item, tc.reserved)
		require.EqualValues(t, 1, f.invoke("inventory", nil, true)["capacity"].(doc)[tc.field])
		require.Equal(t, "capacity_limit", f.invoke("capacity-check", input, false)["error"])
		f.exec("UPDATE work_usage SET bytes=1 WHERE item_id=$1 AND reserved=$2", item, tc.reserved)
	}
	f.status("on", true)
	require.Equal(t, 2, f.count("SELECT count(*) FROM work_operations WHERE state='open'"))
}
