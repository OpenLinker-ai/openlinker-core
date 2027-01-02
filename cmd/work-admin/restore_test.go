package main

import (
	"os"
	"path/filepath"
	"strconv"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (f *adminFixture) restoreScope(isolation doc) doc {
	f.mode()
	scope := doc{
		"isolation_ref": isolation["isolation_ref"], "next_incarnation": f.incarnation + 1, "system_identifier": f.system,
		"source_timeline": f.timeline, "candidate_timeline": f.timeline, "isolated": true, "consumers_stopped": true,
		"routes_closed": true, "single_writer": true, "clock_checked": true, "continuous": true, "coverage": "archive",
		"last_commit_lsn": f.lsn, "replayed_lsn": f.lsn, "continuity_sha256": checksum([]byte("archive")),
		"objects_sha256": checksum([]byte("objects")), "deletions_sha256": checksum([]byte("deletion jobs")),
	}
	if digest, ok := isolation["checkpoint_sha256"]; ok {
		scope["checkpoint_sha256"] = digest
	}
	return scope
}

func (f *adminFixture) isolateSource() doc {
	f.t.Helper()
	if f.count("SELECT count(*) FROM public.schema_migrations WHERE version>=119 AND NOT dirty") == 0 {
		return f.invoke("restore-isolate", nil, true)
	}
	checkpoint := f.invoke("restore-checkpoint", nil, true)
	result := f.invoke("restore-isolate", nil, true)
	result["checkpoint_sha256"] = checkpoint["checkpoint_sha256"]
	return result
}

func allControls(fields ...string) doc {
	result := doc{}
	for _, key := range fields {
		result[key] = true
	}
	return result
}

func (f *adminFixture) finishScope(begin, checks doc) doc {
	return doc{"begin_sha256": checksum(encoded(f.t, begin)), "check_sha256": checks["check_sha256"],
		"evidence_sha256": checksum([]byte("independent control results")),
		"denied":          allControls("revoked_term", "old_offer", "erased_body", "old_ticket", "invalid_source", "expired_file", "stale_execution", "old_consumer"),
		"allowed":         allControls("current_term", "prior_acceptance", "authorized_read", "precise_end", "cleanup_receipt"),
		"differences":     doc{"identity_access": 0, "delivery_decisions": 0, "deletion_storage": 0, "execution_tickets": 0}}
}

func testRestore(f *adminFixture) {
	t := f.t
	o, l, r := f.user(), f.user(), f.user()
	original := f.incarnation
	i := f.item(o, "open")
	offer := f.offer(i, nil)
	oldAccess, oldWork := f.operation(o, "access", "open"), f.operation(o, "work", "open")
	settled := f.operation(o, "work", "open")
	f.exec("UPDATE work_operations SET state='closed_unused',reason='settled' WHERE op_ref=$1", settled)
	previous := f.operation(o, "work", "open")
	f.exec("UPDATE work_operations SET state='closed_unused',reason='mode_changed' WHERE op_ref=$1", previous)
	committed := f.operation(l, "work", "committed")
	accepted, q := f.review(o, l, r, true)
	expired := f.item(o, "canceled")
	f.exec("UPDATE work_items SET body_until=clock_timestamp()-interval '1 hour' WHERE id=$1", expired)
	overdue := f.item(o, "canceled")
	f.exec("UPDATE work_items SET body_until=clock_timestamp()-interval '2 hours',hold_until=clock_timestamp()-interval '1 hour' WHERE id=$1", overdue)
	live := f.item(o, "working")
	lt := f.term(live, l, "L")
	f.exec(`INSERT INTO work_previews(item_id,lead_term,revision,mode_epoch,bindings,expires_at)
	SELECT $1,$2,1,mode_epoch,'private-raw',clock_timestamp()+interval '10 minutes' FROM work_mode`, live, lt)
	snapshot := uuid.NewString()
	f.snapshots = append(f.snapshots, snapshot)
	f.exec(`INSERT INTO work_snapshots(id,user_id,epoch,query_digest,item_refs,incarnation,created_at,expires_at)
	SELECT $1,$2,1,'private-raw','[]',incarnation,clock_timestamp(),clock_timestamp()+interval '5 minutes' FROM work_mode`, snapshot, o)
	oldOwner := f.user()
	toFreeze := f.item(oldOwner, "working")
	f.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", oldOwner)
	caseRef := uuid.NewString()
	early := f.statement("restore-begin", caseRef, f.restoreScope(doc{"isolation_ref": uuid.NewString()}))
	f.invoke("restore-begin", f.signed(early, "recovery", "reviewer"), false)
	f.invoke("restore-check", nil, false)
	isolation := f.isolateSource()
	f.status("blocked", false)
	for _, mode := range []string{"on", "off", "drain", "blocked"} {
		f.invoke("mode", doc{"mode": mode}, false)
	}
	f.invoke("pilot-impact", doc{"action": "withdraw", "user_id": o}, false)
	f.invoke("close-impact", doc{"item_id": i}, false)
	f.invoke("restore-check", nil, false)
	scope := f.restoreScope(isolation)
	begin := f.statement("restore-begin", caseRef, scope)
	f.invoke("restore-begin", f.signed(begin, "governance", "reviewer"), false)
	for _, key := range []string{"isolated", "consumers_stopped", "routes_closed", "single_writer", "clock_checked", "continuous", "objects_sha256", "deletions_sha256", "continuity_sha256", "coverage", "last_commit_lsn", "replayed_lsn"} {
		bad := copyDoc(scope)
		delete(bad, key)
		f.invoke("restore-begin", f.signed(f.statement("restore-begin", caseRef, bad), "recovery", "reviewer"), false)
	}
	for k, v := range (doc{"next_incarnation": original, "isolated": false, "single_writer": false, "clock_checked": false, "consumers_stopped": false,
		"routes_closed": false, "continuous": false, "source_timeline": f.timeline + 1, "candidate_timeline": f.timeline + 1,
		"system_identifier": "1", "replayed_lsn": "0/0", "last_commit_lsn": "FFFFFFFF/FFFFFFFE", "isolation_ref": uuid.NewString(),
		"deletions_sha256": "private-raw", "objects_sha256": "", "coverage": "backup", "extra": true}) {
		bad := copyDoc(scope)
		bad[k] = v
		f.invoke("restore-begin", f.signed(f.statement("restore-begin", caseRef, bad), "recovery", "reviewer"), false)
	}
	f.status("blocked", false)
	require.Equal(t, original, f.incarnation)
	f.invoke("restore-begin", f.signed(begin, "recovery", "reviewer"), true)
	f.status("blocked", false)
	require.Equal(t, original+1, f.incarnation)
	anchorPath := filepath.Join(f.root, "anchor.json")
	cleaned, err := os.ReadFile(anchorPath)
	require.NoError(t, err)
	beginPath := filepath.Join(f.root, "restore-begin-"+strconv.FormatInt(f.incarnation, 10)+".json")
	require.NoError(t, os.Rename(beginPath, beginPath+".copy"))
	f.invoke("restore-check", nil, false)
	require.NoError(t, os.Rename(beginPath+".copy", beginPath))
	f.invoke("restore-begin", f.signed(begin, "recovery", "reviewer"), false)
	require.Equal(t, 2, f.count("SELECT count(*) FROM work_operations WHERE op_ref IN ($1,$2) AND state='closed_unused' AND reason='restored'", oldWork, oldAccess))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state='closed_unused' AND reason='settled'", settled))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state='closed_unused' AND reason='mode_changed'", previous))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state='committed' AND result->>'outcome'='done'", committed))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_offers WHERE id=$1 AND closed_at IS NOT NULL AND token_digest IS NULL", offer))
	require.Zero(t, f.count("SELECT count(*) FROM work_previews WHERE item_id=$1", live))
	require.Zero(t, f.count("SELECT count(*) FROM work_snapshots WHERE id=$1", snapshot))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_items WHERE id=$1 AND brief IS NULL AND cleared_at IS NOT NULL", expired))
	require.Zero(t, f.count("SELECT count(*) FROM work_items WHERE id=$1", overdue))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_items WHERE id=$1 AND frozen_at IS NOT NULL", toFreeze))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_decisions WHERE review_id=$1 AND item_id=$2 AND outcome='accepted'", q, accepted))
	f.exec("INSERT INTO work_metric_publications(item_id,pilot_generation,pilot_scope,features) VALUES ($1,1,'all',ARRAY['items'])", expired)
	f.invoke("restore-check", nil, false)
	f.exec("DELETE FROM work_metric_publications WHERE item_id=$1", expired)
	f.exec("INSERT INTO work_events(item_id,seq,kind,created_at) VALUES($1,44,'normalized',clock_timestamp())", expired)
	f.invoke("restore-check", nil, false)
	f.exec("DELETE FROM work_events WHERE item_id=$1", expired)
	f.invoke("restore-finish", f.signed(f.statement("restore-finish", caseRef, doc{}), "recovery", "reviewer"), false)
	checks := f.invoke("restore-check", nil, true)
	require.Contains(t, checks, "check_sha256")
	finishScope := f.finishScope(begin, checks)
	finish := f.statement("restore-finish", caseRef, finishScope)
	f.invoke("restore-finish", f.signed(finish, "reviewer", "reviewer2"), false)
	for _, field := range []string{"denied", "allowed", "differences"} {
		for _, operation := range []string{"omit", "wrong"} {
			bad := copyDoc(finishScope)
			control := copyDoc(finishScope[field].(doc))
			for key := range control {
				if operation == "omit" {
					delete(control, key)
				} else if field == "differences" {
					control[key] = 1
				} else {
					control[key] = false
				}
				break
			}
			bad[field] = control
			f.invoke("restore-finish", f.signed(f.statement("restore-finish", caseRef, bad), "recovery", "reviewer"), false)
		}
	}
	for k, v := range (doc{"begin_sha256": checksum([]byte("wrong")), "check_sha256": checksum([]byte("wrong")), "evidence_sha256": "", "mode": "on"}) {
		bad := copyDoc(finishScope)
		bad[k] = v
		f.invoke("restore-finish", f.signed(f.statement("restore-finish", caseRef, bad), "recovery", "reviewer"), false)
	}
	f.status("blocked", false)
	f.invoke("restore-finish", f.signed(f.statement("restore-finish", uuid.NewString(), finishScope), "recovery", "reviewer"), false)
	f.invoke("restore-finish", f.signed(finish, "recovery", "reviewer"), true)
	f.status("drain", true)
	require.Equal(t, original+1, f.incarnation)
	f.invoke("restore-finish", f.signed(finish, "recovery", "reviewer"), false)
	f.invoke("restore-begin", f.signed(begin, "recovery", "reviewer"), false)
	f.invoke("inventory", nil, true)
	released, err := os.ReadFile(anchorPath)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(anchorPath, cleaned, 0600))
	f.invoke("restore-isolate", nil, false)
	f.status("drain", true)
	require.NoError(t, os.WriteFile(anchorPath, released, 0600))
	require.NotEmpty(t, f.auditFiles())
	f.invoke("restore-isolate", nil, true)
	f.invoke("restore-finish", f.signed(finish, "recovery", "reviewer"), false)
	f.status("blocked", false)
}

func testSynchronousRestore(f *adminFixture) {
	t := f.t
	caseRef := uuid.NewString()
	first := f.isolateSource()
	stale := f.statement("restore-begin", caseRef, f.restoreScope(first))
	second := f.invoke("restore-isolate", nil, true)
	if d, ok := first["checkpoint_sha256"]; ok {
		second["checkpoint_sha256"] = d
	}
	require.NotEqual(t, first["isolation_ref"], second["isolation_ref"])
	f.invoke("restore-begin", f.signed(stale, "recovery", "reviewer"), false)
	scope := f.restoreScope(second)
	scope["coverage"] = "synchronous"
	scope["last_commit_lsn"] = nil
	f.invoke("restore-begin", f.signed(f.statement("restore-begin", caseRef, scope), "recovery", "reviewer"), false)
	scope["synchronous_replica_sha256"] = checksum([]byte("sync"))
	scope["commit_log_sha256"] = checksum([]byte("commits"))
	begin := f.statement("restore-begin", caseRef, scope)
	f.invoke("restore-begin", f.signed(begin, "recovery", "reviewer"), true)
	checks := f.invoke("restore-check", nil, true)
	finishScope := f.finishScope(begin, checks)
	finish := f.statement("restore-finish", caseRef, finishScope)
	u := f.user()
	f.operation(u, "work", "open")
	f.invoke("restore-finish", f.signed(finish, "recovery", "reviewer"), false)
	f.status("blocked", false)
}

func testRestoreFence(f *adminFixture) {
	first := f.isolateSource()
	f.exec("UPDATE work_mode SET notices_enabled=true")
	begin := f.statement("restore-begin", uuid.NewString(), f.restoreScope(first))
	f.invoke("restore-begin", f.signed(begin, "recovery", "reviewer"), false)
	f.status("blocked", false)
	second := f.invoke("restore-isolate", nil, true)
	f.exec("UPDATE work_mode SET mode='off'")
	f.exec("UPDATE work_mode SET mode='blocked'")
	begin = f.statement("restore-begin", uuid.NewString(), f.restoreScope(second))
	f.invoke("restore-begin", f.signed(begin, "recovery", "reviewer"), false)
	f.status("blocked", false)
}

func testRestoreManyFlows(f *adminFixture) {
	t := f.t
	o, l := f.user(), f.user()
	for n := 0; n < 33; n++ {
		f.planningFlow(o, l)
	}
	isolation := f.isolateSource()
	begin := f.statement("restore-begin", uuid.NewString(), f.restoreScope(isolation))
	f.invoke("restore-begin", f.signed(begin, "recovery", "reviewer"), true)
	require.Equal(t, 33, f.count("SELECT count(*) FROM work_flows WHERE canceled_at IS NOT NULL AND status='stopped'"))
	require.Equal(t, 33, f.count("SELECT count(*) FROM work_launches WHERE state='sealed'"))
	report := f.invoke("restore-check", nil, true)
	require.Zero(t, report["unknown_executions"])
	require.Zero(t, report["stops"])
}

func testRestoreChangedFacts(f *adminFixture) {
	t := f.t
	item := f.item(f.user(), "working")
	f.exec("INSERT INTO work_metric_publications(item_id,pilot_generation,pilot_scope,features) VALUES ($1,1,'all',ARRAY['items'])", item)
	f.exec("INSERT INTO work_metric_waits(item_id,kind,samples_us) VALUES ($1,'prepare',ARRAY[123]::bigint[])", item)
	incident := uuid.NewString()
	f.exec("INSERT INTO work_flow_incidents(id,engine_id) VALUES ($1,gen_random_uuid())", incident)
	defer f.exec("DELETE FROM work_flow_incidents WHERE id=$1", incident)
	job := f.job("1 hour")
	isolation := f.isolateSource()
	caseRef := uuid.NewString()
	begin := f.statement("restore-begin", caseRef, f.restoreScope(isolation))
	f.invoke("restore-begin", f.signed(begin, "recovery", "reviewer"), true)
	report := f.invoke("restore-check", nil, true)
	require.EqualValues(t, 1, report["unknown_executions"])
	require.EqualValues(t, 1, report["pending_deletions"])
	finish := func() doc {
		return f.signed(f.statement("restore-finish", caseRef, f.finishScope(begin, report)), "recovery", "reviewer")
	}
	for _, change := range []struct{ q, id string }{
		{"UPDATE work_deletion_jobs SET locator=gen_random_uuid() WHERE id=$1", job},
		{"UPDATE work_flow_incidents SET engine_id=gen_random_uuid() WHERE id=$1", incident},
		{"UPDATE work_metric_publications SET pilot_generation=pilot_generation+1 WHERE item_id=$1", item},
		{"UPDATE work_metric_waits SET samples_us=ARRAY[234]::bigint[] WHERE item_id=$1", item},
		{"INSERT INTO work_events(item_id,seq,kind,created_at) VALUES($1,2,'normalized',clock_timestamp())", item},
	} {
		stale := finish()
		f.exec(change.q, change.id)
		f.invoke("restore-finish", stale, false)
		f.status("blocked", false)
		fresh := f.invoke("restore-check", nil, true)
		require.NotEqual(t, report["check_sha256"], fresh["check_sha256"])
		report = fresh
	}
	f.invoke("restore-finish", finish(), true)
	f.status("drain", true)
	report = f.invoke("inventory", nil, true)
	require.Equal(t, 1, category(t, report, "unknown_executions"))
	require.Equal(t, 1, category(t, report, "pending_deletions"))
	f.invoke("mode", doc{"mode": "off"}, false)
}

func testRestoreFiles(f *adminFixture) {
	t := f.t
	o, l := f.user(), f.user()
	i := f.item(o, "working")
	term := f.term(i, l, "L")
	f.exec(`UPDATE work_items SET brief=jsonb_set(brief,'{criteria}','[{"id":"K1","text":"private-raw"}]') WHERE id=$1`, i)
	object := uuid.NewString()
	f.exec(`INSERT INTO work_files(item_id,lead_term,target_version,criterion_id,name,media_type,byte_size,sha256,object_id,created_at,upload_until,expires_at)
	 VALUES ($1,$2,1,'K1','private-raw.txt','text/plain',1,$3,$4,clock_timestamp()-interval '2 hours',
	 clock_timestamp()-interval '90 minutes',clock_timestamp()-interval '1 hour')`, i, term, checksum([]byte("x")), object)
	var job string
	require.NoError(t, f.db.QueryRow(f.ctx, "SELECT id::text FROM work_file_erasure WHERE locator=$1", object).Scan(&job))
	queued, active := uuid.NewString(), uuid.NewString()
	objects := []string{object, queued, active}
	jobs := []string{job}
	defer func() {
		f.exec(`UPDATE work_items SET body_until=clock_timestamp()-interval '1 hour' WHERE id=$1`, i)
		f.exec("DELETE FROM work_files WHERE object_id=ANY($1::uuid[])", objects)
		f.exec("DELETE FROM work_file_chunks WHERE object_id=ANY($1::uuid[])", objects)
		f.exec("DELETE FROM work_file_erasure WHERE id=ANY($1::uuid[])", jobs)
	}()
	for _, id := range []string{queued, active} {
		f.exec(`INSERT INTO work_files(item_id,lead_term,target_version,criterion_id,name,media_type,byte_size,sha256,object_id,upload_until,expires_at)
		 VALUES ($1,$2,1,'K1','private-raw.txt','text/plain',1,$3,$4,clock_timestamp()+interval '30 minutes',clock_timestamp()+interval '1 hour')`, i, term, checksum([]byte("x")), id)
		var tracking string
		require.NoError(t, f.db.QueryRow(f.ctx, "SELECT id::text FROM work_file_erasure WHERE locator=$1", id).Scan(&tracking))
		jobs = append(jobs, tracking)
		f.exec("INSERT INTO work_file_chunks(object_id,upload_generation,chunk_index,content) VALUES($1,1,0,$2)", id, []byte("x"))
	}
	f.exec("UPDATE work_files SET status='canceled',version=version+1,closed_at=clock_timestamp() WHERE object_id=$1", queued)
	files := f.invoke("inventory", nil, true)["capacity"].(doc)["files"].(doc)
	require.EqualValues(t, 3, files["reserved_bytes"])
	require.EqualValues(t, 2, files["chunk_bytes"])
	require.EqualValues(t, 1, files["unfilled_bytes"])
	require.EqualValues(t, 1, files["queued_bytes"])
	require.EqualValues(t, 0, files["removed_bytes"])
	isolation := f.isolateSource()
	begin := f.statement("restore-begin", uuid.NewString(), f.restoreScope(isolation))
	f.invoke("restore-begin", f.signed(begin, "recovery", "reviewer"), true)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_files WHERE object_id=$1 AND status='expired' AND closed_at IS NOT NULL AND released_at IS NOT NULL", object))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_file_erasure WHERE id=$1 AND locator IS NULL AND completed_at IS NOT NULL AND removed_chunks=0", job))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_file_erasure WHERE id=$1 AND locator IS NULL AND completed_at IS NOT NULL AND removed_chunks=1 AND removed_bytes=1", jobs[1]))
	require.Zero(t, f.count("SELECT count(*) FROM work_file_chunks WHERE object_id=$1", queued))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_file_chunks WHERE object_id=$1", active))
	report := f.invoke("restore-check", nil, true)
	require.Zero(t, report["pending_deletions"])
	f.status("blocked", false)
}

func (f *adminFixture) planningFlow(o, l string) {
	i := f.item(o, "working")
	lead := f.term(i, l, "L")
	f.exec(`WITH flow AS (
		 INSERT INTO work_flows(item_id,executor_term,session_id,incarnation,delivery_version,status)
		  SELECT $1,$2,gen_random_uuid(),incarnation,1,'planning' FROM work_mode RETURNING id
		), stage AS (
		 INSERT INTO work_stages(flow_id,ordinal,generation,workflow_id,definition_id,version,expected_current_version,input,input_ref,max_attempts,policy)
		  SELECT id,1,1,gen_random_uuid(),gen_random_uuid(),1,1,'{}','private-raw',1,'private-raw' FROM flow RETURNING id,flow_id
		) INSERT INTO work_launches(deployment,flow_id,ordinal,generation,stage_id)
		 SELECT m.deployment,s.flow_id,1,1,s.id FROM stage s CROSS JOIN work_mode m`, i, lead)
}
