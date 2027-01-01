package collaboration_test

import (
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (j *requiredJourney) delayedProofCommand(scope string, w reviewWrite, ticket reviewJSON, seconds float64, age bool) reviewResponse {
	j.t.Helper()
	ctx := j.t.Context()
	tx, err := j.pool.Begin(ctx)
	require.NoError(j.t, err)
	defer tx.Rollback(ctx)
	var pid int32
	require.NoError(j.t, tx.QueryRow(ctx, "SELECT pg_backend_pid() FROM work_proof_guards WHERE scope_id=$1 FOR UPDATE", scope).Scan(&pid))
	done := make(chan reviewResponse, 1)
	go func() { done <- j.requiredSend(1, w, ticket) }()
	j.waiter(pid)
	if age {
		_, err = tx.Exec(ctx, "UPDATE work_proof_sources SET covered_through=clock_timestamp()-interval '299.9 seconds' WHERE scope_id=$1", scope)
		require.NoError(j.t, err)
	}
	_, err = tx.Exec(ctx, "SELECT pg_sleep($1)", seconds)
	require.NoError(j.t, err)
	require.NoError(j.t, tx.Commit(ctx))
	return <-done
}

func TestNextRequiredProofWindowWhileLockedHTTP(t *testing.T) {
	for _, which := range []string{"observation", "execution"} {
		t.Run(which, func(t *testing.T) {
			j := requiredReady(t, 1, 1)
			path, initial := j.assembly()
			j.ask(path, initial)
			j.consent("D", "agree")
			draft := j.requiredGet("L", path, 200)["draft"].(reviewJSON)
			if which == "execution" {
				j.exec("UPDATE work_regression_runs SET ended_at=clock_timestamp()-interval '86398 seconds' WHERE id=$1", j.run)
			}
			w := j.prepare(draft)
			ticket := j.check(w.kind, j.requiredTicket(w), 201)
			if which == "observation" {
				j.exec("UPDATE work_check_targets SET observed_at=clock_timestamp()-interval '118 seconds' WHERE group_id=$1", j.group)
			}
			response := j.delayedProofCommand("local:proof:"+j.proof, w, ticket, 2.05, false)
			j.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", j.item)
			j.count(0, "SELECT count(*) FROM work_previews WHERE item_id=$1 AND used_at IS NOT NULL", j.item)
			j.count(1, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='agreed'", j.item)
			if which == "execution" {
				j.check("execution expired while locked", response, 410)
				return
			}
			j.check("observation expired while locked", response, 503)
			require.Equal(t, "open", j.requiredGet("L", "/operations/"+ticket["op_ref"].(string), 200)["state"])
			j.check("same operation after observation refreshed", j.requiredSend(0, w, ticket), 201)
			j.count(1, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='consumed'", j.item)
			j.count(1, "SELECT count(*) FROM work_delivery_attestations WHERE item_id=$1 AND proof_ref=$2", j.item, j.proof)
		})
	}
}

func TestNextRequiredEverySeatWatermarkHTTP(t *testing.T) {
	for _, path := range []string{"submit", "single", "first", "middle", "last", "changes"} {
		t.Run(path, func(t *testing.T) {
			seats := 2
			if path == "single" || path == "submit" {
				seats = 1
			}
			if path == "middle" {
				seats = 3
			}
			j, ledger := newRequiredLedger(t, seats)
			ledger.set(1, 0, 0, true, []reviewJSON{})
			j.ready()
			require.NoError(t, j.drainProofs())
			scope := "external:" + ledger.scope
			previous := 0
			var w reviewWrite
			if path == "middle" || path == "last" {
				previous = 1
				w = j.proofOperation("last")
			} else {
				w = j.proofOperation(path)
			}
			ticket := j.check(w.kind, j.requiredTicket(w), 201)
			result := j.delayedProofCommand(scope, w, ticket, 0.15, true)
			j.check("watermark passed the limit", result, 503)
			j.count(previous, "SELECT count(*) FROM work_required_ballots WHERE item_id=$1", j.item)
			j.count(0, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND closed_at IS NOT NULL", j.item)
			require.Equal(t, "open", j.requiredGet(w.who, "/operations/"+ticket["op_ref"].(string), 200)["state"])
			ledger.set(1, 0, 0, false, []reviewJSON{})
			j.exec("UPDATE work_proof_sources SET next_check_at=clock_timestamp() WHERE scope_id=$1", scope)
			require.NoError(t, j.drainProofs())
			if path == "submit" {
				j.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", j.item)
				j.check("restored watermark", j.requiredSend(0, w, ticket), 201)
			} else {
				j.check("restored watermark", j.requiredSend(0, w, ticket), 200)
				j.count(previous+1, "SELECT count(*) FROM work_required_ballots WHERE item_id=$1", j.item)
			}
		})
	}
}

func TestNextRequiredDevelopmentAfterDeliveryHTTP(t *testing.T) {
	j := requiredReady(t, 2, 0)
	j.requiredWrite(j.prepare(nil), 201)
	before := j.requiredGet("R2", j.path+"/checks", 200)["review"].(reviewJSON)
	j.requiredWrite(j.decide("R1", false), 200)
	for n := range 2 {
		j.lab.set(n, func(target *checkLabTarget) { target.base = fmt.Sprintf("%040x", 1000) })
		require.Equal(t, 202, j.lab.hook(j.reviewProbe, j.connection, uuid.NewString(), n, "pull_request", true))
	}
	j.exec("UPDATE work_check_targets SET next_check_at=clock_timestamp() WHERE group_id=$1", j.group)
	j.lab.drain(j.reviewProbe)
	j.count(2, "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND snapshot->>'tip'=$2 AND snapshot->>'base_commit' IS DISTINCT FROM $2 AND dirty_seq=covered_seq", j.group, fmt.Sprintf("%040x", 1000))
	j.requiredGet("R2", j.groupPath+"/runs/"+j.run, 404)
	j.requiredGet("R2", j.groupPath, 404)
	frozen := j.requiredGet("R2", j.path+"/checks", 200)["review"].(reviewJSON)
	require.Equal(t, before, frozen)
	j.requiredWrite(j.decide("R2", false), 200)
	j.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='accepted'", j.item)
	j.count(0, "SELECT count(*) FROM work_delivery_attestations WHERE item_id=$1 AND corrected_at IS NOT NULL", j.item)
}

func TestNextRequiredAssemblyResubmissionHTTP(t *testing.T) {
	j := requiredReady(t, 2, 1)
	var old reviewWrite
	for version := 1; version <= 2; version++ {
		path, first := j.assembly()
		require.Equal(t, float64(version), first["assembly"].(reviewJSON)["target_version"])
		j.ask(path, first)
		j.count(version-1, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='consumed'", j.item)
		j.consent("D", "agree")
		draft := j.requiredGet("L", path, 200)["draft"].(reviewJSON)
		sent := j.requiredWrite(j.prepare(draft), 201)
		require.Equal(t, float64(version), sent["version"])
		if version == 2 {
			j.requiredReject(old)
			j.count(0, "SELECT count(*) FROM work_required_ballots WHERE delivery_id=$1", sent["delivery_id"])
		}
		old = j.decide("R1", false)
		j.requiredWrite(old, 200)
		j.requiredWrite(j.decide("R2", version == 1), 200)
	}
	j.count(2, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='consumed'", j.item)
	j.count(4, "SELECT count(*) FROM work_required_ballots WHERE item_id=$1", j.item)
	j.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='changes_requested'", j.item)
	j.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='accepted'", j.item)
}

func TestNextRequiredDeskPendingAuthorityHTTP(t *testing.T) {
	j := requiredReady(t, 1, 0)
	sent := j.requiredWrite(j.prepare(nil), 201)
	assertLane := func(expected string) {
		t.Helper()
		found := 0
		for _, lane := range []string{"mine", "verify"} {
			page := j.requiredGet("R1", "/desk?source=work&lane="+lane, 200)
			for _, g := range page["groups"].([]any) {
				for _, raw := range g.(reviewJSON)["actions"].([]any) {
					row := raw.(reviewJSON)
					if row["kind"] != "review" || row["object_ref"] != j.item {
						continue
					}
					found++
					require.Equal(t, expected, lane)
					require.Equal(t, "checks", row["route_kind"])
					require.NotContains(t, row["allowed_actions"], "review.decide")
					if lane == "mine" {
						require.Contains(t, row["allowed_actions"], "required.decide")
					} else {
						require.NotContains(t, row["allowed_actions"], "required.decide")
					}
				}
			}
		}
		require.Equal(t, 1, found)
	}
	assertLane("mine")
	j.exec("DELETE FROM work_proof_dependencies WHERE proof_ref=$1 AND scope_id=$2", j.proof, "local:proof:"+j.proof)
	assertLane("verify")
	j.exec("INSERT INTO work_proof_dependencies(proof_ref,scope_id) VALUES($1,$2)", j.proof, "local:proof:"+j.proof)
	var marker, frozen []byte
	require.NoError(t, j.pool.QueryRow(t.Context(), `SELECT to_jsonb(r),to_jsonb(a)
 FROM work_required_items r JOIN work_delivery_attestations a ON a.item_id=r.item_id
 WHERE a.delivery_id=$1`, sent["delivery_id"]).Scan(&marker, &frozen))
	j.exec("DELETE FROM work_required_items WHERE item_id=$1", j.item)
	restore := func() {
		j.exec("INSERT INTO work_required_items SELECT * FROM jsonb_populate_record(NULL::work_required_items,$1)", string(marker))
		j.exec("INSERT INTO work_delivery_attestations SELECT * FROM jsonb_populate_record(NULL::work_delivery_attestations,$1)", string(frozen))
	}
	func() {
		defer restore()
		assertLane("verify")
	}()
	assertLane("mine")
	j.requiredWrite(j.decide("R1", false), 200)
}
