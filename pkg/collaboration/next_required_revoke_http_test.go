package collaboration_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
)

func (j *requiredJourney) revocation(scope string, tx pgx.Tx) {
	j.t.Helper()
	var current string
	require.NoError(j.t, tx.QueryRow(j.t.Context(), "SELECT scope_id FROM work_proof_guards WHERE scope_id=$1 FOR UPDATE", scope).Scan(&current))
	_, err := tx.Exec(j.t.Context(), `INSERT INTO work_proof_losses(scope_id,source_generation,seq,reason,effective_at,confirmed_at)
  VALUES($1,1,1,'proof_revoked',clock_timestamp(),clock_timestamp()) ON CONFLICT DO NOTHING`, scope)
	require.NoError(j.t, err)
}

func (j *requiredJourney) tick() {
	j.t.Helper()
	h := collaboration.NewHandler(j.pool, j.cfg, nil)
	require.NoError(j.t, h.Tick(j.t.Context()))
}

func (j *requiredJourney) drainProofs() error {
	return j.lab.worker.ReconcileProofSources(j.t.Context(), 100)
}

func (j *requiredJourney) proofOperation(which string) reviewWrite {
	j.t.Helper()
	op := j.prepare(nil)
	if which == "submit" {
		return op
	}
	j.requiredWrite(op, 201)
	if which == "last" {
		j.requiredWrite(j.decide("R1", false), 200)
		return j.decide("R2", false)
	}
	return j.decide("R1", which == "changes")
}

func (j *requiredJourney) assertRevocation(which string, success bool, scope string) {
	j.t.Helper()
	j.tick()
	j.tick()
	actual := 0
	if success {
		actual = 1
	}
	j.count(1, "SELECT count(*) FROM work_proof_losses WHERE scope_id=$1 AND applied_at IS NOT NULL", scope)
	switch which {
	case "submit":
		j.count(actual, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", j.item)
		j.count(actual, "SELECT count(*) FROM work_previews WHERE item_id=$1 AND used_at IS NOT NULL", j.item)
	case "single":
		j.count(actual, "SELECT count(*) FROM work_decisions WHERE item_id=$1", j.item)
	default:
		previous := 0
		if which == "last" {
			previous++
		}
		j.count(previous+actual, "SELECT count(*) FROM review_votes v JOIN review_rounds r ON r.id=v.round_id WHERE r.item_id=$1", j.item)
	}
	if !success && which == "submit" {
		return
	}
	if success && which != "submit" && which != "nonfinal" {
		expected := "accepted"
		if which == "changes" {
			expected = "changes_requested"
		}
		j.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status=$2", j.item, expected)
		j.count(1, "SELECT count(*) FROM work_delivery_attestations WHERE item_id=$1 AND corrected_at IS NOT NULL", j.item)
		row := b1Row(j.requiredGet("R1", j.path+"/checks", 200), "attestations", 0)
		require.Equal(j.t, true, row["corrected"])
		require.Nil(j.t, row["projection"])
	} else {
		j.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='void' AND void_reason='proof_unavailable'", j.item)
		j.count(0, "SELECT count(*) FROM work_delivery_attestations WHERE item_id=$1 AND corrected_at IS NOT NULL", j.item)
	}
}

func requiredLiveRevocation(t *testing.T, which string) (*requiredJourney, reviewWrite, reviewJSON, string) {
	t.Helper()
	seats := 2
	if which == "single" || which == "submit" {
		seats = 1
	}
	j, ledger := newRequiredLedger(t, seats)
	ledger.set(1, 0, 0, true, []reviewJSON{})
	j.ready()
	scope := "external:" + ledger.scope
	require.NoError(t, j.drainProofs())
	j.count(1, "SELECT count(*) FROM work_proof_sources WHERE scope_id=$1 AND NOT gaps AND contiguous_seq=0 AND covered_through IS NOT NULL", scope)
	w := j.proofOperation(which)
	key := j.check(w.kind, j.requiredTicket(w), 201)
	ledger.set(1, 0, 1, false, []reviewJSON{{"seq": 1, "reason": "proof_revoked", "proof_ref": j.proof, "effective_at": checkClock(ledger.now().Add(-time.Second))}})
	j.exec("UPDATE work_proof_sources SET next_check_at=clock_timestamp() WHERE scope_id=$1", scope)
	return j, w, key, scope
}

func TestNextRequiredFiveLockOrdersHTTP(t *testing.T) {
	for _, which := range []string{"submit", "single", "nonfinal", "last", "changes"} {
		for _, sourceFirst := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/source-first-%v", which, sourceFirst), func(t *testing.T) {
				order := "writer_first"
				if sourceFirst {
					order = "source_first"
				}
				var status int
				var reason string
				t.Cleanup(func() {
					if !t.Failed() && !t.Skipped() && reason != "" {
						t.Logf("path=%s order=%s index=%03d status=%d reason=%s", which, order, 0, status, reason)
					}
				})
				j, w, key, scope := requiredLiveRevocation(t, which)
				ctx := t.Context()
				block, err := j.pool.Begin(ctx)
				require.NoError(t, err)
				defer block.Rollback(ctx)
				var pid int32
				require.NoError(t, block.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
				revoked := make(chan error, 1)
				done := make(chan reviewResponse, 1)
				if sourceFirst {
					_, err = block.Exec(ctx, "LOCK TABLE work_proof_losses IN SHARE MODE")
					require.NoError(t, err)
					go func() { revoked <- j.drainProofs() }()
					source := j.waiter(pid)
					go func() { done <- j.requiredSend(1, w, key) }()
					j.waiter(source)
				} else {
					table := "review_votes"
					if which == "submit" {
						table = "work_delivery_attestations"
					}
					if which == "single" {
						table = "work_decisions"
					}
					_, err = block.Exec(ctx, "LOCK TABLE "+table+" IN SHARE MODE")
					require.NoError(t, err)
					go func() { done <- j.requiredSend(1, w, key) }()
					writer := j.waiter(pid)
					go func() { revoked <- j.drainProofs() }()
					j.waiter(writer)
				}
				require.NoError(t, block.Commit(ctx))
				response := <-done
				require.NoError(t, <-revoked)
				if sourceFirst {
					require.Equal(t, 409, response.status, w.kind)
				} else {
					want := 200
					if which == "submit" {
						want = 201
					}
					j.check(w.kind, response, want)
				}
				status = response.status
				reason = j.finishRequiredRace(which, key["op_ref"].(string), scope, response)
				require.Equal(t, !sourceFirst, reason == "ok")
			})
		}
	}
}

func TestNextRequiredFreeCompetitionHTTP(t *testing.T) {
	if os.Getenv("REQUIRED_STRESS") != "1" {
		t.Skip("set REQUIRED_STRESS=1 for the PostgreSQL 100-round campaign")
	}
	for _, which := range []string{"submit", "single", "nonfinal", "last", "changes"} {
		wins, rounds := 0, 0
		for k := range 100 {
			if !t.Run(fmt.Sprintf("%s-%03d", which, k), func(t *testing.T) {
				var status int
				var reason string
				t.Cleanup(func() {
					if !t.Failed() && !t.Skipped() && reason != "" {
						t.Logf("path=%s order=%s index=%03d status=%d reason=%s", which, "free", k, status, reason)
					}
				})
				j, w, key, scope := requiredLiveRevocation(t, which)
				gate := make(chan struct{})
				done := make(chan reviewResponse, 1)
				revoked := make(chan error, 1)
				go func() { <-gate; done <- j.requiredSend(k%2, w, key) }()
				go func() { <-gate; revoked <- j.drainProofs() }()
				close(gate)
				response := <-done
				require.NoError(t, <-revoked)
				status = response.status
				reason = j.finishRequiredRace(which, key["op_ref"].(string), scope, response)
				if reason == "ok" {
					wins++
				}
				rounds++
			}) {
				return
			}
		}
		t.Logf("path=%s rounds=%d accepted=%d blocked=%d", which, rounds, wins, rounds-wins)
	}
}

type requiredLedger struct {
	mu           sync.Mutex
	scope, token string
	page         reviewJSON
	now          func() time.Time
}

func newRequiredLedger(t *testing.T, seats int) (*requiredJourney, *requiredLedger) {
	t.Helper()
	ledger := &requiredLedger{scope: uuid.NewString(), token: uuid.NewString()}
	t.Setenv("WORK_CHECK_SECRET_SYNTHETIC_PROOF_TOKEN", ledger.token)
	srv := httptest.NewServer(http.HandlerFunc(ledger.serve))
	t.Cleanup(srv.Close)
	j := requiredStart(t, seats, 0, func(l *checkLab) { l.external(ledger.scope, srv.URL) })
	ledger.now = func() time.Time {
		t.Helper()
		at, err := j.lab.executionNow()
		require.NoError(t, err)
		return at
	}
	return j, ledger
}

func (f *requiredLedger) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer "+f.token || r.URL.Query().Get("scope") != f.scope {
		w.WriteHeader(403)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(f.page)
}

func (f *requiredLedger) set(generation, from, through int, baseline bool, events []reviewJSON) {
	covered := checkClock(f.now())
	f.mu.Lock()
	defer f.mu.Unlock()
	f.page = reviewJSON{"scope": f.scope, "source_generation": generation, "after": from, "contiguous_seq": through,
		"covered_through": covered, "baseline": baseline, "complete": true, "events": events}
}

func TestNextRequiredExternalLedgerHTTP(t *testing.T) {
	j, ledger := newRequiredLedger(t, 2)
	ledger.set(1, 0, 0, true, []reviewJSON{})
	j.ready()
	scope := "external:" + ledger.scope
	j.exec("UPDATE work_proof_sources SET next_check_at=clock_timestamp() WHERE scope_id=$1", scope)
	require.NoError(t, j.drainProofs())
	j.requiredWrite(j.prepare(nil), 201)
	j.requiredWrite(j.decide("R1", false), 200)
	w := j.decide("R2", false)
	ticket := j.check(w.kind, j.requiredTicket(w), 201)
	ctx := t.Context()
	lock, err := j.pool.Begin(ctx)
	require.NoError(t, err)
	defer lock.Rollback(ctx)
	var pid int32
	require.NoError(t, lock.QueryRow(ctx, "SELECT pg_backend_pid() FROM work_proof_guards WHERE scope_id=$1 FOR UPDATE", scope).Scan(&pid))
	done := make(chan reviewResponse, 1)
	go func() { done <- j.requiredSend(0, w, ticket) }()
	j.waiter(pid)
	_, err = lock.Exec(ctx, "UPDATE work_proof_sources SET covered_through=clock_timestamp()-interval '299.8 seconds' WHERE scope_id=$1", scope)
	require.NoError(t, err)
	_, err = lock.Exec(ctx, "SELECT pg_sleep(0.25)")
	require.NoError(t, err)
	require.NoError(t, lock.Commit(ctx))
	j.check("stale watermark after waiting", <-done, 503)
	ledger.set(1, 0, 2, false, []reviewJSON{})
	j.exec("UPDATE work_proof_sources SET next_check_at=clock_timestamp() WHERE scope_id=$1", scope)
	_ = j.drainProofs()
	j.count(1, "SELECT count(*) FROM work_proof_sources WHERE scope_id=$1 AND gaps AND contiguous_seq=0", scope)
	j.check("gapped watermark", j.requiredSend(1, w, ticket), 503)
	require.Equal(t, "open", j.requiredGet("R2", "/operations/"+ticket["op_ref"].(string), 200)["state"])
	ledger.set(1, 0, 0, true, []reviewJSON{})
	future, err := j.lab.executionNow()
	require.NoError(t, err)
	ledger.mu.Lock()
	ledger.page["covered_through"] = checkClock(future.Add(time.Minute))
	ledger.mu.Unlock()
	j.exec("UPDATE work_proof_sources SET next_check_at=clock_timestamp() WHERE scope_id=$1", scope)
	require.ErrorContains(t, j.drainProofs(), "proof_unavailable")
	j.count(1, "SELECT count(*) FROM work_proof_sources WHERE scope_id=$1 AND gaps AND contiguous_seq=0", scope)
	j.check("future watermark", j.requiredSend(0, w, ticket), 503)
	require.Equal(t, "open", j.requiredGet("R2", "/operations/"+ticket["op_ref"].(string), 200)["state"])
	before, err := j.lab.executionNow()
	require.NoError(t, err)
	ledger.set(1, 0, 0, true, []reviewJSON{})
	after, err := j.lab.executionNow()
	require.NoError(t, err)
	ledger.mu.Lock()
	sample, err := time.Parse(time.RFC3339Nano, fmt.Sprint(ledger.page["covered_through"]))
	ledger.mu.Unlock()
	require.NoError(t, err)
	require.True(t, !sample.Before(before) && !sample.After(after), "ledger watermark %s outside PG interval [%s, %s]", sample, before, after)
	j.exec("UPDATE work_proof_sources SET next_check_at=clock_timestamp() WHERE scope_id=$1", scope)
	require.NoError(t, j.drainProofs())
	j.check("verified recovery", j.requiredSend(0, w, ticket), 200)
	ledger.set(1, 0, 1, false, []reviewJSON{{"seq": 1, "reason": "proof_error", "proof_ref": j.proof, "effective_at": checkClock(ledger.now().Add(-time.Second))}})
	for range 2 {
		j.exec("UPDATE work_proof_sources SET next_check_at=clock_timestamp() WHERE scope_id=$1", scope)
		_ = j.drainProofs()
		j.tick()
	}
	j.count(1, "SELECT count(*) FROM work_proof_losses WHERE scope_id=$1 AND applied_at IS NOT NULL", scope)
	j.count(1, "SELECT count(*) FROM work_delivery_attestations WHERE item_id=$1 AND corrected_at IS NOT NULL", j.item)
	j.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='accepted'", j.item)
}

func TestNextRequiredSourceGenerationHTTP(t *testing.T) {
	j, ledger := newRequiredLedger(t, 1)
	record := reviewJSON{"seq": 1, "reason": "proof_error", "proof_ref": uuid.NewString(), "effective_at": checkClock(ledger.now().Add(-time.Hour))}
	ledger.set(1, 0, 1, true, []reviewJSON{record})
	j.ready()
	scope := "external:" + ledger.scope
	require.NoError(t, j.drainProofs())
	w := j.proofOperation("single")
	ticket := j.check(w.kind, j.requiredTicket(w), 201)
	pull := func(gen, from, through int, baseline bool, events []reviewJSON, valid bool) {
		t.Helper()
		ledger.set(gen, from, through, baseline, events)
		j.exec("UPDATE work_proof_sources SET next_check_at=clock_timestamp() WHERE scope_id=$1", scope)
		err := j.drainProofs()
		if valid {
			require.NoError(t, err)
			j.count(1, "SELECT count(*) FROM work_proof_sources WHERE scope_id=$1 AND NOT gaps AND source_generation=$2 AND contiguous_seq=$3", scope, gen, through)
			return
		}
		require.Error(t, err)
		j.count(1, "SELECT count(*) FROM work_proof_sources WHERE scope_id=$1 AND gaps", scope)
		j.check("incomplete revocation coverage", j.requiredSend(1, w, ticket), 503)
		require.Equal(t, "open", j.requiredGet("R1", "/operations/"+ticket["op_ref"].(string), 200)["state"])
		j.count(0, "SELECT count(*) FROM work_decisions WHERE item_id=$1", j.item)
	}
	pull(1, 0, 1, false, []reviewJSON{record}, true)
	pull(2, 1, 1, false, []reviewJSON{}, false)
	pull(2, 0, 0, true, []reviewJSON{}, false)
	pull(2, 0, 1, true, []reviewJSON{record}, true)
	pull(1, 0, 1, true, []reviewJSON{record}, false)
	pull(2, 0, 1, true, []reviewJSON{record}, true)
	j.check("full baseline reconciled", j.requiredSend(0, w, ticket), 200)
	j.count(1, "SELECT count(*) FROM work_decisions WHERE item_id=$1", j.item)
	j.count(2, "SELECT count(*) FROM work_proof_losses WHERE scope_id=$1", scope)
}

func TestNextRequiredDelayedFileProofHTTP(t *testing.T) {
	j := requiredReady(t, 2, 1)
	path, view := j.assembly()
	file := j.partsClient.upload("B", j.path, "evidence.txt")
	view["assembly"].(reviewJSON)["draft"].(reviewJSON)["extensions"] = reviewJSON{"files": []any{file}}
	view = j.edit(path, view, "attachment")
	j.ask(path, view)
	j.consent("D", "agree")
	draft := j.requiredGet("L", path, 200)["draft"].(reviewJSON)
	submit := j.prepare(draft)
	for _, which := range []string{"submit", "vote"} {
		op := submit
		if which == "vote" {
			op = j.decide("R1", false)
		}
		key := j.check(op.kind, j.requiredTicket(op), 201)
		ctx := t.Context()
		lock, err := j.pool.Begin(ctx)
		require.NoError(t, err)
		defer lock.Rollback(ctx)
		var pid int32
		require.NoError(t, lock.QueryRow(ctx, "SELECT pg_backend_pid() FROM work_proof_guards WHERE scope_id=$1 FOR UPDATE", "local:proof:"+j.proof).Scan(&pid))
		done := make(chan reviewResponse, 1)
		go func() { done <- j.requiredSend(0, op, key) }()
		j.waiter(pid)
		_, err = lock.Exec(ctx, "SELECT pg_sleep(5.05)")
		require.NoError(t, err)
		require.NoError(t, lock.Commit(ctx))
		j.check("expired file witness", <-done, 503)
		if which == "submit" {
			j.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", j.item)
			j.count(1, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='agreed'", j.item)
		}
		require.Equal(t, "open", j.requiredGet(op.who, "/operations/"+key["op_ref"].(string), 200)["state"])
		expected := 200
		if which == "submit" {
			expected = 201
		}
		j.check("fresh recheck", j.requiredSend(1, op, key), expected)
	}
	j.requiredWrite(j.decide("R2", false), 200)
}

func TestNextRequiredKnownLossBeforeUnknownHTTP(t *testing.T) {
	j := requiredReady(t, 2, 0)
	j.requiredWrite(j.prepare(nil), 201)
	w := j.decide("R2", false)
	key := j.check(w.kind, j.requiredTicket(w), 201)
	tx, err := j.pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(t.Context())
	j.revocation("local:proof:"+j.proof, tx)
	_, err = tx.Exec(t.Context(), "DELETE FROM work_proof_dependencies WHERE proof_ref=$1 AND scope_id LIKE 'local:disclosure:%'", j.proof)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(t.Context()))
	require.Equal(t, 409, j.requiredSend(0, w, key).status)
	j.assertRevocation("nonfinal", false, "local:proof:"+j.proof)
	j.exec("INSERT INTO work_proof_dependencies(proof_ref,scope_id) SELECT proof_ref,unnest(dependencies) FROM work_regression_runs WHERE proof_ref=$1 ON CONFLICT DO NOTHING", j.proof)
}

func TestNextRequiredLossDuringFileWaitHTTP(t *testing.T) {
	j := requiredReady(t, 2, 1)
	path, view := j.assembly()
	file := j.partsClient.upload("B", j.path, "evidence.txt")
	view["assembly"].(reviewJSON)["draft"].(reviewJSON)["extensions"] = reviewJSON{"files": []any{file}}
	view = j.edit(path, view, "frozen attachment")
	j.ask(path, view)
	j.consent("D", "agree")
	draft := j.requiredGet("L", path, 200)["draft"].(reviewJSON)
	j.requiredWrite(j.prepare(draft), 201)
	j.requiredWrite(j.decide("R1", false), 200)
	w := j.decide("R2", false)
	ticket := j.check(w.kind, j.requiredTicket(w), 201)
	ctx := t.Context()
	tx, err := j.pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	var pid int32
	require.NoError(t, tx.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
	scope := "local:proof:" + j.proof
	j.revocation(scope, tx)
	done := make(chan reviewResponse, 1)
	go func() { done <- j.requiredSend(0, w, ticket) }()
	j.waiter(pid)
	_, err = tx.Exec(ctx, "SELECT pg_sleep(5.05)")
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))
	j.check("known loss before stale file witness", <-done, 409)
	j.assertRevocation("last", false, scope)
}
