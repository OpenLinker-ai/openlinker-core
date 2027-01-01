package collaboration_test

import (
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func checkRaceGate(t *testing.T, gate <-chan struct{}) {
	t.Helper()
	select {
	case <-gate:
	case <-time.After(6 * time.Second):
		t.Fatal("controlled provider was not reached")
	}
}

func checkRacePair(order int, invoke func(int)) {
	if order >= 0 {
		invoke(order)
		invoke(1 - order)
		return
	}
	var wait sync.WaitGroup
	gate := make(chan struct{})
	for _, i := range rand.Perm(2) {
		wait.Add(1)
		go func() { defer wait.Done(); <-gate; invoke(i) }()
	}
	close(gate)
	wait.Wait()
}

func checkRounds(t *testing.T, test func(*testing.T, int) (int, int)) {
	t.Helper()
	rounds := 1
	if os.Getenv("CHECKS_RACE_MATRIX") == "1" {
		rounds = 100
	}
	var wins, external [2]int
	for i := -2; i < rounds; i++ {
		order := -1
		name := fmt.Sprintf("free-%03d", i)
		if i < 0 {
			order = i + 2
			name = fmt.Sprintf("forced-%d", order)
		}
		ok := t.Run(name, func(t *testing.T) {
			winner, remote := test(t, order)
			if order >= 0 {
				require.Equal(t, order, winner)
				if remote >= 0 {
					require.Equal(t, order, remote)
				}
			} else {
				wins[winner]++
				if remote >= 0 {
					external[remote]++
				}
			}
			t.Logf("winner=%d provider_order=%d", winner, remote)
		})
		if !ok {
			t.FailNow()
		}
	}
	t.Logf("free=%d local_first=%d local_second=%d accepted_first=%d sealed_first=%d", rounds, wins[0], wins[1], external[0], external[1])
}

func TestNextTrackingContentionPG(t *testing.T) {
	checkRounds(t, func(t *testing.T, order int) (int, int) {
		p := newCheckProbe(t, true)
		p.track()
		p.poll()
		before := p.targetRows()[0].(reviewJSON)
		delivery := uuid.NewString()
		var events [2]int
		checkRacePair(order, func(n int) {
			events[n] = p.lab.hookAt(p.reviewProbe, n, p.connection, delivery, 0, "pull_request", true)
		})
		require.Equal(t, [2]int{202, 202}, events)
		p.count(1, "SELECT count(*) FROM work_check_receipts WHERE connection_ref=$1 AND delivery_id=$2", p.connection, delivery)
		p.count(1, "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND dirty_seq=covered_seq+1", p.group)
		p.poll()
		row := p.targetRows()[0].(reviewJSON)
		require.Equal(t, before["observation_ref"], row["observation_ref"])
		w := p.ack(row, nil)
		keys := [2]reviewJSON{p.signed(w), p.signed(w)}
		var replies [2]reviewResponse
		checkRacePair(order, func(n int) { replies[n] = p.commitAt(n, w, keys[n]) })
		winner := 0
		if replies[1].status == 200 {
			winner = 1
		}
		require.Equal(t, 200, replies[winner].status)
		require.Equal(t, 409, replies[1-winner].status)
		p.count(1, "SELECT count(*) FROM work_target_contacts WHERE group_id=$1 AND observation_ref=$2 AND stage=1", p.group, row["observation_ref"])
		p.actNext(p.groupAction("tracking.end", "end", reviewJSON{"reason": "manual"}), 200)
		return winner, -1
	})
}

func TestNextRegressionContentionPG(t *testing.T) {
	checkRounds(t, func(t *testing.T, order int) (int, int) {
		p := newCheckProbe(t, false)
		p.requiredSetup()
		peer := newCheckWorker(p.reviewProbe)
		require.NotEqual(t, peer.NextInstanceID(), p.lab.worker.NextInstanceID())
		w := p.execStart()
		keys := [2]reviewJSON{p.signed(w), p.signed(w)}
		var replies [2]reviewResponse
		checkRacePair(order, func(n int) { replies[n] = p.commitAt(n, w, keys[n]) })
		winner := 0
		if replies[1].status == 201 {
			winner = 1
		}
		require.Equal(t, 201, replies[winner].status)
		require.Equal(t, 409, replies[1-winner].status)
		accepted := replies[winner].body["result"].(reviewJSON)
		run := accepted["run_ref"].(string)
		require.Equal(t, accepted, p.commit(w, keys[winner], 200))
		gate, create := p.lab.blockAt("/v1/create-or-get")
		a, b := make(chan error, 1), make(chan error, 1)
		go func() { a <- p.lab.pump(p.reviewProbe) }()
		checkRaceGate(t, gate)
		p.stop(run)
		gate, seal := p.lab.blockAt("/v1/seal")
		go func() { b <- peer.ReconcileChecks(t.Context(), 100) }()
		checkRaceGate(t, gate)
		switch order {
		case 0:
			create()
			require.NoError(t, <-a)
			seal()
			require.NoError(t, <-b)
		case 1:
			seal()
			require.NoError(t, <-b)
			create()
			require.NoError(t, <-a)
		default:
			checkRacePair(order, func(n int) {
				if n == 0 {
					create()
				} else {
					seal()
				}
			})
			require.NoError(t, <-a)
			require.NoError(t, <-b)
		}
		p.reconcile()
		p.lab.mu.Lock()
		var job checkLabJob
		for _, v := range p.lab.jobs {
			job = *v
		}
		n := len(p.lab.jobs)
		p.lab.mu.Unlock()
		require.Equal(t, 1, n)
		require.True(t, job.sealed)
		require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
		require.Equal(t, 1, p.lab.count("/v1/seal"))
		used := 0
		if job.remote != "" {
			used = 1
			require.Equal(t, "canceled", job.state)
			require.Equal(t, 1, p.lab.count("/v1/verify"))
		} else {
			require.Equal(t, "sealed_empty", job.state)
		}
		p.count(1, "SELECT count(*) FROM work_dispatch_permits WHERE group_id=$1 AND seq=1", p.group)
		p.count(1, `SELECT count(*) FROM work_regression_runs r JOIN work_regression_custody x ON x.business_key=r.business_key
   WHERE r.id=$1 AND r.seq=1 AND r.status='canceled' AND NOT r.applicable AND r.cleared_at IS NOT NULL AND x.cleared_at IS NOT NULL
   AND COALESCE(r.remote_ref,'')=$2 AND COALESCE(x.remote_ref,'')=$2`, run, job.remote)
		p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND last_seq=1 AND used=$2 AND reserved=0", p.group, used)
		rev := p.get("O", p.path, 200)["revision"].(string)
		p.write(reviewWrite{"O", "item.cancel", p.path + "/cancel", rev, reviewJSON{"item_id": p.item}, reviewJSON{"owner_term": p.term["O"], "reason_code": "no_longer_needed"}}, 200)
		return winner, 1 - used
	})
}
