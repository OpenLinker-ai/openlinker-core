package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/stretchr/testify/require"
)

func (f *adminFixture) sample() doc {
	if f.build == "" {
		return nil
	}
	var snapshot doc
	err := f.db.QueryRow(f.ctx, `SELECT jsonb_build_object(
		'db_time',clock_timestamp(),'mode',mode,'mode_epoch',mode_epoch,'incarnation',incarnation,
		'verified',verified,'sources',sources_enabled,'p1_sources',p1_sources_enabled,'notices',notices_enabled,
		'extensions',extensions,'items',(SELECT count(*) FROM work_items),
		'active_terms',(SELECT count(*) FROM work_terms WHERE ended_at IS NULL),
		'invalidations',(SELECT count(*) FROM work_invalidations),
		'decisions',(SELECT count(*) FROM work_decisions),
		'open_tickets',(SELECT count(*) FROM work_operations WHERE state='open'),
		'committed_tickets',(SELECT count(*) FROM work_operations WHERE state='committed'),
		'uncleared_jobs',(SELECT count(*) FROM work_deletion_jobs WHERE completed_at IS NULL))
		FROM work_mode WHERE singleton`).Scan(&snapshot)
	require.NoError(f.t, err)
	return snapshot
}

func (f *adminFixture) evidence(before doc, action, order, expected, actual string, payload doc) {
	if before == nil {
		return
	}
	f.step++
	proof := doc{"case": f.t.Name(), "build": f.build, "order": order, "step": f.step, "command": action,
		"fixture": "synthetic", "actor": "operations", "precondition": before, "after": f.sample(),
		"expected": expected, "actual": actual, "visible_fields": slices.Sorted(maps.Keys(payload))}
	f.t.Logf("WORK_ADMIN_PROOF %s", encoded(f.t, proof))
}

func (f *adminFixture) compete(n int, action string, input [2][]byte, rejection string) int {
	t := f.t
	before := f.sample()
	var out, diagnostic [2]string
	var pair [2]error
	var elapsed [2]time.Duration
	attempt := func(k int) {
		started := time.Now()
		out[k], diagnostic[k], pair[k] = f.call(action, input[k])
		elapsed[k] = time.Since(started)
	}
	order := "concurrent"
	if n < 2 {
		order = fmt.Sprintf("first-%d", n)
		attempt(n)
		attempt(1 - n)
		require.NoError(t, pair[n])
	} else {
		start := make(chan struct{})
		var wg sync.WaitGroup
		for k := range pair {
			wg.Add(1)
			go func() { defer wg.Done(); <-start; attempt(k) }()
		}
		close(start)
		wg.Wait()
	}
	require.NotEqual(t, pair[0] == nil, pair[1] == nil)
	winner := 0
	if pair[0] != nil {
		winner = 1
	}
	require.Empty(t, diagnostic[winner])
	require.Empty(t, out[1-winner])
	var rejected struct {
		Error string `json:"error"`
	}
	code := "unexpected"
	if json.Unmarshal([]byte(diagnostic[1-winner]), &rejected) == nil {
		switch rejected.Error {
		case "unconfirmed", "old_generation", "evidence_unavailable", "evidence_rejected", "mode_rejected", "incomplete_inventory", "database_unavailable":
			code = rejected.Error
		}
	}
	if code != rejection || elapsed[0] >= 4*time.Second || elapsed[1] >= 4*time.Second {
		t.Logf("WORK_ADMIN_COMPETITION action=%s round=%d winner=%d times_ms=%d,%d rejected=%s", action, n, winner, elapsed[0].Milliseconds(), elapsed[1].Milliseconds(), code)
	}
	require.JSONEq(t, string(encoded(t, doc{"error": rejection})), diagnostic[1-winner])
	var result doc
	require.NoError(t, json.Unmarshal([]byte(out[winner]), &result))
	f.evidence(before, action, order, "one success and "+rejection, fmt.Sprintf("success-%d and %s", winner, rejection), result)
	return winner
}

func testBuildHash(f *adminFixture) {
	if os.Getenv("WORK_ADMIN_TEST_EVIDENCE") == "1" {
		bin, err := os.ReadFile(f.bin)
		require.NoError(f.t, err)
		f.build = checksum(bin)
	}
}
