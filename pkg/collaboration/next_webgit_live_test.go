package collaboration_test

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func checkWebSites(t *testing.T, test func(*testing.T, string)) {
	t.Helper()
	if os.Getenv("CHECKS_WEB_LIVE") != "1" {
		t.Skip("requires both Web workspaces and a dedicated local CHECKS_TEST_DATABASE_URL")
	}
	for _, site := range []string{"openlinker-web", "openlinker-core-web"} {
		t.Run(site, func(t *testing.T) { test(t, site) })
	}
}

func checkWebJourney(t *testing.T, p *reviewProbe, site string, entry reviewJSON, fn func(*json.Encoder, func(string))) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", "scripts/collaboration-next-checks-live.mjs")
	cmd.Dir = filepath.Join("..", "..", "..", site)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "TMPDIR=" + os.Getenv("TMPDIR"), "OL_COLLABORATION_WEB_DISPOSABLE=yes", "TZ=Asia/Singapore"}
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	defer func() {
		_ = stdin.Close()
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
	}()
	enc := json.NewEncoder(stdin)
	reader := bufio.NewScanner(stdout)
	diagnostic := regexp.MustCompile(`^progress [a-z0-9_./,: -]{1,192}$`)
	advance := func(message string) {
		t.Helper()
		for reader.Scan() {
			line := reader.Text()
			if diagnostic.MatchString(line) {
				t.Log(line)
				continue
			}
			require.True(t, line == message, "expected Web milestone %s", message)
			return
		}
		require.NoError(t, reader.Err())
		t.Fatalf("Web runner ended before %s", message)
	}
	accounts := reviewJSON{}
	for who := range p.token {
		accounts[who] = reviewJSON{"jwt": p.token[who], "id": p.user[who]}
	}
	require.NoError(t, enc.Encode(reviewJSON{"core": p.api[0].URL, "site": p.cfg.FrontendURL, "item": p.item, "accounts": accounts, "entry": entry}))
	fn(enc, advance)
	require.NoError(t, stdin.Close())
	require.NoError(t, cmd.Wait())
}

func TestNextWebGitLiveHTTP(t *testing.T) {
	checkWebSites(t, func(t *testing.T, site string) {
		p := newCheckProbe(t, false)
		p.lab.registry["installations"].([]reviewJSON)[0]["authorize_url"] = "https://identity.example.test/authorize"
		p.lab.save()
		p.lab.attachWorker(p.reviewProbe)
		p.create("Check workflow")
		checkWebJourney(t, p.reviewProbe, site, reviewJSON{"scenario": "delivery"}, func(enc *json.Encoder, advance func(string)) {
			advance("published")
			var mandatory, private string
			group := func(required bool, dest *string) {
				t.Helper()
				require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT id::text FROM work_check_groups WHERE item_id=$1 AND required=$2", p.item, required).Scan(dest))
			}
			group(true, &mandatory)
			p.invite("R1")
			offer := p.requiredOffer("L", "L", true)
			require.NoError(t, enc.Encode(reviewJSON{"offer": offer.target["offer_id"], "group": mandatory}))
			advance("bound")
			p.count(1, "SELECT count(*) FROM work_check_groups WHERE id=$1 AND lead_term IS NOT NULL AND connection_ref IS NOT NULL", mandatory)
			p.lab.set(1, func(r *checkLabTarget) { r.outcome = "pending" })
			require.NoError(t, enc.Encode(reviewJSON{}))
			advance("tracked")
			group(false, &private)
			p.setGroup(private)
			p.poll()
			require.NoError(t, enc.Encode(reviewJSON{"tracking": private}))
			advance("contacted")
			p.count(1, "SELECT count(*) FROM work_target_contacts WHERE group_id=$1", private)
			p.lab.set(0, func(r *checkLabTarget) { r.state = "merged"; r.outcome = "failure"; r.attempt++ })
			p.lab.set(1, func(r *checkLabTarget) { r.state = "draft"; r.outcome = "success" })
			p.poll()
			require.NoError(t, enc.Encode(reviewJSON{}))
			advance("rerun")
			p.lab.set(1, func(r *checkLabTarget) { r.state = "open"; r.branch = "elsewhere" })
			p.poll()
			require.NoError(t, enc.Encode(reviewJSON{}))
			advance("ended")
			p.count(1, "SELECT count(*) FROM work_check_groups WHERE id=$1 AND ended_at IS NOT NULL", private)
			p.lab.set(0, func(r *checkLabTarget) { r.outcome = "success"; r.attempt++ })
			p.lab.set(1, func(r *checkLabTarget) { r.branch = "main" })
			p.lab.merge()
			p.setGroup(mandatory)
			p.poll()
			require.NoError(t, enc.Encode(reviewJSON{}))
			advance("started")
			p.count(1, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1 AND seq=1", mandatory)
			p.lab.drain(p.reviewProbe)
			p.lab.succeed()
			p.lab.drain(p.reviewProbe)
			p.count(1, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1 AND proof_ref IS NOT NULL", mandatory)
			require.NoError(t, enc.Encode(reviewJSON{}))
			advance("submitted")
			p.count(1, "SELECT count(*) FROM work_delivery_attestations WHERE item_id=$1", p.item)
			p.lab.set(0, func(r *checkLabTarget) {
				r.head = "0000000000000000000000000000000000000f00"
				r.attempt++
				r.outcome = "failure"
			})
			p.poll()
			view := p.requiredGet("R1", p.path+"/checks", 200)
			seat := view["review"].(reviewJSON)
			require.NoError(t, enc.Encode(reviewJSON{"review": seat["review_id"]}))
			advance("accepted")
			p.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='accepted'", p.item)
			p.count(1, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1", mandatory)
		})
	})
}

func TestNextWebGitCustodyHTTP(t *testing.T) {
	checkWebSites(t, func(t *testing.T, site string) {
		j, p := checkIncoming(t)
		run := p.start()
		p.reconcile()
		p.lab.change("stop_pending")
		initial := reviewJSON{"scenario": "custody", "group": j.group, "run": run}
		checkWebJourney(t, p.reviewProbe, site, initial, func(enc *json.Encoder, advance func(string)) {
			advance("stop")
			p.reconcile()
			require.Equal(t, "stop_requested", p.run(run)["status"])
			offer, conn := j.candidate("L2")
			j.requiredWrite(offer, 200)
			p.who, p.connection = "L2", conn
			p.reconcile()
			p.read("L", p.route, 404)
			require.NoError(t, enc.Encode(reviewJSON{}))
			advance("rebound")
			p.poll()
			state := p.groupRead()
			require.Equal(t, true, state["bound"])
			require.Equal(t, false, state["prior_cleared"])
			require.NotContains(t, state, "manifest_ref")
			p.lab.change("")
			p.lab.succeed()
			p.reconcile()
			p.read("L", p.route+"/runs/"+run, 404)
			require.Equal(t, 2, checkLabSequence(p.groupRead()["expected_seq"]))
			require.NoError(t, enc.Encode(reviewJSON{}))
			advance("cleared")
			require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
			p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=1 AND reserved=0", j.group)
		})
	})
}

func TestNextWebGitAssemblyHTTP(t *testing.T) {
	checkWebSites(t, func(t *testing.T, site string) {
		t.Setenv("REQUIRED_TEST_DATABASE_URL", isolatedCheckDatabase(t))
		j := requiredReady(t, 2, 2)
		initial := reviewJSON{"scenario": "assembly", "group": j.group}
		checkWebJourney(t, j.reviewProbe, site, initial, func(enc *json.Encoder, advance func(string)) {
			advance("requested")
			j.count(2, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='proposed'", j.item)
			requests := reviewJSON{}
			for _, who := range []string{"D", "H"} {
				requests[who] = j.partsClient.consent(who, "agree").target()["inclusion_id"]
			}
			require.NoError(t, enc.Encode(requests))
			advance("granted")
			j.count(2, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='agreed'", j.item)
			require.NoError(t, enc.Encode(reviewJSON{}))
			advance("delivered")
			j.count(2, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='consumed'", j.item)
			seat := j.requiredGet("R1", j.path+"/checks", 200)["review"].(reviewJSON)
			require.NoError(t, enc.Encode(reviewJSON{"round": seat["round_id"]}))
			advance("voted")
			j.count(1, "SELECT count(*) FROM review_votes v JOIN review_rounds r ON r.id=v.round_id WHERE r.item_id=$1", j.item)
			scope := "local:proof:" + j.proof
			j.exec("DELETE FROM work_proof_dependencies WHERE proof_ref=$1 AND scope_id=$2", j.proof, scope)
			require.NoError(t, enc.Encode(reviewJSON{}))
			advance("pending")
			j.count(1, "SELECT count(*) FROM review_votes v JOIN review_rounds r ON r.id=v.round_id WHERE r.item_id=$1", j.item)
			j.exec("INSERT INTO work_proof_dependencies(proof_ref,scope_id) VALUES($1,$2)", j.proof, scope)
			require.NoError(t, enc.Encode(reviewJSON{}))
			advance("approved")
			j.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='accepted'", j.item)
			tx, err := j.pool.Begin(t.Context())
			require.NoError(t, err)
			defer tx.Rollback(t.Context())
			j.revocation(scope, tx)
			require.NoError(t, tx.Commit(t.Context()))
			deadline := time.Now().Add(10 * time.Second)
			for {
				j.tick()
				var applied bool
				require.NoError(t, j.pool.QueryRow(t.Context(), "SELECT applied_at IS NOT NULL FROM work_proof_losses WHERE scope_id=$1", scope).Scan(&applied))
				if applied {
					break
				}
				require.True(t, time.Now().Before(deadline), "proof revocation missed its processing deadline")
				time.Sleep(25 * time.Millisecond)
			}
			j.tick()
			j.count(1, "SELECT count(*) FROM work_delivery_attestations WHERE item_id=$1 AND corrected_at IS NOT NULL", j.item)
			require.NoError(t, enc.Encode(reviewJSON{}))
			advance("corrected")
		})
	})
}

func TestNextWebGitRevisionHTTP(t *testing.T) {
	checkWebSites(t, func(t *testing.T, site string) {
		t.Setenv("REQUIRED_TEST_DATABASE_URL", isolatedCheckDatabase(t))
		j := requiredReady(t, 2, 1)
		send := func(version int) string {
			t.Helper()
			path, first := j.assembly()
			j.ask(path, first)
			j.consent("D", "agree")
			view := j.requiredGet("L", path, 200)
			sent := j.requiredWrite(j.prepare(view["draft"].(reviewJSON)), 201)
			require.Equal(t, float64(version), sent["version"])
			j.count(0, "SELECT count(*) FROM work_required_ballots WHERE delivery_id=$1", sent["delivery_id"])
			return j.requiredGet("R1", j.path+"/checks", 200)["review"].(reviewJSON)["round_id"].(string)
		}
		first := send(1)
		checkWebJourney(t, j.reviewProbe, site, reviewJSON{"scenario": "revision", "round": first}, func(enc *json.Encoder, advance func(string)) {
			advance("returned")
			j.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='changes_requested'", j.item)
			second := send(2)
			require.NotEqual(t, first, second)
			require.NoError(t, enc.Encode(reviewJSON{"round": second}))
			advance("approved")
			j.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='accepted'", j.item)
			j.count(2, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='consumed'", j.item)
			j.count(4, "SELECT count(*) FROM work_required_ballots WHERE item_id=$1", j.item)
		})
	})
}

func TestNextWebGitLateHTTP(t *testing.T) {
	checkWebSites(t, func(t *testing.T, site string) {
		t.Setenv("REQUIRED_TEST_DATABASE_URL", isolatedCheckDatabase(t))
		j := requiredReady(t, 1, 1)
		path, _ := j.assembly()
		initial := reviewJSON{"scenario": "late", "group": j.group}
		checkWebJourney(t, j.reviewProbe, site, initial, func(enc *json.Encoder, advance func(string)) {
			previous := j.proof
			for attempt := 1; attempt <= 3; attempt++ {
				if attempt > 1 {
					advance("started")
					j.lab.drain(j.reviewProbe)
					j.lab.succeed()
					j.lab.drain(j.reviewProbe)
					require.NoError(t, j.pool.QueryRow(t.Context(), "SELECT id::text,proof_ref::text FROM work_regression_runs WHERE group_id=$1 AND seq=$2", j.group, attempt).Scan(&j.run, &j.proof))
					require.NotEqual(t, previous, j.proof)
					previous = j.proof
					require.NoError(t, enc.Encode(reviewJSON{}))
					advance("edited")
					view := j.requiredGet("L", path, 200)
					require.Equal(t, j.proof, view["proof_ref"])
					require.Len(t, view["requested_parts"], 1)
					require.NoError(t, enc.Encode(reviewJSON{}))
				}
				advance("asked")
				j.count(1, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='proposed'", j.item)
				j.exec("UPDATE work_regression_runs SET ended_at=clock_timestamp()-interval '25 hours' WHERE id=$1", j.run)
				j.consent("D", "agree")
				view := j.requiredGet("L", path, 200)
				require.Equal(t, false, view["applicable"])
				require.Nil(t, view["draft"])
				j.count(0, "SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='consumed'", j.item)
				require.NoError(t, enc.Encode(reviewJSON{}))
			}
			advance("exhausted")
			j.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", j.item)
			j.count(3, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1", j.group)
			require.Equal(t, 3, j.lab.count("/v1/create-or-get"))
		})
	})
}
