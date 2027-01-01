package collaboration_test

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (p *checkProbe) requiredSetup() {
	p.t.Helper()
	p.who = "O"
	p.connection = p.lab.connect(p.reviewProbe, p.who)
	draft := p.create("controlled regression")
	selected := p.lab.policy(p.connection, 0)
	selected["publication"] = reviewJSON{"owner_term": p.term["O"], "mode": "self", "policy": "independent", "initial_reviewer": "pending", "brief_ref": draft["brief_ref"], "extensions": reviewJSON{}}
	preview := p.actNext(reviewWrite{p.who, "required.policy", p.path + "/policy-previews", draft["revision"].(string), reviewJSON{"item_id": p.item}, selected}, 201)
	published := p.actNext(reviewWrite{p.who, "required.publish", p.path + "/publish", draft["revision"].(string), reviewJSON{"item_id": p.item}, reviewJSON{"preview_ref": preview["preview_ref"], "publication": selected["publication"], "coordination": selected["coordination"]}}, 200)
	p.setGroup(published["group_id"].(string))
	p.bindCurrent()
	p.lab.merge()
	p.lab.drain(p.reviewProbe)
}
func (p *checkProbe) bindCurrent() {
	p.t.Helper()
	g := p.groupRead()
	require.Equal(p.t, false, g["bound"])
	x := g["X"].(string)
	candidate := p.actNext(reviewWrite{p.who, "required.recheck", p.route + "/eligibility", x, reviewJSON{"group_id": p.group}, reviewJSON{"connection_ref": p.connection}}, 201)
	p.actNext(reviewWrite{p.who, "required.bind", p.route + "/bind", x, reviewJSON{"group_id": p.group}, reviewJSON{"connection_ref": p.connection, "eligibility_ref": candidate["eligibility_ref"]}}, 200)
}
func (p *checkProbe) execPreview() reviewWrite {
	p.t.Helper()
	g := p.groupRead()
	require.True(p.t, g["bound"].(bool))
	require.True(p.t, g["prior_cleared"].(bool))
	require.NotEmpty(p.t, g["manifest_ref"], "reason %v", g["reason"])
	require.NotEmpty(p.t, g["planning_ref"])
	return reviewWrite{p.who, "regression.preview", p.route + "/execution-previews", g["X"].(string), reviewJSON{"group_id": p.group}, reviewJSON{"manifest_ref": g["manifest_ref"], "expected_seq": g["expected_seq"], "coordination": p.lab.coordination(g["planning_ref"], checkLabSequence(g["authors"]))}}
}
func (p *checkProbe) execStart() reviewWrite {
	p.t.Helper()
	w := p.execPreview()
	preview := p.actNext(w, 201)
	require.Len(p.t, preview["display"].(reviewJSON)["manifest"].(reviewJSON)["checkouts"], 2)
	return reviewWrite{p.who, "regression.start", p.route + "/regressions", w.condition, w.target, reviewJSON{"manifest_ref": w.input["manifest_ref"], "expected_seq": w.input["expected_seq"], "preview_ref": preview["preview_ref"]}}
}
func (p *checkProbe) start() string {
	p.t.Helper()
	result := p.actNext(p.execStart(), 201)
	require.NotContains(p.t, p.groupRead(), "manifest_ref")
	return result["run_ref"].(string)
}
func (p *checkProbe) run(r string) reviewJSON {
	p.t.Helper()
	return p.read(p.who, p.route+"/runs/"+r, 200)
}
func (p *checkProbe) stop(r string) {
	p.t.Helper()
	in := p.run(r)
	require.Equal(p.t, true, in["can_stop"])
	p.actNext(reviewWrite{p.who, "regression.stop", p.route + "/runs/" + r + "/stop", in["E"].(string), reviewJSON{"group_id": p.group, "run_ref": r}, reviewJSON{}}, 200)
}
func (p *checkProbe) reconcile() {
	p.t.Helper()
	p.exec("UPDATE work_regression_runs SET next_check_at=clock_timestamp() WHERE group_id=$1 AND cleared_at IS NULL", p.group)
	p.lab.drain(p.reviewProbe)
}

func TestNextRegressionG09G10G15APG(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	require.Equal(t, 1, checkLabSequence(p.groupRead()["expected_seq"]))
	old := p.execPreview()
	before := p.groupRead()
	require.NotEmpty(t, before["planning_scope_ref"])
	require.NotEmpty(t, before["hard_until"])
	p.poll()
	after := p.groupRead()
	require.Equal(t, before["planning_scope_ref"], after["planning_scope_ref"])
	require.Equal(t, before["hard_until"], after["hard_until"])
	require.Equal(t, old.input["manifest_ref"], after["manifest_ref"])
	p.noDisclosure(p.groupAction("tracking.end", "end", reviewJSON{"reason": "manual"}), 409, 404)
	stale := p.execStart()
	for i := range 2 {
		p.lab.set(i, func(r *checkLabTarget) { r.base = fmt.Sprintf("%040x", 1000) })
	}
	p.poll()
	p.noDisclosure(stale, 409)
	require.NotEqual(t, old.input["manifest_ref"], p.groupRead()["manifest_ref"])
	run := p.start()
	p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND planning->'selected_parts'='[]'::jsonb AND planning->>'scope'<>''", run)
	p.reconcile()
	require.Equal(t, "running", p.run(run)["status"])
	for i := range 2 {
		p.lab.set(i, func(r *checkLabTarget) { r.base = fmt.Sprintf("%040x", 1500) })
	}
	p.poll()
	p.lab.succeed()
	p.reconcile()
	verified := p.run(run)
	require.Equal(t, "verified", verified["status"])
	require.True(t, verified["applicable"].(bool))
	require.NotEmpty(t, verified["proof_ref"])
	require.Equal(t, 1, checkLabSequence(verified["used"]))
	proofPath := p.route + "/proofs/" + verified["proof_ref"].(string)
	proof := p.read(p.who, proofPath, 200)
	require.Equal(t, "passed", proof["projection"].(reviewJSON)["result"])
	p.read("outside", proofPath, 404)
	p.read("outside", p.route+"/runs/"+run, 404)
	p.checkHook(1)
	require.NotContains(t, p.run(run), "proof_ref")
	p.poll()
	require.Equal(t, verified["proof_ref"], p.run(run)["proof_ref"])
	p.lab.change("force_push")
	p.poll()
	require.NotContains(t, p.run(run), "proof_ref")
	require.NotContains(t, p.groupRead(), "manifest_ref")
	p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=1 AND reserved=0", p.group)
}

func TestNextRegressionG11Z03PG(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	start := p.execStart()
	tickets := [2]reviewJSON{p.signed(start), p.signed(start)}
	gate := make(chan struct{})
	var wait sync.WaitGroup
	var responses [2]reviewResponse
	for i := range 2 {
		wait.Add(1)
		go func() { defer wait.Done(); <-gate; responses[i] = p.commitAt(i, start, tickets[i]) }()
	}
	close(gate)
	wait.Wait()
	won := 0
	if responses[1].status == 201 {
		won = 1
	}
	require.Equal(t, 201, responses[won].status)
	require.Equal(t, 409, responses[1-won].status)
	r := responses[won].body["result"].(reviewJSON)["run_ref"].(string)
	p.lab.change("lost_create")
	errs := make(chan error, 2)
	for range 2 {
		go func() { errs <- p.lab.pump(p.reviewProbe) }()
	}
	for range 2 {
		require.NoError(t, <-errs)
	}
	require.Equal(t, "unknown", p.run(r)["status"])
	require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
	reply := p.commit(start, tickets[won], 200)
	require.Equal(t, r, reply["run_ref"])
	lookup := p.read(p.who, "/operations/"+tickets[won]["op_ref"].(string), 200)
	require.Equal(t, r, lookup["result"].(reviewJSON)["run_ref"])
	p.lab.change("missing")
	p.reconcile()
	require.Equal(t, 1, checkLabSequence(p.run(r)["reserved"]))
	require.NotContains(t, p.groupRead(), "manifest_ref")
	p.lab.change("")
	p.lab.succeed()
	p.reconcile()
	require.Equal(t, "verified", p.run(r)["status"])
	p.count(1, "SELECT count(*) FROM work_dispatch_permits WHERE group_id=$1", p.group)
	p.count(1, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1 AND seq=1 AND accepted_at IS NOT NULL AND cleared_at IS NOT NULL", p.group)
	require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
	require.Positive(t, p.lab.count("/v1/verify"))
}

func TestNextRegressionG12G13Z06Lab(t *testing.T) {
	for _, scenario := range []string{"reserved", "sealed_first", "accepted_first", "unknown", "late_code_failure", "late_success", "before_permit", "after_permit"} {
		t.Run(scenario, func(t *testing.T) {
			p := newCheckProbe(t, false)
			p.requiredSetup()
			r := p.start()
			switch scenario {
			case "reserved":
				p.stop(r)
			case "before_permit":
				p.lab.revoke(p.reviewProbe, p.who, p.connection)
			case "sealed_first":
				gate, release := p.lab.blockAt("/v1/create-or-get")
				done := make(chan error, 1)
				go func() { done <- p.lab.pump(p.reviewProbe) }()
				select {
				case <-gate:
				case <-time.After(5 * time.Second):
					t.Fatal("missing dispatch")
				}
				p.stop(r)
				p.reconcile()
				require.Equal(t, 1, p.lab.count("/v1/seal"))
				release()
				require.NoError(t, <-done)
			case "accepted_first":
				p.reconcile()
				p.stop(r)
				p.lab.change("stop_pending")
				p.reconcile()
				require.Equal(t, "stop_requested", p.run(r)["status"])
				require.NotContains(t, p.groupRead(), "manifest_ref")
				p.lab.change("")
			case "unknown":
				p.lab.change("dropped_create")
				p.reconcile()
				p.lab.change("missing")
				p.reconcile()
				require.Equal(t, 1, checkLabSequence(p.run(r)["reserved"]))
				p.stop(r)
			case "after_permit":
				p.lab.change("lost_create")
				p.reconcile()
				p.lab.revoke(p.reviewProbe, p.who, p.connection)
				p.lab.change("")
			default:
				p.reconcile()
				p.stop(r)
				if scenario == "late_code_failure" {
					p.lab.result("code_failed")
				} else {
					p.lab.succeed()
				}
			}
			p.reconcile()
			p.reconcile()
			p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND cleared_at IS NOT NULL AND NOT applicable", r)
			used := 1
			if scenario == "reserved" || scenario == "sealed_first" || scenario == "before_permit" || scenario == "unknown" {
				used = 0
			}
			if scenario == "before_permit" || scenario == "reserved" {
				require.Equal(t, 0, p.lab.count("/v1/create-or-get"))
			}
			p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND reserved=0 AND used=$2", p.group, used)
			if scenario == "late_code_failure" {
				require.Equal(t, "code_failed", p.groupRead()["reason"])
			}
			if scenario == "reserved" || scenario == "sealed_first" || scenario == "unknown" {
				require.Equal(t, 2, checkLabSequence(p.groupRead()["expected_seq"]))
			}
		})
	}
}

func TestNextRegressionG14X32PG(t *testing.T) {
	for _, fault := range []string{"missing_suite", "extra_suite", "duplicate_suite", "skipped", "dirty", "checkout", "environment", "configuration", "future", "contradict", "code_failed"} {
		t.Run(fault, func(t *testing.T) {
			p := newCheckProbe(t, false)
			p.requiredSetup()
			r := p.start()
			p.reconcile()
			p.lab.change(fault)
			expected := "quarantined"
			if fault == "code_failed" {
				p.lab.result("code_failed")
				expected = "code_failed"
			} else {
				p.lab.succeed()
			}
			p.reconcile()
			require.Equal(t, expected, p.run(r)["status"])
			require.NotContains(t, p.run(r), "proof_ref")
			require.NotContains(t, p.groupRead(), "manifest_ref")
			require.Equal(t, 1, checkLabSequence(p.run(r)["used"]))
		})
	}
}

func TestNextRegressionV09V10Z05Lab(t *testing.T) {
	for _, outcome := range []string{"passed", "environment_failed", "canceled"} {
		t.Run(outcome, func(t *testing.T) {
			p := newCheckProbe(t, false)
			p.requiredSetup()
			for i := 1; i <= 3; i++ {
				r := p.start()
				p.reconcile()
				p.lab.result(outcome)
				p.reconcile()
				v := p.run(r)
				require.Equal(t, i, checkLabSequence(v["used"]))
				require.Equal(t, 0, checkLabSequence(v["reserved"]))
				if outcome == "passed" {
					require.NotEmpty(t, v["proof_ref"])
					p.exec("UPDATE work_regression_runs SET ended_at=clock_timestamp()-interval '25 hours' WHERE id=$1", r)
					require.NotContains(t, p.run(r), "proof_ref")
				}
			}
			require.Equal(t, "exhausted", p.groupRead()["reason"])
			require.NotContains(t, p.groupRead(), "manifest_ref")
			require.Equal(t, 3, p.lab.count("/v1/create-or-get"))
		})
	}
}

func TestNextRegressionPlanningAndAdmissionHTTP(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	p.read(p.who, p.route+"?include_parts="+uuid.NewString(), 422)
	for _, bad := range []string{"planning_ref", "source_count", "margin_seconds", "acknowledged", "expected_seq", "manifest_ref"} {
		w := p.execPreview()
		coord := w.input["coordination"].(reviewJSON)
		switch bad {
		case "expected_seq":
			w.input[bad] = 2
		case "manifest_ref":
			w.input[bad] = uuid.NewString()
		case "planning_ref":
			coord[bad] = nil
		case "acknowledged":
			coord[bad] = false
		default:
			coord[bad] = 2
		}
		p.noDisclosure(w, 409, 422, 404)
	}
	w := p.execStart()
	p.exec("UPDATE work_check_previews SET expires_at=clock_timestamp()-interval '1 second',created_at=clock_timestamp()-interval '10 minutes' WHERE id=$1", w.input["preview_ref"])
	p.noDisclosure(w, 409, 410)
	p.count(0, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1", p.group)
	p.lab.registry["services"].([]reviewJSON)[0]["operations"] = []string{"create-or-get", "seal", "stop", "verify"}
	p.lab.save()
	require.NotContains(t, p.groupRead(), "manifest_ref")
}
