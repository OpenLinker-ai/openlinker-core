package runtime_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestNextBatchNegotiationAndOrdinaryRun(t *testing.T) {
	f := batchTestCore(t)
	old := f.parent.connect(runtime.RuntimeDelegatedRunReadFeature)
	require.NotContains(t, old["features"], batchParentFeature)
	require.NotContains(t, old["features"], batchPendingFeature)
	compatible := f.children[0].connect(batchFeatures(true)...)
	for _, name := range batchFeatures(true) {
		require.Contains(t, compatible["features"], name)
	}
	missing := f.children[1].connect(runtime.RuntimeDelegatedRunReadFeature, batchParentFeature)
	require.NotContains(t, missing["features"], batchParentFeature)
	require.Empty(t, f.web(f.actor, "delegation-options", "", nil, 200)["parents"])
	f.enable()
	require.Empty(t, f.web(f.actor, "delegation-options", "", nil, 200)["parents"])
	f.post("delegation-previews", f.plan, 409)
	require.Zero(t, f.number("SELECT count(*) FROM runs"))
	rec := f.do(presenceCall{method: "POST", path: "/api/v1/runs", token: presenceJWT(t, f.actor), headers: map[string]string{"Idempotency-Key": uuid.NewString()}, body: batchBody{"agent_id": f.parent.agent.id, "input": batchBody{"message": "hello"}, "metadata": batchBody{"_openlinker_runtime_authority": batchBody{"delegation_batch": batchBody{"role": "parent"}}}}})
	require.Contains(t, []int{200, 201, 202}, rec.Code, rec.Body.String())
	f.parent.accept("")
	f.parent.tool("delegate_batch", f.machine, 409)
	f.requireNoWork()
	f.parent.finish(f.parent.result(true), 200)
}

func TestNextBatchDisabledAndIdentity(t *testing.T) {
	f := batchTestCore(t)
	require.Equal(t, http.StatusUnauthorized, f.get(batchOwnerPath+"delegation-options", uuid.Nil).Code)
	f.parent.connect(batchFeatures(false)...)
	for _, child := range f.children {
		child.connect(batchFeatures(true)...)
	}
	require.Empty(t, f.web(f.actor, "delegation-options", "", nil, 200)["parents"])
	f.enable()
	require.Empty(t, f.web(f.stranger, "delegation-options", "", nil, 200)["parents"])
	f.web(f.stranger, "delegation-previews", uuid.NewString(), f.plan, 409)
	f.web(f.actor, "delegation-options?agent_id="+f.parent.agent.id.String()+"&agent_id="+uuid.NewString(), "", nil, 400)
	f.web(f.actor, "delegation-options?actor="+f.stranger.String(), "", nil, 400)
	options := f.web(f.actor, "delegation-options?agent_id="+f.parent.agent.id.String(), "", nil, 200)
	require.Len(t, options["parents"], 1)
	require.Len(t, options["parents"].([]any)[0].(batchBody)["targets"], 2)
	f.web(f.actor, "delegation-previews", "", f.plan, 400)
	f.post("delegation-previews", `{"launch_intent":"a","launch_intent":"b"}`, 400)
	f.exec(`UPDATE runtime_delegation_targets SET readonly_verified=false WHERE target_agent_id=$1`, f.children[0].agent.id)
	f.post("delegation-previews", f.plan, 409)
	f.requireNoWork()
}

func TestNextBatchExplicitDualRole(t *testing.T) {
	for _, dual := range []bool{false, true} {
		f := batchTestCore(t)
		f.enable()
		features := batchFeatures(true)
		if dual {
			features = append(features, "delegation_parent.v1")
		}
		hello := f.parent.connect(features...)
		for _, w := range f.children {
			w.connect(batchFeatures(true)...)
		}
		items := f.web(f.actor, "delegation-options", "", nil, 200)["parents"]
		if dual {
			require.Contains(t, hello["features"], "delegation_parent.v1")
			require.Len(t, items, 1)
		} else {
			require.Empty(t, items)
		}
	}
}

func TestNextBatchInvalidCombinationNeverConsumes(t *testing.T) {
	f := newBatchFixture(t)
	for name, mutate := range map[string]func(batchBody, []any){
		"same_target": func(_ batchBody, c []any) { c[1].(batchBody)["target_ref"] = c[0].(batchBody)["target_ref"] },
		"same_slot":   func(_ batchBody, c []any) { c[1].(batchBody)["slot"] = c[0].(batchBody)["slot"] },
		"new_input":   func(_ batchBody, c []any) { c[1].(batchBody)["input"] = batchBody{"message": "x", "credentials": true} },
		"large_input": func(_ batchBody, c []any) {
			c[1].(batchBody)["input"] = batchBody{"message": strings.Repeat("字", 4001)}
		},
		"join":          func(p batchBody, _ []any) { p["join"] = "any" },
		"minimum":       func(p batchBody, _ []any) { p["min_parallel"] = 0 },
		"maximum":       func(p batchBody, _ []any) { p["max_parallel"] = 3 },
		"negative_cost": func(p batchBody, _ []any) { p["cost_cap"] = -2 },
		"cost_mismatch": func(p batchBody, _ []any) { p["cost_cap"] = 5 },
		"deadline":      func(p batchBody, _ []any) { p["start_by"] = time.Now().UTC().Add(-time.Second) },
		"actor_spoof":   func(p batchBody, _ []any) { p["approved_by"] = f.actor },
		"parent_metadata": func(p batchBody, _ []any) {
			p["launch_input"].(batchBody)["metadata"] = batchBody{"policy": "override"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := batchCopy(t, f.plan)
			mutate(p, p["children"].([]any))
			rec := f.do(presenceCall{method: "POST", path: batchOwnerPath + "delegation-previews", body: p, headers: map[string]string{"Idempotency-Key": uuid.NewString()}, token: presenceJWT(t, f.actor)})
			require.Contains(t, []int{400, 409, 422}, rec.Code, rec.Body.String())
		})
	}
	require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_authorizations"))
	f.exec("UPDATE agents SET lifecycle_status='disabled' WHERE id=$1", f.children[1].agent.id)
	f.post("delegation-previews", f.plan, 409)
	f.exec("UPDATE agents SET lifecycle_status='active' WHERE id=$1", f.children[1].agent.id)
	f.exec("INSERT INTO agent_call_policies(agent_id,callable_by) VALUES($1,'private')", f.children[1].agent.id)
	f.post("delegation-previews", f.plan, 409)
	f.requireNoWork()
}

func TestNextBatchOwnerAuthorizationAndImmutableLaunch(t *testing.T) {
	f := newBatchFixture(t)
	key := uuid.NewString()
	preview := f.web(f.actor, "delegation-previews", key, f.plan, 201)
	require.Equal(t, "native_readonly_v1", preview["isolation"])
	require.Equal(t, f.actor.String(), preview["actor_ref"])
	require.Equal(t, []any{"summary"}, preview["return_fields"])
	require.Equal(t, batchCopy(t, f.plan), preview["plan"])
	require.Equal(t, "previewed", f.receipt()["state"])
	f.web(f.stranger, "delegation-authorizations?intent_id="+f.plan["launch_intent"].(string), "", nil, 404)
	confirm := batchBody{"preview_ref": preview["preview_ref"], "plan": f.plan}
	f.web(f.actor, "delegation-authorizations", key, confirm, 409)
	altered := batchCopy(t, confirm)
	altered["plan"].(batchBody)["children"].([]any)[0].(batchBody)["input"] = batchBody{"message": "changed"}
	f.post("delegation-authorizations", altered, 409)
	require.Equal(t, "previewed", f.receipt()["state"])
	confirmKey := uuid.NewString()
	authorized := f.web(f.actor, "delegation-authorizations", confirmKey, confirm, 201)
	require.Equal(t, "authorized", authorized["state"])
	require.Equal(t, authorized["authorization_ref"], f.web(f.actor, "delegation-authorizations", confirmKey, confirm, 200)["authorization_ref"])
	launch := f.launchBody(authorized)
	altered = batchCopy(t, launch)
	altered["launch_input"].(batchBody)["input"] = batchBody{"message": "not approved"}
	f.post("authorized-runs", altered, 409)
	require.Zero(t, f.number("SELECT count(*) FROM runs"))
	req := presenceCall{method: "POST", path: batchOwnerPath + "authorized-runs", token: presenceJWT(t, f.actor), headers: map[string]string{"Idempotency-Key": uuid.NewString()}, body: launch}
	out := make(chan *httptest.ResponseRecorder, 2)
	for range 2 {
		go func() { out <- f.do(req) }()
	}
	results := []int{}
	var runID string
	for range 2 {
		rec := <-out
		require.Contains(t, []int{200, 202}, rec.Code, rec.Body.String())
		results = append(results, rec.Code)
		reply := decodePresenceObject(t, rec.Body.Bytes())
		if runID == "" {
			runID = reply["run_id"].(string)
		}
		require.Equal(t, runID, reply["run_id"])
		require.Equal(t, "consumed", reply["state"])
	}
	require.ElementsMatch(t, []int{200, 202}, results)
	require.Equal(t, 1, f.number("SELECT count(*) FROM runs"))
	require.Equal(t, runID, f.receipt()["run_id"])
	refPath := "delegation-authorizations/" + authorized["authorization_ref"].(string)
	f.web(f.stranger, refPath, "", nil, 404)
	receipt := f.web(f.actor, refPath, "", nil, 200)
	raw, err := json.Marshal(receipt)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "batch-input")
	require.NotContains(t, string(raw), "batch-parent")
	require.Zero(t, f.number(`SELECT count(*) FROM runtime_delegation_authorizations a WHERE row_to_json(a)::text LIKE '%batch-input-%' OR row_to_json(a)::text LIKE '%batch-parent%'`))
	f.parent.accept("parent")
	f.parent.finish(f.parent.result(true), 200)
	f.requireNoWork()
}

func TestNextBatchRevocationAndPolicyRollback(t *testing.T) {
	for _, failure := range []string{"revoked", "pilot", "target_changed", "deployment", "unverified", "expired", "operator_changed"} {
		t.Run(failure, func(t *testing.T) {
			f := newBatchFixture(t)
			receipt := f.approve()
			switch failure {
			case "revoked":
				path := "delegation-authorizations/" + receipt["authorization_ref"].(string) + "/revoke"
				f.web(f.stranger, path, uuid.NewString(), batchBody{}, 404)
				require.Equal(t, "revoked", f.post(path, batchBody{}, 200)["state"])
			case "pilot":
				f.exec(`UPDATE runtime_delegation_pilots SET enabled=false`)
				f.exec(`UPDATE runtime_delegation_pilots SET enabled=true`)
			case "target_changed":
				f.exec(`UPDATE runtime_delegation_targets SET readonly_verified=false`)
				f.exec(`UPDATE runtime_delegation_targets SET readonly_verified=true`)
			case "deployment":
				f.exec(`UPDATE runtime_delegation_policy SET mode='disabled'`)
				f.exec(`UPDATE runtime_delegation_policy SET mode='on'`)
			case "unverified":
				f.exec(`UPDATE work_mode SET verified=false WHERE singleton`)
				t.Cleanup(func() { f.cleanup(`UPDATE work_mode SET verified=true WHERE singleton`) })
			case "expired":
				f.exec(`UPDATE runtime_delegation_authorizations SET issued_at=clock_timestamp()-interval '4 minutes',expires_at=clock_timestamp()`)
			case "operator_changed":
				f.exec(`UPDATE agents SET creator_id=$1 WHERE id=$2`, insertCreator(t, f.pool), f.children[0].agent.id)
			}
			rec := f.do(presenceCall{method: "POST", path: batchOwnerPath + "authorized-runs", body: f.launchBody(receipt), headers: map[string]string{"Idempotency-Key": uuid.NewString()}, token: presenceJWT(t, f.actor)})
			require.Contains(t, []int{404, 409, 410, 503}, rec.Code, rec.Body.String())
			require.Zero(t, f.number("SELECT count(*) FROM runs"))
			f.requireNoWork()
		})
	}
}
