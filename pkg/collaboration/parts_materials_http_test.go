package collaboration_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (c *b1Client) upload(actor, path, name string) b1JSON {
	c.t.Helper()
	i := c.get(actor, path, 200)
	k := b1Row(i["brief"].(b1JSON), "criteria", 0)["id"]
	data := []byte("private file " + name)
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	reserve := b1JSON{"lead_term": b1Seat(i, "L"), "target_version": i["next_version"], "criterion_id": k, "name": name,
		"media_type": "text/plain", "size": len(data), "sha256": digest, "expires_at": time.Now().UTC().Add(12 * 24 * time.Hour).Format(time.RFC3339)}
	out := c.write(b1Write{actor, "file.reserve", path + "/files", i["revision"].(string), reserve}, 201)
	p := path + "/files/" + out["file_id"].(string)
	generation := out["upload_generation"]
	chunk := b1Write{actor, "file.chunk", p + "/chunks/0", fmt.Sprint("C", generation), b1JSON{"upload_generation": generation, "offset": 0, "length": len(data), "sha256": digest}}
	status, ticket := c.issue(chunk)
	c.check("chunk ticket", status, ticket, 201)
	status, stored := c.rawRequest(1, actor, "PUT", "/api/v1/collaboration"+chunk.route, "application/octet-stream", data, ticket["key"].(string), chunk.condition)
	c.check("chunk", status, stored, 200)
	read := c.get(actor, p, 200)
	c.write(b1Write{actor, "file.complete", p + "/complete", fmt.Sprint("U", read["version"]), b1JSON{"upload_generation": generation}}, 200)
	require.NoError(c.t, collaboration.RunFileScans(c.t.Context(), c.pool))
	read = c.get(actor, p, 200)
	require.Equal(c.t, "ready", read["status"])
	return b1JSON{"file_id": read["file_id"], "version": read["version"], "criterion_id": k}
}

func (c *b1Client) source(actor string) string {
	c.t.Helper()
	return c.runSources(actor)[0]
}

func (c *b1Client) runSources(actors ...string) []string {
	c.t.Helper()
	var before string
	require.NoError(c.t, c.pool.QueryRow(c.t.Context(), "SELECT mode FROM runtime_cluster_control WHERE singleton_id=1").Scan(&before))
	_, err := c.pool.Exec(c.t.Context(), "UPDATE runtime_cluster_control SET mode='normal' WHERE singleton_id=1")
	require.NoError(c.t, err)
	defer func() {
		_, restoreErr := c.pool.Exec(context.Background(), "UPDATE runtime_cluster_control SET mode=$1 WHERE singleton_id=1", before)
		require.NoError(c.t, restoreErr)
	}()
	var entered atomic.Int32
	ready := make(chan struct{})
	bodies := make([][]byte, len(actors))
	for n := range actors {
		var first sync.Once
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			first.Do(func() {
				if entered.Add(1) == int32(len(actors)) {
					close(ready)
				}
			})
			select {
			case <-ready:
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"output":{"text":"private runtime output"}}`))
			case <-r.Context().Done():
			case <-time.After(10 * time.Second):
				http.Error(w, "parallel run did not enter", http.StatusGatewayTimeout)
			}
		}))
		defer server.Close()
		agent := uuid.NewString()
		_, err = c.pool.Exec(c.t.Context(), `INSERT INTO agents(id,creator_id,slug,name,description,endpoint_url,price_per_call_cents,tags,lifecycle_status,visibility,certification_status)
			VALUES($1,$2,$3,'local-only source','synthetic',$4,0,'{}','active','public','unreviewed')`, agent, c.users["A"], "parts-"+agent, server.URL)
		require.NoError(c.t, err)
		bodies[n], err = json.Marshal(b1JSON{"agent_id": agent, "input": b1JSON{"text": "private runtime input"}})
		require.NoError(c.t, err)
	}
	statuses := make([]int, len(actors))
	results := make([]b1JSON, len(actors))
	var responses sync.WaitGroup
	responses.Add(len(actors))
	for n, actor := range actors {
		go func() {
			defer responses.Done()
			statuses[n], results[n] = c.rawRequest(n%len(c.servers), actor, "POST", "/api/v1/run", "application/json", bodies[n], uuid.NewString(), "")
		}()
	}
	responses.Wait()
	refs := make([]string, len(actors))
	for n, actor := range actors {
		c.check("capture run", statuses[n], results[n], 200, 201)
		require.Equal(c.t, "success", results[n]["status"])
		require.NoError(c.t, c.pool.QueryRow(c.t.Context(), "SELECT source_id::text FROM work_run_origins WHERE user_id=$1 AND run_id=$2", c.users[actor], results[n]["run_id"]).Scan(&refs[n]))
	}
	return refs
}

func TestPartsMaterialScopesHTTP(t *testing.T) {
	c := b1StartWithMaterials(t, true)
	parent := c.parent(1)
	child := c.child(parent, "D", 0)
	srcD := c.source("D")
	fileD := c.upload("D", child, "child-file.txt")
	bodyD := c.childDraft(child, "D", true)
	bodyD["source_ref"] = srcD
	bodyD["extensions"].(b1JSON)["files"] = []any{fileD}
	sent := c.write(c.preview(child, "D", bodyD, 201), 201)
	c.decide(child, "B", sent, "accepted")
	attempt := c.assembly(parent, 0)
	draft := attempt.input["draft"].(b1JSON)
	draft["source_ref"] = srcD
	c.write(attempt, 409)
	draft["source_ref"] = c.source("B")
	draft["extensions"].(b1JSON)["files"] = []any{fileD}
	c.write(attempt, 404, 409, 422)
	parentFile := c.upload("B", parent, "parent-file.txt")
	draft["extensions"].(b1JSON)["files"] = []any{parentFile}
	c.write(attempt, 201)
	c.request(parent, 0)
	permission := c.consent("D", "agree")
	disclosure := c.get("D", "/inclusions/"+permission.target()["inclusion_id"].(string), 200)
	raw, err := json.Marshal(disclosure)
	require.NoError(t, err)
	for _, value := range []any{srcD, draft["source_ref"], fileD["file_id"], parentFile["file_id"], "parent-file.txt", "private runtime"} {
		require.NotContains(t, string(raw), value)
	}
	c.write(permission, 200)
	result := c.write(c.preview(parent, "B", c.ready(parent), 201), 201)
	view := c.get("C", parent+"/deliveries/"+result["delivery_id"].(string), 200)
	require.Equal(t, parentFile["file_id"], b1Row(view, "files", 0)["file_id"])
	require.Equal(t, "success", view["source_fact"].(b1JSON)["status"])
	raw, err = json.Marshal(view)
	require.NoError(t, err)
	for _, value := range []any{srcD, fileD["file_id"], "child-file.txt", "private runtime", "local-only source"} {
		require.NotContains(t, string(raw), value)
	}
	c.decide(parent, "C", result, "accepted")
}

func TestPartsMaterialRevocationHTTP(t *testing.T) {
	for _, material := range []string{"file", "source"} {
		t.Run(material, func(t *testing.T) {
			c := b1StartWithMaterials(t, true)
			parent := c.parent(1)
			c.submitChild(parent, "D", 0, true)
			save := c.assembly(parent, 0)
			draft := save.input["draft"].(b1JSON)
			var file b1JSON
			if material == "file" {
				file = c.upload("B", parent, "withdrawn.txt")
				draft["extensions"].(b1JSON)["files"] = []any{file}
			} else {
				draft["source_ref"] = c.source("B")
			}
			d := c.write(save, 201)
			c.request(parent, 0)
			c.write(c.consent("D", "agree"), 200)
			held := c.preview(parent, "B", c.ready(parent), 201)
			original := *c.cfg
			if file != nil {
				c.cfg.WorkExtensions = "parts:on,consensus:on"
			} else {
				c.cfg.WorkSourcesEnabled = false
			}
			c.get("B", parent+"/assemblies/current", 409)
			require.NoError(t, collaboration.NewHandler(c.pool, c.cfg, nil).Tick(t.Context()))
			*c.cfg = original
			require.Equal(t, d["draft_id"], c.current(parent)["draft_id"])
			require.NotNil(t, c.current(parent)["submission"])
			if file != nil {
				path := parent + "/files/" + file["file_id"].(string)
				info := c.get("B", path, 200)
				c.write(b1Write{"B", "file.cancel", path + "/cancel", fmt.Sprint("U", info["version"]), b1JSON{"upload_generation": info["upload_generation"]}}, 200)
			} else {
				cfg := *c.cfg
				cfg.WorkSourcesEnabled = false
				require.NoError(t, collaboration.ChangeMode(t.Context(), c.pool, &cfg))
				require.NoError(t, collaboration.ChangeMode(t.Context(), c.pool, c.cfg))
			}
			require.NoError(t, collaboration.NewHandler(c.pool, c.cfg, nil).Tick(t.Context()))
			require.Zero(t, c.count("SELECT count(*) FROM assembly_drafts WHERE id=$1 AND closed_at IS NULL", d["draft_id"]))
			c.write(held, 404, 409, 410)
			require.Nil(t, c.current(parent))
			require.Zero(t, c.count("SELECT count(*) FROM assembly_selections WHERE draft_id=$1", d["draft_id"]))
			require.Zero(t, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state IN ('agreed','consumed')", d["draft_id"]))
		})
	}
}

func TestPartsUnrelatedFileSwitchPreservesSourceWithdrawal(t *testing.T) {
	c := b1StartWithMaterials(t, true)
	parent := c.parent(1)
	c.submitChild(parent, "D", 0, true)
	save := c.assembly(parent, 0)
	source := c.source("B")
	save.input["draft"].(b1JSON)["source_ref"] = source
	d := c.write(save, 201)
	c.request(parent, 0)
	c.write(c.consent("D", "agree"), 200)
	c.cfg.WorkExtensions = "parts:on,consensus:on"
	require.NotNil(t, c.current(parent)["submission"])
	tag, err := c.pool.Exec(t.Context(), "DELETE FROM work_run_origins WHERE source_id=$1", source)
	require.NoError(t, err)
	require.EqualValues(t, 1, tag.RowsAffected())
	require.Nil(t, c.current(parent))
	require.Zero(t, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state IN ('agreed','consumed')", d["draft_id"]))
}

func TestPartsChildFileLossHTTP(t *testing.T) {
	for _, phase := range []string{"pending", "accepted"} {
		t.Run(phase, func(t *testing.T) {
			c := b1StartWithMaterials(t, true)
			parent := c.parent(1)
			child := c.child(parent, "D", 0)
			file := c.upload("D", child, "child-evidence.txt")
			body := c.childDraft(child, "D", true)
			body["extensions"].(b1JSON)["files"] = []any{file}
			sent := c.write(c.preview(child, "D", body, 201), 201)
			if phase == "accepted" {
				c.decide(child, "B", sent, "accepted")
			}
			d := c.write(c.assembly(parent, 0), 201)
			c.request(parent, 0)
			approve := c.consent("D", "agree")
			c.write(approve, 200)
			observe := func(status string) {
				t.Helper()
				_, err := c.pool.Exec(t.Context(), "UPDATE work_files SET availability=$2 WHERE id=$1", file["file_id"], status)
				require.NoError(t, err)
			}
			observe("unknown")
			require.Equal(t, d["draft_id"], c.current(parent)["draft_id"])
			observe("missing")
			if phase == "accepted" {
				result := c.write(c.preview(parent, "B", c.ready(parent), 201), 201)
				c.decide(parent, "C", result, "accepted")
				return
			}
			require.Nil(t, c.current(parent))
			row := b1Row(c.get("B", parent+"/parts", 200), "items", 0)
			require.Nil(t, row["candidate"])
			require.Equal(t, "linked", row["status"])
			require.Equal(t, "invalidated", c.get("D", "/inclusions/"+approve.target()["inclusion_id"].(string), 200)["state"])
			require.Zero(t, c.count("SELECT count(*) FROM assembly_selections WHERE draft_id=$1", d["draft_id"]))
			require.Zero(t, c.count("SELECT count(*) FROM part_candidates WHERE delivery_id=$1", sent["delivery_id"]))
			require.Equal(t, 1, c.count("SELECT count(*) FROM work_reviews WHERE delivery_id=$1 AND status='void' AND void_reason='file_unavailable'", sent["delivery_id"]))
		})
	}
}

func TestPartsParallelSourcesAndConsensusHTTP(t *testing.T) {
	c := b1StartWithMaterials(t, true)
	created := c.write(b1Write{"A", "item.create", "/items", "", b1JSON{"create_id": nil, "draft": b1Brief("combined review", "first check", "second check")}}, 201)
	parent := "/items/" + created["item_id"].(string)
	i := c.get("A", parent, 200)
	keys, seats := []any{}, []any{}
	for _, r := range i["brief"].(b1JSON)["criteria"].([]any) {
		key := r.(b1JSON)["id"]
		keys = append(keys, key)
		seats = append(seats, b1JSON{"criterion_ids": []any{key}, "requirement": "verify independently"})
	}
	ext := b1JSON{"parts": seats, "review_mode": "unanimous", "reviewer_count": 2, "owner_slot": "R2"}
	c.write(b1Write{"A", "item.publish", parent + "/publish", i["revision"].(string), b1JSON{"owner_term": b1Seat(i, "O"), "mode": "request", "policy": "assignable", "initial_reviewer": "owner", "brief_ref": i["brief_ref"], "extensions": ext}}, 200)
	c.assign(parent, "A", "C", "R1")
	c.assign(parent, "A", "B", "L")
	authors := []string{"D", "H"}
	children := []string{c.child(parent, "D", 0), c.child(parent, "H", 1)}
	sources := c.runSources(authors...)
	var users, agents, runs int
	var start, finish time.Time
	require.NoError(t, c.pool.QueryRow(t.Context(), `SELECT count(DISTINCT r.user_id),count(DISTINCT r.agent_id),count(DISTINCT r.id),max(r.started_at),min(r.finished_at)
		FROM runs r JOIN work_run_origins o ON o.run_id=r.id AND o.user_id=r.user_id AND o.agent_id=r.agent_id
		WHERE o.source_id IN ($1,$2) AND o.status='success' AND r.finished_at IS NOT NULL`, sources[0], sources[1]).Scan(&users, &agents, &runs, &start, &finish))
	require.Equal(t, 2, users)
	require.Equal(t, 2, agents)
	require.Equal(t, 2, runs)
	t.Logf("two principals, agents and runs with common interval %s to %s, overlap %s", start.UTC().Format(time.RFC3339Nano), finish.UTC().Format(time.RFC3339Nano), finish.Sub(start))
	require.True(t, start.Before(finish), "the two stored intervals must overlap strictly")
	for n, actor := range authors {
		body := c.childDraft(children[n], actor, true)
		body["source_ref"] = sources[n]
		sent := c.write(c.preview(children[n], actor, body, 201), 201)
		c.decide(children[n], "B", sent, "accepted")
	}
	save := c.assembly(parent, 0, 1)
	save.input["draft"].(b1JSON)["extensions"].(b1JSON)["files"] = []any{c.upload("B", parent, "before-replacement.txt")}
	d := c.write(save, 201)
	collect := func() {
		t.Helper()
		c.request(parent, 0, 1)
		for _, actor := range authors {
			c.write(c.consent(actor, "agree"), 200)
		}
	}
	collect()
	held := c.preview(parent, "B", c.ready(parent), 201)
	changed := c.upload("B", parent, "final.txt")
	current := c.current(parent)
	edit := c.assembly(parent, 0, 1)
	edit.kind = "assembly.edit"
	edit.route = "/assemblies/" + d["draft_id"].(string)
	edit.condition = fmt.Sprint("A", current["version"])
	edit.input["draft"].(b1JSON)["extensions"].(b1JSON)["files"] = []any{changed}
	updated := c.write(edit, 200)
	require.Greater(t, updated["content_rev"].(float64), d["content_rev"].(float64))
	require.Nil(t, c.current(parent)["submission"])
	require.Equal(t, 2, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='invalidated'", d["draft_id"]))
	c.write(held, 409)
	collect()
	sent := c.write(c.preview(parent, "B", c.ready(parent), 201), 201)
	require.Equal(t, 2, c.count("SELECT count(DISTINCT author_id) FROM inclusions WHERE draft_id=$1 AND state='consumed'", d["draft_id"]))
	round := parent + "/rounds/" + sent["round_id"].(string)
	for _, who := range []string{"C", "A"} {
		view := c.get(who, round, 200)
		require.Len(t, view["contributions"], 2)
		require.Equal(t, changed["file_id"], b1Row(view, "files", 0)["file_id"])
		require.Nil(t, view["source_fact"])
		body := b1JSON{"base": view["base"], "decision": b1JSON{"outcome": "accepted", "criterion_ids": keys, "reason": nil}}
		c.write(b1Write{who, "round.vote", round + "/votes", fmt.Sprint("V", view["seat_version"]), body}, 200)
	}
	require.Equal(t, "accepted", c.get("B", parent, 200)["state"])
}
