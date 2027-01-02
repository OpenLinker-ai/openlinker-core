package collaboration_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
)

func (p *reviewProbe) attachEvidence(w reviewWrite, expires time.Time) reviewJSON {
	p.t.Helper()
	content := []byte("test evidence")
	hash := fmt.Sprintf("%x", sha256.Sum256(content))
	reserved := p.write(reviewWrite{"L", "file.reserve", p.path + "/files", w.condition, w.target, reviewJSON{
		"lead_term": p.term["L"], "target_version": 1, "criterion_id": "K1", "name": "checks.txt", "media_type": "text/plain",
		"size": len(content), "sha256": hash, "expires_at": expires.UTC().Format(time.RFC3339Nano),
	}}, 201)
	file := reserved["file_id"].(string)
	generation := reserved["upload_generation"]
	path := p.path + "/files/" + file
	part := reviewWrite{"L", "file.chunk", path + "/chunks/0", fmt.Sprint("C", generation),
		reviewJSON{"item_id": p.item, "file_id": file, "index": "0"}, reviewJSON{"upload_generation": generation, "offset": 0, "length": len(content), "sha256": hash}}
	ticket := p.check(part.kind, p.ticket(part), 201)
	uploaded := p.request(1, "L", http.MethodPut, "/collaboration"+part.path, ticket["key"].(string), part.condition, "application/octet-stream", content)
	p.result(part, ticket, uploaded, 200, false)
	current := p.get("L", path, 200)
	p.write(reviewWrite{"L", "file.complete", path + "/complete", fmt.Sprint("U", current["version"]),
		reviewJSON{"item_id": p.item, "file_id": file}, reviewJSON{"upload_generation": generation}}, 200)
	require.NoError(p.t, collaboration.RunFileScans(p.t.Context(), p.pool))
	ready := p.get("L", path, 200)
	require.Equal(p.t, "ready", ready["status"])
	return reviewJSON{"file_id": file, "version": ready["version"], "criterion_id": "K1"}
}

func (p *reviewProbe) evidenceStatus(file, status string) {
	p.t.Helper()
	ctx := p.t.Context()
	o := collaboration.FileAvailabilityObservation{ItemID: p.item, FileID: file, Status: status}
	require.NoError(p.t, p.pool.QueryRow(ctx, `SELECT f.object_id::text,f.version,f.sha256,f.scan_version,
			f.upload_generation,f.availability_version,m.deployment::text,m.incarnation,m.mode_epoch
		FROM work_files f JOIN work_mode m ON m.singleton WHERE f.item_id=$1 AND f.id=$2`, p.item, file).
		Scan(&o.ObjectID, &o.Version, &o.SHA256, &o.ScanVersion, &o.Generation, &o.AvailabilityVersion, &o.Deployment, &o.Incarnation, &o.ModeEpoch))
	require.NoError(p.t, collaboration.NewHandler(p.pool, p.cfg, nil).RecordFileAvailability(ctx, o))
}

func TestReviewsHTTPConsensusResumesBothSeatTicketsAfterEvidenceCheck(t *testing.T) {
	p := newReviewProbe(t, 3)
	p.exec(`UPDATE work_mode SET extensions='{"consensus":"on","files":"on"}' WHERE singleton`)
	w := p.preview("非必选附件实交后纳入全部复核", nil)
	selection := p.attachEvidence(w, time.Now().Add(10*24*time.Hour).Truncate(time.Second))
	w.input["draft"].(reviewJSON)["extensions"] = reviewJSON{"files": []any{selection}}
	shown := p.write(w, 201)
	sent := p.write(p.submit(w, shown), 201)
	path := p.reviewPath(sent)
	require.Equal(t, shown["disclosure"].(reviewJSON)["files"], p.get("R1", path, 200)["files"])
	p.write(p.answer("R1", sent, ""), 200)
	next, returned := p.answer("R2", sent, ""), p.answer("R3", sent, "复测证据还需补充")
	a, b := p.check(next.kind, p.ticket(next), 201), p.check(returned.kind, p.ticket(returned), 201)
	fid := selection["file_id"].(string)
	p.evidenceStatus(fid, "unknown")
	p.check("approval paused", p.send(0, next, a), 503)
	p.check("return paused", p.send(1, returned, b), 503)
	require.Empty(t, p.get("R2", path, 200)["allowed_actions"])
	require.Equal(t, []any{"withdraw"}, p.get("L", path, 200)["allowed_actions"])
	require.Equal(t, "open", p.get("R2", "/operations/"+a["op_ref"].(string), 200)["state"])
	require.Equal(t, "open", p.get("R3", "/operations/"+b["op_ref"].(string), 200)["state"])
	p.count(1, "SELECT count(*) FROM review_votes WHERE round_id=$1", sent["round_id"])
	p.evidenceStatus(fid, "available")
	require.Equal(t, "recorded", p.result(next, a, p.send(1, next, a), 200, false)["outcome"])
	require.Equal(t, "changes_requested", p.result(returned, b, p.send(0, returned, b), 200, false)["outcome"])
	require.Equal(t, "复测证据还需补充", p.get("L", p.path+"/work", 200)["last_change"].(reviewJSON)["reason"])
}

func TestReviewsHTTPPreviewRechecksFileLifetimeAfterSourceLock(t *testing.T) {
	p := newReviewProbe(t, 1)
	p.exec(`UPDATE work_mode SET extensions='{"consensus":"on","files":"on"}' WHERE singleton`)
	_, _, run := p.sourceAgent()
	runID := run("L")
	var sourceID string
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT source_id FROM work_run_origins WHERE run_id=$1", runID).Scan(&sourceID))
	w := p.preview("等来源锁时跨过文件七日门槛", sourceID)
	var lastEligible time.Time
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT clock_timestamp()+interval '3 seconds'").Scan(&lastEligible))
	file := p.attachEvidence(w, lastEligible.Add(7*24*time.Hour))
	w.input["draft"].(reviewJSON)["extensions"] = reviewJSON{"files": []any{file}}
	ticket := p.check(w.kind, p.ticket(w), 201)
	tx, err := p.pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	var pid int32
	require.NoError(t, tx.QueryRow(t.Context(), "SELECT pg_backend_pid() FROM work_run_origins WHERE run_id=$1 FOR UPDATE", runID).Scan(&pid))
	waiting := make(chan reviewResponse, 1)
	go func() { waiting <- p.send(1, w, ticket) }()
	p.waiter(pid)
	var remaining time.Duration
	require.NoError(t, tx.QueryRow(t.Context(), "SELECT (extract(epoch FROM $1::timestamptz-clock_timestamp())*1000000000)::bigint", lastEligible).Scan(&remaining))
	require.Positive(t, remaining)
	<-time.After(remaining + time.Millisecond)
	require.NoError(t, tx.Commit(t.Context()))
	failure := p.check("preview after source lock", <-waiting, 409)
	require.Equal(t, "file_expiry_too_soon", failure["error"].(reviewJSON)["details"].(reviewJSON)["reason"])
	p.count(0, "SELECT count(*) FROM work_previews WHERE item_id=$1", p.item)
}

func reviewContributionRanges() []any {
	return []any{reviewJSON{"field": "summary", "criterion_id": nil, "start": 0, "end": 2}}
}

func newReviewChild(t *testing.T) (*reviewProbe, *reviewProbe, reviewJSON) {
	t.Helper()
	p := newReviewAccounts(t, []string{"O", "L", "R1", "R2", "D"})
	require.NoError(t, collaboration.ChangeMode(t.Context(), p.pool, p.cfg))
	draft := p.create("协作验收")
	criterion := draft["brief"].(reviewJSON)["criteria"].([]any)[0].(reviewJSON)["id"]
	parts := []any{reviewJSON{"criterion_ids": []any{criterion}, "requirement": "检查库存"}}
	p.write(reviewWrite{"O", "item.publish", p.path + "/publish", draft["revision"].(string), reviewJSON{"item_id": p.item},
		reviewJSON{"owner_term": p.term["O"], "mode": "request", "policy": "independent", "initial_reviewer": "pending", "brief_ref": draft["brief_ref"],
			"extensions": reviewJSON{"parts": parts, "review_mode": "unanimous", "reviewer_count": 2, "owner_slot": nil}}}, 200)
	for _, who := range []string{"R1", "R2", "L"} {
		p.invite(who)
	}
	view := p.get("L", p.path+"/parts", 200)
	part := view["items"].([]any)[0].(reviewJSON)
	created := p.write(reviewWrite{"L", "part.child", p.path + "/parts/" + part["part_id"].(string) + "/children", view["revision"].(string),
		reviewJSON{"item_id": p.item, "part_id": part["part_id"]}, reviewJSON{"lead_term": p.term["L"], "generation": part["generation"],
			"draft": reviewBrief("child-private-D"), "purpose": "deliver to coordinator", "accept_dual_role": true}}, 201)
	child := *p
	child.item = created["child_id"].(string)
	child.path = "/items/" + child.item
	child.token = map[string]string{"O": p.token["L"], "L": p.token["D"]}
	child.window = map[string]string{"O": p.window["L"], "L": p.window["D"]}
	child.user = map[string]string{"O": p.user["L"], "L": p.user["D"]}
	child.term = map[string]string{"O": child.get("O", child.path+"/staffing", 200)["owner_term"].(string)}
	child.invite("L")
	w := child.preview("仓D-private-D", nil)
	childInfo := child.get("L", child.path+"/parts", 200)["child"].(reviewJSON)
	w.input["draft"].(reviewJSON)["extensions"] = reviewJSON{"assembly": reviewJSON{"link_ref": childInfo["link_ref"],
		"ranges": reviewContributionRanges(), "sole_author": true, "can_disclose": true}}
	sent := child.write(child.submit(w, child.write(w, 201)), 201)
	return p, &child, sent
}

func TestReviewsHTTPChildReviewFollowsPartAvailability(t *testing.T) {
	p, child, sent := newReviewChild(t)
	base := child.reviewPath(sent)
	first := child.get("O", base, 200)
	require.NotEmpty(t, first["child"])
	require.Contains(t, first["allowed_actions"], "accept")
	p.get("O", base, 404)
	p.get("R1", base, 404)
	changed := *p.cfg
	changed.WorkExtensions = "files:on,consensus:on"
	require.NoError(t, collaboration.ChangeMode(t.Context(), p.pool, &changed))
	review := child.get("O", base, 200)
	require.NotContains(t, review, "child")
	require.Equal(t, first["summary"], review["summary"])
	require.Equal(t, first["base"], review["base"])
	require.Empty(t, review["allowed_actions"])
	child.write(child.answer("O", sent, ""), 409)
	require.Equal(t, []any{"withdraw"}, child.get("L", base, 200)["allowed_actions"])
	child.write(child.withdraw(sent), 200)
	require.Equal(t, "void", child.get("O", base, 200)["status"])
}

func TestReviewsHTTPConsensusPreservesConsentedContribution(t *testing.T) {
	p, child, childSent := newReviewChild(t)
	require.Equal(t, "accepted", child.write(child.answer("O", childSent, ""), 200)["outcome"])
	group := p.get("L", p.path+"/parts", 200)
	part := group["items"].([]any)[0].(reviewJSON)
	selection := reviewJSON{"part_id": part["part_id"], "generation": part["generation"], "delivery_id": childSent["delivery_id"],
		"purpose": "inspection", "ranges": reviewContributionRanges()}
	draft := p.preview("汇总", nil).input["draft"]
	p.write(reviewWrite{"L", "assembly.create", p.path + "/assemblies", group["revision"].(string), reviewJSON{"item_id": p.item},
		reviewJSON{"lead_term": p.term["L"], "target_version": group["next_version"], "draft": draft, "selections": []any{selection}}}, 201)
	current := p.get("L", p.path+"/assemblies/current", 200)["assembly"].(reviewJSON)
	p.write(reviewWrite{"L", "assembly.request", "/assemblies/" + current["draft_id"].(string) + "/request-consent", fmt.Sprint("A", current["version"]),
		reviewJSON{"draft_id": current["draft_id"]}, reviewJSON{"lead_term": p.term["L"], "content_rev": current["content_rev"], "part_ids": []any{part["part_id"]}}}, 200)
	inclusion := p.get("D", "/inclusions?view=mine", 200)["items"].([]any)[0].(reviewJSON)
	path := "/inclusions/" + inclusion["inclusion_id"].(string)
	detail := p.get("D", path, 200)
	disclosure := detail["disclosure"].(reviewJSON)
	require.Contains(t, reviewsWire(t, disclosure), "仓D")
	require.NotContains(t, reviewsWire(t, disclosure), "private-D")
	p.write(reviewWrite{"D", "inclusion.agree", path + "/agree", fmt.Sprint("K", detail["version"]),
		reviewJSON{"inclusion_id": inclusion["inclusion_id"]}, reviewJSON{"draft_id": disclosure["draft_id"], "content_rev": disclosure["content_rev"],
			"disclosure_ref": disclosure["disclosure_ref"]}}, 200)
	current = p.get("L", p.path+"/assemblies/current", 200)["assembly"].(reviewJSON)
	saved := current["draft"].(reviewJSON)
	saved["extensions"].(reviewJSON)["assembly"] = current["submission"]
	w := p.preview("汇总", nil)
	w.input["draft"] = saved
	sent := p.write(p.submit(w, p.write(w, 201)), 201)
	route := p.reviewPath(sent)
	view := p.get("R1", route, 200)
	require.Len(t, view["contributions"], 1)
	require.Contains(t, reviewsWire(t, view["contributions"]), "仓D")
	for _, hidden := range []string{"private-D", p.user["D"], childSent["delivery_id"].(string), "source_ref", "child_id"} {
		require.NotContains(t, reviewsWire(t, view), hidden)
	}
	p.get("D", route, 404)
	require.Equal(t, "recorded", p.write(p.answer("R1", sent, ""), 200)["outcome"])
	last := p.answer("R2", sent, "")
	disabled := *p.cfg
	disabled.WorkExtensions = "consensus:on,files:on"
	require.NoError(t, collaboration.ChangeMode(t.Context(), p.pool, &disabled))
	paused := p.get("R2", route, 200)
	require.Empty(t, paused["allowed_actions"])
	require.Equal(t, view["contributions"], paused["contributions"])
	p.write(last, 409)
	require.NoError(t, collaboration.ChangeMode(t.Context(), p.pool, p.cfg))
	require.Equal(t, "accepted", p.write(last, 200)["outcome"])
	require.Equal(t, view["contributions"], p.get("O", route, 200)["contributions"])
	p.get("D", route, 404)
}
