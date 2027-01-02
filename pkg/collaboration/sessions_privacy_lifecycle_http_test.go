package collaboration_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

func (p *flowProbe) addSessionObserver(who string) string {
	p.t.Helper()
	root := "/sessions/" + p.session
	before := p.get("L", root, 200)
	issued := p.write(flowWrite{"L", "session.invite", root + "/invitations", before["revision"].(string), flowJSON{"session_id": p.session}, flowJSON{"role": "observer", "share_history": true}}, 201)
	member := issued["member_id"].(string)
	p.write(flowWrite{who, "session.apply", "/session-invitations/apply", "", flowJSON{}, flowJSON{"token": issued["fragment"]}}, 200)
	p.get(who, root, 404)
	pending := p.get(who, "/session-invitations", 200)["items"].([]any)
	require.Len(p.t, pending, 1)
	candidate := pending[0].(flowJSON)
	require.Equal(p.t, member, candidate["member_id"])
	p.write(flowWrite{"L", "session.confirm", root + "/members/" + member + "/confirm", candidate["version"].(string),
		flowJSON{"session_id": p.session, "member_id": member},
		flowJSON{"applicant_ref": candidate["applicant_ref"], "check_code": candidate["check_code"], "share_history": true}}, 200)
	require.Equal(p.t, member, p.get(who, root, 200)["member_id"])
	return member
}

func (p *flowProbe) refillGateReviewer() string {
	p.t.Helper()
	issued := p.write(flowWrite{"O", "offer.issue", p.root() + "/offers", p.rev(), flowJSON{"item_id": p.item},
		flowJSON{"slot": "R1", "owner_term": p.terms["O"], "incumbent": nil, "reason_code": "vacancy", "replace": nil}}, 201)
	p.write(flowWrite{"R1", "offer.apply", "/offers/apply", "", flowJSON{}, flowJSON{"token": issued["fragment"]}}, 200)
	offer := "/offers/" + issued["offer_id"].(string)
	target := flowJSON{"offer_id": issued["offer_id"]}
	applied := p.get("R1", offer, 200)
	p.write(flowWrite{"O", "offer.verify", offer + "/verify", fmt.Sprint("F", applied["version"]), target,
		flowJSON{"slot": "R1", "owner_term": p.terms["O"], "applicant_ref": applied["applicant_ref"], "check_code": applied["check_code"]}}, 200)
	verified := p.get("R1", offer, 200)
	joined := p.write(flowWrite{"R1", "offer.accept", offer + "/accept", fmt.Sprint("F", verified["version"]), target,
		flowJSON{"slot": "R1", "brief_ref": verified["brief_ref"], "effects_ref": verified["effects_ref"]}}, 200)
	return joined["term_id"].(string)
}

func (p *flowProbe) pendingPrivateGate() flowJSON {
	p.t.Helper()
	d := p.start(2)
	p.write(p.confirm(d, 0), 200)
	d = p.drive(0)
	p.write(p.question(d, 1), 201)
	d = p.detail()
	require.Equal(p.t, "waiting_decision", d["status"])
	require.Len(p.t, p.get("R1", "/gates?view=mine", 200)["items"], 1)
	return d
}

func TestFlowHTTPGateBothMembershipGenerations(t *testing.T) {
	for _, removed := range []string{"seat", "session"} {
		t.Run(removed, func(t *testing.T) {
			p := newFlowProbe(t)
			oldTerm, oldMember := p.terms["R1"], p.member
			d := p.pendingPrivateGate()
			gate := flowGateAt(d, 1)["gate_id"].(string)
			old := p.answer(d, 1, "select")
			key := p.check("answer", p.ticket(old), 201)["key"].(string)
			session := "/sessions/" + p.session
			p.get("R1", "/gates/"+gate, 200)
			if removed == "seat" {
				p.write(flowWrite{"R1", "term.end", p.root() + "/terms/" + oldTerm + "/end", "T1", flowJSON{"item_id": p.item, "term_id": oldTerm}, flowJSON{"actor_term": oldTerm, "reason_code": "leave"}}, 200)
				p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND ended_at IS NOT NULL", oldTerm)
				require.Equal(t, oldMember, p.get("R1", session, 200)["member_id"])
				p.get("R1", "/gates/"+gate, 404)
				p.terms["R1"] = p.refillGateReviewer()
				require.NotEqual(t, oldTerm, p.terms["R1"])
				require.Equal(t, oldMember, p.get("R1", session, 200)["member_id"])
			} else {
				p.write(flowWrite{"R1", "session.leave", "/session-invitations/" + oldMember + "/leave", "G3", flowJSON{"member_id": oldMember}, flowJSON{}}, 200)
				p.get("R1", session, 404)
				p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND ended_at IS NULL", oldTerm)
				p.get("R1", p.root(), 200)
				p.get("R1", "/gates/"+gate, 404)
				p.member = p.addSessionObserver("R1")
				require.NotEqual(t, oldMember, p.member)
				require.Equal(t, oldTerm, p.terms["R1"])
			}
			p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND ended_at IS NULL AND slot='R1' AND user_id=$2", p.terms["R1"], p.users["R1"])
			p.count(1, "SELECT count(*) FROM work_session_members WHERE id=$1 AND status='active' AND user_id=$2", p.member, p.users["R1"])
			p.get("R1", p.root(), 200)
			p.get("R1", "/gates/"+gate, 404)
			require.Empty(t, p.get("R1", "/gates?view=mine", 200)["items"])
			for replica := range p.api {
				require.Contains(t, []int{404, 409, 410}, p.send(replica, old, key).code)
			}
			fresh := p.answer(d, 1, "select")
			require.Contains(t, []int{404, 409, 410}, p.ticket(fresh).code)
			p.count(1, "SELECT count(*) FROM work_gates WHERE id=$1 AND status='closed'", gate)
			p.count(1, "SELECT count(*) FROM work_flows WHERE id=$1 AND status='stopped'", p.flow)
			p.count(1, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
		})
	}
}

func gateCheckPublic(t *testing.T, raw string) {
	t.Helper()
	for _, hidden := range []string{"private-question-marker", "private-decision-marker", "unchosen-marker", "private-note-marker", "private-derived-marker", "private-plan-", "hand-written-evidence", "private-file-marker"} {
		require.NotContains(t, raw, hidden)
	}
}

func (p *flowProbe) gatePublicReader() func(string, string, int) string {
	p.t.Helper()
	server := httptest.NewServer(p.api[1])
	server.Client().Timeout = 10 * time.Second
	p.t.Cleanup(server.Close)
	return func(who, path string, want int) string {
		p.t.Helper()
		req, err := http.NewRequestWithContext(p.ctx, http.MethodGet, server.URL+"/api/v1"+path, nil)
		require.NoError(p.t, err)
		req.Header.Set("Authorization", "Bearer "+p.tokens[who])
		req.Header.Set("Origin", "https://flows.example.test")
		req.Header.Set("X-Collaboration-Schema", "1")
		resp, err := server.Client().Do(req)
		require.NoError(p.t, err)
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		require.NoError(p.t, err)
		require.Equal(p.t, want, resp.StatusCode, path)
		raw := string(data)
		gateCheckPublic(p.t, raw)
		return raw
	}
}

func (p *flowProbe) gatePublicTurn(text string) (string, string) {
	p.t.Helper()
	out := p.write(flowWrite{"L", "session.send", "/sessions/" + p.session + "/messages", "", flowJSON{"session_id": p.session}, flowJSON{"text": text, "reference": nil}}, 201)
	turn := out["turn_id"].(string)
	var run string
	require.Eventually(p.t, func() bool {
		return p.pool.QueryRow(p.ctx, `SELECT r.id::text FROM runs r JOIN work_session_turns t ON t.run_id=r.id
            WHERE t.id=$1 AND t.session_id=$2 AND r.status='success'`, turn, p.session).Scan(&run) == nil
	}, 5*time.Second, 20*time.Millisecond)
	return turn, run
}

func (p *flowProbe) gateArtifact(run, name, text string) string {
	p.t.Helper()
	id := uuid.NewString()
	p.exec(`INSERT INTO run_artifacts(id,run_id,artifact_type,title,content,visibility)
        VALUES($1,$2,'text',$3,jsonb_build_object('text',$4::text),'shared')`, id, run, name, text)
	return id
}

func TestFlowHTTPGatePrivateChoiceAcrossSessionExpansion(t *testing.T) {
	t.Setenv("WORK_NOTICES_ENABLED", "true")
	p := newFlowProbe(t)
	cfg, err := config.Load()
	require.NoError(t, err)
	previous := *cfg
	require.NoError(t, p.pool.QueryRow(p.ctx, "SELECT notices_enabled FROM work_mode WHERE singleton").Scan(&previous.WorkNoticesEnabled))
	require.NoError(t, collaboration.ChangeMode(p.ctx, p.pool, cfg))
	defer func() { require.NoError(t, collaboration.ChangeMode(p.ctx, p.pool, &previous)) }()
	notices := collaboration.NewHandler(p.pool, cfg, nil)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		p.mu.Lock()
		p.received = append(p.received, string(data))
		p.mu.Unlock()
		output := "shared-safe-response"
		if bytes.Contains(data, []byte("private-decision-marker")) {
			output = "private-derived-marker"
		}
		result := flowJSON{"message": output}
		var request struct {
			Input flowJSON `json:"input"`
		}
		if json.Unmarshal(data, &request) == nil && request.Input["message"] == "shared-before" {
			result["artifact"] = flowJSON{"artifact_id": "visible", "type": "text", "visibility": "shared", "title": "visible.txt", "text": "visible-document"}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(flowJSON{"output": result})
	}))
	t.Cleanup(endpoint.Close)
	p.exec("UPDATE agents SET endpoint_url=$2 WHERE id=$1", p.agent, endpoint.URL)
	read := p.gatePublicReader()
	session := "/sessions/" + p.session
	first, firstRun := p.gatePublicTurn("shared-before")
	legacy := p.gateArtifact(firstRun, "legacy.txt", "visible-document")
	cursor := p.get("R1", session+"/events", 200)["cursor"].(string)
	beforeJoining := p.get("outsider", "/session-events", 200)["cursor"].(string)
	d := p.pendingPrivateGate()
	gate := flowGateAt(d, 1)["gate_id"].(string)
	require.Contains(t, fmt.Sprint(p.get("R1", "/gates/"+gate, 200)), "private-question-marker")
	for _, who := range []string{"O", "outsider"} {
		read(who, "/collaboration/gates/"+gate, 404)
	}
	for _, who := range []string{"R1", "L"} {
		read(who, "/collaboration"+session, 200)
		read(who, "/collaboration/session-events", 200)
		read(who, "/collaboration/notices", 200)
	}
	p.write(p.answer(d, 1, "select"), 200)
	d = p.detail()
	require.Equal(t, "private-note-marker", flowGateAt(d, 1)["note"])
	p.write(p.confirm(d, 1), 200)
	d = p.drive(1)
	require.Equal(t, "completed", d["status"])
	stage := flowStageAt(d, 1)
	require.Contains(t, fmt.Sprint(stage["output"]), "private-derived-marker")
	var child string
	require.NoError(t, p.pool.QueryRow(p.ctx, "SELECT run_id::text FROM workflow_private_children WHERE workflow_run_id=$1", stage["run_id"]).Scan(&child))
	hidden := p.gateArtifact(child, "private-file-marker.txt", "private-derived-marker")
	p.count(1, "SELECT count(*) FROM runs WHERE id=$1 AND input::text LIKE '%private-decision-marker%' AND output::text LIKE '%private-derived-marker%'", child)
	p.count(0, "SELECT count(*) FROM work_session_turns WHERE run_id=$1", child)
	p.count(0, "SELECT count(*) FROM work_session_turns WHERE session_id=$1 AND id<>$2", p.session, first)
	p.count(0, "SELECT count(*) FROM run_effect_outbox WHERE run_id=$1", child)
	for _, query := range []string{
		"INSERT INTO run_delegations(parent_run_id,child_run_id,caller_agent_id,reason) VALUES($1,$2,$3,'private child')",
		"INSERT INTO run_mcp_tool_calls(parent_run_id,run_id,parent_attempt_id,binding_id) VALUES($1,$2,gen_random_uuid(),$3)",
	} {
		_, err = p.pool.Exec(p.ctx, query, child, firstRun, p.agent)
		require.ErrorContains(t, err, "private workflow route forbidden")
	}
	p.count(0, "SELECT count(*) FROM run_delegations WHERE parent_run_id=$1", child)
	p.count(0, "SELECT count(*) FROM run_mcp_tool_calls WHERE parent_run_id=$1", child)
	p.addSessionObserver("outsider")
	read("outsider", "/collaboration/gates/"+gate, 404)
	read("outsider", "/collaboration"+p.root()+"/flows/"+p.flow, 404)
	require.Empty(t, p.get("outsider", "/gates?view=mine", 200)["items"])
	for _, suffix := range []string{"", "/messages", "/artifacts", "/events", "/conversation-runs", "/deliveries"} {
		read("L", "/runs/"+child+suffix, 404)
	}
	p.write(flowWrite{"L", "session.resend", session + "/turns/" + child + "/resend", "", flowJSON{"session_id": p.session, "turn_id": child}, flowJSON{}}, 404)
	p.write(flowWrite{"L", "session.send", session + "/messages", "", flowJSON{"session_id": p.session}, flowJSON{"text": "shared-request", "reference": flowJSON{"gate_id": gate}}}, 422)
	p.write(flowWrite{"L", "session.send", session + "/messages", "", flowJSON{"session_id": p.session}, flowJSON{"text": "shared-request", "reference": nil, "file_urls": []any{"/api/v1/runs/" + child + "/artifacts/" + hidden}}}, 422)
	latest, latestRun := p.gatePublicTurn("shared-after")
	p.mu.Lock()
	received := append([]string(nil), p.received...)
	p.mu.Unlock()
	require.Len(t, received, 4)
	require.Contains(t, received[0], "shared-before")
	require.Contains(t, received[1], "private-plan-0")
	require.Contains(t, received[2], "private-decision-marker")
	for _, secret := range []string{"private-note-marker", "hand-written-evidence", "private-question-marker", "unchosen-marker"} {
		require.NotContains(t, received[2], secret)
	}
	require.Contains(t, received[3], "shared-after")
	gateCheckPublic(t, received[3])
	p.count(2, "SELECT count(*) FROM work_session_turns WHERE session_id=$1", p.session)
	catchup := read("R1", "/collaboration"+session+"/events?after="+url.QueryEscape(cursor), 200)
	require.Contains(t, catchup, "finished")
	joined := read("outsider", "/collaboration/session-events?after="+url.QueryEscape(beforeJoining), 200)
	require.Contains(t, joined, "finished")
	for _, path := range []string{"/runs", "/dashboard", "/creator/agents/" + p.agent + "/runs", "/creator/agents/" + p.agent + "/runtime-workbench", "/call-records?view=all"} {
		summary := read("L", path, 200)
		require.NotContains(t, summary, child)
		require.Contains(t, summary, latestRun)
	}
	for _, who := range []string{"R1", "L", "outsider"} {
		require.Contains(t, read(who, "/collaboration/sessions", 200), p.session)
		detail := read(who, "/collaboration"+session, 200)
		for _, public := range []string{"shared-before", "shared-after", "shared-safe-response", "visible.txt"} {
			require.Contains(t, detail, public)
		}
		require.NotContains(t, detail, hidden)
		require.NotContains(t, detail, "legacy.txt")
		var body flowJSON
		require.NoError(t, json.Unmarshal([]byte(detail), &body))
		var safe string
		for _, raw := range body["turns"].([]any) {
			row := raw.(flowJSON)
			if row["turn_id"] == first {
				files := row["files"].([]any)
				require.Len(t, files, 1)
				safe = files[0].(flowJSON)["file_id"].(string)
			}
		}
		require.NotEmpty(t, safe)
		read(who, "/collaboration/session-events", 200)
		page := p.get(who, session+"/turns?limit=1", 200)
		gateCheckPublic(t, fmt.Sprint(page))
		require.Equal(t, latest, page["items"].([]any)[0].(flowJSON)["turn_id"])
		next := "/collaboration" + session + "/turns?limit=1&cursor=" + url.QueryEscape(page["next_cursor"].(string))
		require.Contains(t, read(who, next, 200), first)
		for _, turn := range []string{first, latest, child} {
			base := "/collaboration" + session + "/turns/" + turn + "/files/"
			read(who, base+hidden, 404)
			read(who, base+legacy, 404)
			if turn == first {
				require.Equal(t, "visible-document", strings.TrimSpace(read(who, base+safe, 200)))
			}
		}
	}
	preview := p.preview()
	sent := p.write(p.submit(preview, p.write(preview, 201)), 201)
	require.NoError(t, notices.Tick(p.ctx))
	review := "/collaboration" + p.root() + "/reviews/" + sent["review_id"].(string)
	require.Contains(t, read("R1", review, 200), "separate disclosure")
	for _, who := range []string{"O", "L", "R1"} {
		for _, path := range []string{"/items", p.root(), p.root() + "/activity", "/actions", "/notices"} {
			read(who, "/collaboration"+path, 200)
		}
	}
	rows := p.get("R1", "/notices", 200)["items"].([]any)
	require.NotEmpty(t, rows)
	for _, row := range rows {
		read("R1", "/collaboration/notices/"+row.(flowJSON)["notice_id"].(string), 200)
	}
}
