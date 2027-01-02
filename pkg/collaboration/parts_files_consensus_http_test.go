package collaboration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

type partsConsensus struct {
	*b1Client
	evidence                                 *filesHTTP
	nodes                                    [2]*httptest.Server
	voters                                   []string
	criteria                                 []any
	path, item, draft, file, delivery, round string
}

func newPartsConsensus(t *testing.T, seats int) *partsConsensus {
	t.Helper()
	return seedPartsConsensus(t, b1StartWithMaterials(t, true), seats)
}

func seedPartsConsensus(t *testing.T, c *b1Client, seats int) *partsConsensus {
	t.Helper()
	p := &partsConsensus{b1Client: c, voters: []string{"C", "E", "N", "X", "Y"}[:seats]}
	p.evidence = &filesHTTP{t: t, p: c.pool, handler: collaboration.NewHandler(c.pool, c.cfg, nil)}
	for n, api := range c.servers {
		p.nodes[n] = httptest.NewServer(api)
		p.nodes[n].Client().Timeout = 10 * time.Second
		t.Cleanup(p.nodes[n].Close)
	}
	for _, actor := range append([]string{"A", "B", "D", "H"}, p.voters...) {
		if c.users[actor] != "" {
			continue
		}
		c.users[actor] = uuid.NewString()
		var version int64
		require.NoError(t, c.pool.QueryRow(t.Context(), `INSERT INTO users(id,email,display_name,password_hash)
            VALUES($1,$2,$3,'synthetic') RETURNING token_version`, c.users[actor], c.users[actor]+"@example.invalid", actor).Scan(&version))
		token, err := auth.GenerateTokenWithVersion(c.users[actor], c.cfg.JWTSecret, time.Hour, version)
		require.NoError(t, err)
		c.tokens[actor] = token
		c.window[actor] = c.get(actor, "/capabilities", 200)["intent_window"].(string)
	}
	created := c.write(b1Write{"A", "item.create", "/items", "", b1JSON{"create_id": nil, "draft": b1Brief("joined evidence", "site one", "site two")}}, 201)
	p.item = created["item_id"].(string)
	p.path = "/items/" + p.item
	before := c.get("A", p.path, 200)
	requirements := []any{}
	for _, criterion := range before["brief"].(b1JSON)["criteria"].([]any) {
		id := criterion.(b1JSON)["id"]
		p.criteria = append(p.criteria, id)
		requirements = append(requirements, b1JSON{"criterion_ids": []any{id}, "requirement": "independent evidence"})
	}
	extensions := b1JSON{"parts": requirements, "review_mode": "unanimous", "reviewer_count": seats, "owner_slot": nil,
		"file_requirements": []any{b1JSON{"criterion_id": p.criteria[0], "min_count": 1}}}
	c.write(b1Write{"A", "item.publish", p.path + "/publish", before["revision"].(string), b1JSON{"owner_term": b1Seat(before, "O"),
		"mode": "request", "policy": "independent", "initial_reviewer": "pending", "brief_ref": before["brief_ref"], "extensions": extensions}}, 200)
	for index, actor := range p.voters {
		c.assign(p.path, "A", actor, fmt.Sprint("R", index+1))
	}
	c.assign(p.path, "A", "B", "L")
	for index, actor := range []string{"D", "H"} {
		c.submitChild(p.path, actor, index, true)
	}
	return p
}

func (p *partsConsensus) assemblyFile(ref b1JSON) b1Write {
	p.t.Helper()
	draft := p.assembly(p.path, 0, 1)
	draft.input["draft"].(b1JSON)["extensions"].(b1JSON)["files"] = []any{ref}
	return draft
}

func (p *partsConsensus) grants(first, second string) b1JSON {
	p.t.Helper()
	p.request(p.path, 0, 1)
	p.write(p.consent(first, "agree"), 200)
	require.Nil(p.t, p.current(p.path)["submission"])
	require.Zero(p.t, p.count("SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='consumed'", p.item))
	p.write(p.consent(second, "agree"), 200)
	return p.ready(p.path)
}

func (p *partsConsensus) ticketFor(w b1Write) b1JSON {
	p.t.Helper()
	status, ticket := p.issue(w)
	p.check(w.kind+" ticket", status, ticket, 201)
	return ticket
}

func (p *partsConsensus) applyAt(node *httptest.Server, w b1Write, ticket b1JSON, status int) b1JSON {
	p.t.Helper()
	raw, err := json.Marshal(w.input)
	require.NoError(p.t, err)
	req, err := http.NewRequestWithContext(p.t.Context(), http.MethodPost, node.URL+"/api/v1/collaboration"+w.route, bytes.NewReader(raw))
	require.NoError(p.t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+p.tokens[w.actor])
	req.Header.Set("Origin", p.cfg.FrontendURL)
	req.Header.Set("X-Collaboration-Schema", "1")
	req.Header.Set("If-Match", fmt.Sprintf("%q", w.condition))
	req.Header.Set("Idempotency-Key", ticket["key"].(string))
	res, err := node.Client().Do(req)
	require.NoError(p.t, err)
	defer res.Body.Close()
	var body b1JSON
	require.NoError(p.t, json.NewDecoder(res.Body).Decode(&body))
	p.check(w.kind, res.StatusCode, body, status)
	if status >= 400 {
		return body
	}
	require.Equal(p.t, "committed", body["state"])
	require.Equal(p.t, ticket["op_ref"], body["op_ref"])
	return body
}

func partsConsensusAPI(t *testing.T, pool *pgxpool.Pool, cfg *config.Config) *echo.Echo {
	t.Helper()
	api := echo.New()
	api.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	coreapi.Register(ctx, api, pool, cfg, coreapi.Options{CoreInstanceID: uuid.New()})
	return api
}

func (p *partsConsensus) noFallback(w b1Write, ticket b1JSON) b1JSON {
	p.t.Helper()
	for _, profile := range []struct{ enabled, reason string }{
		{"files:on,consensus:on", "parts_disabled"},
		{"parts:on,consensus:on", "files_disabled"},
		{"parts:on,files:on", "review_unavailable"},
	} {
		cfg := *p.cfg
		cfg.WorkExtensions = profile.enabled
		limited := httptest.NewServer(partsConsensusAPI(p.t, p.pool, &cfg))
		limited.Client().Timeout = 10 * time.Second
		p.t.Cleanup(limited.Close)
		status, state, reason := 409, "rejected", profile.reason
		if w.kind == "round.vote" && profile.enabled == "parts:on,files:on" {
			status, state, reason = 404, "open", "unavailable"
		}
		denied := p.applyAt(limited, w, ticket, status)
		require.Equal(p.t, reason, denied["error"].(b1JSON)["details"].(b1JSON)["reason"])
		if w.kind == "delivery.submit" {
			require.Zero(p.t, p.count("SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item))
			require.Equal(p.t, 2, p.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='agreed'", p.draft))
		} else {
			require.Equal(p.t, len(p.voters)-1, p.count("SELECT count(*) FROM review_votes WHERE round_id=$1", p.round))
			require.Zero(p.t, p.count("SELECT count(*) FROM round_results WHERE round_id=$1", p.round))
		}
		receipt := p.get(w.actor, "/operations/"+ticket["op_ref"].(string), 200)
		require.Equal(p.t, state, receipt["state"])
		if receipt["state"] == "rejected" {
			ticket = p.ticketFor(w)
		}
	}
	return ticket
}

func (p *partsConsensus) deliver(draft b1JSON, restricted bool) {
	p.t.Helper()
	submit := p.preview(p.path, "B", draft, 201)
	ticket := p.ticketFor(submit)
	if restricted {
		ticket = p.noFallback(submit, ticket)
	}
	original := p.applyAt(p.nodes[0], submit, ticket, 201)
	replay := p.applyAt(p.nodes[1], submit, ticket, 200)
	require.Equal(p.t, false, original["replayed"])
	require.Equal(p.t, true, replay["replayed"])
	require.Equal(p.t, original["result"], replay["result"])
	sent := original["result"].(b1JSON)
	p.delivery, p.round = sent["delivery_id"].(string), sent["round_id"].(string)
	require.Empty(p.t, sent["review_id"])
	require.Equal(p.t, 2, p.count("SELECT count(DISTINCT author_id) FROM inclusions WHERE draft_id=$1 AND state='consumed'", p.draft))
	require.Equal(p.t, 2, p.count("SELECT count(*) FROM part_delivery_authors WHERE delivery_id=$1", p.delivery))
	require.Equal(p.t, len(p.voters), p.count("SELECT count(*) FROM round_members WHERE round_id=$1", p.round))
	require.Equal(p.t, 1, p.count("SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item))
	require.Equal(p.t, 1, p.count("SELECT count(*) FROM review_rounds WHERE item_id=$1", p.item))
}

func (p *partsConsensus) vote(actor string) b1Write {
	p.t.Helper()
	round := p.path + "/rounds/" + p.round
	view := p.get(actor, round, 200)
	require.Equal(p.t, "pending", view["status"])
	require.Len(p.t, view["contributions"], 2)
	require.Equal(p.t, p.file, b1Row(view, "files", 0)["file_id"])
	return b1Write{actor, "round.vote", round + "/votes", fmt.Sprint("V", view["seat_version"]),
		b1JSON{"base": view["base"], "decision": b1JSON{"outcome": "accepted", "criterion_ids": p.criteria, "reason": nil}}}
}

func (p *partsConsensus) pendingLastVote() (b1Write, b1JSON) {
	p.t.Helper()
	last := p.vote(p.voters[len(p.voters)-1])
	ticket := p.ticketFor(last)
	for n, actor := range p.voters[:len(p.voters)-1] {
		vote := p.vote(actor)
		result := p.applyAt(p.nodes[n%2], vote, p.ticketFor(vote), 200)["result"].(b1JSON)
		require.Equal(p.t, "recorded", result["outcome"])
		require.Equal(p.t, n+1, p.count("SELECT count(*) FROM review_votes WHERE round_id=$1", p.round))
		require.Zero(p.t, p.count("SELECT count(*) FROM round_results WHERE round_id=$1", p.round))
	}
	return last, ticket
}

func TestPartsFilesConsensusEverySeat(t *testing.T) {
	for index := range 5 {
		seat := fmt.Sprint("R", index+1)
		t.Run(seat, func(t *testing.T) {
			p := newPartsConsensus(t, 5)
			first := p.upload("B", p.path, "required.txt")
			original := b1Seat(p.get("A", p.path, 200), seat)
			p.draft = p.write(p.assemblyFile(first), 201)["draft_id"].(string)
			held := p.preview(p.path, "B", p.grants("D", "H"), 201)
			p.assign(p.path, "A", "D", seat)
			blocked := p.write(p.assemblyFile(first), 409)
			require.Contains(t, fmt.Sprint(blocked["error"]), "role_conflict")
			require.Zero(t, p.count("SELECT count(*) FROM assembly_drafts WHERE item_id=$1 AND closed_at IS NULL", p.item))
			p.assign(p.path, "A", p.voters[index], seat)
			require.NotEqual(t, original, b1Seat(p.get("A", p.path, 200), seat))
			require.Contains(t, fmt.Sprint(p.write(held, 409)["error"]), "stale_revision")
			require.Equal(t, 2, p.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='invalidated'", p.draft))
			require.Zero(t, p.count("SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item))
			p.write(p.assemblyFile(first), 201)
		})
	}
}

func TestPartsFilesConsensusCapability(t *testing.T) {
	p := newPartsConsensus(t, 5)
	first := p.upload("B", p.path, "first.txt")
	wrong := p.assemblyFile(first)
	b1Row(wrong.input, "selections", 0)["generation"] = 999
	require.Contains(t, fmt.Sprint(p.write(wrong, 409)["error"]), "part_detached")
	p.draft = p.write(p.assemblyFile(first), 201)["draft_id"].(string)
	old := p.grants("D", "H")
	stale := p.preview(p.path, "B", old, 201)
	replacement := p.upload("B", p.path, "replacement.txt")
	p.file = replacement["file_id"].(string)
	edit := p.assemblyFile(replacement)
	edit.kind, edit.route, edit.condition = "assembly.edit", "/assemblies/"+p.draft, fmt.Sprint("A", p.current(p.path)["version"])
	p.write(edit, 200)
	require.Contains(t, fmt.Sprint(p.write(stale, 409)["error"]), "assembly_changed")
	require.Equal(t, 2, p.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='invalidated'", p.draft))
	mixed := p.grants("H", "D")
	older := old["extensions"].(b1JSON)["assembly"].(b1JSON)
	newer := mixed["extensions"].(b1JSON)["assembly"].(b1JSON)
	require.NotEqual(t, older["content_rev"], newer["content_rev"])
	newer["inclusion_refs"].([]any)[0] = b1Row(older, "inclusion_refs", 0)
	p.preview(p.path, "B", mixed, 409)
	require.Zero(t, p.count("SELECT count(*) FROM inclusions WHERE item_id=$1 AND state='consumed'", p.item))
	p.deliver(p.ready(p.path), true)
	last, ticket := p.pendingLastVote()
	ticket = p.noFallback(last, ticket)
	p.evidence.report(p.file, "unknown")
	p.applyAt(p.nodes[1], last, ticket, 503)
	require.Equal(t, "open", p.get(last.actor, "/operations/"+ticket["op_ref"].(string), 200)["state"])
	p.evidence.report(p.file, "available")
	accepted := p.applyAt(p.nodes[0], last, ticket, 200)
	require.Equal(t, "accepted", accepted["result"].(b1JSON)["outcome"])
	require.Equal(t, accepted["result"], p.applyAt(p.nodes[1], last, ticket, 200)["result"])
	p.evidence.report(p.file, "revoked")
	require.Equal(t, 1, p.count("SELECT count(*) FROM work_files WHERE id=$1 AND availability='revoked' AND released_at IS NOT NULL", p.file))
	require.Equal(t, "accepted", p.get("B", p.path, 200)["state"])
	require.Equal(t, 5, p.count("SELECT count(*) FROM review_votes WHERE round_id=$1", p.round))
	require.Equal(t, 1, p.count(`SELECT count(*) FROM round_results r JOIN review_votes v ON v.round_id=r.round_id AND v.id=r.decisive_vote
        JOIN round_members m ON m.round_id=v.round_id AND m.term_id=v.seat_term
        WHERE r.round_id=$1 AND r.verdict='accepted' AND m.slot='R5'`, p.round))
	require.Zero(t, p.count("SELECT count(*) FROM work_decisions WHERE item_id=$1", p.item))
}

func newCombinedLastVote(t *testing.T) (*partsConsensus, b1Write, b1JSON) {
	t.Helper()
	p := newPartsConsensus(t, 2)
	ref := p.upload("B", p.path, "bound.txt")
	p.file = ref["file_id"].(string)
	p.draft = p.write(p.assemblyFile(ref), 201)["draft_id"].(string)
	p.deliver(p.grants("H", "D"), false)
	last, ticket := p.pendingLastVote()
	return p, last, ticket
}

func (p *partsConsensus) checkVoid(last b1Write, ticket b1JSON, reason string) {
	p.t.Helper()
	route := p.path + "/rounds/" + p.round
	before := p.get(last.actor, route, 200)
	require.Equal(p.t, "void", before["status"])
	require.Equal(p.t, reason, before["void_reason"])
	require.Empty(p.t, before["allowed_actions"])
	require.Contains(p.t, fmt.Sprint(p.applyAt(p.nodes[1], last, ticket, 409)["error"]), "review_closed")
	var closed time.Time
	require.NoError(p.t, p.pool.QueryRow(p.t.Context(), "SELECT closed_at FROM work_reviews WHERE item_id=$1 AND delivery_id=$2", p.item, p.delivery).Scan(&closed))
	for n := range 2 {
		require.NoError(p.t, p.evidence.handler.Tick(p.t.Context()))
		code, current := p.send(n, last.actor, http.MethodGet, route, nil, "", "")
		p.check("review state", code, current, 200)
		require.Equal(p.t, "void", current["status"])
		require.Equal(p.t, reason, current["void_reason"])
		require.Equal(p.t, 1, p.count("SELECT count(*) FROM work_reviews WHERE item_id=$1 AND delivery_id=$2 AND status='void' AND void_reason=$3 AND closed_at=$4", p.item, p.delivery, reason, closed))
		require.Equal(p.t, 1, p.count("SELECT count(*) FROM work_files WHERE id=$1 AND availability='missing' AND released_at IS NOT NULL", p.file))
		require.Equal(p.t, 1, p.count("SELECT count(*) FROM review_votes WHERE round_id=$1 AND outcome='accepted'", p.round))
		require.Equal(p.t, 2, p.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='consumed'", p.draft))
		require.Zero(p.t, p.count("SELECT count(*) FROM round_results WHERE round_id=$1", p.round))
		require.Zero(p.t, p.count("SELECT count(*) FROM work_decisions WHERE item_id=$1", p.item))
	}
}

func (p *partsConsensus) refillFirst() b1Write {
	p.t.Helper()
	i := p.get("A", p.path, 200)
	require.Empty(p.t, b1Seat(i, "R1"))
	offered := p.write(b1Write{"A", "offer.issue", p.path + "/offers", i["revision"].(string), b1JSON{"owner_term": b1Seat(i, "O"), "slot": "R1", "incumbent": nil, "reason_code": "vacancy", "replace": nil}}, 201)
	path := "/offers/" + offered["offer_id"].(string)
	p.write(b1Write{"N", "offer.apply", "/offers/apply", "", b1JSON{"token": offered["fragment"]}}, 200)
	applied := p.get("N", path, 200)
	p.write(b1Write{"A", "offer.verify", path + "/verify", fmt.Sprint("F", applied["version"]), b1JSON{"owner_term": b1Seat(i, "O"), "applicant_ref": applied["applicant_ref"], "slot": "R1", "check_code": applied["check_code"]}}, 200)
	checked := p.get("N", path, 200)
	return b1Write{"N", "offer.accept", path + "/accept", fmt.Sprint("F", checked["version"]), b1JSON{"slot": "R1", "brief_ref": checked["brief_ref"], "effects_ref": checked["effects_ref"]}}
}

func TestPartsFilesConsensusHandoffAndLoss(t *testing.T) {
	for first, reason := range []string{"reviewer_ended", "file_unavailable"} {
		t.Run(reason, func(t *testing.T) {
			p, last, ticket := newCombinedLastVote(t)
			i := p.get("A", p.path, 200)
			seat := b1Seat(i, "R1")
			blocked := p.write(b1Write{"A", "offer.issue", p.path + "/offers", i["revision"].(string), b1JSON{"owner_term": b1Seat(i, "O"), "slot": "R1", "incumbent": b1JSON{"term_id": seat, "term_version": 1}, "reason_code": "handoff", "replace": nil}}, 409)
			require.Contains(t, fmt.Sprint(blocked["error"]), "item_closed")
			leave := b1Write{"C", "term.end", p.path + "/terms/" + seat + "/end", "T1", b1JSON{"actor_term": seat, "reason_code": "leave"}}
			key := p.ticketFor(leave)["key"].(string)
			observed := p.evidence.observation(p.file, "missing")
			var reported error
			replies := competeForItem(t, p.pool, p.item, first, func(i int) reviewResponse {
				if i == 0 {
					status, body := p.execute(0, leave, key)
					return reviewResponse{status, body}
				}
				reported = p.evidence.handler.RecordFileAvailability(t.Context(), observed)
				return reviewResponse{}
			})
			require.NoError(t, reported)
			p.check("R1 leaves", replies[0].status, replies[0].body, 200)
			p.write(p.refillFirst(), 200)
			p.checkVoid(last, ticket, reason)
			require.Equal(t, 1, p.count("SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot='R1' AND ended_at IS NULL AND user_id=$2", p.item, p.users["N"]))
			require.Equal(t, 1, p.count("SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot='R1' AND ended_at IS NOT NULL AND user_id=$2", p.item, p.users["C"]))
			p.get("C", p.path+"/rounds/"+p.round, 404)
			p.get("N", p.path+"/rounds/"+p.round, 404)
			require.Equal(t, "working", p.get("B", p.path, 200)["state"])
		})
	}
}

func TestPartsFilesConsensusAtomicAccountAndFileLoss(t *testing.T) {
	for _, mode := range []string{"file-first", "reviewer-first", "owner-and-reviewer"} {
		t.Run(mode, func(t *testing.T) {
			p, last, ticket := newCombinedLastVote(t)
			tx, err := p.pool.Begin(t.Context())
			require.NoError(t, err)
			defer tx.Rollback(context.Background())
			loseFile := func() {
				_, err := tx.Exec(t.Context(), "UPDATE work_files SET availability='missing' WHERE id=$1", p.file)
				require.NoError(t, err)
			}
			loseSeat := func(actor string) {
				_, err := tx.Exec(t.Context(), "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", p.users[actor])
				require.NoError(t, err)
			}
			if mode == "file-first" {
				loseFile()
			}
			loseSeat("C")
			if mode != "file-first" {
				loseFile()
			}
			frozen := mode == "owner-and-reviewer"
			reason := "reviewer_ended"
			if frozen {
				loseSeat("A")
				reason = "owner_lost"
			}
			require.NoError(t, tx.Commit(t.Context()))
			require.NoError(t, p.evidence.handler.Tick(t.Context()))
			p.checkVoid(last, ticket, reason)
			require.Equal(t, 1, p.count(`SELECT count(*) FROM work_items WHERE id=$1 AND (frozen_at IS NOT NULL)=$2
                AND state='working' AND accepted_delivery_id IS NULL`, p.item, frozen))
			require.Zero(t, p.count("SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot='R1' AND ended_at IS NULL", p.item))
			require.Equal(t, 1, p.count(`SELECT count(*) FROM work_files f JOIN work_invalidations r ON r.fact_order=f.fact_order AND r.user_id=$2
                LEFT JOIN work_invalidations o ON o.fact_order=f.fact_order AND o.user_id=$3
                JOIN work_reviews q ON q.item_id=f.item_id AND q.delivery_id=$4
                WHERE f.id=$1 AND (o.user_id IS NOT NULL)=$5 AND q.closed_at=greatest(f.unavailable_at,r.effective_at,o.effective_at)`, p.file, p.users["C"], p.users["A"], p.delivery, frozen))
		})
	}
}

func partsConsensusAtExpiry(t *testing.T) (*partsConsensus, b1Write, b1JSON) {
	t.Helper()
	f, advance := filesClockFixture(t)
	cfg, err := config.Load()
	require.NoError(t, err)
	previous := cfg.WorkFeatureModes()
	cfg.FrontendURL = "https://parts.example.test"
	cfg.WorkExtensions = "parts:on,files:on,consensus:on"
	_, err = f.p.Exec(t.Context(), "UPDATE work_mode SET extensions=$1 WHERE singleton", cfg.WorkFeatureModes())
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := f.p.Exec(context.Background(), "UPDATE work_mode SET extensions=$1 WHERE singleton", previous)
		require.NoError(t, err)
	})
	c := &b1Client{t: t, pool: f.p, cfg: cfg, users: map[string]string{}, tokens: map[string]string{}, window: map[string]string{}}
	for n := range c.servers {
		pool, err := pgxpool.NewWithConfig(t.Context(), f.p.Config())
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		c.servers[n] = partsConsensusAPI(t, pool, cfg)
	}
	p := seedPartsConsensus(t, c, 2)
	ref := p.upload("B", p.path, "expiring.txt")
	p.file = ref["file_id"].(string)
	p.draft = p.write(p.assemblyFile(ref), 201)["draft_id"].(string)
	p.deliver(p.grants("D", "H"), false)
	first := p.vote("C")
	require.Equal(t, "recorded", p.applyAt(p.nodes[0], first, p.ticketFor(first), 200)["result"].(b1JSON)["outcome"])
	advance(p.file)
	p.window["E"] = p.get("E", "/capabilities", 200)["intent_window"].(string)
	last := p.vote("E")
	return p, last, p.ticketFor(last)
}

func TestPartsFilesConsensusLastVoteExpiration(t *testing.T) {
	for _, order := range []string{"expiry_first", "vote_first"} {
		t.Run(order, func(t *testing.T) {
			p, last, ticket := partsConsensusAtExpiry(t)
			expired := func() bool {
				var passed bool
				return p.pool.QueryRow(t.Context(), "SELECT clock_timestamp()>=expires_at FROM work_files WHERE id=$1", p.file).Scan(&passed) == nil && passed
			}
			if order == "expiry_first" {
				lock, err := p.pool.Begin(t.Context())
				require.NoError(t, err)
				defer lock.Rollback(context.Background())
				var pid int32
				require.NoError(t, lock.QueryRow(t.Context(), "SELECT pg_backend_pid() FROM work_files WHERE id=$1 FOR UPDATE", p.file).Scan(&pid))
				reply := make(chan reviewResponse, 1)
				go func() {
					status, body := p.execute(1, last, ticket["key"].(string))
					reply <- reviewResponse{status, body}
				}()
				require.Eventually(t, func() bool {
					var waiting bool
					return p.pool.QueryRow(t.Context(), `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database()
						AND $1::integer=ANY(pg_blocking_pids(pid))) AND clock_timestamp()<expires_at FROM work_files WHERE id=$2`, pid, p.file).Scan(&waiting) == nil && waiting
				}, 2*time.Second, 10*time.Millisecond)
				require.Eventually(t, expired, 4*time.Second, 10*time.Millisecond)
				require.NoError(t, lock.Rollback(t.Context()))
				result := <-reply
				p.check("late vote", result.status, result.body, 409)
			} else {
				require.Equal(t, "accepted", p.applyAt(p.nodes[1], last, ticket, 200)["result"].(b1JSON)["outcome"])
				require.Eventually(t, expired, 4*time.Second, 10*time.Millisecond)
			}
			view := p.get("E", p.path+"/rounds/"+p.round, 200)
			if order == "expiry_first" {
				require.Equal(t, "void", view["status"])
				require.Equal(t, "file_unavailable", view["void_reason"])
				require.Equal(t, 1, p.count("SELECT count(*) FROM review_votes WHERE round_id=$1", p.round))
				require.Zero(t, p.count("SELECT count(*) FROM round_results WHERE round_id=$1", p.round))
				require.Equal(t, 1, p.count(`SELECT count(*) FROM work_reviews q JOIN work_files f ON f.item_id=q.item_id
					WHERE q.delivery_id=$1 AND f.id=$2 AND q.status='void' AND q.closed_at=f.expires_at`, p.delivery, p.file))
			} else {
				require.Equal(t, "accepted", view["status"])
				require.Equal(t, 2, p.count("SELECT count(*) FROM review_votes WHERE round_id=$1", p.round))
				require.Equal(t, 1, p.count(`SELECT count(*) FROM round_results r JOIN work_files f ON f.id=$2
					WHERE r.round_id=$1 AND r.verdict='accepted' AND r.decided_at<f.expires_at`, p.round, p.file))
			}
			require.Equal(t, 2, p.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='consumed'", p.draft))
			require.Zero(t, p.count("SELECT count(*) FROM work_decisions WHERE item_id=$1", p.item))
			files := p.path + "/deliveries/" + p.delivery + "/files"
			require.Equal(t, "expired", b1Row(p.get("E", files, 200), "files", 0)["availability"])
			p.get("E", files+"/"+p.file+"/chunks/0", 410)
		})
	}
}

func TestPartsFilesConsensusLaterFreezeKeepsFirstCause(t *testing.T) {
	for n, reason := range []string{"reviewer_ended", "file_unavailable"} {
		t.Run(reason, func(t *testing.T) {
			p, last, ticket := newCombinedLastVote(t)
			disable := func(actor string) {
				_, err := p.pool.Exec(t.Context(), "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", p.users[actor])
				require.NoError(t, err)
			}
			if n == 0 {
				disable("C")
			}
			_, err := p.pool.Exec(t.Context(), "UPDATE work_files SET availability='missing' WHERE id=$1", p.file)
			require.NoError(t, err)
			if n == 1 {
				disable("C")
			}
			disable("A")
			projected := p.get("E", p.path+"/rounds/"+p.round, 200)
			require.Equal(t, "void", projected["status"])
			require.Equal(t, reason, projected["void_reason"])
			require.NoError(t, p.evidence.handler.Tick(t.Context()))
			p.checkVoid(last, ticket, reason)
			require.Zero(t, p.count("SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot='R1' AND ended_at IS NULL", p.item))
			require.Equal(t, 1, p.count(`SELECT count(*) FROM work_files f JOIN work_items i ON i.id=f.item_id
				JOIN work_invalidations r ON r.user_id=$2 JOIN work_invalidations o ON o.user_id=$3
				JOIN work_reviews q ON q.item_id=i.id AND q.delivery_id=$4
				JOIN work_terms t ON t.item_id=i.id AND t.slot='R1' AND t.user_id=r.user_id
				WHERE f.id=$1 AND i.state='working' AND i.accepted_delivery_id IS NULL
				AND o.fact_order>greatest(r.fact_order,f.fact_order) AND i.frozen_at=o.effective_at AND t.ended_at=r.effective_at
				AND CASE WHEN $5 THEN r.fact_order<f.fact_order AND q.closed_at=r.effective_at
					ELSE f.fact_order<r.fact_order AND q.closed_at=f.unavailable_at END`, p.file, p.users["C"], p.users["A"], p.delivery, n == 0))
		})
	}
}
