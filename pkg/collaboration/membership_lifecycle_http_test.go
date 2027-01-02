package collaboration_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
)

func TestWorkHTTPInvalidationOrderIndependentOfSweep(t *testing.T) {
	for _, tc := range []struct {
		name, first, second, why string
		sweep, batch             bool
	}{
		{"R-then-L", "R1", "L", "reviewer_ended", false, false},
		{"R-sweep-L", "R1", "L", "reviewer_ended", true, false},
		{"L-then-R", "L", "R1", "lead_ended", false, false},
		{"L-sweep-R", "L", "R1", "lead_ended", true, false},
		{"atomic-R-L", "R1", "L", "lead_ended", false, true},
		{"atomic-L-R", "L", "R1", "lead_ended", false, true},
		{"atomic-R-O", "R1", "O", "owner_lost", false, true},
		{"atomic-O-R", "O", "R1", "owner_lost", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newReviewProbe(t, 1)
			ctx := t.Context()
			first := p.deliver("first", nil)
			p.write(p.answer("R1", first, "recheck the second criterion"), 200)
			var decision string
			require.NoError(t, p.pool.QueryRow(ctx, "SELECT row_to_json(d)::text FROM work_decisions d WHERE review_id=$1", first["review_id"]).Scan(&decision))
			second := p.deliver("second", nil)
			handler := collaboration.NewHandler(p.pool, p.cfg, nil)
			const disable = "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1"
			if tc.batch {
				tx, err := p.pool.Begin(ctx)
				require.NoError(t, err)
				defer tx.Rollback(context.Background())
				for _, role := range []string{tc.first, tc.second} {
					_, err = tx.Exec(ctx, disable, p.user[role])
					require.NoError(t, err)
				}
				require.NoError(t, tx.Commit(ctx))
				p.count(1, "SELECT count(DISTINCT fact_order) FROM work_invalidations WHERE user_id IN ($1,$2)", p.user[tc.first], p.user[tc.second])
			} else {
				p.exec(disable, p.user[tc.first])
				if tc.sweep {
					require.NoError(t, handler.Tick(ctx))
				}
				p.exec(disable, p.user[tc.second])
			}
			for range 2 {
				require.NoError(t, handler.Tick(ctx))
			}
			var why string
			var actual, at time.Time
			require.NoError(t, p.pool.QueryRow(ctx, "SELECT void_reason,closed_at FROM work_reviews WHERE id=$1 AND status='void'", second["review_id"]).Scan(&why, &actual))
			require.Equal(t, tc.why, why)
			bound := "min"
			if tc.batch {
				bound = "max"
			}
			require.NoError(t, p.pool.QueryRow(ctx, "SELECT "+bound+"(effective_at) FROM work_invalidations WHERE user_id IN ($1,$2)", p.user[tc.first], p.user[tc.second]).Scan(&at))
			require.True(t, actual.Equal(at))
			p.count(1, "SELECT count(*) FROM work_decisions d WHERE review_id=$1 AND row_to_json(d)::text=$2", first["review_id"], decision)
			p.count(0, "SELECT count(*) FROM work_decisions WHERE review_id=$1", second["review_id"])
			p.count(2, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND ended_at IS NOT NULL", p.item)
		})
	}
}

func TestWorkHTTPInvalidationSurvivesRejectedReplacement(t *testing.T) {
	p := newStaffingScenario(t, "independent")
	p.fill("L", "L", "", "")
	p.fill("R1", "R1", "", "")
	w := p.offer("R1", p.term["R1"], "")
	ticket := p.check("stale replacement", p.ticket(w), 201)
	p.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", p.user["R1"])
	p.check("old revision", p.send(1, w, ticket), 409)
	p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND ended_at IS NOT NULL", p.term["R1"])
	p.count(0, "SELECT count(*) FROM work_offers WHERE item_id=$1 AND closed_at IS NULL", p.item)
	require.Contains(t, p.get("L", p.path+"/work", 200)["missing"], "R1")
	p.fill("D", "R1", "", "")
	for range 2 {
		require.NoError(t, collaboration.NewHandler(p.pool, p.cfg, nil).Tick(t.Context()))
		p.check("old replacement remains rejected", p.send(0, w, ticket), 409)
		p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND ended_at IS NULL", p.term["D"])
	}
	require.Equal(t, true, p.get("L", p.path+"/work", 200)["roles_ready"])
}

func TestWorkHTTPPriorLeadCannotReviewAfterReactivation(t *testing.T) {
	for _, policy := range []string{"assignable", "independent"} {
		t.Run(policy, func(t *testing.T) {
			p := newStaffingScenario(t, policy)
			p.fill("L", "L", "", "")
			p.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", p.user["L"])
			var v int64
			err := p.pool.QueryRow(t.Context(), "UPDATE users SET disabled_at=NULL WHERE id=$1 RETURNING token_version", p.user["L"]).Scan(&v)
			require.NoError(t, err)
			p.token["L"], err = auth.GenerateTokenWithVersion(p.user["L"], p.cfg.JWTSecret, time.Hour, v)
			require.NoError(t, err)
			p.window["L"] = p.get("L", "/capabilities", 200)["intent_window"].(string)
			p.get("L", p.path, 404)
			issued := p.write(p.offer("R1", "", ""), 201)
			p.write(reviewWrite{"L", "offer.apply", "/offers/apply", "", reviewJSON{}, reviewJSON{"token": issued["fragment"]}}, 409)
			candidate := p.candidate("D", "R1", issued)
			p.write(p.acceptAction("D", candidate), 200)
			p.count(0, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot='R1' AND user_id=$2", p.item, p.user["L"])
			p.count(1, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot='R1' AND user_id=$2 AND ended_at IS NULL", p.item, p.user["D"])
		})
	}
}

func TestWorkHTTPDeletedReviewerCannotTransferHistory(t *testing.T) {
	for _, outcome := range []string{"changes_requested", "accepted"} {
		t.Run(outcome, func(t *testing.T) {
			p := newStaffingScenario(t, "independent")
			p.fill("L", "L", "", "")
			p.fill("R1", "R1", "", "")
			sent := p.deliver("old version", nil)
			reason := ""
			if outcome == "changes_requested" {
				reason = "fix required"
			}
			p.write(p.answer("R1", sent, reason), 200)
			path := p.reviewPath(sent)
			before := p.get("L", path, 200)
			require.Contains(t, reviewsWire(t, before), "Reviewer-R1")
			p.exec("DELETE FROM users WHERE id=$1", p.user["R1"])
			p.get("R1", path, 401)
			after := p.get("L", path, 200)
			require.Equal(t, outcome, after["status"])
			require.Equal(t, p.term["R1"], after["decision"].(reviewJSON)["actor_term"])
			require.NotContains(t, reviewsWire(t, after), "Reviewer-R1")
			require.NotContains(t, reviewsWire(t, after), p.user["R1"])
			p.exec("UPDATE users SET display_name='Reviewer-R1',email=$2 WHERE id=$1", p.user["D"], p.user["R1"]+"@example.invalid")
			p.get("D", path, 404)
			if outcome == "changes_requested" {
				p.fill("D", "R1", "", "")
				p.get("D", path, 404)
				next := p.deliver("revised", nil)
				p.write(p.answer("D", next, ""), 200)
				p.count(1, "SELECT count(*) FROM work_decisions WHERE review_id=$1 AND actor_term=$2", next["review_id"], p.term["D"])
			}
			p.count(1, "SELECT count(*) FROM work_decisions WHERE item_id=$1 AND review_id=$2 AND actor_term=$3 AND outcome=$4", p.item, sent["review_id"], p.term["R1"], outcome)
			_, err := p.pool.Exec(t.Context(), "INSERT INTO users(id,email,display_name,password_hash) VALUES($1,$2,'new','synthetic')", p.user["R1"], uuid.NewString()+"@example.invalid")
			require.Error(t, err)
		})
	}
}
