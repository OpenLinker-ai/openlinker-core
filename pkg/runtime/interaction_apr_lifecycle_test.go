package runtime_test

import (
	"context"
	"encoding/json"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/agentgrant"
	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func aprService(f *interactionFixture) *interaction.Service {
	return interaction.NewService(f.pool, f.cfg.EffectiveRuntimeMasterSecret(), "on", interaction.Options{HeartbeatTTL: runtime.DefaultRuntimeLeaseConfig().HeartbeatTTL})
}

func aprNew(t *testing.T) (*interactionFixture, *aprHTTP, string) {
	t.Helper()
	f := newInteractionFixture(t, interaction.Feature, interaction.SandboxToolFeature, interaction.QuestionFeature)
	f.enable(true, "fixed", "ask", "owner")
	f.start(true)
	return f, aprServe(t, f.echo), presenceJWT(t, f.owner)
}

func aprSubmit(t *testing.T, f *interactionFixture, h *aprHTTP) (aprJSON, aprJSON, aprJSON) {
	t.Helper()
	msg := f.submit(aprTool())
	receipt := h.worker(f, msg, 200)
	list := f.pending(f.owner)
	for _, element := range list {
		d := element.(aprJSON)
		if d["args_binding"] == receipt["args_binding"] {
			return msg, receipt, d
		}
	}
	t.Fatal("new request not visible to its designated approver")
	return nil, nil, nil
}

func TestInteractionAPRConcurrentDecisions(t *testing.T) {
	f, a, token := aprNew(t)
	b := aprReplica(t, f, "on")
	otherToken, err := auth.GenerateToken(f.owner.String(), presenceJWTSecret, 2*time.Hour)
	require.NoError(t, err)
	wins := map[string]int{}
	for i := range 102 {
		if i == 51 {
			f.start(true)
		}
		_, _, detail := aprSubmit(t, f, a)
		path := "/" + detail["id"].(string)
		yes := a.request(token, "POST", aprRoot+path+"/answer", aprAnswer(detail, "approve"))
		no := b.request(otherToken, "POST", aprRoot+path+"/answer", aprAnswer(detail, "deny"))
		var approved, denied aprReply
		switch i {
		case 0:
			approved = a.send(yes)
			denied = b.send(no)
		case 1:
			denied = b.send(no)
			approved = a.send(yes)
		default:
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Go(func() { <-start; approved = a.send(yes) })
			wg.Go(func() { <-start; denied = b.send(no) })
			close(start)
			wg.Wait()
		}
		require.NoError(t, approved.err)
		require.NoError(t, denied.err)
		require.ElementsMatch(t, []int{200, 409}, []int{approved.code, denied.code})
		want, execution := "approve", "unknown"
		if denied.code == 200 {
			want, execution = "deny", "not_applicable"
		}
		wins[want]++
		row := b.web(otherToken, "GET", path+"/receipt", nil, 200)
		aprVerifyReceipt(t, row, detail["id"].(string), "approval", want, "pending", execution)
	}
	var count, unique, correct int
	require.NoError(t, f.pool.QueryRow(t.Context(), `SELECT count(*), count(DISTINCT request_ref), count(*) FILTER (WHERE x.actor_id=i.answered_by AND x.decision=i.decision AND x.decided_at=i.answered_at)
FROM interaction_receipts x JOIN interaction_requests i ON i.id=x.request_ref`).Scan(&count, &unique, &correct))
	require.Equal(t, 102, count)
	require.Equal(t, count, unique)
	require.Equal(t, count, correct)
	require.Positive(t, wins["approve"])
	require.Positive(t, wins["deny"])
	t.Logf("W10 opposing writes, ordered in both directions then 100 races: approve=%d deny=%d persisted=%d", wins["approve"], wins["deny"], count)
}

func TestInteractionAPRClosureCompetesWithDecision(t *testing.T) {
	for _, reason := range []string{"expired", "canceled", "abandon", "after_answer", "after_ack", "late_ack", "lock_elapsed"} {
		t.Run(reason, func(t *testing.T) {
			f, h, token := aprNew(t)
			ctx := t.Context()
			msg := f.submit(aprTool())
			if reason == "lock_elapsed" {
				msg["remaining_ms"] = 1700
			}
			submitted := h.worker(f, msg, 200)
			d := f.pending(f.owner)[0].(aprJSON)
			ref := d["id"].(string)
			path := "/" + ref
			answer := aprAnswer(d, "approve")
			if reason == "after_answer" || reason == "after_ack" || reason == "late_ack" {
				h.web(token, "POST", path+"/answer", answer, 200)
				if reason == "after_ack" {
					h.worker(f, interactionPoll(msg, submitted, "ack"), 200)
				}
			}
			decision, ack, execution := "canceled", "unknown", "not_applicable"
			switch reason {
			case "expired", "late_ack":
				_, err := f.pool.Exec(ctx, `UPDATE interaction_requests SET deadline=clock_timestamp() WHERE id=$1`, ref)
				require.NoError(t, err)
				require.NoError(t, aprService(f).Reconcile(ctx))
				decision = "expired"
				if reason == "late_ack" {
					decision, execution = "approve", "unknown"
				}
			case "canceled", "after_answer", "after_ack":
				_, err := runtime.NewRuntimeCancellationCoordinator(f.pool).CancelOwnedRun(ctx, f.caller, f.offer.AttemptIdentity.RunID, "test")
				require.NoError(t, err)
				if reason != "canceled" {
					decision, execution = "approve", "unknown"
				}
				if reason == "after_ack" {
					ack = "delivered"
				}
			case "abandon":
				h.worker(f, interactionPoll(msg, submitted, "abandon"), 200)
			case "lock_elapsed":
				tx, err := f.pool.Begin(ctx)
				require.NoError(t, err)
				defer tx.Rollback(ctx)
				_, err = tx.Exec(ctx, `SELECT id FROM interaction_requests WHERE id=$1 FOR UPDATE`, ref)
				require.NoError(t, err)
				done := make(chan aprReply, 1)
				req := h.request(token, "POST", aprRoot+path+"/answer", answer)
				go func() { done <- h.send(req) }()
				aprAfterBlocked(t, ctx, f, tx.Conn().PgConn().PID())
				deadline, err := time.Parse(time.RFC3339Nano, submitted["deadline"].(string))
				require.NoError(t, err)
				waitForRuntimeDatabaseDeadline(t, f.pool, deadline)
				require.NoError(t, tx.Commit(ctx))
				h.check(<-done, 409)
				decision = "expired"
			}
			h.web(token, "GET", path, nil, 404)
			h.web(token, "POST", path+"/answer", answer, 409)
			before := h.web(token, "GET", path+"/receipt", nil, 200)
			aprVerifyReceipt(t, before, ref, "approval", decision, ack, execution)
			h.worker(f, interactionPoll(msg, submitted, "ack"), 409)
			require.NoError(t, aprService(f).Reconcile(ctx))
			after := h.web(token, "GET", path+"/receipt", nil, 200)
			aprVerifyReceipt(t, after, ref, "approval", decision, ack, execution)
			require.Equal(t, before["decided_at"], after["decided_at"])
		})
	}
}

func TestInteractionAPRAuthorityGeneration(t *testing.T) {
	for _, change := range []string{"policy", "disabled_owner", "disabled_executor", "pilot", "visibility", "wrong_deployment", "credential_rotation", "restored", "off_on"} {
		t.Run(change, func(t *testing.T) {
			f, h, token := aprNew(t)
			ctx := t.Context()
			msg, submission, d := aprSubmit(t, f, h)
			ref := d["id"].(string)
			h.web(token, "POST", "/"+ref+"/answer", aprAnswer(d, "approve"), 200)
			_, _, pending := aprSubmit(t, f, h)
			second := "/" + pending["id"].(string)
			_, _, another := aprSubmit(t, f, h)
			page := h.web(token, "GET", "/pending-page?limit=1", nil, 200)
			cursor := "/pending-page?limit=1&cursor=" + url.QueryEscape(page["next"].(string))
			decided := "/" + ref + "/receipt"
			h.web(token, "GET", decided, nil, 200)
			h.web(token, "GET", second, nil, 200)
			switch change {
			case "pilot":
				_, err := f.pool.Exec(ctx, `UPDATE work_accounts SET eligible=false,pilot=false WHERE user_id=$1`, f.owner)
				require.NoError(t, err)
				h.web(token, "GET", cursor, nil, 200)
				h.web(token, "GET", decided, nil, 200)
				h.web(token, "POST", second+"/answer", aprAnswer(pending, "deny"), 200)
				require.Len(t, h.pageAll(token, "/receipts", 1), 2)
				return
			case "policy":
				settings := interactionSettings(true, "fixed", "ask", "owner")
				settings["version"] = 1
				f.web(f.owner, "PUT", f.policyPath, settings, 200)
			case "disabled_owner", "disabled_executor":
				actor := f.owner
				if change == "disabled_executor" {
					actor = f.caller
				}
				_, err := f.pool.Exec(ctx, `UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1`, actor)
				require.NoError(t, err)
				if actor == f.owner {
					h.web(token, "GET", decided, nil, 401)
				}
				_, err = f.pool.Exec(ctx, `UPDATE users SET disabled_at=NULL WHERE id=$1`, actor)
				require.NoError(t, err)
			case "visibility":
				_, err := f.pool.Exec(ctx, `UPDATE agents SET visibility='private' WHERE id=$1`, f.agent)
				require.NoError(t, err)
			case "wrong_deployment":
				f.cfg.WorkDeploymentID = uuid.NewString()
				isolated := aprReplica(t, f, "on")
				isolated.web(token, "GET", decided, nil, 503)
				isolated.web(token, "GET", "/receipts", nil, 503)
				return
			case "credential_rotation":
				_, err := f.pool.Exec(ctx, `UPDATE users SET token_version=token_version+1 WHERE id=$1`, f.owner)
				require.NoError(t, err)
				h.web(token, "GET", decided, nil, 401)
				current, err := auth.GenerateTokenWithVersion(f.owner.String(), presenceJWTSecret, time.Hour, 1)
				require.NoError(t, err)
				h.web(current, "GET", decided, nil, 200)
				h.web(current, "GET", cursor, nil, 400)
				return
			case "restored":
				f.setAuthority("on", false, true)
				h.web(token, "GET", decided, nil, 503)
				h.web(token, "GET", "/receipts", nil, 503)
				_, err := f.pool.Exec(ctx, `UPDATE work_mode SET incarnation=incarnation+1 WHERE singleton`)
				require.NoError(t, err)
				f.setAuthority("on", true, true)
			case "off_on":
				f.setAuthority("disabled", true, true)
				require.NoError(t, aprService(f).Reconcile(ctx))
				off := aprReplica(t, f, "disabled")
				off.web(token, "GET", decided, nil, 200)
				require.Len(t, off.pageAll(token, "/receipts", 2), 3)
				require.Equal(t, 404, off.send(off.request(token, "POST", aprRoot+second+"/answer", aprAnswer(pending, "approve"))).code)
				f.setAuthority("on", true, true)
			}
			h.web(token, "GET", second, nil, 404)
			h.web(token, "GET", "/"+another["id"].(string), nil, 404)
			h.web(token, "POST", second+"/answer", aprAnswer(pending, "approve"), 409)
			h.worker(f, interactionPoll(msg, submission, "ack"), 409)
			require.Empty(t, h.pageAll(token, "/pending-page", 5))
			if change == "off_on" || change == "restored" {
				h.web(token, "GET", cursor, nil, 400)
				aprVerifyReceipt(t, h.web(token, "GET", decided, nil, 200), ref, "approval", "approve", "unknown", "unknown")
			} else {
				h.web(token, "GET", decided, nil, 404)
				require.Empty(t, h.pageAll(token, "/receipts", 5))
			}
		})
	}
}

func TestInteractionAPRGrantCurrentOnReplay(t *testing.T) {
	f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature, agentgrant.Feature)
	f.cfg.AgentSharingMode = "on"
	_, err := f.pool.Exec(t.Context(), "UPDATE agents SET visibility='private' WHERE id=$1", f.agent)
	require.NoError(t, err)
	manager := newCollaborationFixture(t, f.pool, presenceAgent{id: f.agent, creatorID: f.owner})
	manager.caller = f.caller
	manager.enable()
	grant := manager.activate("caller")
	f.enable(true, "fixed", "fixed", "owner")
	f.start(true)
	h := aprServe(t, f.echo)
	h.worker(f, f.submit(interactionQuestion()), 200)
	token := presenceJWT(t, f.caller)
	d := f.pending(f.caller)[0].(aprJSON)
	path := "/" + d["id"].(string)
	h.web(token, "POST", path+"/answer", aprAnswer(d, "answer"), 200)
	h.web(token, "GET", path+"/receipt", nil, 200)
	manager.revoke(grant)
	h.web(token, "GET", path+"/receipt", nil, 404)
	require.Empty(t, h.pageAll(token, "/receipts", 1))
	manager.activate("caller")
	h.web(token, "GET", path+"/receipt", nil, 404)
}

func TestInteractionAPRInputAndNoReadEffects(t *testing.T) {
	f, h, token := aprNew(t)
	_, _, d := aprSubmit(t, f, h)
	path := "/" + d["id"].(string)
	want := aprAnswer(d, "approve")
	binding := d["args_binding"].(string)
	for _, input := range []any{
		aprJSON{"decision": "approve", "args_binding": binding},
		aprJSON{"decision": "answer", "answer": "approval", "args_binding": binding, "policy_version": 1},
		aprJSON{"decision": "approve", "actor_id": f.owner, "args_binding": binding, "policy_version": 1},
		`{"decision":"approve","decision":"deny","policy_version":1,"args_binding":"` + binding + `"}`,
	} {
		resp := h.send(h.request(token, "POST", aprRoot+path+"/answer", input))
		require.Contains(t, []int{400, 409}, resp.code)
	}
	bad := aprAnswer(d, "approve")
	bad["args_binding"] = strings.Repeat("0", 64)
	h.web(token, "POST", path+"/answer", bad, 409)
	bad = aprAnswer(d, "approve")
	bad["policy_version"] = 2
	h.web(token, "POST", path+"/answer", bad, 409)
	_, err := f.pool.Exec(t.Context(), `UPDATE interaction_requests SET body=jsonb_set(body,'{arguments,text}','"changed"'::jsonb) WHERE id=$1`, d["id"])
	require.Error(t, err)
	resp := h.send(h.request(token, "GET", aprRoot+path, nil))
	require.Equal(t, 200, resp.code)
	require.Contains(t, string(resp.data), "9007199254740993")
	_, err = f.pool.Exec(t.Context(), `UPDATE interaction_requests SET deadline=clock_timestamp() WHERE id=$1`, d["id"])
	require.NoError(t, err)
	h.web(token, "GET", path, nil, 404)
	require.Empty(t, h.pageAll(token, "/pending-page", 0))
	h.web(token, "GET", path+"/receipt", nil, 404)
	require.Empty(t, h.pageAll(token, "/receipts", 0))
	var state string
	require.NoError(t, f.pool.QueryRow(t.Context(), `SELECT status FROM interaction_requests WHERE id=$1`, d["id"]).Scan(&state))
	require.Equal(t, "pending", state)
	h.web(token, "POST", path+"/answer", want, 409)
	aprVerifyReceipt(t, h.web(token, "GET", path+"/receipt", nil, 200), d["id"].(string), "approval", "expired", "unknown", "not_applicable")
}

func TestInteractionAPRLoginRecheckedAfterWait(t *testing.T) {
	f, h, token := aprNew(t)
	_, _, d := aprSubmit(t, f, h)
	ctx := context.Background()
	tx, err := f.pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, `UPDATE users SET token_version=1 WHERE id=$1`, f.owner)
	require.NoError(t, err)
	done := make(chan aprReply, 1)
	path := aprRoot + "/" + d["id"].(string) + "/answer"
	req := h.request(token, "POST", path, aprAnswer(d, "approve"))
	go func() { done <- h.send(req) }()
	aprAfterBlocked(t, ctx, f, tx.Conn().PgConn().PID())
	require.NoError(t, tx.Commit(ctx))
	got := <-done
	require.Contains(t, []int{401, 404, 409}, got.code)
	require.Equal(t, "pending", f.status())
	var count int
	require.NoError(t, f.pool.QueryRow(t.Context(), `SELECT count(*) FROM interaction_receipts`).Scan(&count))
	require.Zero(t, count)
	body, err := json.Marshal(aprAnswer(d, "deny"))
	require.NoError(t, err)
	require.NotContains(t, string(got.data), string(body))
}
