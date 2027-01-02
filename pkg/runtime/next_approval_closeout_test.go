package runtime_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

type approvalDesk struct {
	*interactionFixture
	webClient *aprHTTP
	origin    string
}

func newApprovalDesk(t *testing.T, decider string) approvalDesk {
	t.Helper()
	leases := runtime.DefaultRuntimeLeaseConfig()
	leases.LeaseTTL = 2 * time.Minute
	f := newInteractionLeaseFixture(t, leases, interaction.Feature, interaction.SandboxToolFeature, interaction.QuestionFeature)
	f.cfg.RunTimeoutSeconds = 120
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for _, table := range []string{"work_inbox_users", "work_invalidations", "work_accounts"} {
			_, err := f.pool.Exec(ctx, "DELETE FROM "+table+" WHERE user_id=ANY($1::uuid[])", []uuid.UUID{f.owner, f.caller, f.other})
			require.NoError(t, err)
		}
	})
	var deploy string
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT deployment::text FROM work_mode WHERE singleton").Scan(&deploy))
	for key, value := range map[string]string{
		"DATABASE_URL": f.pool.Config().ConnString(), "JWT_SECRET": presenceJWTSecret, "WORK_ITEMS_MODE": "on", "WORK_PILOT_USERS": "*",
		"WORK_EXTENSIONS": "interactions:on", "WORK_DEPLOYMENT_ID": deploy, "WORK_NEXT_FEATURES": "desk:on,handover:on",
		"WORK_NEXT_PILOT_USERS": "*", "WORK_NOTICES_ENABLED": "false", "WORK_BINDING_SECRET": "approval-desk-synthetic-binding-secret-32",
		"FRONTEND_URL": "https://approval.example.test",
	} {
		t.Setenv(key, value)
	}
	cfg, err := config.Load()
	require.NoError(t, err)
	require.NoError(t, collaboration.BackfillAccounts(t.Context(), f.pool))
	require.NoError(t, collaboration.ChangeMode(t.Context(), f.pool, cfg))
	desk := collaboration.NewHandler(f.pool, cfg, f.svc)
	require.NoError(t, desk.Prepare(t.Context()))
	desk.Register(f.echo.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(cfg.JWTSecret, auth.NewDBUserStatusChecker(f.pool)))
	ctx, cancel := context.WithCancel(t.Context())
	desk.Start(ctx)
	t.Cleanup(func() {
		cancel()
		_, err := f.pool.Exec(context.Background(), "UPDATE work_next_instances SET retired_at=GREATEST(clock_timestamp(),started_at) WHERE instance_id=$1 AND retired_at IS NULL", desk.NextInstanceID())
		require.NoError(t, err)
	})
	aprSQL(t, f, "UPDATE work_next_policies SET mode='on' WHERE feature IN ('desk','handover') AND mode<>'on'")
	f.enable(true, "fixed", "ask", decider)
	f.start(true)
	return approvalDesk{f, aprServe(t, f.echo), cfg.FrontendURL}
}

func (d approvalDesk) view(token, path string, status int) aprJSON {
	d.t.Helper()
	req := d.webClient.request(token, "GET", "/api/v1/collaboration/next"+path, nil)
	req.Header.Set("Origin", d.origin)
	req.Header.Set("X-Collaboration-Schema", "2")
	response := d.webClient.send(req)
	require.NoError(d.t, response.err)
	require.Equal(d.t, status, response.code, string(response.data))
	require.Contains(d.t, response.header.Get("Cache-Control"), "no-store")
	for _, private := range []string{"sentinel", "private_apr_tool", "args_binding", "9007199254740993", "attempt_identity", "arguments", "decision", "ack_state", "\"credential_owner\":", "actor_generation", "policy_version", "answered_by"} {
		require.NotContains(d.t, string(response.data), private)
	}
	return decodePresenceObject(d.t, response.data)
}

func (d approvalDesk) page(token, path, want string, refs ...string) {
	d.t.Helper()
	page := d.view(token, path, 200)
	var state string
	for _, raw := range page["coverage"].([]any) {
		c := raw.(aprJSON)
		if c["source"] == "interactions" {
			state = c["state"].(string)
		}
	}
	require.Equal(d.t, want, state, path)
	if want == "unresolved" {
		require.Equal(d.t, false, page["cleared"])
	}
	var found []string
	for _, raw := range page["items"].([]any) {
		row := raw.(aprJSON)
		if row["source"] != "interactions" {
			continue
		}
		ref := row["object_ref"].(string)
		found = append(found, ref)
		require.Equal(d.t, "verify_execution", row["kind"])
		require.Equal(d.t, "execution_unknown", row["reason"])
		require.Equal(d.t, "specialist", row["disposition"])
		require.Equal(d.t, aprJSON{"request_ref": ref}, row["target"])
		require.Equal(d.t, []any{"lookup"}, row["allowed"])
		require.Equal(d.t, row["allowed"], row["allowed_actions"])
		if path == "/closeout" {
			lookup := path + "/" + row["responsibility_ref"].(string)
			detail := d.view(token, lookup, 200)
			require.Equal(d.t, ref, detail["object_ref"])
			require.Equal(d.t, "verify_execution", detail["kind"])
			require.Equal(d.t, []any{"lookup"}, detail["allowed_actions"])
			d.view(presenceJWT(d.t, d.other), lookup, 404)
		}
	}
	require.ElementsMatch(d.t, refs, found)
}

func (d approvalDesk) source(actor uuid.UUID, ids []uuid.UUID) []string {
	d.t.Helper()
	ctx := d.t.Context()
	tx, err := d.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	require.NoError(d.t, err)
	defer tx.Rollback(ctx)
	var now time.Time
	require.NoError(d.t, tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now))
	var refs []string
	var key *interaction.PendingKey
	for page := 0; ; page++ {
		require.Less(d.t, page, 8)
		rows, next, err := d.svc.UnsettledInteractions(ctx, tx, actor, key, 1, ids, now)
		require.NoError(d.t, err)
		for _, row := range rows {
			require.Equal(d.t, "execution_unknown", row.Status)
			require.Equal(d.t, "approval", row.Kind)
			refs = append(refs, row.ID.String())
		}
		if next == nil {
			break
		}
		require.Nil(d.t, ids)
		key = next
	}
	require.NoError(d.t, tx.Commit(ctx))
	return refs
}

func (d approvalDesk) changePolicy(decider string, enabled bool) {
	settings := interactionSettings(true, "fixed", "ask", decider)
	settings["version"] = 1
	settings["enabled"] = enabled
	d.web(d.owner, "PUT", d.policyPath, settings, 200)
}

func TestNextDeskApprovalCloseout(t *testing.T) {
	dsn := os.Getenv("DESK_APR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires disposable DESK_APR_TEST_DATABASE_URL")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	require.True(t, strings.HasSuffix(cfg.ConnConfig.Database, "_test"))
	require.True(t, strings.HasPrefix(cfg.ConnConfig.Host, "/") || cfg.ConnConfig.Host == "127.0.0.1" || cfg.ConnConfig.Host == "::1")
	t.Setenv("TEST_DATABASE_URL", dsn)
	for _, event := range []string{"baseline", "policy_changed", "switch_decider", "executor_decider", "agent_disabled", "caller_lost", "policy_before_ack", "agent_before_ack", "denied", "question", "actor_retired", "proof_expired", "canceled_after_ack", "interactions_off"} {
		t.Run(event, func(t *testing.T) {
			decider := "owner"
			if event == "executor_decider" {
				decider = "executor"
			}
			d := newApprovalDesk(t, decider)
			h, f := d.webClient, d.interactionFixture
			actor, other := d.owner, d.caller
			if decider == "executor" || event == "question" {
				actor, other = other, actor
			}
			token := presenceJWT(t, actor)
			body := aprTool()
			if event == "question" {
				body = interactionQuestion()
			}
			msg := d.submit(body)
			reply := h.worker(f, msg, 200)
			pending := d.pending(actor)
			require.Len(t, pending, 1)
			detail := pending[0].(aprJSON)
			ref := detail["id"].(string)
			decision := "approve"
			if event == "denied" {
				decision = "deny"
			} else if event == "question" {
				decision = "answer"
			}
			h.web(token, "POST", "/"+ref+"/answer", aprAnswer(detail, decision), 200)
			acknowledge := interactionPoll(msg, reply, "ack")
			disable := func() { aprSQL(t, f, "UPDATE agents SET lifecycle_status='disabled' WHERE id=$1", d.agent) }
			switch event {
			case "policy_before_ack":
				d.changePolicy("owner", false)
			case "agent_before_ack":
				disable()
			}
			if strings.HasSuffix(event, "before_ack") {
				h.worker(f, acknowledge, 409)
				require.Equal(t, 1, aprCount(t, f, "SELECT count(*) FROM interaction_requests WHERE status='ineffective' AND acknowledged_at IS NULL"))
				d.page(token, "/handover", "clear")
				d.page(token, "/closeout", "clear")
				return
			}
			result := h.worker(f, acknowledge, 200)
			if event == "denied" || event == "question" {
				require.Equal(t, "delivered", result["status"])
				d.changePolicy("owner", false)
				d.page(token, "/handover", "clear")
				d.page(token, "/closeout", "clear")
				return
			}
			require.Equal(t, "execution_unknown", result["status"])
			ids := []uuid.UUID{uuid.MustParse(ref)}
			refs := []string{ref}
			if event == "policy_changed" {
				for range 2 {
					msg, wire, v := aprSubmit(t, f, h)
					id := v["id"].(string)
					h.web(token, "POST", "/"+id+"/answer", aprAnswer(v, "approve"), 200)
					require.Equal(t, "execution_unknown", h.worker(f, interactionPoll(msg, wire, "ack"), 200)["status"])
					ids = append(ids, uuid.MustParse(id))
					refs = append(refs, id)
				}
				aprSQL(t, f, "UPDATE interaction_requests SET deadline=(SELECT min(deadline) FROM interaction_requests WHERE actor_id=$1) WHERE actor_id=$1", actor)
			}
			switch event {
			case "policy_changed":
				d.changePolicy("owner", false)
			case "switch_decider":
				d.changePolicy("executor", true)
			case "executor_decider":
				d.changePolicy("owner", true)
			case "agent_disabled":
				disable()
			case "caller_lost":
				aprSQL(t, f, "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", d.caller)
			case "actor_retired":
				aprSQL(t, f, "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", actor)
				h.web(token, "GET", "/"+ref+"/receipt", nil, 401)
				require.Empty(t, d.source(actor, ids))
				aprSQL(t, f, "UPDATE users SET disabled_at=NULL WHERE id=$1", actor)
				require.Empty(t, d.source(actor, ids))
				h.web(presenceJWT(t, actor), "GET", "/"+ref+"/receipt", nil, 404)
				return
			case "proof_expired":
				aprSQL(t, f, "UPDATE interaction_receipts SET retain_until=clock_timestamp() WHERE request_ref=$1", ref)
				h.web(token, "GET", "/"+ref+"/receipt", nil, 410)
				d.page(token, "/handover", "unresolved", ref)
				aprSQL(t, f, "DELETE FROM interaction_receipts WHERE request_ref=$1", ref)
				aprSQL(t, f, "UPDATE interaction_requests SET deadline=clock_timestamp() WHERE id=$1", ref)
				require.NoError(t, aprService(f).Reconcile(t.Context()))
				h.web(token, "GET", "/"+ref+"/receipt", nil, 410)
				require.Empty(t, h.pageAll(token, "/receipts", 2))
			case "canceled_after_ack":
				_, err := runtime.NewRuntimeCancellationCoordinator(d.pool).CancelOwnedRun(t.Context(), d.caller, d.offer.AttemptIdentity.RunID, "test")
				require.NoError(t, err)
			case "interactions_off":
				d.setAuthority("disabled", true, true)
				require.NoError(t, aprService(f).Reconcile(t.Context()))
			}
			h.web(token, "GET", "/"+ref, nil, 404)
			if event != "baseline" && event != "canceled_after_ack" && event != "interactions_off" && event != "proof_expired" {
				h.web(token, "GET", "/"+ref+"/receipt", nil, 404)
				require.Empty(t, h.pageAll(token, "/receipts", 2))
				h.web(token, "POST", "/"+ref+"/answer", aprAnswer(detail, "approve"), 409)
			}
			require.Empty(t, d.source(other, ids))
			require.Empty(t, d.source(d.other, nil))
			for _, who := range []uuid.UUID{other, d.other} {
				if event == "caller_lost" && who == d.caller {
					continue
				}
				user := presenceJWT(t, who)
				h.web(user, "GET", "/"+ref+"/receipt", nil, 404)
				empty := "clear"
				if event == "interactions_off" {
					empty = "not_applicable"
				}
				d.page(user, "/closeout", empty)
			}
			require.ElementsMatch(t, refs, d.source(actor, nil))
			require.ElementsMatch(t, refs, d.source(actor, ids))
			d.page(token, "/handover", "unresolved", refs...)
			d.page(token, "/closeout", "unresolved", refs...)
			if event != "interactions_off" {
				out := d.view(token, "/desk?source=interactions&lane=verify", 200)
				require.EqualValues(t, len(refs), out["counts"].(aprJSON)["actions"])
				for _, group := range out["groups"].([]any) {
					for _, action := range group.(aprJSON)["actions"].([]any) {
						row := action.(aprJSON)
						require.Equal(t, "verify_execution", row["kind"])
						require.Equal(t, []any{"lookup"}, row["allowed_actions"])
						require.Contains(t, refs, row["object_ref"])
					}
				}
			}
			if event == "agent_disabled" {
				aprSQL(t, f, "UPDATE agents SET lifecycle_status='active' WHERE id=$1", d.agent)
				d.page(token, "/closeout", "unresolved", refs...)
			}
			require.Equal(t, len(refs), aprCount(t, f, "SELECT count(*) FROM interaction_requests WHERE actor_id=$1 AND status='execution_unknown' AND decision='approve'", actor))
		})
	}
}
