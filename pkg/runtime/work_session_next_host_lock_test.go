package runtime_test

import (
	"context"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestWorkSessionNextHostLockHTTP(t *testing.T) {
	for _, which := range []string{"session", "node", "files", "logout", "audience", "retired", "revoked"} {
		t.Run(which, func(t *testing.T) {
			f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1", "collab_callers.v1")
			var revoke func()
			if which == "revoked" {
				f.execNext("UPDATE agents SET visibility='private' WHERE id=$1", f.agent.id)
				f.owner, f.stranger = f.stranger, f.owner
				grant := newCollaborationFixture(t, f.pool, f.agent)
				grant.caller = f.owner
				grant.enable()
				active := grant.activate("caller")
				revoke = func() { grant.revoke(active) }
			}
			_, member := f.active()
			f.completeHostTurn(f.sendFresh(nextText("first message")))
			var sibling string
			if which == "logout" {
				sibling = f.hostLogins()
			}

			kind, path, target := "fresh.send", f.path()+"/messages", f.target()
			var input sessionJSON
			var rev string
			if which == "files" {
				pid := f.proposeFiles("approved material", f.uploadMaterial([]byte("synthetic"), "text/plain"))
				preview := f.proposalPreview(pid)
				kind, path, rev = "proposal.adopt", f.path()+"/file-proposals/"+pid+"/adopt", "Q1"
				target = sessionJSON{"session_id": f.session, "proposal_id": pid}
				input = sessionJSON{"preview_ref": preview["preview_ref"]}
			} else {
				input, rev = f.frozen(nextText("second message"))
			}
			ticket := f.result(f.issueNext(f.owner, kind, target, rev, input), 201)
			receipt := "/operations/" + ticket["op_ref"].(string)
			submit := func(actor uuid.UUID) *httptest.ResponseRecorder {
				return f.next(actor, "POST", path, input, map[string]string{"If-Match": strconv.Quote(rev), "Idempotency-Key": ticket["key"].(string)})
			}
			owner := func() *httptest.ResponseRecorder { return submit(f.owner) }
			check := func(n int) {
				t.Helper()
				require.Equal(t, n, f.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", f.session))
				require.Equal(t, n, f.count("SELECT count(*) FROM runs WHERE agent_id=$1", f.agent.id))
				require.Equal(t, n-1, f.count("SELECT count(*) FROM work_session_previews WHERE preview_ref=$1 AND consumed_at IS NOT NULL", input["preview_ref"]))
				if which == "files" {
					query := "SELECT count(*) FROM work_material_uses u JOIN work_session_executions e USING(run_id) WHERE e.session_id=$1"
					require.Equal(t, 3*(n-1), f.count(query, f.session))
					require.Equal(t, n-1, f.count(query+" AND u.kind='input' AND u.ordinal=0 AND u.file_ref IS NULL", f.session))
					require.Equal(t, n-1, f.count(query+" AND u.kind='input' AND u.ordinal=1 AND u.file_ref IS NOT NULL", f.session))
					require.Equal(t, n-1, f.count(query+" AND u.kind='copy' AND u.ordinal=1 AND u.file_ref IS NOT NULL", f.session))
				}
			}
			check(1)
			before := f.scope()["revision"]
			busy := f.result(f.duringHostLock(which == "node", owner), 503)
			require.Equal(t, "unavailable", busy["error"].(sessionJSON)["code"])
			require.Equal(t, "open", f.view(f.owner, receipt)["state"])
			require.Equal(t, before, f.scope()["revision"])
			check(1)

			require.Equal(t, 404, submit(f.observer).Code)
			require.Equal(t, 404, f.next(f.observer, "GET", receipt, nil, nil).Code)
			switch which {
			case "logout":
				out := f.do(presenceCall{method: "POST", path: "/api/v1/auth/logout", token: f.logins[f.owner], body: sessionJSON{}, headers: map[string]string{"Origin": f.cfg.FrontendURL}})
				require.Equal(t, 204, out.Code)
				require.Equal(t, 401, owner().Code)
				require.Equal(t, 401, f.next(f.owner, "GET", receipt, nil, nil).Code)
				f.logins[f.owner] = sibling
			case "audience":
				f.leave(f.observer, member)
			case "retired":
				w := f.workerFixture
				principal := w.principal
				id := runtime.RuntimeSessionIdentity{NodeID: principal.NodeID, AgentID: principal.AgentID, WorkerID: principal.WorkerID, RuntimeSessionID: principal.RuntimeSessionID, SessionEpoch: principal.SessionEpoch}
				_, err := w.sessions.CloseSession(t.Context(), w.authenticated, runtime.RuntimeSessionCloseRequest{RuntimeSessionIdentity: id, AttachmentID: principal.AttachmentID, Status: "closed", Reason: "retired"})
				require.NoError(t, err)
			case "revoked":
				revoke()
			}
			check(1)
			if which == "audience" || which == "retired" || which == "revoked" {
				status, reason := 409, "session_changed"
				if which == "audience" {
					reason = "stale_revision"
				}
				if which == "revoked" {
					status, reason = 404, "unavailable"
				}
				for range 2 {
					body := f.result(owner(), status)
					require.Equal(t, reason, body["error"].(sessionJSON)["details"].(sessionJSON)["reason"])
				}
				require.Equal(t, "rejected", f.view(f.owner, receipt)["state"])
				check(1)
				return
			}
			require.Equal(t, "open", f.view(f.owner, receipt)["state"])
			result := f.result(owner(), 201)["result"].(sessionJSON)
			require.Equal(t, result, f.result(owner(), 200)["result"])
			require.Equal(t, result, f.view(f.owner, receipt)["result"])
			check(2)
			if which != "files" {
				offer := f.claimFresh(result["turn_id"].(string))
				require.Equal(t, []any{sessionJSON{"role": "user", "text": "first message"}, sessionJSON{"role": "assistant", "text": "first answer"}}, offer["history"])
			}
		})
	}
}

func (f *nextSessionWeb) duringHostLock(node bool, send func() *httptest.ResponseRecorder) *httptest.ResponseRecorder {
	f.t.Helper()
	tx, err := f.pool.Begin(f.t.Context())
	require.NoError(f.t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(f.t.Context(), "SET LOCAL idle_in_transaction_session_timeout='5s'")
	require.NoError(f.t, err)
	p := f.workerFixture.principal
	query, id := "SELECT 1 FROM runtime_sessions WHERE runtime_session_id=$1 FOR UPDATE", p.RuntimeSessionID
	if node {
		query, id = "SELECT 1 FROM runtime_nodes WHERE node_id=$1 FOR UPDATE", p.NodeID
	}
	var one int
	require.NoError(f.t, tx.QueryRow(f.t.Context(), query, id).Scan(&one))
	rec := send()
	require.NoError(f.t, tx.Rollback(f.t.Context()))
	return rec
}

func (f *nextSessionWeb) completeHostTurn(turn string) {
	f.t.Helper()
	f.claimFresh(turn)
	f.attest()
	w := f.workerFixture
	id := w.offer.AttemptIdentity.RuntimeIdentity()
	p := w.principal.EventPrincipal()
	_, err := runtime.NewEventStore(f.pool).Append(f.t.Context(), p, id, eventStoreRequest(1))
	require.NoError(f.t, err)
	result := runtime.RuntimeResultRequest{AttemptIdentity: id, ResultID: uuid.New(), Status: "success", Output: sessionJSON{"summary": "first answer"}, FinalClientEventSeq: 1}
	ack, err := runtime.NewResultFinalizer(f.pool, nil, nil).Finalize(f.t.Context(), p, result)
	require.NoError(f.t, err)
	require.Equal(f.t, "success", ack.RunStatus)
}

func (f *nextSessionWeb) hostLogins() string {
	f.t.Helper()
	s := auth.NewService(f.pool, presenceJWTSecret, time.Hour)
	guard := auth.JWTMiddlewareWithUserStatus(presenceJWTSecret, auth.NewDBUserStatusChecker(f.pool))
	s.RegisterLoginControls(f.echo.Group("/api/v1"), guard, f.cfg.FrontendURL, "")
	ctx := auth.WebLoginContext(f.t.Context(), f.cfg.FrontendURL, f.cfg.FrontendURL, "")
	initial := f.logins[f.owner]
	login := func() string {
		credentials := &auth.AuthResponse{UserID: f.owner.String(), JWT: initial}
		err := pgx.BeginFunc(ctx, f.pool, func(tx pgx.Tx) error { return s.CompleteWebLogin(ctx, tx, credentials, "") })
		require.NoError(f.t, err)
		require.True(f.t, credentials.JWT != initial)
		return credentials.JWT
	}
	f.logins[f.owner] = login()
	return login()
}
