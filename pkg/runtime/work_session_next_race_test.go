package runtime_test

import (
	"fmt"
	"net/http/httptest"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func (f *nextSessionWeb) replica() *nextSessionWeb {
	f.t.Helper()
	h := *f.presenceHarness
	h.echo = echo.New()
	h.echo.HTTPErrorHandler = f.echo.HTTPErrorHandler
	svc := collaboration.NewHandler(f.pool, f.cfg, f.workerFixture.svc)
	require.NoError(f.t, svc.Prepare(f.t.Context()))
	svc.Start(f.t.Context())
	f.retireNext(svc)
	svc.Register(h.echo.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(presenceJWTSecret, auth.NewDBUserStatusChecker(f.pool)))
	instance := *f.workSessionWeb
	instance.presenceHarness = &h
	return &nextSessionWeb{&instance, f.workerFixture}
}

func nextSessionRace(a, b func() *httptest.ResponseRecorder) (int, int) {
	begin := make(chan struct{})
	first, second := make(chan int, 1), make(chan int, 1)
	go func() { <-begin; first <- a().Code }()
	go func() { <-begin; second <- b().Code }()
	close(begin)
	return <-first, <-second
}

func TestWorkSessionNextTwoInstances(t *testing.T) {
	n := 1
	if os.Getenv("OPENLINKER_TEST_SESSION_RACES") == "100" {
		n = 100
	}
	for iteration := 0; iteration < n; iteration++ {
		t.Run(fmt.Sprintf("%03d", iteration), func(t *testing.T) {
			f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
			other := f.replica()
			f.fresh()
			f.add(f.proposer, "proposer")
			other.session = f.session
			s := f.scope()
			seal := f.prepareNext(f.owner, "fresh.seal", f.path()+"/seal-audience", f.target(), s["revision"].(string), sessionJSON{"audience_ref": s["audience_ref"]})
			invite := other.command(f.owner, "invite", f.path()+"/invitations", f.target(), s["revision"].(string), sessionJSON{"role": "observer", "share_history": true})
			a, b := nextSessionRace(seal, invite)
			if a == 200 {
				require.Contains(t, []int{404, 409}, b)
				require.Equal(t, "sealed", other.scope()["state"])
			} else {
				require.Contains(t, []int{404, 409}, a)
				require.Equal(t, 201, b)
				require.EqualValues(t, 1, f.scope()["pending_count"])
				var mid string
				require.NoError(t, f.pool.QueryRow(t.Context(), `SELECT id::text FROM work_session_members WHERE session_id=$1 AND status='invited'`, f.session).Scan(&mid))
				f.act(f.owner, "remove", f.path()+"/members/"+mid+"/remove", sessionJSON{"session_id": f.session, "member_id": mid}, "G1", sessionJSON{})
				f.seal()
			}
			body := []byte("same once")
			u := f.reserve(body, "text/plain")
			write := f.segment(u, 0, body)
			retry := other.segment(u, 0, body)
			a, b = nextSessionRace(write, retry)
			require.Equal(t, 200, a)
			require.Equal(t, 200, b)
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_proposal_chunks WHERE upload_id=$1", u))
			complete := f.uploadAction(u, "complete", sessionJSON{"digest": nextSHA(body)})
			cancel := other.uploadAction(u, "cancel", sessionJSON{})
			a, b = nextSessionRace(complete, cancel)
			require.ElementsMatch(t, []int{200, 409}, []int{a, b})
			require.Zero(t, f.count("SELECT count(*) FROM work_proposal_chunks WHERE upload_id=$1", u))
			file := f.uploadMaterial(body, "text/plain")
			p := f.proposeFiles("one confirmation", file)
			preview := f.proposalPreview(p)
			adopt := f.proposalCommand(f.owner, p, "adopt", sessionJSON{"preview_ref": preview["preview_ref"]})
			withdraw := other.proposalCommand(f.proposer, p, "withdraw", sessionJSON{})
			a, b = nextSessionRace(adopt, withdraw)
			if a == 201 {
				require.Contains(t, []int{404, 409, 410}, b)
				require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_turns WHERE proposal_id=$1", p))
			} else {
				require.Contains(t, []int{404, 409, 410}, a)
				require.Equal(t, 200, b)
				require.Zero(t, f.count("SELECT count(*) FROM work_session_turns WHERE proposal_id=$1", p))
			}
			frozen, version := f.frozen(nextText("one message"))
			send := f.prepareNext(f.owner, "fresh.send", f.path()+"/messages", f.target(), version, frozen)
			repeat := other.prepareNext(f.owner, "fresh.send", f.path()+"/messages", f.target(), version, frozen)
			a, b = nextSessionRace(send, repeat)
			require.ElementsMatch(t, []int{201, 409}, []int{a, b})
			require.Equal(t, 1, f.count(`SELECT count(*) FROM work_session_executions WHERE preview_ref=$1`, frozen["preview_ref"]))
			_, observer := f.active()
			other.session = f.session
			frozen, version = f.frozen(nextText("send or remove"))
			send = f.prepareNext(f.owner, "fresh.send", f.path()+"/messages", f.target(), version, frozen)
			leave := other.command(f.observer, "leave", "/session-invitations/"+observer+"/leave", sessionJSON{"member_id": observer}, "G3", sessionJSON{})
			a, b = nextSessionRace(send, leave)
			require.Equal(t, 200, b)
			require.Contains(t, []int{201, 404, 409}, a)
			require.Zero(t, f.count(`SELECT count(*) FROM work_session_executions WHERE session_id=$1 AND revoked_at IS NULL`, f.session))
			other.deny(other.next(f.observer, "GET", f.path()+"/scope", nil, nil))
		})
	}
}

func TestWorkSessionNextBoundaryRechecks(t *testing.T) {
	for _, change := range []string{"expired", "host", "narrowed", "role", "proposer", "mode", "governance", "quota"} {
		t.Run(change, func(t *testing.T) {
			f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
			f.active()
			file := f.uploadMaterial([]byte("integrity"), "text/plain")
			p := f.proposeFiles("declared", file)
			preview := f.proposalPreview(p)
			adopt := f.proposalCommand(f.owner, p, "adopt", sessionJSON{"preview_ref": preview["preview_ref"]})
			switch change {
			case "expired":
				tx, err := f.pool.Begin(t.Context())
				require.NoError(t, err)
				defer tx.Rollback(t.Context())
				_, err = tx.Exec(t.Context(), `UPDATE work_session_proposals SET expires_at=clock_timestamp()+interval '150 milliseconds' WHERE id=$1`, p)
				require.NoError(t, err)
				done := make(chan *httptest.ResponseRecorder, 1)
				go func() { done <- adopt() }()
				select {
				case <-done:
					t.Fatal("expiry did not wait for locked evidence")
				case <-time.After(200 * time.Millisecond):
				}
				require.NoError(t, tx.Commit(t.Context()))
				f.deny(<-done)
			case "host", "narrowed":
				w := f.workerFixture
				p := w.principal
				id := runtime.RuntimeSessionIdentity{NodeID: p.NodeID, AgentID: p.AgentID, WorkerID: p.WorkerID, RuntimeSessionID: p.RuntimeSessionID, SessionEpoch: p.SessionEpoch}
				_, err := w.sessions.CloseSession(t.Context(), w.authenticated, runtime.RuntimeSessionCloseRequest{RuntimeSessionIdentity: id, AttachmentID: p.AttachmentID, Status: "closed", Reason: "retired"})
				require.NoError(t, err)
				if change == "narrowed" {
					id.RuntimeSessionID = uuid.New()
					id.SessionEpoch++
					features := slices.DeleteFunc(slices.Clone(p.Features), func(s string) bool { return s == "readonly_input.v1" })
					request := runtime.RuntimeSessionRequest{
						RuntimeSessionIdentity: id, NodeVersion: "test-p3", ProtocolVersion: runtime.RuntimeProtocolVersion,
						RuntimeContractID: runtime.RuntimeContractID, RuntimeContractDigest: runtime.RuntimeContractDigest, Features: features,
						Capacity: 8, Transport: runtime.RuntimeTransportLongPoll,
					}
					_, err = w.sessions.CreateOrAttachSession(t.Context(), w.authenticated, request)
					require.Error(t, err)
					require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT runtime_contract_digest FROM runtime_wire_contracts WHERE runtime_contract_id=$1 AND support_tier='previous'", runtime.RuntimeContractID).Scan(&request.RuntimeContractDigest))
					request.Features = slices.DeleteFunc(runtime.RuntimeRequiredFeatures(), func(s string) bool { return s == "session_drain" })
					slices.Sort(request.Features)
					_, err = w.sessions.CreateOrAttachSession(t.Context(), w.authenticated, request)
					require.NoError(t, err)
				}
			case "role":
				f.execNext("UPDATE agents SET lifecycle_status='disabled' WHERE id=$1", f.agent.id)
			case "proposer":
				f.execNext("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.proposer)
			case "mode":
				f.execNext("UPDATE work_next_policies SET mode='finishing' WHERE feature='proposal_files'")
				defer f.execNext("UPDATE work_next_policies SET mode='on' WHERE feature='proposal_files'")
			case "governance":
				f.execNext("UPDATE work_mode SET verified=false,incarnation=incarnation+1 WHERE singleton")
				f.execNext("UPDATE work_mode SET verified=true WHERE singleton")
			case "quota":
				f.execNext("UPDATE work_file_limits SET account_bytes=9 WHERE singleton")
				defer f.execNext("UPDATE work_file_limits SET account_bytes=134217728 WHERE singleton")
			}
			if change != "expired" {
				f.deny(adopt())
			}
			require.Zero(t, f.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", f.session))
			require.Zero(t, f.count("SELECT count(*) FROM runs WHERE agent_id=$1", f.agent.id))
			require.Zero(t, f.count("SELECT count(*) FROM work_material_uses WHERE session_id=$1 AND kind IN ('input','copy')", f.session))
			require.Zero(t, f.count("SELECT count(*) FROM work_session_proposals WHERE id=$1 AND state='adopted'", p))
		})
	}
}
