package runtime_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestWorkSessionNextProposalReconnectHTTP(t *testing.T) {
	dsn := os.Getenv("SESSION_TEST_DATABASE_URL")
	if dsn == "" || dsn != os.Getenv("TEST_DATABASE_URL") {
		t.Skip("requires a dedicated local SESSION_TEST_DATABASE_URL matching TEST_DATABASE_URL")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	require.True(t, err == nil, "invalid session test configuration")
	host := cfg.ConnConfig.Host
	require.True(t, host == "127.0.0.1" || host == "::1" || strings.HasPrefix(host, "/"))
	require.True(t, strings.HasSuffix(cfg.ConnConfig.Database, "_test"))
	for batch := range 4 {
		t.Run(fmt.Sprintf("batch_%02d", batch), func(t *testing.T) {
			f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
			author, _ := f.active()
			other := f.replica()
			first := f.sendFresh(nextText("already running"))
			f.claimFresh(first)
			f.attest()
			w := f.workerFixture
			id := w.offer.AttemptIdentity
			principal := w.principal.EventPrincipal()
			_, err := runtime.NewEventStore(f.pool).Append(t.Context(), principal, id.RuntimeIdentity(), eventStoreRequest(1))
			require.NoError(t, err)
			require.Equal(t, "already running", w.offer.Input["message"])
			frozen, err := json.Marshal(w.offer.Input)
			require.NoError(t, err)
			current := func(status string) string {
				t.Helper()
				var body string
				err := f.pool.QueryRow(t.Context(), `SELECT r.input::text FROM work_session_turns t JOIN runs r ON r.id=t.run_id
					WHERE t.id=$1 AND t.session_id=$2 AND r.id=$3 AND r.status=$4 AND r.input->>'message'=$5 AND t.proposal_id IS NULL`,
					first, f.session, id.RunID, status, "already running").Scan(&body)
				require.NoError(t, err)
				require.Equal(t, 1, f.count("SELECT count(*) FROM run_attempts WHERE run_id=$1", id.RunID))
				return body
			}
			initial := current("running")
			unchanged := func(status string) {
				t.Helper()
				require.True(t, current(status) == initial, "stored first input changed")
				raw, err := json.Marshal(w.offer.Input)
				require.NoError(t, err)
				require.True(t, string(raw) == string(frozen), "first assignment changed")
				require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", f.session))
				require.Equal(t, 1, f.count("SELECT count(*) FROM runs WHERE agent_id=$1 AND user_id=$2", f.agent.id, f.owner))
			}
			one, two := aprServe(t, f.echo), aprServe(t, other.echo)
			pending := 0
			var proposal, message string
			exercise := func(order string, index int) {
				t.Helper()
				message = fmt.Sprintf("proposal %s %03d", order, index)
				body := sessionJSON{"member_id": author, "text": message}
				rec := f.ticket(f.proposer, "propose", f.target(), "", body)
				require.Equal(t, http.StatusCreated, rec.Code)
				ticket := decodePresenceObject(t, rec.Body.Bytes())
				key := ticket["key"].(string)
				op := ticket["op_ref"].(string)
				request := func(server *aprHTTP, method, path string, input any) *http.Request {
					req := server.request(f.logins[f.proposer], method, sessionAPI+path, input)
					req.Header.Set("Origin", f.cfg.FrontendURL)
					req.Header.Set("X-Collaboration-Schema", "1")
					if method == http.MethodPost {
						req.Header.Set("Idempotency-Key", key)
						req.GetBody = nil
					}
					return req
				}
				post := func(server *aprHTTP) *http.Request {
					return request(server, http.MethodPost, f.path()+"/proposals", body)
				}
				read := func() sessionJSON {
					reply := two.send(request(two, http.MethodGet, "/operations/"+op, nil))
					require.NoError(t, reply.err)
					require.Equal(t, 200, reply.code)
					require.Contains(t, reply.header.Get("Cache-Control"), "no-store")
					view := decodePresenceObject(t, reply.data)
					require.Equal(t, "session.propose", view["kind"])
					require.Equal(t, "committed", view["state"])
					require.Equal(t, op, view["op_ref"])
					return view["result"].(sessionJSON)
				}
				unchanged("running")
				one.server.Client().CloseIdleConnections()
				two.server.Client().CloseIdleConnections()
				one.dropped.Store(0)
				one.drop.Store(true)
				var connections, writes [2]atomic.Int32
				var reused [2]atomic.Bool
				firstPost := func(n int, server *aprHTTP) *http.Request {
					req := post(server)
					trace := &httptrace.ClientTrace{
						GotConn: func(info httptrace.GotConnInfo) {
							connections[n].Add(1)
							reused[n].Store(info.Reused)
						},
						WroteRequest: func(httptrace.WroteRequestInfo) { writes[n].Add(1) },
					}
					return req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
				}
				left, right := firstPost(0, one), firstPost(1, two)
				var lost, received aprReply
				switch order {
				case "left_first":
					lost = one.send(left)
					require.EqualValues(t, 201, one.dropped.Load())
					require.NotEmpty(t, read()["proposal_id"])
					unchanged("running")
					received = two.send(right)
				case "right_first":
					received = two.send(right)
					require.Equal(t, 201, received.code)
					lost = one.send(left)
				case "free":
					start := make(chan struct{})
					var group sync.WaitGroup
					group.Go(func() { <-start; lost = one.send(left) })
					group.Go(func() { <-start; received = two.send(right) })
					close(start)
					group.Wait()
				default:
					t.Fatal("unknown sample order")
				}
				require.ErrorIs(t, lost.err, io.EOF)
				require.NoError(t, received.err)
				for n := range connections {
					require.EqualValues(t, 1, connections[n].Load())
					require.EqualValues(t, 1, writes[n].Load())
					if order == "free" {
						require.False(t, reused[n].Load())
					}
				}
				dropped := int(one.dropped.Load())
				require.ElementsMatch(t, []int{200, 201}, []int{dropped, received.code})
				result := read()
				check := func(r aprReply, code int) {
					t.Helper()
					require.NoError(t, r.err)
					require.Equal(t, code, r.code)
					require.Contains(t, r.header.Get("Cache-Control"), "no-store")
					receipt := decodePresenceObject(t, r.data)
					require.Equal(t, "committed", receipt["state"])
					require.Equal(t, "session.propose", receipt["kind"])
					require.Equal(t, op, receipt["op_ref"])
					require.Equal(t, code == 200, receipt["replayed"])
					require.Equal(t, result, receipt["result"])
				}
				check(received, received.code)
				check(two.send(post(two)), 200)
				proposal = result["proposal_id"].(string)
				pending++
				require.Equal(t, pending, f.count("SELECT count(*) FROM work_session_proposals WHERE session_id=$1", f.session))
				require.Equal(t, 1, f.count(`SELECT count(*) FROM work_session_proposals
					WHERE id=$1 AND session_id=$2 AND member_id=$3 AND proposer_id=$4 AND state='pending' AND body=$5 AND version=1`, proposal, f.session, author, f.proposer, message))
				for _, visible := range []sessionJSON{f.read(f.owner, f.path()), other.read(f.proposer, f.path())} {
					list := visible["proposals"].([]any)
					require.Len(t, list, pending)
					matches := 0
					for _, raw := range list {
						row := raw.(sessionJSON)
						if row["proposal_id"] == proposal {
							require.Equal(t, author, row["member_id"])
							require.Equal(t, message, row["text"])
							matches++
						}
					}
					require.Equal(t, 1, matches)
				}
				require.Empty(t, other.read(f.observer, f.path())["proposals"])
				unchanged("running")
				t.Logf("path=proposal_reconnect order=%s index=%03d dropped=%d received=%d replay=200 pending=%d", order, index, dropped, received.code, pending)
			}
			if batch == 0 {
				exercise("left_first", 0)
				exercise("right_first", 0)
			}
			for i := range 25 {
				exercise("free", batch*25+i)
			}
			one.server.Close()
			unchanged("running")
			ack, err := runtime.NewResultFinalizer(f.pool, nil, nil).Finalize(t.Context(), principal, runtime.RuntimeResultRequest{AttemptIdentity: id.RuntimeIdentity(), ResultID: uuid.New(), Status: "success", Output: sessionJSON{"summary": "first answer"}, FinalClientEventSeq: 1})
			require.NoError(t, err)
			require.Equal(t, "success", ack.RunStatus)
			unchanged("success")
			require.Equal(t, pending, f.count("SELECT count(*) FROM work_session_proposals WHERE session_id=$1 AND state='pending'", f.session))
			adopt := nextText(message)
			adopt["proposal_ref"] = proposal
			rev := other.scope()["revision"].(string)
			require.Equal(t, 404, other.issueNext(f.proposer, "fresh.preview", other.target(), rev, adopt).Code)
			changed := nextText(message + "!")
			changed["proposal_ref"] = proposal
			require.Equal(t, 409, other.issueNext(f.owner, "fresh.preview", other.target(), rev, changed).Code)
			input, rev := other.frozen(adopt)
			send := other.prepareNext(f.owner, "fresh.send", other.path()+"/messages", other.target(), rev, input)
			unchanged("success")
			require.Equal(t, pending, f.count("SELECT count(*) FROM work_session_proposals WHERE session_id=$1 AND state='pending'", f.session))
			result := other.result(send(), 201)["result"].(sessionJSON)
			require.Equal(t, result, other.result(send(), 200)["result"])
			second := result["turn_id"].(string)
			require.NotEqual(t, first, second)
			require.Equal(t, 2, f.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", f.session))
			require.Equal(t, 1, f.count(`SELECT count(*) FROM work_session_turns t JOIN runs r ON r.id=t.run_id
				WHERE t.id=$1 AND t.proposal_id=$2 AND t.proposer_id=$3 AND t.confirmer_id=$4 AND t.executor_id=$4 AND r.user_id=$4
				AND r.input->>'message'=$5 AND r.id<>$6 AND r.replay_of_run_id IS NULL AND t.resend_of IS NULL`, second, proposal, f.proposer, f.owner, message, id.RunID))
			require.Equal(t, pending-1, f.count("SELECT count(*) FROM work_session_proposals WHERE session_id=$1 AND state='pending'", f.session))
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_proposals WHERE id=$1 AND state='adopted'", proposal))
			f.completeHostTurn(second)
			require.Equal(t, message, w.offer.Input["message"])
			require.True(t, current("success") == initial, "first run changed after adoption")
			require.Equal(t, 2, f.count("SELECT count(*) FROM runs WHERE agent_id=$1 AND user_id=$2 AND status='success'", f.agent.id, f.owner))
			t.Logf("path=proposal_owner_confirmation batch=%02d pending=%d adopted=1 turns=2", batch, pending-1)
		})
	}
}
