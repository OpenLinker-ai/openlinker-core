package runtime_test

import (
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
)

func (d approvalDesk) fullLane(token, lane, kind string) map[string]aprJSON {
	d.t.Helper()
	route := "/desk?source=interactions&limit=100&lane=" + lane
	pagePath := route
	found := map[string]aprJSON{}
	for n := range 2 {
		page := d.view(token, pagePath, 200)
		require.Equal(d.t, true, page["complete"], page["coverage"])
		groups := page["groups"].([]any)
		require.Len(d.t, groups, []int{100, 1}[n])
		for _, raw := range groups {
			actions := raw.(aprJSON)["actions"].([]any)
			require.Len(d.t, actions, 1)
			action := actions[0].(aprJSON)
			require.Equal(d.t, kind, action["kind"])
			key := action["target"].(aprJSON)["request_ref"].(string)
			require.NotContains(d.t, found, key)
			if lane == "waiting" {
				require.Equal(d.t, []any{"lookup"}, action["allowed_actions"])
			}
			found[key] = action
		}
		if n == 0 {
			require.NotEmpty(d.t, page["next"])
			pagePath = route + "&cursor=" + page["next"].(string)
		} else {
			require.Nil(d.t, page["next"])
		}
	}
	require.Len(d.t, found, 101)
	return found
}

func TestNextDeskDualApprovalHistoryHTTP(t *testing.T) {
	dsn := os.Getenv("DESK_APR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires disposable DESK_APR_TEST_DATABASE_URL")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	require.True(t, strings.HasSuffix(cfg.ConnConfig.Database, "_test"))
	require.True(t, strings.HasPrefix(cfg.ConnConfig.Host, "/") || cfg.ConnConfig.Host == "127.0.0.1" || cfg.ConnConfig.Host == "::1")
	t.Setenv("TEST_DATABASE_URL", dsn)
	d := newApprovalDesk(t, "owner")
	f := d.interactionFixture
	original, other := d.webClient, aprReplica(t, f, "on")
	users := []uuid.UUID{f.owner, f.caller}
	aprSQL(t, f, "UPDATE users SET display_name='shared-label' WHERE id=ANY($1::uuid[])", users)
	require.Equal(t, 2, aprCount(t, f, "SELECT count(*) FROM users WHERE display_name='shared-label' AND id=ANY($1::uuid[])", users))
	type pair struct{ message, reply aprJSON }
	sent := map[string]pair{}
	for i := range 101 {
		if i > 0 && i%32 == 0 {
			f.start(true)
		}
		for _, payload := range []aprJSON{interactionQuestion(), aprTool()} {
			msg := f.submit(payload)
			msg["remaining_ms"] = 120000
			reply := original.worker(f, msg, 200)
			key := reply["args_binding"].(string)
			require.NotContains(t, sent, key)
			sent[key] = pair{msg, reply}
		}
	}
	aprSQL(t, f, "UPDATE interaction_requests SET deadline=(SELECT min(deadline) FROM interaction_requests)")
	require.Len(t, sent, 202)

	lastRefs := map[uuid.UUID]string{}
	for index, actor := range users {
		before := presenceJWT(t, actor)
		after, err := auth.GenerateToken(actor.String(), presenceJWTSecret, 2*time.Hour)
		require.NoError(t, err)
		require.NotEqual(t, before, after)
		foreign := presenceJWT(t, users[1-index])
		kind, decision, record, execution, terminal := "approval", "approve", "approve", "unknown", "execution_unknown"
		if actor == f.caller {
			kind, decision, record, execution, terminal = "question", "answer", "responded", "not_applicable", "delivered"
		}
		pending := other.pageAll(before, "/pending-page", 100)
		require.Len(t, pending, 101)
		visible := d.fullLane(before, "mine", kind)
		var last pair
		for i := 100; i >= 0; i-- {
			key := pending[i]["id"].(string)
			require.Contains(t, visible, key)
			a := visible[key]
			require.Contains(t, a["allowed_actions"], decision)
			detail := original.web(before, "GET", "/"+key, nil, 200)
			body := aprAnswer(detail, decision)
			if i == 100 {
				lastRefs[actor] = key
				path := "/desk/actions/" + a["action_ref"].(string)
				require.Equal(t, a, d.view(after, path, 200))
				d.view(foreign, path, 404)
				other.web(foreign, "GET", "/"+key, nil, 404)
				last = sent[detail["args_binding"].(string)]
				require.NotEmpty(t, last.message)
				if kind == "approval" {
					require.Equal(t, "private arguments sentinel", detail["arguments"].(aprJSON)["text"])
				} else {
					require.Equal(t, interactionQuestion()["prompt"], detail["prompt"])
				}
				invalid := aprAnswer(detail, decision)
				invalid["policy_version"] = 2
				other.web(after, "POST", "/"+key+"/answer", invalid, 409)
				require.Equal(t, 0, aprCount(t, f, "SELECT count(*) FROM interaction_receipts WHERE request_ref=$1", key))
				original.drop.Store(true)
				lost := original.send(original.request(before, "POST", aprRoot+"/"+key+"/answer", body))
				require.True(t, errors.Is(lost.err, io.EOF))
				require.EqualValues(t, 200, original.dropped.Load())
				other.web(after, "POST", "/"+key+"/answer", body, 409)
				other.web(after, "POST", "/"+key+"/answer", aprAnswer(detail, "deny"), 409)
				other.web(after, "GET", "/"+key, nil, 404)
				d.view(after, path, 404)
			} else {
				original.web(before, "POST", "/"+key+"/answer", body, 200)
			}
		}
		require.Empty(t, other.pageAll(after, "/pending-page", 100))
		receipts := other.pageAll(after, "/receipts", 100)
		require.Len(t, receipts, 101)
		waiting := d.fullLane(after, "waiting", "wait_acknowledgement")
		for i, row := range receipts {
			key := pending[i]["id"].(string)
			aprVerifyReceipt(t, row, key, kind, record, "pending", execution)
			require.Contains(t, waiting, key)
			require.NotEqual(t, visible[key]["action_ref"], waiting[key]["action_ref"])
		}
		key := lastRefs[actor]
		waitPath := "/desk/actions/" + waiting[key]["action_ref"].(string)
		require.Equal(t, waiting[key], d.view(after, waitPath, 200))
		d.view(foreign, waitPath, 404)
		other.web(foreign, "GET", "/"+key+"/receipt", nil, 404)
		require.Equal(t, 101, aprCount(t, f, "SELECT count(*) FROM interaction_receipts WHERE actor_id=$1 AND decision=$2 AND ack_state='pending'", actor, record))
		for range 2 {
			done := original.worker(f, interactionPoll(last.message, last.reply, "ack"), 200)
			require.Equal(t, terminal, done["status"])
		}
		d.view(before, waitPath, 404)
		acknowledged := original.pageAll(before, "/receipts", 100)
		require.Len(t, acknowledged, 101)
		aprVerifyReceipt(t, acknowledged[100], key, kind, record, "delivered", execution)
		require.Equal(t, receipts[100]["decided_at"], acknowledged[100]["decided_at"])
		require.Equal(t, 1, aprCount(t, f, "SELECT count(*) FROM interaction_receipts WHERE actor_id=$1 AND decision=$2 AND ack_state='delivered' AND request_ref=$3", actor, record, key))
		require.Equal(t, 0, aprCount(t, f, "SELECT count(*) FROM interaction_receipts WHERE actor_id=$1 AND decision<>$2", actor, record))
		t.Logf("kind=%s distinct_logins=2 pending=101 grouped=101 receipts=101 waiting=101 lost_reply=1 acked=1 repeated_decision_refused=2 status=%s", kind, terminal)
	}
	for _, body := range []aprJSON{interactionQuestion(), aprTool()} {
		original.worker(f, f.submit(body), 200)
	}
	aprSQL(t, f, "UPDATE work_accounts SET pilot=false,eligible=false WHERE user_id=ANY($1::uuid[])", users)
	for _, actor := range users {
		token := presenceJWT(t, actor)
		d.view(token, "/desk?source=interactions", 404)
		require.Len(t, other.pageAll(token, "/pending-page", 100), 1)
		receipts := other.pageAll(token, "/receipts", 100)
		require.Len(t, receipts, 101)
		require.Equal(t, lastRefs[actor], receipts[100]["request_ref"])
		require.Equal(t, "delivered", receipts[100]["ack_state"])
	}
	require.Equal(t, 202, aprCount(t, f, "SELECT count(*) FROM interaction_receipts WHERE actor_id=ANY($1::uuid[])", users))
	aprSQL(t, f, "UPDATE users SET disabled_at=clock_timestamp() WHERE id=ANY($1::uuid[])", users)
	for _, actor := range users {
		token := presenceJWT(t, actor)
		other.web(token, "GET", "/"+lastRefs[actor]+"/receipt", nil, 401)
		other.web(token, "GET", "/pending-page", nil, 401)
	}
	t.Log("same_name=2 collaboration_removed=2 independent_pending_per_user=1 independent_history_per_user=101 disabled_denied=2")
}
