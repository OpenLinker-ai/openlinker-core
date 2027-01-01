package collaboration

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

type sessionHandlerFixture struct {
	*workFixture
	db        *sessionTestDB
	sid, path string
	target    M
}

func sessionHandler(t *testing.T) *sessionHandlerFixture {
	t.Helper()
	if os.Getenv("SESSION_TEST_DATABASE_URL") == "" {
		t.Skip("requires an isolated session test database")
	}
	db := newSessionTestDB(t)
	db.exec(`UPDATE work_mode SET mode='on',ready=true,verified=true,extensions='{"sessions":"on"}',pilot_users=NULL WHERE singleton`)
	cfg := &config.Config{JWTSecret: uuid.NewString(), WorkItemsMode: "on", WorkPilotUsers: "*", WorkBindingSecret: uuid.NewString(), WorkExtensions: "sessions:on"}
	f := &workFixture{t: t, p: db.pool, api: echo.New(), cfg: cfg, users: map[string]string{"a": db.owner, "b": db.user(), "c": db.user()}, tokens: map[string]string{}}
	for key, user := range f.users {
		var err error
		f.tokens[key], err = auth.GenerateTokenWithVersion(user, cfg.JWTSecret, time.Hour, 0)
		require.NoError(t, err)
	}
	h := NewHandler(db.pool, cfg, runtime.NewService(db.pool, cfg))
	h.Register(f.api.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(cfg.JWTSecret, auth.NewDBUserStatusChecker(db.pool)))
	session := f.act("a", "session.create", "/sessions", M{}, "", M{"agent_id": db.agent, "title": "Handler"}, 201)
	sid := str(session, "session_id")
	return &sessionHandlerFixture{workFixture: f, db: db, sid: sid, path: "/sessions/" + sid, target: M{"session_id": sid}}
}

func (f *sessionHandlerFixture) open() (string, M) {
	f.t.Helper()
	rev := str(f.get("a", f.path), "revision")
	invite := f.act("a", "session.invite", f.path+"/invitations", f.target, rev, M{"role": "proposer", "share_history": true}, 201)
	member := str(invite, "member_id")
	token := str(invite, "fragment")
	f.act("b", "session.apply", "/session-invitations/apply", M{}, "", M{"token": token}, 200)
	applied := list(f.get("b", "/session-invitations"), "items")
	require.Len(f.t, applied, 1)
	entry := applied[0].(M)
	require.NotContains(f.t, entry, "session_id")
	require.NotContains(f.t, entry, "title")
	require.Equal(f.t, member, entry["member_id"])
	f.send("b", "GET", f.path, nil, "", "", 404)
	return member, M{"applicant_ref": entry["applicant_ref"], "check_code": entry["check_code"], "share_history": true}
}

func (f *sessionHandlerFixture) confirm(mid string, input M) {
	f.t.Helper()
	sub := f.act("a", "session.confirm", f.path+"/members/"+mid+"/confirm", M{"session_id": f.sid, "member_id": mid}, "G2", input, 200)
	require.Equal(f.t, "G3", sub["version"])
}

func (f *sessionHandlerFixture) flowMember(mid string) (string, error) {
	f.t.Helper()
	var observed string
	err := pgx.BeginFunc(f.t.Context(), f.p, func(tx pgx.Tx) error {
		c := &command{tx: tx, ctx: f.t.Context(), mode: "on", extensions: map[string]string{"sessions": "on"}}
		var err error
		observed, err = sessionFlowAccess(c, f.sid, f.users["a"], 1, f.users["b"], 1, mid)
		return err
	})
	return observed, err
}

func TestSessionHandlerPreflightMembershipAndGeneration(t *testing.T) {
	f := sessionHandler(t)
	member, payload := f.open()
	target := M{"session_id": f.sid, "member_id": member}
	require.Len(t, list(f.get("a", "/sessions?waiting=true"), "items"), 1)
	require.Empty(t, list(f.get("b", "/sessions"), "items"))
	_, err := f.flowMember("")
	require.Error(t, err)
	in := M{"schema": 1, "kind": "session.confirm", "intent_id": str(f.get("a", "/capabilities"), "intent_window") + "." + id(),
		"target": target, "condition": "G2", "input": M{"applicant_ref": id(), "check_code": payload["check_code"], "share_history": true}}
	f.send("a", "POST", "/operations", in, "", "", 409)
	f.confirm(member, payload)
	actual, err := f.flowMember("")
	require.NoError(t, err)
	require.Equal(t, member, actual)
	require.Equal(t, "proposer", f.get("b", f.path)["role"])
	require.Empty(t, list(f.get("a", "/sessions?waiting=true"), "items"))
	text := M{"text": "proposal", "member_id": member}
	ticket, _ := f.ticket("b", "session.propose", f.target, "", text)
	proposed := f.send("b", "POST", f.path+"/proposals", text, str(ticket, "key"), "", 201)
	pid := str(obj(proposed, "result"), "proposal_id")
	require.Len(t, list(f.get("a", f.path), "proposals"), 1)
	f.act("a", "session.remove", f.path+"/members/"+member+"/remove", target, "G3", M{}, 200)
	require.Equal(t, 1, f.db.count("SELECT count(*) FROM work_session_proposals WHERE id=$1 AND body IS NULL AND state='revoked'", pid))
	f.send("b", "GET", f.path, nil, "", "", 404)
	f.send("b", "POST", f.path+"/proposals", text, str(ticket, "key"), "", 404)
	member2, payload := f.open()
	f.confirm(member2, payload)
	require.NotEqual(t, member, member2)
	_, err = f.flowMember(member)
	require.Error(t, err)
	f.send("b", "POST", f.path+"/proposals", text, str(ticket, "key"), "", 404)
	actual, err = f.flowMember("")
	require.NoError(t, err)
	require.Equal(t, member2, actual)
	require.Empty(t, list(f.get("b", f.path), "proposals"))
}

func TestSessionHandlerArchiveDrainEventsAndExpiry(t *testing.T) {
	f := sessionHandler(t)
	member, payload := f.open()
	f.confirm(member, payload)
	events := f.get("b", f.path+"/events")
	cursor := str(events, "cursor")
	require.NotEmpty(t, cursor)
	require.Empty(t, list(f.get("b", f.path+"/events?after="+cursor), "items"))
	f.send("b", "GET", "/session-events?after="+cursor, nil, "", "", 404)
	f.send("c", "GET", f.path+"/events?after="+cursor, nil, "", "", 404)
	input := M{"text": "new suggestion", "member_id": member}
	proposed := f.act("b", "session.propose", f.path+"/proposals", f.target, "", input, 201)
	pid := str(proposed, "proposal_id")
	owner := f.get("a", f.path)
	require.True(t, owner["waiting"].(bool))
	rev := str(owner, "revision")
	f.act("a", "session.archive", f.path+"/archive", f.target, rev, M{"archived": true}, 200)
	require.Len(t, list(f.get("b", "/sessions?state=archived"), "items"), 1)
	require.Empty(t, list(f.get("b", f.path), "proposals"))
	require.Equal(t, 1, f.db.count("SELECT count(*) FROM work_session_proposals WHERE id=$1 AND state='revoked'", pid))
	_, err := f.flowMember(member)
	require.Error(t, err)
	f.act("a", "session.archive", f.path+"/archive", f.target, str(f.get("a", f.path), "revision"), M{"archived": false}, 200)
	require.NotEmpty(t, list(f.get("b", f.path+"/events?after="+cursor), "items"))
	f.db.exec("UPDATE work_session_events SET created_at=now()-interval '8 days' WHERE user_id=$1", f.users["b"])
	err = pgx.BeginFunc(context.Background(), f.p, func(tx pgx.Tx) error { return sessionTick(&command{tx: tx, ctx: t.Context()}) })
	require.NoError(t, err)
	require.True(t, f.get("b", f.path+"/events?after="+cursor)["gap"].(bool))
	f.db.exec(`UPDATE work_mode SET mode='drain',extensions='{"sessions":"finishing"}' WHERE singleton`)
	defer f.db.exec(`UPDATE work_mode SET mode='on',extensions='{"sessions":"on"}' WHERE singleton`)
	allowed := list(f.get("b", "/capabilities"), "allowed_actions")
	require.NotContains(t, allowed, "session.propose")
	require.Contains(t, allowed, "session.leave")
	f.act("b", "session.leave", "/session-invitations/"+member+"/leave", M{"member_id": member}, "G3", M{}, 200)
	f.send("b", "GET", f.path+"/events?after="+cursor, nil, "", "", 404)
}

func TestSessionHandlerOpenTicketRecoveryCannotCrossMembership(t *testing.T) {
	f := sessionHandler(t)
	member, payload := f.open()
	f.confirm(member, payload)
	body := M{"member_id": member, "text": "pending disclosure"}
	ticket, request := f.ticket("b", "session.propose", f.target, "", body)
	readPath := "/operations/" + str(ticket, "op_ref")
	open := f.get("b", readPath)
	require.Equal(t, "open", open["state"])
	require.NotContains(t, string(canonical(open)), "pending disclosure")
	duplicate := f.send("b", "POST", "/operations", request, "", "", 200)
	require.NotContains(t, duplicate, "key")
	require.Equal(t, ticket["op_ref"], duplicate["op_ref"])
	f.send("c", "GET", readPath, nil, "", "", 404)
	other, _ := f.ticket("a", "session.send", f.target, "", M{"text": "owner intent", "reference": nil})
	settled := f.send("a", "POST", "/operations/"+str(other, "op_ref")+"/settle", M{}, "", "", 200)
	require.Equal(t, "closed_unused", settled["state"])
	require.Equal(t, "settled", settled["reason"])
	f.act("b", "session.leave", "/session-invitations/"+member+"/leave", M{"member_id": member}, "G3", M{}, 200)
	f.send("b", "GET", readPath, nil, "", "", 404)
	m2, p2 := f.open()
	f.confirm(m2, p2)
	f.send("b", "GET", readPath, nil, "", "", 404)
	f.send("b", "POST", f.path+"/proposals", body, str(ticket, "key"), "", 404)
	require.Empty(t, list(f.get("a", f.path), "proposals"))
}
