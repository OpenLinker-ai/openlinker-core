package runtime_test

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/usertoken"
)

func TestWorkSessionGuardsProviderConversationKeyAfterTruncation(t *testing.T) {
	f := newWorkSessionWeb(t)
	f.create()
	var root string
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT root_context_id FROM work_sessions WHERE id=$1", f.session).Scan(&root))
	for _, space := range []string{" ", "\u3000", "\u00a0"} {
		contextID := root + strings.Repeat(space, 200-len(root)) + "end"
		rec := f.do(presenceCall{
			method: "POST", path: "/api/v1/runs", token: presenceJWT(t, f.owner),
			headers: map[string]string{"Idempotency-Key": uuid.NewString()},
			body:    sessionJSON{"agent_id": f.agent.id.String(), "input": sessionJSON{"message": "ordinary call"}, "a2a_context": sessionJSON{"root_context_id": contextID}},
		})
		require.Zero(t, f.count(`SELECT count(*) FROM runs WHERE user_id=$1 AND agent_id=$2
			AND request_metadata#>>'{conversation,session_key}'=$3`, f.owner, f.agent.id, root))
		require.Contains(t, []int{400, 403, 409, 422}, rec.Code)
	}
}

func TestWorkSessionA2ARejectsReservedRootsBeforeSharingAndAllowsOtherUsers(t *testing.T) {
	f := newWorkSessionWeb(t)
	f.create()
	var root string
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT root_context_id FROM work_sessions WHERE id=$1", f.session).Scan(&root))
	other := insertPresenceAgent(t, f.pool, f.owner, "public")
	send := func(actor uuid.UUID, agent presenceAgent, context string) *httptest.ResponseRecorder {
		return f.do(presenceCall{method: "POST", path: "/api/v1/a2a/agents/" + agent.slug, token: presenceJWT(t, actor), body: sessionJSON{
			"jsonrpc": "2.0", "method": "SendMessage", "id": 1, "params": sessionJSON{
				"message":       sessionJSON{"messageId": uuid.NewString(), "contextId": context, "role": "user", "parts": []any{sessionJSON{"text": "ordinary A2A"}}},
				"configuration": sessionJSON{"returnImmediately": true},
			},
		}})
	}
	for _, target := range []presenceAgent{f.agent, other} {
		rejected := send(f.owner, target, root)
		require.Contains(t, rejected.Body.String(), `"error"`, rejected.Body.String())
		require.NotContains(t, rejected.Body.String(), root)
		require.NotContains(t, rejected.Body.String(), "work_session")
	}
	require.Zero(t, f.count("SELECT count(*) FROM a2a_context_mappings WHERE user_id=$1 AND root_context_id=$2", f.owner, root))
	legacyRoot := "existing-" + uuid.NewString()
	for _, actor := range []uuid.UUID{f.owner, f.stranger} {
		response := send(actor, f.agent, legacyRoot)
		require.Equal(t, 200, response.Code, response.Body.String())
		require.NotContains(t, response.Body.String(), `"error"`, response.Body.String())
	}
	otherUser := send(f.stranger, f.agent, root)
	require.NotContains(t, otherUser.Body.String(), `"error"`, otherUser.Body.String())
	require.Equal(t, 2, f.count("SELECT count(*) FROM work_sessions WHERE agent_id=$1 AND root_context_id=$2 AND NOT reserved", f.agent.id, legacyRoot))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_sessions WHERE owner_id=$1 AND root_context_id=$2 AND NOT reserved", f.stranger, root))
	require.Equal(t, 404, f.request(f.stranger, "GET", f.path(), nil, nil).Code)
	require.Empty(t, f.read(f.owner, f.path())["turns"])
}

func TestWorkSessionWebMembershipNeverGrantsTokenAccess(t *testing.T) {
	f := newWorkSessionWeb(t)
	f.create()
	token, err := f.services.UserToken.Create(t.Context(), f.observer, &usertoken.CreateRequest{Name: "previously issued", Grants: []usertoken.GrantRequest{
		{Permission: "agents:read"}, {Permission: "agents:run"}, {Permission: "runs:read"},
	}})
	require.NoError(t, err)
	f.add(f.observer, "observer")
	for _, path := range []string{"/sessions", f.path(), f.path() + "/turns", f.path() + "/events", "/session-events"} {
		resp := f.do(presenceCall{method: "GET", path: sessionAPI + path, token: token.PlaintextToken})
		require.Contains(t, []int{401, 403, 404}, resp.Code, resp.Body.String())
		require.NotContains(t, resp.Body.String(), f.session)
		require.NotContains(t, resp.Body.String(), "Shared case")
	}
	require.Equal(t, "observer", f.read(f.observer, f.path())["role"])
}
