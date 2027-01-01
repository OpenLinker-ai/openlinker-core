package runtime_test

import (
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

const pendingInvitations = "/api/v1/collaboration/invitations/pending"

func (f *collaborationFixture) applications(user uuid.UUID, want int) []any {
	f.t.Helper()
	res := f.get(pendingInvitations, user)
	require.Equal(f.t, want, res.Code)
	require.Equal(f.t, "private, no-store", res.Header().Get("Cache-Control"))
	require.Equal(f.t, "no-referrer", res.Header().Get("Referrer-Policy"))
	if want != 200 {
		require.Positive(f.t, res.Body.Len())
		body := decodePresenceObject(f.t, res.Body.Bytes())
		require.True(f.t, len(body) == 1 && body["error"] != nil)
		return nil
	}
	body := decodePresenceObject(f.t, res.Body.Bytes())
	items, ok := body["items"].([]any)
	require.True(f.t, ok && len(body) == 1)
	return items
}

func (f *collaborationFixture) pendingInvitation(role string) map[string]any {
	f.t.Helper()
	token, _ := f.invite(role)
	payload := map[string]any{"token": token}
	pending := f.send(f.caller, "POST", inviteApply, payload, 200)
	f.send(f.caller, "POST", invitePreview, payload, 404)
	f.send(f.caller, "POST", inviteApply, payload, 404)
	return pending
}

func TestCollaborationPendingInvitationsOnlyCurrentApplicant(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.enable()
	f.invite("caller")
	require.Zero(t, len(f.applications(f.caller, 200)))
	other := newCollaborationFixture(t, f.pool, presenceAgent{})
	other.enable()
	other.caller = f.caller
	pending := f.pendingInvitation("manager")
	second := other.pendingInvitation("caller")
	f.exec("UPDATE collaboration_grants SET short_code='001200' WHERE id=$1", second["id"])
	second["short_code"] = "001200"
	projection := func(row map[string]any) any {
		return map[string]any{
			"id": row["id"], "role": row["role"], "applicant_id": f.caller.String(),
			"short_code": row["short_code"], "expires_at": row["expires_at"],
		}
	}
	want := []any{projection(second), projection(pending)}
	for range 2 {
		require.True(t, reflect.DeepEqual(want, f.applications(f.caller, 200)))
	}
	require.Equal(t, 2, f.count(`SELECT count(*) FROM collaboration_grants
        WHERE grantee_id=$1 AND token_hash IS NULL AND version=2 AND status='pending'`, f.caller))
	require.Equal(t, 2, f.count("SELECT count(*) FROM notifications WHERE kind='collaboration_applied'"))
	require.Zero(t, len(f.getJSON(sharedAgents, f.caller)["items"].([]any)))
	require.Equal(t, http.StatusForbidden, f.startRun(f.caller, f.agent.id, "pending-only").Code)
	f.applications(uuid.Nil, 401)
	for _, stranger := range []uuid.UUID{f.owner, other.owner, insertRuntimeUser(t, f.pool)} {
		require.Zero(t, len(f.applications(stranger, 200)))
	}
	token := f.token("agents:read", "agents:run", "shared-agents:run")
	res := f.do(presenceCall{method: "GET", path: pendingInvitations, token: token})
	require.Equal(t, 404, res.Code)
	require.Equal(t, "private, no-store", res.Header().Get("Cache-Control"))
	require.Equal(t, 404, f.get(pendingInvitations+"?applicant_id="+f.caller.String(), f.owner).Code)
	res = f.do(presenceCall{method: "GET", path: pendingInvitations, token: presenceJWT(t, f.caller), body: map[string]any{"agent_id": f.agent.id}})
	require.Equal(t, 404, res.Code)
	for _, method := range []string{"OPTIONS", "HEAD", "POST"} {
		res := f.do(presenceCall{method: method, path: pendingInvitations, token: presenceJWT(t, f.caller)})
		require.NotEqual(t, 200, res.Code)
		require.False(t, strings.Contains(res.Body.String(), "short_code"))
	}
	f.cfg.AgentSharingMode = "drain"
	require.True(t, reflect.DeepEqual(want, f.applications(f.caller, 200)))
	f.cfg.AgentSharingMode = "off"
	f.applications(f.caller, 404)
}

func TestCollaborationPendingInvitationsDisappearAfterDecision(t *testing.T) {
	for _, action := range []string{"confirm", "decline", "revoke", "expire"} {
		t.Run(action, func(t *testing.T) {
			f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
			f.enable()
			pending := f.pendingInvitation("caller")
			ownerList := func() map[string]any {
				return f.getJSON(f.members, f.owner)["items"].([]any)[0].(map[string]any)
			}
			require.True(t, ownerList()["short_code"] == pending["short_code"])
			if action == "expire" {
				f.exec("UPDATE collaboration_grants SET expires_at=clock_timestamp() WHERE id=$1", pending["id"])
			} else {
				out := f.send(f.owner, "POST", f.members+"/"+pending["id"].(string)+"/"+action, map[string]any{"version": 2}, 200)
				_, code := out["short_code"]
				require.False(t, code)
			}
			require.Zero(t, len(f.applications(f.caller, 200)))
			if action == "expire" {
				require.Equal(t, 1, f.count("SELECT count(*) FROM collaboration_grants WHERE id=$1 AND status='pending' AND version=2", pending["id"]))
			}
			_, code := ownerList()["short_code"]
			require.False(t, code)
			require.Zero(t, len(f.applications(f.caller, 200)))
		})
	}
}

func TestCollaborationPendingInvitationsRecheckValidity(t *testing.T) {
	for _, state := range []string{"disabled", "deleted", "stale-login", "owner-disabled", "agent-disabled", "sharing-disabled", "browser", "changed-owner"} {
		t.Run(state, func(t *testing.T) {
			f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
			f.enable()
			f.pendingInvitation("manager")
			require.Equal(t, 1, len(f.applications(f.caller, 200)))
			status := 200
			switch state {
			case "disabled":
				f.exec("UPDATE users SET disabled_at=now() WHERE id=$1", f.caller)
				status = 401
			case "deleted":
				f.exec("UPDATE users SET deleted_at=now() WHERE id=$1", f.caller)
				status = 401
			case "stale-login":
				f.exec("UPDATE users SET token_version=token_version+1 WHERE id=$1", f.caller)
				status = 401
			case "owner-disabled":
				f.exec("UPDATE users SET disabled_at=now() WHERE id=$1", f.owner)
			case "agent-disabled":
				f.exec("UPDATE agents SET lifecycle_status='disabled' WHERE id=$1", f.agent.id)
			case "sharing-disabled":
				f.send(f.owner, "PUT", f.settings, map[string]any{"invitations_enabled": false}, 200)
			case "browser":
				f.exec("UPDATE agents SET browser_execution_profile=true WHERE id=$1", f.agent.id)
			case "changed-owner":
				f.exec("UPDATE agents SET creator_id=$1 WHERE id=$2", insertCreator(t, f.pool), f.agent.id)
			}
			require.Zero(t, len(f.applications(f.caller, status)))
		})
	}
}
