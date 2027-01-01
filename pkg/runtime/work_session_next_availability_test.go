package runtime_test

import (
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestWorkSessionNextDeskNativeRetirement(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
	f.active()
	id := f.proposeFiles("review ordered materials", f.uploadMaterial([]byte("first"), "text/plain"))
	before := proposalDeskRows(f, f.owner, "mine")
	require.Len(t, before, 1)
	require.Contains(t, before[0]["allowed_actions"], "proposal.preview")
	for _, active := range []bool{false, true} {
		f.execNext("UPDATE runtime_native_bindings SET enabled=$2 WHERE agent_id=$1", f.agent.id, active)
		after := proposalDeskRows(f, f.owner, "mine")
		require.Len(t, after, 1)
		require.Equal(t, before[0]["action_ref"], after[0]["action_ref"])
		require.NotEqual(t, before[0]["revision"], after[0]["revision"])
		require.Equal(t, []any{"proposal.decline"}, after[0]["allowed_actions"])
		require.NotContains(t, after[0], "native_generation")
	}
	f.result(f.proposalCommand(f.owner, id, "decline", sessionJSON{})(), 200)
	require.Empty(t, proposalDeskRows(f, f.proposer, "waiting"))
}

func TestWorkSessionNextNativeEntryRetirement(t *testing.T) {
	for _, step := range []string{"invite", "apply", "confirm", "seal", "propose"} {
		t.Run(step, func(t *testing.T) {
			f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
			f.fresh()
			author := f.add(f.proposer, "proposer")
			var send func() *httptest.ResponseRecorder
			switch step {
			case "invite":
				send = f.command(f.owner, "invite", f.path()+"/invitations", f.target(), f.scope()["revision"].(string), sessionJSON{"role": "observer", "share_history": true})
			case "apply", "confirm":
				grant := f.act(f.owner, "invite", f.path()+"/invitations", f.target(), f.scope()["revision"].(string), sessionJSON{"role": "observer", "share_history": true})
				value := sessionJSON{"token": grant["fragment"]}
				if step == "apply" {
					send = f.command(f.observer, "apply", "/session-invitations/apply", sessionJSON{}, "", value)
				} else {
					f.act(f.observer, "apply", "/session-invitations/apply", sessionJSON{}, "", value)
					pending := f.read(f.observer, "/session-invitations")["items"].([]any)[0].(sessionJSON)
					mid := grant["member_id"].(string)
					send = f.command(f.owner, "confirm", f.path()+"/members/"+mid+"/confirm",
						sessionJSON{"session_id": f.session, "member_id": mid}, pending["version"].(string),
						sessionJSON{"applicant_ref": pending["applicant_ref"], "check_code": pending["check_code"], "share_history": true})
				}
			case "seal":
				s := f.scope()
				send = f.prepareNext(f.owner, "fresh.seal", f.path()+"/seal-audience", f.target(), s["revision"].(string), sessionJSON{"audience_ref": s["audience_ref"]})
			case "propose":
				f.seal()
				send = f.command(f.proposer, "propose", f.path()+"/proposals", f.target(), "", sessionJSON{"text": "pending", "member_id": author})
			}
			before := f.scope()
			require.Equal(t, "native_readonly_v1", before["environment"])
			f.execNext("UPDATE runtime_native_bindings SET enabled=false WHERE agent_id=$1", f.agent.id)
			closed := func() {
				t.Helper()
				for _, u := range []uuid.UUID{f.owner, f.proposer} {
					s := f.view(u, f.path()+"/scope")
					require.Equal(t, "unavailable", s["environment"])
					require.Equal(t, before["revision"], s["revision"])
					require.Equal(t, before["members"], s["members"])
					require.Equal(t, false, s["proposal_files"])
					for _, action := range []string{"session.invite", "session.confirm", "fresh.seal", "session.propose", "fresh.preview", "fresh.send", "proposal.reserve", "proposal.create"} {
						require.NotContains(t, s["allowed"], action)
					}
					if u == f.owner {
						require.Contains(t, s["allowed"], "session.remove")
					} else {
						require.Contains(t, s["allowed"], "session.leave")
					}
				}
			}
			f.deny(send())
			closed()
			f.execNext("UPDATE runtime_native_bindings SET enabled=true WHERE agent_id=$1", f.agent.id)
			closed()
			if step == "propose" {
				f.deny(f.ticket(f.proposer, "propose", f.target(), "", sessionJSON{"text": "new text", "member_id": author}))
				require.Zero(t, f.count("SELECT count(*) FROM work_session_proposals WHERE session_id=$1", f.session))
			}
			f.leave(f.proposer, author)
		})
	}
}
