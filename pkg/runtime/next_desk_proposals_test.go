package runtime_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func proposalDeskRows(f *nextSessionWeb, who uuid.UUID, lane string) []sessionJSON {
	f.t.Helper()
	data := f.view(who, "/desk?source=proposals&lane="+lane)
	require.True(f.t, data["complete"].(bool), "%v", data["coverage"])
	var list []sessionJSON
	for _, g := range data["groups"].([]any) {
		for _, entry := range g.(sessionJSON)["actions"].([]any) {
			row := entry.(sessionJSON)
			require.Equal(f.t, "proposals", row["source"])
			require.Equal(f.t, "sharing", row["route_kind"])
			require.Equal(f.t, f.session, row["target"].(sessionJSON)["session_id"])
			list = append(list, row)
		}
	}
	return list
}

func TestWorkSessionNextDeskHeldUploadAndAdoption(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
	f.active()
	data := []byte("private upload marker")
	upload := f.reserve(data, "text/plain")
	tx, err := f.pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(t.Context(), "SELECT upload_id FROM work_proposal_uploads WHERE upload_id=$1 FOR UPDATE", upload)
	require.NoError(t, err)
	held := proposalDeskRows(f, f.proposer, "mine")
	require.Len(t, held, 1)
	require.Equal(t, upload, held[0]["target"].(sessionJSON)["upload_id"])
	require.Contains(t, held[0]["allowed_actions"], "proposal.cancel")
	require.NotContains(t, fmt.Sprint(held), nextSHA(data))
	require.NoError(t, tx.Rollback(t.Context()))
	route := "/desk/actions/" + held[0]["action_ref"].(string)
	require.Equal(t, held[0]["revision"], f.view(f.proposer, route)["revision"])
	require.Contains(t, fmt.Sprint(f.view(f.proposer, "/closeout")), upload)
	for _, other := range []uuid.UUID{f.owner, f.observer, f.stranger} {
		require.Empty(t, proposalDeskRows(f, other, "mine"))
		require.NotContains(t, fmt.Sprint(f.view(other, "/closeout")), upload)
		f.deny(f.next(other, "GET", route, nil, nil))
	}
	f.result(f.uploadAction(upload, "cancel", sessionJSON{})(), 200)
	f.deny(f.next(f.proposer, "GET", route, nil, nil))
	require.Empty(t, proposalDeskRows(f, f.proposer, "mine"))
	ref := f.uploadMaterial(data, "text/plain")
	ready := proposalDeskRows(f, f.proposer, "mine")
	require.Len(t, ready, 1)
	require.NotContains(t, fmt.Sprint(ready), ref)
	require.NotEqual(t, held[0]["action_ref"], ready[0]["action_ref"])
	pid := f.proposeFiles("private proposal marker", ref)
	require.Empty(t, proposalDeskRows(f, f.proposer, "mine"))
	mine := proposalDeskRows(f, f.owner, "mine")
	waiting := proposalDeskRows(f, f.proposer, "waiting")
	require.Len(t, mine, 1)
	require.Len(t, waiting, 1)
	require.Contains(t, waiting[0]["allowed_actions"], "proposal.withdraw")
	require.Equal(t, pid, waiting[0]["target"].(sessionJSON)["proposal_id"])
	require.Contains(t, mine[0]["allowed_actions"], "proposal.preview")
	require.NotContains(t, mine[0]["allowed_actions"], "proposal.adopt")
	require.NotContains(t, fmt.Sprint(mine, waiting), "private")
	require.NotContains(t, fmt.Sprint(mine, waiting), ref)
	for _, who := range []uuid.UUID{f.proposer, f.owner} {
		require.NotContains(t, fmt.Sprint(f.view(who, "/desk?source=sessions")), pid)
		require.Contains(t, fmt.Sprint(f.view(who, "/closeout")), pid)
	}
	_ = f.adoptFiles(pid)
	require.Empty(t, proposalDeskRows(f, f.owner, "mine"))
	require.Empty(t, proposalDeskRows(f, f.proposer, "waiting"))
	f.deny(f.next(f.owner, "GET", "/desk/actions/"+mine[0]["action_ref"].(string), nil, nil))
	require.NotContains(t, fmt.Sprint(f.view(f.proposer, "/closeout")), pid)
}

func TestWorkSessionNextDeskHostAndMembershipLoss(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
	_, observer := f.active()
	pid := f.proposeFiles("continue", f.uploadMaterial([]byte("example one"), "text/plain"))
	held := f.reserve([]byte("example two"), "text/plain")
	owner := proposalDeskRows(f, f.owner, "mine")
	require.Len(t, owner, 1)
	require.Contains(t, owner[0]["allowed_actions"], "proposal.preview")
	_, err := f.workerFixture.svc.DrainRuntimeNode(t.Context(), f.workerFixture.principal.NodeID)
	require.NoError(t, err)
	gone := proposalDeskRows(f, f.owner, "mine")
	require.Len(t, gone, 1)
	require.Equal(t, owner[0]["action_ref"], gone[0]["action_ref"])
	require.NotEqual(t, owner[0]["revision"], gone[0]["revision"])
	require.Equal(t, []any{"proposal.decline"}, gone[0]["allowed_actions"])
	f.result(f.proposalCommand(f.owner, pid, "decline", sessionJSON{})(), 200)
	require.Empty(t, proposalDeskRows(f, f.proposer, "waiting"))
	require.Contains(t, fmt.Sprint(proposalDeskRows(f, f.proposer, "mine")), held)
	f.leave(f.observer, observer)
	require.Empty(t, proposalDeskRows(f, f.proposer, "mine"))
	require.NotContains(t, fmt.Sprint(f.view(f.proposer, "/closeout")), held)
}

func TestWorkSessionNextDeskExpiryBeforeSweep(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
	f.active()
	uid := f.reserve([]byte("current reservation"), "text/plain")
	expiring := uuid.NewString()
	f.execNext(`INSERT INTO work_proposal_uploads(upload_id,session_id,member_id,user_id,epoch,generation,media_type,size_bytes,digest,created_at,expires_at)
 SELECT $2,session_id,member_id,user_id,epoch,generation,media_type,size_bytes,digest,clock_timestamp()-interval '1 minute',clock_timestamp()+interval '1 second' FROM work_proposal_uploads WHERE upload_id=$1`, uid, expiring)
	require.Len(t, proposalDeskRows(f, f.proposer, "mine"), 2)
	f.execNext("SELECT pg_sleep(greatest(0,extract(epoch FROM (expires_at-clock_timestamp())))) FROM work_proposal_uploads WHERE upload_id=$1", expiring)
	current := proposalDeskRows(f, f.proposer, "mine")
	require.Len(t, current, 1)
	require.Equal(t, uid, current[0]["target"].(sessionJSON)["upload_id"])
	require.NotContains(t, fmt.Sprint(f.view(f.proposer, "/closeout")), expiring)
	f.execNext("UPDATE work_next_policies SET mode='finishing' WHERE feature='proposal_files'")
	require.Empty(t, proposalDeskRows(f, f.proposer, "mine"))
	require.NotContains(t, fmt.Sprint(f.view(f.proposer, "/closeout")), uid)
}
