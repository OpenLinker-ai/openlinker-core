package runtime_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWorkSessionNextStartDuringContention(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1")
	f.active()
	f.claimFresh(f.sendFresh(nextText("hold delivery")))
	w := f.workerFixture
	func() {
		tx, err := f.pool.Begin(t.Context())
		require.NoError(t, err)
		defer tx.Rollback(context.Background())
		_, err = tx.Exec(t.Context(), "UPDATE agents SET total_calls=total_calls+1 WHERE id=$1", w.agent)
		require.NoError(t, err)
		request := sessionJSON{"attempt_identity": w.offer.AttemptIdentity, "session_sha256": nextSHA([]byte(f.session)), "channel": "node_readonly_v1", "policy_version": 1}
		f.machine("session-start", request, 503)
		require.Zero(t, f.count("SELECT count(*) FROM work_session_executions WHERE run_id=$1 AND started_at IS NOT NULL", w.offer.AttemptIdentity.RunID))
	}()
	f.attest()
}

func TestWorkSessionNextRevokedAgentGrant(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1", "collab_callers.v1")
	w := f.workerFixture
	f.execNext("UPDATE agents SET visibility='private' WHERE id=$1", w.agent)
	f.owner, f.stranger = f.stranger, f.owner
	grant := newCollaborationFixture(t, f.pool, f.agent)
	grant.caller = f.owner
	grant.enable()
	active := grant.activate("caller")
	f.active()
	turn := f.sendFresh(nextText("withdrawn grant"))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_turns t JOIN run_authorization_basis b ON t.run_id=b.run_id WHERE t.id=$1 AND b.grant_id=$2", turn, active["id"]))
	grant.revoke(active)
	w.caller = w.owner
	w.start(true)
	require.Equal(t, 0, f.count("SELECT count(*) FROM work_session_executions WHERE turn_id=$1 AND bound_at IS NOT NULL", turn))
}
