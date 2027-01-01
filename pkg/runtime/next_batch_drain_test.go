package runtime_test

import (
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestNextBatchOutstandingDrain(t *testing.T) {
	for _, scenario := range []string{"disconnect", "reaper", "reconnect", "close"} {
		t.Run(scenario, func(t *testing.T) {
			f := batchTestCore(t)
			resetRuntimeNodeAdminTables(t, f.pool)
			ctx := t.Context()
			fixture := insertRuntimeNodeAdminFixture(t, f.pool)
			principal := runtimeNodeAdminPrincipal(fixture)
			sessions := runtime.NewRuntimeSessionService(f.pool, fixture.coreInstanceID)
			queries := db.New(f.pool)
			reaper := runtime.NewRuntimeSessionReaper(f.pool, 5*time.Millisecond)
			receipt, err := sessions.DrainSession(ctx, principal, runtime.RuntimeSessionDrainRequest{
				RuntimeSessionID: fixture.sessionID, AttachmentID: fixture.attachmentID,
				Payload: runtime.RuntimeDrainPayload{DeadlineAt: time.Now().UTC().Add(time.Minute), ReasonCode: "OPERATOR_REQUEST"},
			})
			require.NoError(t, err)
			require.EqualValues(t, 1, receipt.Inflight)
			request := runtimeNodeAdminSessionRequest(fixture, fixture.sessionID, "admin-worker", 1, 2)
			closeRequest := runtime.RuntimeSessionCloseRequest{RuntimeSessionIdentity: request.RuntimeSessionIdentity, AttachmentID: fixture.attachmentID, Status: "offline", Reason: "network disconnected"}
			waitStale := func() {
				require.Eventually(t, func() bool {
					return f.number("SELECT count(*) FROM runtime_sessions WHERE runtime_session_id=$1 AND heartbeat_at<clock_timestamp()-interval '5 milliseconds'", fixture.sessionID) == 1
				}, time.Second, 5*time.Millisecond)
			}
			if scenario == "reaper" {
				waitStale()
				n, err := reaper.ReapStaleSessions(ctx, 1)
				require.NoError(t, err)
				require.Zero(t, n)
			} else {
				if scenario == "close" {
					closeRequest.Status = "closed"
				}
				_, err = sessions.CloseSession(ctx, principal, closeRequest)
				require.True(t, runtime.IsRuntimeSessionError(err, runtime.RuntimeSessionErrorSessionConflict), "%v", err)
			}
			active, err := queries.GetActiveRuntimeSessionAttachment(ctx, fixture.sessionID)
			require.NoError(t, err)
			require.Equal(t, fixture.attachmentID, active.ID)
			require.Nil(t, active.DetachedAt)
			require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_sessions WHERE runtime_session_id=$1 AND status='draining' AND capacity=0 AND inflight=1 AND drain_reason_code='OPERATOR_REQUEST' AND resume_capacity=2", fixture.sessionID))
			if scenario == "reconnect" {
				state, err := sessions.CreateOrAttachSession(ctx, principal, request)
				require.NoError(t, err)
				require.Equal(t, "draining", state.Session.Status)
				require.Zero(t, state.Session.Capacity)
				require.EqualValues(t, 1, state.Session.Inflight)
				require.NotEqual(t, fixture.attachmentID, state.Attachment.ID)
				_, err = sessions.CloseSession(ctx, principal, closeRequest)
				require.True(t, runtime.IsRuntimeSessionError(err, runtime.RuntimeSessionErrorNotAttached), "%v", err)
				closeRequest.AttachmentID = state.Attachment.ID
			}
			_, err = queries.ClaimRuntimeSessionSlot(ctx, db.ClaimRuntimeSessionSlotParams{RuntimeSessionID: fixture.sessionID, AgentID: fixture.agentID, CoreInstanceID: fixture.coreInstanceID})
			require.ErrorIs(t, err, pgx.ErrNoRows)
			if scenario == "reaper" || scenario == "disconnect" {
				waitStale()
				other := insertRuntimeNodeAdminFixtureDevice(t, f.pool, "node-admin-v2", strings.Repeat("c", 64))
				n, err := reaper.ReapStaleSessions(ctx, 1)
				require.NoError(t, err)
				require.Equal(t, 1, n)
				item, err := queries.GetRuntimeSession(ctx, other.sessionID)
				require.NoError(t, err)
				require.Equal(t, "offline", item.Status)
			}
			released, err := queries.ReleaseRuntimeSessionSlot(ctx, fixture.sessionID)
			require.NoError(t, err)
			require.Zero(t, released.Inflight)
			if scenario == "reconnect" || scenario == "close" {
				_, err = sessions.CloseSession(ctx, principal, closeRequest)
				require.NoError(t, err)
			} else {
				n, err := reaper.ReapStaleSessions(ctx, 1)
				require.NoError(t, err)
				require.Equal(t, 1, n)
			}
			final, err := queries.GetRuntimeSession(ctx, fixture.sessionID)
			require.NoError(t, err)
			require.Equal(t, closeRequest.Status, final.Status)
			require.Zero(t, final.Inflight)
			require.Zero(t, final.Capacity)
			require.Nil(t, final.AttachedCoreInstanceID)
			require.NotNil(t, final.DisconnectedAt)
		})
	}
}
