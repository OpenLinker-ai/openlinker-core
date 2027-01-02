package runtime_test

import (
	"fmt"
	"io"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestRuntimeDelegationAdminFixture(t *testing.T) {
	dsn := os.Getenv("DELEGATION_ADMIN_FIXTURE_URL")
	if dsn == "" {
		t.Skip("child process for TestNextRecoveryDelegationPostgres")
	}
	u, err := url.Parse(dsn)
	require.NoError(t, err)
	require.Regexp(t, "^/v6_recovery_[0-9a-f]{32}_ops$", u.Path)
	require.Empty(t, u.Query().Get("dbname"))
	require.True(t, len(u.Query().Get("host")) > 0 && u.Query().Get("host")[0] == '/' || u.Hostname() == "127.0.0.1" || u.Hostname() == "localhost" || u.Hostname() == "::1")
	t.Setenv("BATCH_TEST_DATABASE_URL", dsn)
	f := newBatchFixture(t)
	switch os.Getenv("DELEGATION_ADMIN_SCENE") {
	case "fence":
		f.begin()
		view := f.delegate()
		f.exec("INSERT INTO runtime_delegation_waiters(wait_ref,batch_ref,attachment_id,checked_at,expires_at) VALUES ($1,$2,$3,clock_timestamp(),clock_timestamp()+interval '700 milliseconds')", uuid.New(), view["batch_ref"], f.parent.attachment)
	case "slot", "running", "double":
		f.begin()
		f.delegate()
		for _, w := range f.children {
			w.accept("child")
		}
		for i, w := range f.children {
			if i == 1 && os.Getenv("DELEGATION_ADMIN_SCENE") != "double" {
				w.finish(w.result(true), 200)
			} else if os.Getenv("DELEGATION_ADMIN_SCENE") != "running" {
				failed := w.result(false)
				failed.Error.ErrorCode = "STOP_UNCONFIRMED"
				w.finish(failed, 200)
			}
		}
		f.reconcile()
	case "natural":
		f.startRunID(f.actor, f.parent.agent.id, uuid.NewString())
		f.parent.accept("")
		w := f.children[0]
		require.Equal(t, 202, requestSingle(f.parent, w))
		w.accept("")
		w.finish(w.result(true), 200)
		f.reconcile()
		require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
	case "single", "ordinary", "legacy_single":
		f.exec("UPDATE runtime_delegation_policy SET user_slots=1")
		if os.Getenv("DELEGATION_ADMIN_SCENE") == "single" {
			for _, body := range []batchBody{f.plan, f.machine} {
				body["min_parallel"], body["max_parallel"] = 1, 1
			}
			f.begin()
		} else {
			f.exec("DELETE FROM runtime_delegation_pilots WHERE user_id=$1", f.actor)
			f.startRunID(f.actor, f.parent.agent.id, uuid.NewString())
			f.parent.accept("")
		}
		w := f.children[0]
		restore := f.services.RuntimeController.UseBatchLeaseForTesting(2 * time.Second)
		rec := f.parent.single(uuid.NewString(), runtime.CallAgentRequest{TargetAgentID: w.agent.id, Input: batchBody{"message": "private-raw"}}, false)
		require.Equal(t, 202, rec.Code)
		w.accept("")
		restore()
		require.Eventually(t, func() bool {
			return f.number("SELECT count(*) FROM runs WHERE id=$1 AND lease_expires_at<=clock_timestamp()", w.offer.AttemptIdentity.RunID) == 1
		}, 5*time.Second, 30*time.Millisecond)
		_, err = runtime.NewRuntimeDeadlineReconciler(f.pool, nil).ReconcileBatch(t.Context(), 20)
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			return f.number("SELECT count(*) FROM runs WHERE id=$1 AND next_attempt_at<=clock_timestamp()", w.offer.AttemptIdentity.RunID) == 1
		}, 4*time.Second, 30*time.Millisecond)
		w.accept("")
		w.finish(w.result(true), 200)
		if os.Getenv("DELEGATION_ADMIN_SCENE") == "legacy_single" {
			break
		}
		f.reconcile()
		if os.Getenv("DELEGATION_ADMIN_SCENE") == "ordinary" {
			require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
			break
		}
		require.Equal(t, 429, f.parent.single(uuid.NewString(), runtime.CallAgentRequest{TargetAgentID: f.children[1].agent.id, Input: batchBody{"message": "private-raw"}}, false).Code)
	default:
		t.Fatal("unknown scene")
	}
	fmt.Println("DELEGATION_READY")
	marker, err := io.ReadAll(io.LimitReader(os.Stdin, 2))
	require.NoError(t, err)
	if string(marker) == "1" {
		f.reconcile()
		require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
		if os.Getenv("DELEGATION_ADMIN_SCENE") == "single" {
			require.Equal(t, 202, f.parent.single(uuid.NewString(), runtime.CallAgentRequest{TargetAgentID: f.children[1].agent.id, Input: batchBody{"message": "private-raw"}}, false).Code)
		}
		if os.Getenv("DELEGATION_ADMIN_SCENE") == "slot" || os.Getenv("DELEGATION_ADMIN_SCENE") == "double" {
			f.parent.finish(f.parent.result(true), 200)
			require.Equal(t, 1, f.number("SELECT count(*) FROM runs WHERE id=$1 AND status='failed' AND error_code='child_not_successful'", f.parent.offer.AttemptIdentity.RunID))
		}
	}
}
