package collaboration_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
)

func lifecycleCancelDraft(p *reviewProbe, label string) (reviewWrite, reviewJSON) {
	p.t.Helper()
	p.create(label)
	w := reviewWrite{"O", "item.cancel", p.path + "/cancel", "J1", reviewJSON{"item_id": p.item}, reviewJSON{"owner_term": p.term["O"], "reason_code": "abandon"}}
	return w, p.check("cancel ticket", p.ticket(w), 201)
}

func lifecycleMode(p *reviewProbe, mode string) error {
	cfg := *p.cfg
	cfg.WorkItemsMode = mode
	return collaboration.ChangeMode(p.t.Context(), p.pool, &cfg)
}

func TestWorkHTTPSettleNeverClosesAnotherIntent(t *testing.T) {
	for _, order := range []string{"settle-first", "submit-first"} {
		t.Run(order, func(t *testing.T) {
			p := newReviewAccounts(t, []string{"O"})
			left, a := lifecycleCancelDraft(p, "first draft")
			right, b := lifecycleCancelDraft(p, "second draft")
			if order == "submit-first" {
				p.result(left, a, p.send(0, left, a), 200, false)
			}
			path := "/collaboration/operations/" + a["op_ref"].(string) + "/settle"
			p.check("different owner cannot close", p.exchange(1, "outside", path, "", "", reviewJSON{}), 404)
			settled := p.check("settle one ticket", p.exchange(1, "O", path, "", "", reviewJSON{}), 200)
			require.Equal(t, a["op_ref"], settled["op_ref"])
			p.count(1, "SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state='open'", b["op_ref"])
			p.result(right, b, p.send(0, right, b), 200, false)
			if order == "submit-first" {
				require.Equal(t, "committed", settled["state"])
				p.result(left, a, p.send(1, left, a), 200, true)
				p.count(2, "SELECT count(*) FROM work_items WHERE owner_id=$1 AND state='canceled'", p.user["O"])
			} else {
				require.Equal(t, "closed_unused", settled["state"])
				p.check("late request", p.send(0, left, a), 409)
				p.count(1, "SELECT count(*) FROM work_items WHERE owner_id=$1 AND state='canceled'", p.user["O"])
				p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND state='draft' AND revision=1", left.target["item_id"])
			}
			require.Equal(t, settled, p.check("same settlement", p.exchange(0, "O", path, "", "", reviewJSON{}), 200))
		})
	}
}

func TestWorkHTTPModeFencesReplayedCancel(t *testing.T) {
	p := newReviewAccounts(t, []string{"O"})
	w, old := lifecycleCancelDraft(p, "cancel after reopening")
	path := "/operations/" + old["op_ref"].(string)
	require.NoError(t, lifecycleMode(p, "blocked"))
	p.get("O", path, 404)
	p.check("blocked", p.send(1, w, old), 404)
	require.Error(t, lifecycleMode(p, "on"))
	require.NoError(t, lifecycleMode(p, "drain"))
	require.Equal(t, "closed_unused", p.get("O", path, 200)["state"])
	p.check("old cancel in drain", p.send(0, w, old), 409)
	current := p.check("fresh drain control", p.ticket(w), 201)
	require.Error(t, lifecycleMode(p, "off"))
	require.NoError(t, lifecycleMode(p, "on"))
	p.check("old cancel in on", p.send(1, w, old), 409)
	p.check("drain ticket in on", p.send(1, w, current), 409)
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND state='draft' AND revision=1", p.item)
	p.write(w, 200)
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND state='canceled'", p.item)
}

func TestWorkHTTPBlockingSerializesWithAdmittedWrite(t *testing.T) {
	for _, order := range []string{"write-first", "block-first"} {
		t.Run(order, func(t *testing.T) {
			p := newReviewAccounts(t, []string{"O"})
			create := quotaCreate("concurrent draft")
			op := p.check("reserve", p.ticket(create), 201)
			path := "/operations/" + op["op_ref"].(string)
			lock, e := p.pool.Begin(t.Context())
			require.NoError(t, e)
			defer lock.Rollback(context.Background())
			var pid int32
			change := make(chan error, 1)
			business := make(chan reviewResponse, 1)
			block := func() { change <- lifecycleMode(p, "blocked") }
			send := func() { business <- p.send(1, create, op) }
			if order == "write-first" {
				require.NoError(t, lock.QueryRow(t.Context(), "SELECT pg_backend_pid() FROM pg_advisory_xact_lock(182086,101)").Scan(&pid))
				go send()
				writing := p.waiter(pid)
				go block()
				p.waiter(writing)
			} else {
				require.NoError(t, lock.QueryRow(t.Context(), "SELECT pg_backend_pid() FROM work_operations WHERE op_ref=$1 FOR UPDATE", op["op_ref"]).Scan(&pid))
				go block()
				blocking := p.waiter(pid)
				go send()
				p.waiter(blocking)
			}
			require.NoError(t, lock.Commit(t.Context()))
			require.NoError(t, <-change)
			response := <-business
			p.get("O", path, 404)
			p.check("blocked replay", p.send(0, create, op), 404)
			require.NoError(t, lifecycleMode(p, "drain"))
			require.NoError(t, lifecycleMode(p, "on"))
			result := p.get("O", path, 200)
			if order == "write-first" {
				created := p.result(create, op, response, 201, false)
				require.Equal(t, created, result["result"])
				require.Equal(t, "committed", result["state"])
				require.Equal(t, created, p.result(create, op, p.send(0, create, op), 200, true))
				p.count(1, "SELECT count(*) FROM work_items WHERE owner_id=$1", p.user["O"])
			} else {
				p.check("fenced request", response, 404)
				require.Equal(t, "closed_unused", result["state"])
				p.check("reopening cannot commit", p.send(0, create, op), 409)
				p.count(0, "SELECT count(*) FROM work_items WHERE owner_id=$1", p.user["O"])
			}
		})
	}
}
