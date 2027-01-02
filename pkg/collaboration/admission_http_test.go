package collaboration

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func workTestIntent(f *workFixture, actor, kind string, target M, condition any, input M) M {
	f.t.Helper()
	return M{"schema": 1, "intent_id": str(f.get(actor, "/capabilities"), "intent_window") + "." + uuid.NewString(), "kind": kind, "target": target, "condition": condition, "input": input}
}

func workTestOffer(f *workFixture) (string, string, M) {
	f.t.Helper()
	item, owner := inboxHTTPPublish(f, M{})
	path := "/items/" + item
	issued := f.act("a", "offer.issue", path+"/offers", M{"item_id": item}, str(f.get("a", path), "revision"), M{"owner_term": owner, "slot": "L", "incumbent": nil, "reason_code": "vacancy", "replace": nil}, 201)
	return item, owner, issued
}

func TestWorkInvalidOfferAttemptsAreCountedWithoutIssuingTickets(t *testing.T) {
	f := fixtureWork(t)
	for range 10 {
		f.send("b", "POST", "/operations", workTestIntent(f, "b", "offer.apply", M{}, nil, M{"token": uuid.NewString()}), "", "", 404)
	}
	input := workTestIntent(f, "b", "offer.apply", M{}, nil, M{"token": uuid.NewString()})
	limited := f.send("b", "POST", "/operations", input, "", "", 429)
	details := obj(obj(limited, "error"), "details")
	require.InDelta(t, 60, num(details, "retry_after_seconds"), 5)
	var count int
	require.NoError(t, f.p.QueryRow(t.Context(), "SELECT count(*) FROM work_operations WHERE user_id=$1", f.users["b"]).Scan(&count))
	require.Zero(t, count)
	f.send("c", "POST", "/operations", input, "", "", 410)
	_, err := f.p.Exec(t.Context(), "UPDATE work_limits SET at=at-interval '1 minute' WHERE subject=$1", f.users["b"])
	require.NoError(t, err)
	f.send("b", "POST", "/operations", input, "", "", 404)
}

func TestWorkWrongCodeCountsOnceWithoutMutatingOffer(t *testing.T) {
	f := fixtureWork(t)
	_, owner, offer := workTestOffer(f)
	apply := M{"token": offer["fragment"]}
	issued, request := f.ticket("b", "offer.apply", M{}, "", apply)
	for range 12 {
		f.send("b", "POST", "/operations", request, "", "", 200)
	}
	key := str(issued, "key")
	for range 12 {
		f.send("b", "POST", "/offers/apply", apply, key, "", 200)
	}
	ref := str(offer, "offer_id")
	path := "/offers/" + ref
	pending := f.get("b", path)
	bad := M{"owner_term": owner, "slot": "L", "applicant_ref": pending["applicant_ref"], "check_code": "bad-code"}
	target := M{"offer_id": ref}
	for range 10 {
		ticket, _ := f.ticket("a", "offer.verify", target, "F2", bad)
		for range 2 {
			f.send("a", "POST", path+"/verify", bad, str(ticket, "key"), "F2", 409)
		}
	}
	bad["check_code"] = pending["check_code"]
	input := workTestIntent(f, "a", "offer.verify", target, "F2", bad)
	f.send("a", "POST", "/operations", input, "", "", 429)
	require.Equal(t, pending["check_code"], f.get("b", path)["check_code"])
	_, err := f.p.Exec(t.Context(), "UPDATE work_limits SET at=at-interval '1 minute' WHERE subject=$1", f.users["a"])
	require.NoError(t, err)
	ticket := f.send("a", "POST", "/operations", input, "", "", 201)
	f.send("a", "POST", path+"/verify", bad, str(ticket, "key"), "F2", 200)
}
func TestWorkLocalDrainDoesNotRevokeAnInvitation(t *testing.T) {
	f := fixtureWork(t)
	item, _, offer := workTestOffer(f)
	f.cfg.WorkItemsMode = "drain"
	f.get("a", "/items/"+item)
	f.cfg.WorkItemsMode = "on"
	f.act("b", "offer.apply", "/offers/apply", M{}, "", M{"token": offer["fragment"]}, 200)
}

func TestWorkHiddenDetailsCountTowardReadLimit(t *testing.T) {
	f := fixtureWork(t)
	_, err := f.p.Exec(t.Context(), "INSERT INTO work_limits(scope,subject,at) SELECT 'detail',$1,clock_timestamp() FROM generate_series(1,179)", f.users["a"])
	require.NoError(t, err)
	path := "/items/" + uuid.NewString()
	f.send("a", "GET", path, nil, "", "", 404)
	f.send("a", "GET", path, nil, "", "", 429)
	f.send("b", "GET", path, nil, "", "", 404)
}

func TestWorkLoginVersionCannotChangeDuringAuthorizedTransaction(t *testing.T) {
	f := fixtureWork(t)
	ctx := t.Context()
	tx, err := f.p.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	c := command{tx: tx, ctx: ctx, actor: f.users["a"], realm: "work"}
	require.NoError(t, c.authenticate())
	alt, err := f.p.Begin(ctx)
	require.NoError(t, err)
	defer alt.Rollback(context.Background())
	_, err = alt.Exec(ctx, "SET LOCAL lock_timeout='100ms'")
	require.NoError(t, err)
	_, err = alt.Exec(ctx, "UPDATE users SET token_version=token_version+1 WHERE id=$1", c.actor)
	require.ErrorContains(t, err, "55P03")
	require.NoError(t, tx.Commit(ctx))
	_, err = f.p.Exec(ctx, "UPDATE users SET token_version=token_version+1 WHERE id=$1", c.actor)
	require.NoError(t, err)
	f.send("a", "GET", "/capabilities", nil, "", "", 401)
}

func TestWorkTickSeparatesCommandStateAndPublishesChanges(t *testing.T) {
	f := fixtureWork(t)
	data := f.act("a", "item.create", "/items", M{}, "", M{"create_id": nil, "draft": workTestDraft()}, 201)
	itemID := str(data, "item_id")
	saved := tickCallbacks
	t.Cleanup(func() { tickCallbacks = saved })
	var first time.Time
	tickCallbacks = []func(*command) error{
		func(c *command) error {
			first = c.now
			c.kind = "sample"
			i, e := c.item(itemID)
			if e != nil {
				return e
			}
			return c.bump(i)
		},
		func(c *command) error {
			require.Equal(t, "normalized", c.kind)
			require.Empty(t, c.changed)
			require.Empty(t, c.loaded)
			require.False(t, c.now.Before(first))
			return nil
		},
	}
	require.NoError(t, NewHandler(f.p, f.cfg, nil).Tick(t.Context()))
	var event string
	err := f.p.QueryRow(t.Context(), "SELECT kind FROM work_events WHERE item_id=$1 AND seq=2", itemID).Scan(&event)
	require.NotErrorIs(t, err, pgx.ErrNoRows)
	require.NoError(t, err)
	require.Equal(t, "normalized", event)
}
