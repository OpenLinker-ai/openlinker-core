package collaboration

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func (p *govProbe) legacy() *workFixture {
	return &workFixture{t: p.t, p: p.pool, api: p.api[0], cfg: p.cfg,
		users: map[string]string{"a": p.users[0]}, tokens: map[string]string{"a": p.tokens[0]}}
}

func (p *govProbe) rawLegacy(n int, body M) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "/api/v1/collaboration/operations", bytes.NewReader(canonical(body)))
	r.Header.Set("Authorization", "Bearer "+p.tokens[0])
	r.Header.Set("Content-Type", "application/json")
	out := httptest.NewRecorder()
	p.api[n].ServeHTTP(out, r)
	return out
}

func TestNextGovSharedIntentCapacity(t *testing.T) {
	p, _ := govCommandProbe(t)
	f := p.legacy()
	input := M{"draft": workTestDraft(), "create_id": nil}
	var old, first M
	for range 24 {
		old, _ = f.ticket("a", "item.create", M{}, "", input)
	}
	for range 25 {
		first = p.remindIntent(id(), id())
		p.request(1, "/operations", first, http.StatusCreated)
	}
	original := workTestIntent(f, "a", "item.create", M{}, nil, input)
	next := p.remindIntent(id(), id())
	start := make(chan struct{})
	codes := make(chan int, 2)
	go func() {
		<-start
		codes <- p.rawLegacy(0, original).Code
	}()
	go func() {
		<-start
		codes <- p.exchange(1, 0, "POST", "/operations", canonical(next), "", "", nil).Code
	}()
	close(start)
	require.ElementsMatch(t, []int{201, 429}, []int{<-codes, <-codes})
	repeat := p.request(0, "/operations", first, 200)
	require.NotContains(t, repeat, "key")
	p.request(1, "/operations", p.remindIntent(id(), id()), 429)
	f.send("a", "POST", "/operations", workTestIntent(f, "a", "item.create", M{}, nil, input), "", "", 429)
	f.send("a", "POST", "/operations/"+str(old, "op_ref")+"/settle", M{}, "", "", 200)
	ticket := p.request(0, "/operations", p.remindIntent(id(), id()), 201)
	p.request(1, "/operations/settle-intent", M{"intent_id": p.intent()}, 200)
	p.request(0, "/operations/"+str(ticket, "op_ref")+"/settle", M{}, 200)
	f.ticket("a", "item.create", M{}, "", input)
	var count int
	require.NoError(t, p.pool.QueryRow(t.Context(), `SELECT
	 (SELECT count(*) FROM work_operations WHERE user_id=$1 AND state='open')+
	 (SELECT count(*) FROM work_next_operations WHERE user_id=$1 AND state='open')`, p.users[0]).Scan(&count))
	require.Equal(t, 50, count)
}

func TestNextGovStableAccountIssuanceRate(t *testing.T) {
	p, _ := govCommandProbe(t)
	f := p.legacy()
	_, err := p.pool.Exec(t.Context(), "INSERT INTO work_limits(scope,subject,at) SELECT 'issue',$1,clock_timestamp() FROM generate_series(1,59)", p.users[0])
	require.NoError(t, err)
	body := p.remindIntent(id(), id())
	ticket := p.request(1, "/operations", body, 201)
	require.Equal(t, ticket["op_ref"], p.request(0, "/operations", body, 200)["op_ref"])
	p.request(1, "/operations", p.remindIntent(id(), id()), 429)
	input := M{"draft": workTestDraft(), "create_id": nil}
	f.send("a", "POST", "/operations", workTestIntent(f, "a", "item.create", M{}, nil, input), "", "", 429)
	closed := p.request(0, "/operations/settle-intent", M{"intent_id": p.intent()}, 200)
	require.Equal(t, "closed_unused", closed["state"])
	p.request(0, "/operations/"+str(ticket, "op_ref")+"/settle", M{}, 200)
	_, err = p.pool.Exec(t.Context(), "UPDATE work_limits SET at=at-interval '61 seconds' WHERE subject=$1 AND scope='issue'", p.users[0])
	require.NoError(t, err)
	f.ticket("a", "item.create", M{}, "", input)
}

func TestNextGovReceiptPagination(t *testing.T) {
	p, _ := govCommandProbe(t)
	var ids []any
	for range 3 {
		ticket := p.request(0, "/operations", p.remindIntent(id(), id()), 201)
		ids = append(ids, ticket["op_ref"])
	}
	const base = "/operations?recent=1"
	for _, suffix := range []string{"&limit=", "&cursor=", "&limit=0", "&limit=101", "&limit=01", "&kind=", "&limit=1&limit=1", "&order=asc"} {
		p.request(1, base+suffix, nil, 400)
	}
	first := p.request(1, base+"&limit=2", nil, 200)
	rows := list(first, "items")
	require.Len(t, rows, 2)
	require.Equal(t, ids[2], rows[0].(M)["op_ref"])
	require.Equal(t, ids[1], rows[1].(M)["op_ref"])
	cursor := str(first, "next")
	require.NotEmpty(t, cursor)
	second := p.request(0, base+"&limit=2&cursor="+cursor, nil, 200)
	require.Nil(t, second["next"])
	require.Len(t, list(second, "items"), 1)
	require.Equal(t, ids[0], list(second, "items")[0].(M)["op_ref"])
	p.request(1, base+"&limit=1&cursor="+cursor, nil, 404)
	p.request(1, base+"&limit=2&kind=desk.remind&cursor="+cursor, nil, 404)
	p.check(p.exchange(1, 1, "GET", base+"&limit=2&cursor="+cursor, nil, "", "", nil), 404)
}

func TestNextGovInstanceCollision(t *testing.T) {
	p, _ := govCommandProbe(t)
	var instance string
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT instance_id::text FROM work_next_instances WHERE retired_at IS NULL LIMIT 1").Scan(&instance))
	mismatch := *p.cfg
	mismatch.WorkNextFeatures = "desk:finishing"
	h := NewHandler(p.pool, &mismatch, nil).WithNextInstance(instance)
	require.Error(t, h.nextEnlist(t.Context()))
	var before time.Time
	require.NoError(t, p.pool.QueryRow(t.Context(), "UPDATE work_next_instances SET retired_at=clock_timestamp() WHERE instance_id=$1 RETURNING heartbeat_at", instance).Scan(&before))
	require.Error(t, NewHandler(p.pool, p.cfg, nil).WithNextInstance(instance).nextEnlist(t.Context()))
	var current time.Time
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT heartbeat_at FROM work_next_instances WHERE instance_id=$1", instance).Scan(&current))
	require.Equal(t, before, current)
}
