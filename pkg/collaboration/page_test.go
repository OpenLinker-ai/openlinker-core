package collaboration

import (
	"net/url"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/stretchr/testify/require"
)

func TestWorkPageUsesSessionAndRetiresOldestSnapshot(t *testing.T) {
	f := fixtureWork(t)
	for range 3 {
		f.act("a", "item.create", "/items", M{}, "", M{"create_id": nil, "draft": workTestDraft()}, 201)
	}
	const base = "/items?view=mine&limit=1"
	first := f.get("a", base)
	next := str(first, "next_cursor")
	require.NotEmpty(t, next)
	more := base + "&cursor=" + url.QueryEscape(next)
	second := f.get("a", more)
	require.Equal(t, first["as_of"], second["as_of"])
	require.NotEqual(t, list(first, "items")[0], list(second, "items")[0])
	f.send("b", "GET", more, nil, "", "", 404)
	f.send("a", "GET", more+"&cursor=another", nil, "", "", 400)
	f.send("a", "GET", more+"&q=changed", nil, "", "", 404)
	for range 10 {
		f.get("a", base)
	}
	f.send("a", "GET", more, nil, "", "", 409)
	var n int
	require.NoError(t, f.p.QueryRow(t.Context(), "SELECT count(*) FROM work_snapshots WHERE user_id=$1", f.users["a"]).Scan(&n))
	require.Equal(t, 10, n)
	latest := str(f.get("a", base), "next_cursor")
	oldToken := f.tokens["a"]
	var err error
	f.tokens["a"], err = auth.GenerateTokenWithVersion(f.users["a"], f.cfg.JWTSecret, 3*time.Hour, 0)
	require.NoError(t, err)
	require.NotEqual(t, oldToken, f.tokens["a"])
	f.send("a", "GET", base+"&cursor="+url.QueryEscape(latest), nil, "", "", 404)
	require.Len(t, list(f.get("a", base), "items"), 1)
}

func TestWorkReadsRejectUnknownAndMalformedParameters(t *testing.T) {
	f := fixtureWork(t)
	for _, path := range []string{"/items?unknown=yes", "/capabilities?token=bad", "/operations?recent=2", "/access/terms?user_id=bad", "/creations?view=mine;other=a", "/offers?cursor=", "/items?view=mine&view=mine", "/items?limit="} {
		f.send("a", "GET", path, nil, "", "", 400)
	}
}

func TestWorkChangeObservationPrecedesInboxAndRollsBack(t *testing.T) {
	f := fixtureWork(t)
	saved := beforeChange
	t.Cleanup(func() { beforeChange = saved })
	visits := 0
	beforeChange = func(c *command, i *item, kind string) error {
		if kind == "item.create" {
			visits++
			return fail(503, "listener_unavailable")
		}
		return nil
	}
	body := M{"create_id": nil, "draft": workTestDraft()}
	issued, _ := f.ticket("a", "item.create", M{}, "", body)
	body["create_id"] = issued["create_id"]
	f.send("a", "POST", "/items", body, str(issued, "key"), "", 503)
	require.Equal(t, 1, visits)
	require.Equal(t, "open", f.get("a", "/operations/"+str(issued, "op_ref"))["state"])
	require.Empty(t, list(f.get("a", "/items"), "items"))
	beforeChange = saved
	f.send("a", "POST", "/items", body, str(issued, "key"), "", 201)
	require.Len(t, list(f.get("a", "/items"), "items"), 1)
}
