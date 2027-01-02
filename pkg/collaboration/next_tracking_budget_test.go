package collaboration

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func TestNextTrackingSharedInstallationBudgetPG(t *testing.T) {
	d := newDeskProbe(t)
	ctx := t.Context()
	other, err := pgxpool.NewWithConfig(ctx, d.p.Config())
	require.NoError(t, err)
	t.Cleanup(other.Close)
	var called atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/quota" {
			w.Header().Set("X-RateLimit-Remaining", "0")
			w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(time.Now().Unix()+360, 10))
		}
		_, _ = w.Write([]byte(`{"ready":true}`))
	}))
	t.Cleanup(srv.Close)
	inst := M{"provider_ref": id(), "installation": int64(741), "endpoint": srv.URL}
	alias := M{"provider_ref": id(), "installation": int64(741), "endpoint": srv.URL + "/proxy"}
	separate := M{"provider_ref": id(), "installation": int64(742), "endpoint": srv.URL}
	ref := checkGitBudgetSubject(inst)
	require.Equal(t, ref, checkGitBudgetSubject(alias))
	require.NotEqual(t, ref, checkGitBudgetSubject(separate))
	read := func(pool *pgxpool.Pool, in M, path string) error {
		req := checkGitReadContext(ctx, pool, in, nil)
		v, e := checkRemoteObject(req, str(in, "endpoint")+path, "test-fixture", nil)
		if e == nil && v["ready"] != true {
			t.Error("missing synthetic reply")
		}
		return e
	}
	for _, window := range []struct {
		n       int
		age     time.Duration
		minimum time.Duration
	}{{4999, 10 * time.Minute, 49 * time.Minute}, {899, 10 * time.Second, 46 * time.Second}} {
		_, err = d.p.Exec(ctx, "DELETE FROM work_limits WHERE subject=$1", ref)
		require.NoError(t, err)
		_, err = d.p.Exec(ctx, `INSERT INTO work_limits(scope,subject,at)
SELECT 'check_git_read',$1,clock_timestamp()-$3::bigint*interval '1 second' FROM generate_series(1,$2::integer)`, ref, window.n, int64(window.age/time.Second))
		require.NoError(t, err)
		before := called.Load()
		start := make(chan struct{})
		all := make(chan error, 12)
		var wg sync.WaitGroup
		for i := 0; i < cap(all); i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if i%2 == 0 {
					all <- read(d.p, inst, "/probe")
				} else {
					all <- read(other, alias, "/probe")
				}
			}()
		}
		close(start)
		wg.Wait()
		close(all)
		allowed := 0
		for e := range all {
			if e == nil {
				allowed++
				continue
			}
			var denied *checkRemoteError
			require.ErrorAs(t, e, &denied)
			require.GreaterOrEqual(t, denied.retry, window.minimum)
		}
		require.Equal(t, 1, allowed)
		require.Equal(t, int64(1), called.Load()-before)
		require.NoError(t, read(other, separate, "/probe"))
		_, err = d.p.Exec(ctx, "UPDATE work_limits SET at=clock_timestamp()-interval '3601 seconds' WHERE subject=$1", ref)
		require.NoError(t, err)
		require.NoError(t, read(other, alias, "/probe"))
	}
	require.NoError(t, read(d.p, inst, "/quota"))
	before := called.Load()
	require.Error(t, read(other, alias, "/probe"))
	require.Equal(t, before, called.Load())
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = checkRemoteObject(checkGitReadContext(canceled, d.p, separate, nil), srv.URL+"/probe", "test-fixture", nil)
	require.Error(t, err)
	require.Equal(t, before, called.Load())
}

func TestNextTrackingGitMetadataWindow(t *testing.T) {
	var set checkGitReadGroup
	for _, route := range []string{"/installation/repositories?per_page=100&page=1", "/repositories/997"} {
		id := checkGitReadKey{route: route, provider: "one", url: "https://example.invalid" + route}
		f, ok := set.arrive(id)
		require.True(t, ok)
		same, ok := set.arrive(id)
		require.False(t, ok)
		require.Same(t, f, same)
		other := id
		other.provider = "two"
		_, ok = set.arrive(other)
		require.True(t, ok)
		set.dispatch(id)
		fresh, ok := set.arrive(id)
		require.True(t, ok)
		require.NotSame(t, f, fresh)
	}
	for _, route := range []string{"/repos/example/repo/pulls/34", "/repos/example/repo/pulls/34/reviews", "/repos/example/repo/collaborators/known/permission"} {
		id := checkGitReadKey{route: route}
		_, ok := set.arrive(id)
		require.True(t, ok)
		_, ok = set.arrive(id)
		require.True(t, ok)
	}
}
