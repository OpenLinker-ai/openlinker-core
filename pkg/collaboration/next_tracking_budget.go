package collaboration

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type checkGitReadKey struct {
	route, provider, url string
	credential           [32]byte
}

type checkGitFlight struct {
	ready chan struct{}
	reply checkGitReply
	err   error
}

type checkGitReply struct {
	body   []byte
	header http.Header
}

type checkGitReadGroup struct {
	mu      sync.Mutex
	pending map[checkGitReadKey]*checkGitFlight
}

func (g *checkGitReadGroup) arrive(k checkGitReadKey) (*checkGitFlight, bool) {
	if g == nil || !strings.HasPrefix(k.route, "/installation/repositories?") && !strings.HasPrefix(k.route, "/repositories/") {
		return nil, true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if f := g.pending[k]; f != nil {
		return f, false
	}
	if g.pending == nil {
		g.pending = make(map[checkGitReadKey]*checkGitFlight)
	}
	f := &checkGitFlight{ready: make(chan struct{})}
	g.pending[k] = f
	return f, true
}

func (g *checkGitReadGroup) dispatch(k checkGitReadKey) {
	g.mu.Lock()
	delete(g.pending, k)
	g.mu.Unlock()
}

type checkGitReadScope struct {
	pool                *pgxpool.Pool
	key, provider, base string
	group               *checkGitReadGroup
	cache               map[string]checkGitReply
	size                int
}

type checkGitScopeKey struct{}

func checkGitBudgetSubject(inst M) string {
	base, _ := url.Parse(str(inst, "endpoint"))
	origin := ""
	if base != nil {
		origin = strings.ToLower(base.Host)
	}
	return uuid.NewHash(sha256.New(), uuid.NameSpaceURL, []byte(fmt.Sprintf("github.read.%s.%d", origin, num(inst, "installation"))), 8).String()
}

func checkGitReadContext(ctx context.Context, pool *pgxpool.Pool, inst M, group *checkGitReadGroup) context.Context {
	v := &checkGitReadScope{pool: pool, key: checkGitBudgetSubject(inst), base: str(inst, "endpoint"), provider: str(inst, "provider_ref"), group: group}
	return context.WithValue(ctx, checkGitScopeKey{}, v)
}

func (s *checkGitReadScope) reserve(ctx context.Context) (string, error) {
	ref := id()
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if err := workauthority.CheckWrite(ctx, tx); err != nil {
			return err
		}
		c := command{tx: tx, ctx: ctx}
		if err := c.lockSubject("check_git_read", s.key); err != nil {
			return err
		}
		var next *time.Time
		err := tx.QueryRow(ctx, `SELECT greatest(
 max(at) FILTER (WHERE scope='check_git_reset' AND at>$2),
 CASE WHEN count(*) FILTER(WHERE scope='check_git_read')>=5000
 THEN min(at) FILTER(WHERE scope='check_git_read')+interval '1 hour' END,
 CASE WHEN count(*) FILTER(WHERE scope<>'check_git_reset' AND at>$2::timestamptz-interval '1 minute')>=900
 THEN min(at) FILTER(WHERE scope<>'check_git_reset' AND at>$2::timestamptz-interval '1 minute')+interval '1 minute' END)
 FROM public.work_limits WHERE scope IN ('check_git_read','check_git_304','check_git_reset')
 AND subject=$1 AND at>$2::timestamptz-interval '1 hour'`, s.key, c.now).Scan(&next)
		if err != nil {
			return err
		}
		if next != nil && next.After(c.now) {
			return &checkRemoteError{status: 429, retry: next.Sub(c.now)}
		}
		_, err = tx.Exec(ctx, `INSERT INTO public.work_limits(id,scope,subject,at) VALUES($1,'check_git_read',$2,$3)`, ref, s.key, c.now)
		return err
	})
	if err != nil {
		var remote *checkRemoteError
		if errors.As(err, &remote) {
			return "", remote
		}
		return "", &checkRemoteError{}
	}
	return ref, nil
}

func (s *checkGitReadScope) charge(ctx context.Context, ref string, response *http.Response) error {
	h := response.Header
	reset, err := strconv.ParseInt(h.Get("X-RateLimit-Reset"), 10, 64)
	full := h.Get("X-RateLimit-Remaining") == "0" && err == nil && reset > 0
	cached := response.StatusCode == http.StatusNotModified
	if !full && !cached {
		return nil
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := workauthority.CheckWrite(ctx, tx); err != nil {
			return err
		}
		if cached {
			if _, err := tx.Exec(ctx, `UPDATE public.work_limits SET scope='check_git_304' WHERE id=$1 AND subject=$2 AND scope='check_git_read'`, ref, s.key); err != nil {
				return err
			}
		}
		if full {
			_, err := tx.Exec(ctx, `INSERT INTO public.work_limits(scope,subject,at)
 SELECT 'check_git_reset',$1,$2 WHERE $2::timestamptz>clock_timestamp()`, s.key, time.Unix(reset, 0))
			return err
		}
		return nil
	})
}
