package collaboration

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

func TestNextDeskOutputParity(t *testing.T) {
	c := deskProjectionCommand()
	for _, n := range []int{0, 1, 5, 20, 100} {
		p := deskPage{Filter: deskFilter{Purpose: "desk", Lane: "mine", Limit: 20}, AsOf: c.now, Complete: true}
		rows := deskRows{}
		want := []M{}
		for i, a := range deskProjectionActions(c, n) {
			r := deskRow{deskAction: a, source: "work", revision: "version" + strconv.Itoa(i), ref: a.Occurrence, group: strconv.Itoa(i % 20)}
			r.recipientKey = "private-source-key"
			if i%2 == 0 {
				at := c.now.Add(5 * time.Minute).In(time.FixedZone("test", -8*3600))
				r.Label = "审阅\u2028\n\"<&>"
				r.Due, r.Hard, r.NextCheck, r.requested, r.effective = at, at, at, at, at
				r.Target = M{"slot": "T", "actions": []string{"offer"}, "nested": M{"long": true}}
				r.Verify = M{"reason": "required"}
				r.canSnooze, r.recipient, r.Responsible, r.Reason = true, a.ItemID, "审核人", "pending"
			} else if i%3 == 0 {
				r.Allowed = nil
			} else {
				r.Allowed = []string{}
			}
			rows[r.ref] = &r
			p.Members = append(p.Members, r.member())
			want = append(want, r.view())
		}
		page, err := p.groups(c, rows)
		require.NoError(t, err)
		raw, err := json.Marshal(page)
		require.NoError(t, err)
		require.NotContains(t, string(raw), "private-source-key")
		var wire M
		require.NoError(t, json.Unmarshal(raw, &wire))
		got := deskTestRows(wire)
		require.Len(t, got, n)
		for i, r := range got {
			expected, err := json.Marshal(want[(i/(max(1, n/20)))+20*(i%max(1, n/20))])
			require.NoError(t, err)
			actual, err := json.Marshal(r)
			require.NoError(t, err)
			require.JSONEq(t, string(expected), string(actual))
		}
		if n == 100 {
			actions := make([]any, 0, 20)
			for _, v := range page["groups"].([]M) {
				actions = append(actions, v["actions"])
			}
			measure := func(items any) float64 {
				return testing.AllocsPerRun(5, func() {
					if _, e := json.Marshal(items); e != nil {
						t.Fatal(e)
					}
				})
			}
			list, details := measure(actions), measure(want)
			t.Logf("list=%.0f detail=%.0f", list, details)
			require.Less(t, list, details*0.65)
		}
	}
}

type deskOpenTrace struct {
	deskPageCalls
	setup int
}

func (s *deskOpenTrace) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if data.SQL == "SET LOCAL lock_timeout='900ms'" {
		s.setup++
	}
	return s.deskPageCalls.TraceQueryStart(ctx, conn, data)
}

func TestNextDeskAggregateOptionsPG(t *testing.T) {
	d := newDeskProbe(t)
	ctx := t.Context()
	watch := &deskOpenTrace{}
	cfg := d.p.Config()
	cfg.MinConns, cfg.MaxConns = 0, 1
	cfg.ConnConfig.Tracer = watch
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	defer pool.Close()
	var prior string
	require.NoError(t, pool.QueryRow(ctx, "SHOW lock_timeout").Scan(&prior))
	version := int64(0)
	who := uuid.MustParse(d.users["a"])
	for _, kind := range []string{"/desk", "/desk/actions/:id", "/handover", "/closeout", "/closeout/items", "capabilities"} {
		ec := echo.New().NewContext(httptest.NewRequest(http.MethodGet, "/", nil), httptest.NewRecorder())
		auth.SetPrincipal(ec, &auth.AuthPrincipal{Source: auth.SourceWeb, AuthMethod: auth.AuthMethodJWT, UserID: who, JWTTokenVersion: &version, UserStatusVerified: true})
		cmd := &command{ctx: ctx, pool: pool, cfg: d.cfg, actor: who.String(), realm: "next", kind: kind, http: ec, nextInstance: d.h.NextInstanceID()}
		called := false
		_, err := d.h.nextTransaction(cmd, endpoint{kind: kind, fn: func(c *command) (M, error) {
			called = true
			var level, lock string
			require.NoError(t, c.tx.QueryRow(ctx, `SELECT current_setting('transaction_isolation'),current_setting('lock_timeout')`).Scan(&level, &lock))
			if kind == "capabilities" {
				require.Equal(t, "read committed", level)
				require.Equal(t, prior, lock)
			} else {
				require.Equal(t, "repeatable read", level)
				require.Equal(t, "900ms", lock)
			}
			return M{}, nil
		}})
		require.NoError(t, err)
		require.True(t, called)
	}
	require.Zero(t, watch.setup, "opening an aggregate must not require a second setup round trip")
}
