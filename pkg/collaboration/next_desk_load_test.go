package collaboration

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/db"
)

type deskLoadTimings struct {
	mu sync.Mutex
	m  map[string][]int64
}

func (d *deskLoadTimings) record(source string, elapsed time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.m == nil {
		d.m = map[string][]int64{}
	}
	d.m[source] = append(d.m[source], elapsed.Microseconds())
}

func (d *deskLoadTimings) log(t *testing.T) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for source, measurements := range d.m {
		slices.Sort(measurements)
		t.Logf("source=%s count=%d p50=%dus p95=%dus maximum=%dus", source, len(measurements), measurements[(len(measurements)-1)/2], measurements[(len(measurements)-1)*95/100], measurements[len(measurements)-1])
	}
	d.m = nil
}

func (d *deskProbe) seedLoad(n int) []string {
	d.t.Helper()
	require.Equal(d.t, "consensus:on,flows:on,sessions:on,rosters:on", d.cfg.WorkExtensions)
	require.Equal(d.t, "on", d.cfg.AgentSharingMode)
	require.False(d.t, d.cfg.WorkNoticesEnabled)
	sql, err := os.ReadFile("testdata/desk_load.sql")
	require.NoError(d.t, err)
	actors := make([]string, n)
	conn, err := d.p.Acquire(d.t.Context())
	require.NoError(d.t, err)
	defer conn.Release()
	_, err = conn.Exec(d.t.Context(), "CREATE TEMP TABLE load_actors(slot integer PRIMARY KEY,actor uuid UNIQUE)")
	require.NoError(d.t, err)
	defer conn.Exec(context.Background(), "DROP TABLE pg_temp.load_actors")
	for index := range n {
		key := fmt.Sprint("desk_", index)
		u := uuid.NewString()
		d.users[key], actors[index] = u, key
		var v int64
		require.NoError(d.t, conn.QueryRow(d.t.Context(), `INSERT INTO users(id,email,display_name,password_hash,is_creator,creator_verified)
        VALUES($1,$2,'fixture','synthetic',true,true) RETURNING token_version`, u, u+"@example.invalid").Scan(&v))
		d.tokens[key], err = auth.GenerateTokenWithVersion(u, d.cfg.JWTSecret, time.Hour, v)
		require.NoError(d.t, err)
		_, err = conn.Exec(d.t.Context(), "INSERT INTO pg_temp.load_actors(slot,actor) VALUES($1,$2)", index+1, u)
		require.NoError(d.t, err)
	}
	_, err = conn.Exec(d.t.Context(), string(sql), pgx.QueryExecModeSimpleProtocol)
	require.NoError(d.t, err)
	owners := make([]string, 0, n)
	for _, name := range actors {
		owners = append(owners, d.users[name])
	}
	d.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		e := pgx.BeginFunc(ctx, d.p, func(tx pgx.Tx) error {
			for _, stmt := range []string{
				"DELETE FROM work_flows WHERE item_id IN (SELECT id FROM work_items WHERE owner_id=ANY($1::uuid[]))",
				"DELETE FROM work_items WHERE owner_id=ANY($1::uuid[])",
			} {
				if _, err := tx.Exec(ctx, stmt, owners); err != nil {
					return err
				}
			}
			return nil
		})
		require.NoError(d.t, e)
	})
	return actors
}

func TestNextDeskFiveSourcesAndNestedPagesHTTP(t *testing.T) {
	d := newDeskLoadProbe(t, nil)
	users := d.seedLoad(2)
	actor := users[0]
	page := d.read(actor, "/desk")
	require.Equal(t, true, page["complete"], page["coverage"])
	require.EqualValues(t, 200, obj(page, "counts")["actions"])
	require.EqualValues(t, 99, obj(page, "counts")["groups"])
	require.EqualValues(t, 200, obj(obj(page, "lane_counts"), "mine")["actions"])
	require.Len(t, list(page, "groups"), 20)
	first := list(page, "groups")[0].(M)
	require.Len(t, list(first, "actions"), 5)
	more := str(first, "more")
	require.NotEmpty(t, more)
	path := "/desk/groups/" + str(first, "group_ref") + "?cursor=" + more
	d.read(users[1], path, 409)
	d.read(actor, "/desk/groups/"+uuid.NewString()+"?cursor="+more, 409)
	rest := d.read(actor, path)
	require.Len(t, list(rest, "actions"), 2)
	require.Nil(t, rest["more"])
	refs := map[string]int{}
	sources := map[string]int{}
	add := func(a M) {
		refs[str(a, "action_ref")]++
		sources[str(a, "source")]++
	}
	for _, a := range list(rest, "actions") {
		add(a.(M))
	}
	for count := 0; ; count++ {
		require.Less(t, count, 6)
		for _, a := range deskTestRows(page) {
			add(a)
		}
		if page["next"] == nil {
			break
		}
		page = d.read(actor, "/desk?cursor="+str(page, "next"))
	}
	require.Len(t, refs, 200)
	for _, seen := range refs {
		require.Equal(t, 1, seen)
	}
	require.Equal(t, map[string]int{"work": 196, "sessions": 1, "flows": 1, "rosters": 1, "access": 1}, sources)
	for source := range sources {
		selected := d.read(actor, "/desk?source="+source)
		rows := deskTestRows(selected)
		require.NotEmpty(t, rows)
		d.read(actor, "/desk/actions/"+str(rows[0], "action_ref"))
	}
	require.Equal(t, 196, d.count("SELECT count(*) FROM work_desk_occurrences WHERE user_id=$1 AND ended_at IS NULL", d.users[actor]))
}

func TestNextDeskLateSourceDoesNotReorderHTTP(t *testing.T) {
	d := newDeskLoadProbe(t, nil)
	actor := d.seedLoad(1)[0]
	tx, err := d.p.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(t.Context(), "LOCK TABLE public.work_stages IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	head := d.read(actor, "/desk")
	require.Equal(t, false, head["complete"])
	require.Nil(t, head["lane_counts"])
	require.Nil(t, head["counts"])
	first := list(head, "groups")[0].(M)
	path := "/desk/groups/" + str(first, "group_ref") + "?cursor=" + str(first, "more")
	require.NoError(t, tx.Rollback(t.Context()))
	row := d.read(actor, path)
	require.Len(t, list(row, "actions"), 1)
	next := "/desk?cursor=" + str(head, "next")
	seenUpdate := row["updates"] == true
	for range 2 {
		page := d.read(actor, next)
		require.Nil(t, page["counts"])
		require.Nil(t, page["lane_counts"])
		require.Equal(t, false, page["complete"])
		if page["updates"] == true {
			require.False(t, seenUpdate)
			seenUpdate = true
		}
	}
	require.True(t, seenUpdate)
	require.EqualValues(t, 200, obj(d.read(actor, "/desk"), "counts")["actions"])
}

func TestNextDeskMoreThanFiveHundredCandidatesHTTP(t *testing.T) {
	d := newDeskLoadProbe(t, nil)
	actor := d.seedLoad(1)[0]
	d.exec(`WITH added AS (
       INSERT INTO work_items(item_code,owner_id,brief,brief_ref,state,mode,policy,published_at,draft_until)
       SELECT gen_random_uuid()::text,$1,'{"title":"load"}',gen_random_uuid()::text,'open','request','independent',now(),NULL FROM generate_series(1,520)
       RETURNING id,owner_id
    ), assigned AS (
       INSERT INTO work_terms(item_id,slot,user_id,epoch,term_code,person_ref,from_seq)
       SELECT id,'O',owner_id,1,gen_random_uuid()::text,gen_random_uuid()::text,1 FROM added RETURNING item_id,id,user_id
    ), vacancies AS (
       INSERT INTO work_inbox_seats(item_id,slot,vacancy_generation,attention_generation,needs_attention)
       SELECT item_id,slot,1,1,true FROM assigned CROSS JOIN unnest(ARRAY['L','R1']) slot RETURNING item_id,slot
    )
    INSERT INTO work_inbox_entries(item_id,user_id,epoch,kind,slot,term_id,source_id,available_since)
    SELECT a.item_id,a.user_id,1,'fill_seat',s.slot,a.id,a.item_id,now() FROM assigned a JOIN vacancies s USING(item_id)`, d.users[actor])
	out := d.read(actor, "/desk?source=work")
	require.False(t, out["complete"].(bool))
	require.Nil(t, out["counts"])
	seen := map[string]bool{}
	for range 8 {
		var cursor string
		for _, source := range list(out, "coverage") {
			s := source.(M)
			if s["source"] == "work" {
				cursor = str(s, "cursor")
			}
		}
		if cursor == "" {
			break
		}
		require.False(t, seen[cursor])
		seen[cursor] = true
		out = d.read(actor, "/desk?source=work&cursor="+cursor)
	}
	require.NotEmpty(t, seen)
	require.Equal(t, true, out["complete"])
	require.EqualValues(t, 1236, obj(out, "counts")["actions"])
}

func newDeskPressureProbe(t *testing.T) *deskProbe {
	t.Helper()
	dsn := deskTestDatabase(t)
	defaults := db.DefaultPoolOptions()
	values := map[string]string{
		"pool_max_conns":           fmt.Sprint(defaults.MaxConns),
		"pool_min_conns":           fmt.Sprint(defaults.MinConns),
		"pool_max_conn_lifetime":   defaults.MaxConnLifetime.String(),
		"pool_max_conn_idle_time":  defaults.MaxConnIdleTime.String(),
		"pool_health_check_period": defaults.HealthCheckPeriod.String(),
	}
	if strings.HasPrefix(dsn, "postgresql://") || strings.HasPrefix(dsn, "postgres://") {
		u, err := url.Parse(dsn)
		require.True(t, err == nil)
		q := u.Query()
		for key, value := range values {
			q.Set(key, value)
		}
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		for key, value := range values {
			dsn += " " + key + "=" + value
		}
	}
	t.Setenv("DESK_TEST_DATABASE_URL", dsn)
	d := newDeskLoadProbe(t, nil)
	p := d.p.Config()
	app := db.PoolOptions{
		MaxConns: d.cfg.DBMaxConns, MinConns: d.cfg.DBMinConns,
		MaxConnLifetime:   time.Duration(d.cfg.DBMaxConnLifetimeMinutes) * time.Minute,
		MaxConnIdleTime:   time.Duration(d.cfg.DBMaxConnIdleTimeMinutes) * time.Minute,
		HealthCheckPeriod: time.Duration(d.cfg.DBHealthCheckPeriodSeconds) * time.Second,
	}
	service := db.PoolOptions{
		MaxConns: p.MaxConns, MinConns: p.MinConns, MaxConnLifetime: p.MaxConnLifetime,
		MaxConnIdleTime: p.MaxConnIdleTime, HealthCheckPeriod: p.HealthCheckPeriod,
	}
	t.Logf("service=%+v app=%+v defaults=%+v", service, app, defaults)
	require.Equal(t, defaults, app)
	require.Equal(t, app, service)
	return d
}

func TestNextDeskCoreProductionLimitsPG(t *testing.T) {
	newDeskPressureProbe(t)
}

func TestNextDeskCorePressureHTTP(t *testing.T) {
	if os.Getenv("DESK_RUN_LOAD") != "1" {
		t.Skip("DESK_RUN_LOAD=1 for the dedicated full Core pressure run")
	}
	d := newDeskPressureProbe(t)
	actors := d.seedLoad(100)
	for _, fault := range []string{"", "work_inbox_entries", "work_stages", "work_session_proposals", "collaboration_grants", "work_roster_members"} {
		t.Run("blocked_"+fault, func(t *testing.T) {
			ctx := t.Context()
			if fault != "" {
				tx, err := d.p.Begin(ctx)
				require.NoError(t, err)
				defer tx.Rollback(context.Background())
				_, err = tx.Exec(ctx, "LOCK TABLE "+pgx.Identifier{"public", fault}.Sanitize()+" IN ACCESS EXCLUSIVE MODE")
				require.NoError(t, err)
			}
			var wg sync.WaitGroup
			type measurement struct {
				elapsed time.Duration
				state   string
				opened  bool
			}
			samples := make(chan measurement, 1000)
			start := make(chan struct{})
			for pos, actor := range actors {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					for n := 0; n < 10; n++ {
						began := time.Now()
						reply := d.request((pos+n)%2, actor, "/desk", "", "", nil)
						rec := measurement{elapsed: time.Since(began), state: "error"}
						if rec.elapsed >= 2*time.Second {
							rec.state = "timeout"
						} else if reply.status == 200 && reply.err == nil {
							rows := deskTestRows(reply.data)
							if len(rows) > 0 {
								if reply.data["complete"] == true && num(obj(reply.data, "counts"), "actions") == 200 {
									rec.state = "complete"
								}
								if reply.data["complete"] == false && reply.data["counts"] == nil && reply.data["lane_counts"] == nil {
									rec.state = "partial"
								}
								r := d.request((pos+n+1)%2, actor, "/desk/actions/"+str(rows[0], "action_ref"), "", "", nil)
								rec.opened = r.status == 200 && r.err == nil
							}
						}
						samples <- rec
					}
				}()
			}
			close(start)
			wg.Wait()
			close(samples)
			d.timing.log(t)
			states := map[string]int{}
			var ms []int64
			opened := 0
			for sample := range samples {
				states[sample.state]++
				ms = append(ms, sample.elapsed.Microseconds())
				if sample.opened {
					opened++
				}
			}
			slices.Sort(ms)
			require.Len(t, ms, 1000)
			t.Logf("requests=%d states=%v opened=%d p95=%dus maximum=%dus", len(ms), states, opened, ms[949], ms[len(ms)-1])
			if fault == "" {
				require.GreaterOrEqual(t, states["complete"], 995)
				require.LessOrEqual(t, states["error"]+states["timeout"], 1)
				require.LessOrEqual(t, ms[949], int64(800000))
			} else {
				require.Zero(t, states["error"]+states["timeout"])
				require.GreaterOrEqual(t, states["partial"], 990)
				require.GreaterOrEqual(t, opened, 990)
			}
		})
	}
}
