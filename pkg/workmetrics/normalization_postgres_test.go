package workmetrics

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

type pendingMetrics struct {
	t                   *testing.T
	conn                *pgx.Conn
	handler             *collaboration.Handler
	people, items, jobs []uuid.UUID
	now                 time.Time
}

func pendingSetup(t *testing.T) *pendingMetrics {
	t.Helper()
	c := metricsSetup(t)
	cfg, err := pgxpool.ParseConfig(c.Config().ConnString())
	if err != nil || cfg.ConnConfig.Database != "ol_v3_metrics" {
		t.Fatal("dedicated metrics database required")
	}
	cfg.MaxConns = 3
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	local := &config.Config{WorkItemsMode: "on", WorkExtensions: "files:on", WorkPilotUsers: "*", JWTSecret: uuid.NewString(), WorkBindingSecret: uuid.NewString()}
	f := &pendingMetrics{t: t, conn: c, handler: collaboration.NewHandler(pool, local, nil)}
	var mode string
	var features []byte
	var isolated bool
	require.NoError(t, c.QueryRow(t.Context(), `SELECT mode,extensions,clock_timestamp(),
        NOT EXISTS(SELECT 1 FROM work_items) FROM work_mode WHERE singleton`).Scan(&mode, &features, &f.now, &isolated))
	require.True(t, isolated, "requires empty, exclusive work fixtures")
	f.now = f.now.UTC()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		require.NoError(t, pgx.BeginFunc(ctx, c, func(tx pgx.Tx) error {
			for _, stmt := range []struct {
				sql string
				ids []uuid.UUID
			}{
				{"DELETE FROM work_items WHERE id=ANY($1::uuid[])", f.items},
				{"DELETE FROM work_inbox_users WHERE user_id=ANY($1::uuid[])", f.people},
				{"DELETE FROM work_invalidations WHERE user_id=ANY($1::uuid[])", f.people},
				{"DELETE FROM work_accounts WHERE user_id=ANY($1::uuid[])", f.people},
				{"DELETE FROM work_file_chunks WHERE object_id IN (SELECT locator FROM work_file_erasure WHERE id=ANY($1::uuid[]))", f.jobs},
				{"DELETE FROM work_file_erasure WHERE id=ANY($1::uuid[])", f.jobs},
			} {
				if _, err := tx.Exec(ctx, stmt.sql, stmt.ids); err != nil {
					return err
				}
			}
			_, err := tx.Exec(ctx, "UPDATE work_mode SET mode=$1,extensions=$2 WHERE singleton", mode, features)
			return err
		}))
	})
	_, err = c.Exec(t.Context(), `UPDATE work_mode SET mode='on',extensions='{"files":"on"}' WHERE singleton`)
	require.NoError(t, err)
	return f
}

func (f *pendingMetrics) write(fn func(pgx.Tx)) {
	f.t.Helper()
	tx, err := f.conn.Begin(f.t.Context())
	require.NoError(f.t, err)
	defer tx.Rollback(context.Background())
	fn(tx)
	require.NoError(f.t, tx.Commit(f.t.Context()))
}

func (f *pendingMetrics) exec(tx pgx.Tx, stmt string, args ...any) {
	f.t.Helper()
	_, err := tx.Exec(f.t.Context(), stmt, args...)
	require.NoError(f.t, err)
}

type pendingReview struct {
	item, owner, lead, reviewer, file uuid.UUID
}

func (f *pendingMetrics) review(group int, cutoff time.Time, withFile bool) pendingReview {
	f.t.Helper()
	v := pendingReview{uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()}
	f.people = append(f.people, v.owner, v.lead, v.reviewer)
	f.items = append(f.items, v.item)
	f.write(func(tx pgx.Tx) {
		published := cutoff.Add(-336 * time.Hour)
		f.exec(tx, `INSERT INTO work_items(id,item_code,owner_id,published_at,created_at,state,mode,policy,draft_until,brief)
            VALUES($1,$2,$3,$4,$4,'working','request','independent',NULL,'{"title":"fixture","criteria":[{"id":"K1","text":"criterion"}]}')`,
			v.item, v.item.String(), v.owner, published)
		for n, user := range []uuid.UUID{v.owner, v.lead, v.reviewer} {
			f.exec(tx, "INSERT INTO work_accounts(user_id,eligible) VALUES($1,true)", user)
			f.exec(tx, `INSERT INTO work_terms(item_id,slot,user_id,epoch,term_code,person_ref,started_at,from_seq)
                VALUES($1,$2,$3,1,gen_random_uuid()::text,gen_random_uuid()::text,$4,$5)`, v.item, []string{"O", "L", "R1"}[n], user, published.Add(time.Duration(n)*time.Hour), n+1)
		}
		f.exec(tx, `INSERT INTO work_metric_publications(item_id,pilot_generation,pilot_scope,features) VALUES($1,$2,'all',ARRAY['items','files'])`, v.item, group)
		if withFile {
			f.attach(tx, v, cutoff)
		}
		submitted := cutoff.Add(-10 * time.Second)
		f.exec(tx, `INSERT INTO work_deliveries(item_id,version,lead_term,receipt_ref,created_at,files)
            SELECT t.item_id,1,t.id,gen_random_uuid()::text,$2,
            (SELECT jsonb_agg(jsonb_build_object('file_id',id,'version',version,'criterion_id',criterion_id,
                'name',name,'media_type',media_type,'size',byte_size,'sha256',sha256,'chunk_count',1,'expires_at',expires_at))
                FROM work_files WHERE id=$3)
            FROM work_terms t WHERE t.item_id=$1 AND t.slot='L'`, v.item, submitted, v.file)
		f.exec(tx, `INSERT INTO work_delivery_files(item_id,delivery_id,file_id,version,criterion_id,ordinal)
            SELECT d.item_id,d.id,f.id,f.version,f.criterion_id,0 FROM work_files f JOIN work_deliveries d ON d.item_id=f.item_id WHERE f.id=$1`, v.file)
		f.exec(tx, `INSERT INTO work_recipients(item_id,delivery_id,term_id,slot,person_ref)
            SELECT d.item_id,d.id,t.id,t.slot,t.person_ref FROM work_deliveries d JOIN work_terms t USING(item_id) WHERE d.item_id=$1`, v.item)
		f.exec(tx, `INSERT INTO work_reviews(item_id,delivery_id,lead_term,reviewer_term,review_mode,status,created_at)
            SELECT d.item_id,d.id,d.lead_term,t.id,'single','pending',d.created_at
            FROM work_deliveries d JOIN work_terms t USING(item_id) WHERE d.item_id=$1 AND t.slot='R1'`, v.item)
		f.exec(tx, "UPDATE work_items SET state='review',next_version=2,revision=4 WHERE id=$1", v.item)
		f.exec(tx, "INSERT INTO work_inbox_users(user_id,epoch) VALUES($1,1)", v.reviewer)
		f.exec(tx, `INSERT INTO work_inbox_entries(item_id,user_id,epoch,kind,slot,term_id,source_id,delivery_id,available_since)
            SELECT item_id,$2,1,'review','R1',reviewer_term,id,delivery_id,created_at FROM work_reviews WHERE item_id=$1`, v.item, v.reviewer)
	})
	return v
}

func (f *pendingMetrics) attach(tx pgx.Tx, v pendingReview, cutoff time.Time) {
	f.t.Helper()
	f.exec(tx, `INSERT INTO work_files(id,item_id,lead_term,target_version,criterion_id,name,media_type,byte_size,sha256,created_at,upload_until,expires_at)
        SELECT $1,item_id,id,1,'K1','sample.txt','text/plain',1,encode(sha256('x'::bytea),'hex'),$3,
        clock_timestamp()+interval '5 minutes',clock_timestamp()+interval '10 days' FROM work_terms WHERE item_id=$2 AND slot='L'`,
		v.file, v.item, cutoff.Add(-time.Minute))
	var job uuid.UUID
	require.NoError(f.t, tx.QueryRow(f.t.Context(), "SELECT e.id FROM work_file_erasure e JOIN work_files f ON f.object_id=e.locator WHERE f.id=$1", v.file).Scan(&job))
	f.jobs = append(f.jobs, job)
	f.exec(tx, `INSERT INTO work_file_chunks(object_id,upload_generation,chunk_index,content) SELECT object_id,1,0,'x'::bytea FROM work_files WHERE id=$1`, v.file)
	f.exec(tx, "UPDATE work_files SET status='uploaded',version=2 WHERE id=$1", v.file)
	f.exec(tx, "UPDATE work_files SET status='scanning',version=3,scan_until=clock_timestamp()+interval '4 minutes' WHERE id=$1", v.file)
	f.exec(tx, `UPDATE work_files SET status='ready',version=4,availability='available',scanned_at=$2,scan_version=1,
        ready_until=clock_timestamp()+interval '2 hours' WHERE id=$1`, v.file, cutoff.Add(-30*time.Second))
	f.exec(tx, "UPDATE work_files SET status='bound' WHERE id=$1", v.file)
}

func (f *pendingMetrics) invalidate(tx pgx.Tx, user uuid.UUID, at time.Time) {
	f.t.Helper()
	f.exec(tx, "UPDATE work_accounts SET eligible=false WHERE user_id=$1", user)
	f.exec(tx, "UPDATE work_invalidations SET effective_at=$2 WHERE user_id=$1 AND epoch=1", user, at)
}

func (f *pendingMetrics) report() Report {
	f.t.Helper()
	day := f.now.Truncate(24 * time.Hour)
	report, err := Read(f.t.Context(), f.conn, day.Add(-420*24*time.Hour), day.Add(24*time.Hour))
	require.NoError(f.t, err)
	return report
}

func (f *pendingMetrics) snapshot() map[int]Summary {
	f.t.Helper()
	report := f.report()
	groups := map[int]Summary{}
	for _, g := range report.Groups {
		require.NotContains(f.t, groups, g.PilotGeneration)
		groups[g.PilotGeneration] = g.Summary
	}
	return groups
}

func TestPostgresPendingLossPerItemAndTransaction(t *testing.T) {
	f := pendingSetup(t)
	cutoff := f.now.Add(-time.Minute)
	early, late := cutoff.Add(-time.Microsecond), cutoff.Add(time.Microsecond)
	reviewer := f.review(1, cutoff, false)
	lead := f.review(2, cutoff, false)
	other := f.review(3, cutoff, false)
	split := f.review(4, cutoff, false)
	reverse := f.review(5, cutoff, false)
	shared := f.review(6, cutoff, true)
	revoked := f.review(7, cutoff, true)
	uncertain := f.review(8, cutoff, true)
	f.write(func(tx pgx.Tx) {
		f.invalidate(tx, reviewer.owner, early)
		f.invalidate(tx, reviewer.reviewer, cutoff)
		f.invalidate(tx, lead.owner, early)
		f.invalidate(tx, lead.lead, late)
		f.invalidate(tx, other.owner, early)
		f.invalidate(tx, shared.owner, early)
		f.exec(tx, "UPDATE work_files SET availability='missing' WHERE id=$1", shared.file)
		f.exec(tx, "UPDATE work_files SET availability='revoked' WHERE id=$1", revoked.file)
		f.exec(tx, "UPDATE work_files SET availability='unknown' WHERE id=$1", uncertain.file)
	})
	f.write(func(tx pgx.Tx) {
		f.invalidate(tx, split.owner, early)
		f.invalidate(tx, reverse.reviewer, early)
	})
	f.write(func(tx pgx.Tx) {
		f.invalidate(tx, split.lead, late)
		f.invalidate(tx, reverse.owner, late)
	})
	before := f.snapshot()
	require.NoError(t, f.handler.Tick(t.Context()))
	after := f.snapshot()
	require.Len(t, before, 8)
	require.Len(t, after, 8)
	for _, summary := range []Summary{before[8], after[8]} {
		require.Equal(t, 1, summary.Waits.Decision.Open.Count)
		require.Equal(t, 1, summary.First.Pending)
		require.Zero(t, summary.First.OtherVoid)
	}
	var facts int
	require.NoError(t, f.conn.QueryRow(t.Context(), `SELECT count(*) FROM work_reviews q JOIN work_items i ON i.id=q.item_id
	    JOIN work_files f ON f.item_id=i.id JOIN work_invalidations v ON v.user_id=i.owner_id AND v.fact_order=f.fact_order
	    WHERE i.id=$1 AND q.void_reason='owner_lost' AND q.closed_at=f.unavailable_at
	    AND i.frozen_at=f.unavailable_at AND f.unavailable_at>v.effective_at`, shared.item).Scan(&facts))
	require.Equal(t, 1, facts)
	for _, tc := range []struct{ group, frozen, void int }{
		{1, 0, 0}, {2, 0, 0}, {3, 1, 1}, {4, 1, 1}, {5, 0, 1}, {6, 0, 0}, {7, 0, 0},
	} {
		pre, post := before[tc.group], after[tc.group]
		t.Logf("group=%d frozen/first_void/decision_open before=%d/%d/%d after=%d/%d/%d", tc.group, pre.Outcomes.Frozen, pre.First.OtherVoid, pre.Waits.Decision.Open.Count, post.Outcomes.Frozen, post.First.OtherVoid, post.Waits.Decision.Open.Count)
		require.Equal(t, tc.frozen, post.Outcomes.Frozen)
		require.Equal(t, tc.void, post.First.OtherVoid)
		require.Equal(t, 1-tc.void, post.First.Pending)
		require.Equal(t, 1, post.Waits.Decision.Terminated["void"])
		assert.Equal(t, post.Outcomes, pre.Outcomes, tc.group)
		assert.Equal(t, post.First, pre.First, tc.group)
		assert.Equal(t, post.Waits.Decision, pre.Waits.Decision, tc.group)
		assert.Nil(t, pre.Waits.Actions["review"], tc.group)
	}
}

func TestPostgresPendingOwnerClosureAndRetention(t *testing.T) {
	f := pendingSetup(t)
	f.write(func(tx pgx.Tx) {
		for n, age := range []int{29, 31, 121, 396, 35} {
			item, owner := uuid.New(), uuid.New()
			lost := f.now.Add(-time.Duration(age) * 24 * time.Hour)
			published := lost.Add(-24 * time.Hour)
			f.people = append(f.people, owner)
			f.items = append(f.items, item)
			f.exec(tx, "INSERT INTO work_accounts(user_id,eligible) VALUES($1,true)", owner)
			f.exec(tx, `INSERT INTO work_items(id,item_code,owner_id,published_at,created_at,state,mode,policy,draft_until,brief)
				VALUES($1,$2,$3,$4,$4,'open','request','independent',NULL,'{"title":"fixture"}')`, item, item.String(), owner, published)
			f.exec(tx, `INSERT INTO work_terms(item_id,slot,user_id,epoch,term_code,person_ref,started_at,from_seq)
				VALUES($1,'O',$2,1,gen_random_uuid()::text,gen_random_uuid()::text,$3,1)`, item, owner, published)
			f.exec(tx, `INSERT INTO work_metric_publications(item_id,pilot_generation,pilot_scope,features)
				VALUES($1,$2,'all',ARRAY['items'])`, item, n+1)
			f.exec(tx, "INSERT INTO work_metric_waits(item_id,kind,samples_us) VALUES($1,'answer',ARRAY[1000000])", item)
			f.invalidate(tx, owner, lost)
			if age == 35 {
				f.exec(tx, `UPDATE work_terms SET version=2,ended_at=$2,to_seq=2,reason='disabled' WHERE item_id=$1`, item, lost)
				f.exec(tx, `UPDATE work_items SET frozen_at=$2,revision=2,body_until=$2::timestamptz+interval '2880 hours',
                    hold_until=$2::timestamptz+interval '9480 hours' WHERE id=$1`, item, lost)
			}
		}
	})
	before := f.report()
	require.NoError(t, f.handler.Tick(t.Context()))
	after := f.report()
	t.Logf("published/invalidations before=%d/%d after=%d/%d", before.Publications, before.Risks["invalidation_backlog"].Observed.Count, after.Publications, after.Risks["invalidation_backlog"].Observed.Count)
	require.Zero(t, after.Risks["invalidation_backlog"].Observed.Count)
	assert.Equal(t, 3, before.Risks["invalidation_backlog"].Observed.Count)
	for _, report := range []Report{after, before} {
		assert.Equal(t, 4, report.Publications)
		for _, g := range report.Groups {
			s := g.Summary
			assert.Equal(t, 1, s.Outcomes.Frozen)
			if g.PilotGeneration == 1 {
				assert.Equal(t, 1, s.Waits.Lead.Open.Count)
			} else {
				assert.Equal(t, 1, s.Waits.Lead.Terminated["system_closed"], g.PilotGeneration)
			}
			switch g.PilotGeneration {
			case 0:
				assert.Equal(t, "unavailable", g.PilotScope)
				assert.Equal(t, 1, s.Waits.ActionUnavailable)
				assert.Empty(t, s.Waits.Actions)
			case 1, 2, 5:
				require.NotNil(t, s.Waits.Actions["answer"])
				assert.Equal(t, 1, s.Waits.Actions["answer"].Completed.N)
			default:
				t.Errorf("expired pilot snapshot remained in group %d", g.PilotGeneration)
			}
		}
	}
}

func TestPostgresPendingDraftBacklogAtHold(t *testing.T) {
	f := pendingSetup(t)
	day := 24 * time.Hour
	until := f.now.Add(-370 * day)
	created := until.Add(-30 * day)
	f.write(func(tx pgx.Tx) {
		for _, delta := range []time.Duration{-5 * day, 0, day} {
			item, owner := uuid.New(), uuid.New()
			f.people = append(f.people, owner)
			f.items = append(f.items, item)
			f.exec(tx, "INSERT INTO work_accounts(user_id,eligible) VALUES($1,true)", owner)
			f.exec(tx, `INSERT INTO work_items(id,item_code,owner_id,created_at,draft_until,brief)
                VALUES($1,$2,$3,$4,$5,'{"title":"fixture"}')`, item, item.String(), owner, created, until)
			f.exec(tx, `INSERT INTO work_terms(item_id,slot,user_id,epoch,term_code,person_ref,started_at,from_seq)
                VALUES($1,'O',$2,1,gen_random_uuid()::text,gen_random_uuid()::text,$3,1)`, item, owner, created)
			f.invalidate(tx, owner, until.Add(delta))
		}
	})
	before := f.report()
	require.NoError(t, f.handler.Tick(t.Context()))
	after := f.report()
	require.Zero(t, before.Publications)
	require.Zero(t, after.Publications)
	var remaining int
	require.NoError(t, f.conn.QueryRow(t.Context(), `SELECT count(*) FROM work_items
        WHERE id=ANY($1::uuid[]) AND id=$2 AND closure='owner_lost' AND cleared_at IS NOT NULL`, f.items, f.items[0]).Scan(&remaining))
	require.Equal(t, 1, remaining)
	require.Zero(t, after.Risks["invalidation_backlog"].Observed.Count)
	require.Equal(t, 1, before.Risks["invalidation_backlog"].Observed.Count)
}

func TestPostgresPendingObservationBoundary(t *testing.T) {
	f := pendingSetup(t)
	cutoff := f.now.Add(-time.Minute)
	owner := f.review(1, cutoff, false)
	file := f.review(2, cutoff, true)
	f.write(func(tx pgx.Tx) {
		f.invalidate(tx, owner.owner, cutoff.Add(-time.Microsecond))
		f.invalidate(tx, owner.reviewer, f.now)
		f.exec(tx, "UPDATE work_files SET availability='unknown' WHERE id=$1", file.file)
	})
	ctx := t.Context()
	require.NoError(t, readSnapshot(ctx, f.conn, func(tx pgx.Tx, _ time.Time) error {
		observe := func(at time.Time) map[int]Summary {
			t.Helper()
			r := Report{From: cutoff.Add(-15 * 24 * time.Hour), Until: cutoff, AsOf: at}
			require.NoError(t, r.cohort(ctx, tx))
			groups := map[int]Summary{}
			for _, g := range r.Groups {
				groups[g.PilotGeneration] = g.Summary
			}
			return groups
		}
		pre := observe(f.now.Add(-time.Microsecond))[1]
		assert.Equal(t, 1, pre.Outcomes.Open)
		assert.Equal(t, 1, pre.First.Pending)
		assert.Equal(t, 1, pre.Waits.Decision.Open.Count)
		post := observe(f.now.Add(time.Microsecond))[1]
		assert.Equal(t, 1, post.Outcomes.Open)
		assert.Equal(t, 1, post.First.Pending)
		assert.Equal(t, 1, post.Waits.Decision.Terminated["void"])
		var expires time.Time
		require.NoError(t, tx.QueryRow(ctx, "SELECT expires_at FROM work_files WHERE id=$1", file.file).Scan(&expires))
		require.Contains(t, observe(expires.Add(-time.Microsecond))[2].Waits.Actions, "review")
		require.NotContains(t, observe(expires)[2].Waits.Actions, "review")
		require.Equal(t, 1, observe(expires.Add(time.Microsecond))[2].Waits.Decision.Terminated["void"])
		body := f.now.Add(120 * 24 * time.Hour)
		hold := f.now.Add(395 * 24 * time.Hour)
		require.Contains(t, observe(body.Add(-time.Microsecond)), 1)
		require.Contains(t, observe(body), 0)
		require.Contains(t, observe(hold.Add(-time.Microsecond)), 0)
		require.NotContains(t, observe(hold), 0)
		return nil
	}))
}
