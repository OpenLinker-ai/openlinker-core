package collaboration_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
)

func (p *reviewProbe) originItem(title string) *reviewProbe {
	p.t.Helper()
	other := *p
	other.term = map[string]string{}
	draft := other.create(title)
	other.write(reviewWrite{"O", "item.publish", other.path + "/publish", draft["revision"].(string), reviewJSON{"item_id": other.item},
		reviewJSON{"owner_term": other.term["O"], "brief_ref": draft["brief_ref"], "mode": "request", "policy": "independent",
			"initial_reviewer": "pending", "extensions": reviewJSON{}}}, 200)
	other.invite("R1")
	other.invite("L")
	return &other
}

func TestReviewsHTTPSharedOriginIndependentRetention(t *testing.T) {
	p := newReviewAccounts(t, []string{"O", "L", "R1"})
	agent, _, run := p.sourceAgent()
	first, second := p.originItem("先清理"), p.originItem("独立留存")
	id := run("L")
	var source string
	var finished, expires time.Time
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT source_id::text,finished_at,expires_at FROM work_run_origins WHERE run_id=$1", id).
		Scan(&source, &finished, &expires))
	expected := reviewJSON{"status": "success", "finished_at": finished.UTC().Truncate(time.Second).Format(time.RFC3339)}
	one := first.deliver("第一次使用", source)
	two := second.deliver("第二次使用", source)
	for _, step := range []struct {
		probe *reviewProbe
		sent  reviewJSON
	}{{first, one}, {second, two}} {
		view := step.probe.get("R1", step.probe.reviewPath(step.sent), 200)
		require.Equal(t, expected, view["source_fact"])
		for _, hidden := range []string{id, source, agent, "private-log-input"} {
			require.NotContains(t, reviewsWire(t, view), hidden)
		}
		p.count(1, "SELECT count(*) FROM work_sources WHERE run_id=$1 AND item_id=$2 AND delivery_id=$3", id, step.probe.item, step.sent["delivery_id"])
	}
	p.count(2, "SELECT count(*) FROM work_sources WHERE run_id=$1", id)
	require.Equal(t, "accepted", first.write(first.answer("R1", one, ""), 200)["outcome"])
	p.exec("UPDATE work_items SET body_until=clock_timestamp() WHERE id=$1", first.item)
	first.get("R1", first.reviewPath(one), 410)
	require.NoError(t, collaboration.NewHandler(p.pool, p.cfg, nil).Tick(t.Context()))
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND cleared_at IS NOT NULL", first.item)
	p.count(0, "SELECT count(*) FROM work_sources WHERE item_id=$1", first.item)
	p.count(1, "SELECT count(*) FROM work_sources WHERE run_id=$1 AND item_id=$2", id, second.item)
	p.count(1, `SELECT count(*) FROM work_run_origins o JOIN runs r ON r.id=o.run_id
		WHERE o.run_id=$1 AND o.source_id=$2 AND o.finished_at=$3 AND o.expires_at=$4 AND r.status='success'`, id, source, finished, expires)
	require.Len(t, p.get("L", "/eligible-runs", 200)["items"], 1)
	view := second.get("R1", second.reviewPath(two), 200)
	require.Equal(t, expected, view["source_fact"])
	require.Equal(t, "pending", view["status"])
	_, err := p.pool.Exec(t.Context(), "DELETE FROM runs WHERE id=$1", id)
	var denied *pgconn.PgError
	require.ErrorAs(t, err, &denied)
	require.Equal(t, "P0001", denied.Code)
	require.Equal(t, "runtime v2 runs cannot be deleted", denied.Message)
	p.count(1, "SELECT count(*) FROM runs WHERE id=$1 AND status='success'", id)
	p.count(1, "SELECT count(*) FROM work_run_origins WHERE run_id=$1 AND source_id=$2 AND expires_at=$3", id, source, expires)
	p.count(1, "SELECT count(*) FROM work_sources WHERE run_id=$1 AND item_id=$2", id, second.item)
	p.exec("DELETE FROM work_run_origins WHERE run_id=$1", id)
	p.count(1, "SELECT count(*) FROM runs WHERE id=$1 AND status='success'", id)
	p.count(0, "SELECT count(*) FROM work_run_origins WHERE run_id=$1", id)
	p.count(0, "SELECT count(*) FROM work_sources WHERE run_id=$1", id)
	require.Empty(t, p.get("L", "/eligible-runs", 200)["items"])
	require.Equal(t, expected, second.get("R1", second.reviewPath(two), 200)["source_fact"])
	require.Equal(t, "accepted", second.write(second.answer("R1", two, ""), 200)["outcome"])
	require.Equal(t, expected, second.get("R1", second.reviewPath(two), 200)["source_fact"])
	third := p.originItem("来源已失效")
	third.write(third.preview("旧引用", source), 409)
}

func TestReviewsHTTPUnusedOriginExpires(t *testing.T) {
	p := newReviewProbe(t, 1)
	_, _, run := p.sourceAgent()
	name := "short_origin_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	p.exec(fmt.Sprintf(`CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN NEW.expires_at:=clock_timestamp()+interval '2 seconds'; RETURN NEW; END $$`, name))
	t.Cleanup(func() {
		_, err := p.pool.Exec(context.Background(), "DROP FUNCTION IF EXISTS "+name+"() CASCADE")
		require.NoError(t, err)
	})
	p.exec(fmt.Sprintf(`CREATE TRIGGER %s BEFORE INSERT ON work_run_origins FOR EACH ROW
		WHEN (NEW.user_id='%s'::uuid) EXECUTE FUNCTION %s()`, name, p.user["L"], name))
	id := run("L")
	p.exec("DROP FUNCTION " + name + "() CASCADE")
	var source string
	var deadline time.Time
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT source_id::text,expires_at FROM work_run_origins WHERE run_id=$1", id).Scan(&source, &deadline))
	require.Len(t, p.get("L", "/eligible-runs", 200)["items"], 1)
	p.count(0, "SELECT count(*) FROM work_sources WHERE run_id=$1", id)
	require.Eventually(t, func() bool {
		var passed bool
		return p.pool.QueryRow(t.Context(), "SELECT clock_timestamp()>=$1", deadline).Scan(&passed) == nil && passed
	}, 4*time.Second, 20*time.Millisecond)
	require.Empty(t, p.get("L", "/eligible-runs", 200)["items"])
	p.write(p.preview("已过期", source), 409)
	h := collaboration.NewHandler(p.pool, p.cfg, nil)
	for range 2 {
		require.NoError(t, h.Tick(t.Context()))
		p.count(0, "SELECT count(*) FROM work_run_origins WHERE run_id=$1", id)
		p.count(0, "SELECT count(*) FROM work_sources WHERE run_id=$1", id)
		p.count(1, "SELECT count(*) FROM runs WHERE id=$1 AND status='success'", id)
	}
}
