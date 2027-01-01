package collaboration_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func TestWorkHTTPBoundedDiskPressure(t *testing.T) {
	if os.Getenv("WORK_TEST_BOUNDED_STORAGE") != "1" {
		t.Skip("requires the disposable storage fixture in make collaboration-backend-check")
	}
	s := newStaffingScenario(t, "independent")
	p := s.reviewProbe
	ctx := t.Context()
	p.count(1, `SELECT count(*) FROM pg_catalog.pg_tablespace WHERE current_database()='ol_v3_reviews'
        AND spcname='ol_v3_pressure' AND pg_catalog.pg_tablespace_location(oid)='/var/lib/postgresql/pressure'`)
	term := s.fill("L", "L", "", "")
	original := p.get("O", p.path, 200)["revision"]
	recoveryMode(p, "blocked")
	defer recoveryReopen(p)
	page := p.get("L", "/access/terms", 200)
	selected := identityEntry(t, page, "items", "slot", "L")
	leave, ticket := identityControl(p, "L", page, selected)
	ref := "/access/operations/" + ticket["op_ref"].(string)
	p.exec(`CREATE UNLOGGED TABLE public.ol_v3_pressure_pad(payload text NOT NULL)
        WITH(autovacuum_enabled=false) TABLESPACE ol_v3_pressure;
        ALTER TABLE public.ol_v3_pressure_pad ALTER COLUMN payload SET STORAGE PLAIN`)
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := p.pool.Exec(cleanup, `DROP TRIGGER IF EXISTS ol_v3_pressure_check ON public.work_terms;
            DROP FUNCTION IF EXISTS public.ol_v3_pressure_probe();
            DROP TABLE IF EXISTS public.ol_v3_pressure_pad`)
		require.NoError(t, err)
	}()
	const fill = `INSERT INTO public.ol_v3_pressure_pad SELECT repeat('x',6000) FROM generate_series(1,1024)`
	_, err := p.pool.Exec(ctx, fill)
	var full *pgconn.PgError
	require.ErrorAs(t, err, &full)
	require.Equal(t, "53100", full.Code)
	p.count(0, "SELECT count(*) FROM public.ol_v3_pressure_pad")
	p.exec(`CREATE FUNCTION public.ol_v3_pressure_probe() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN ` + fill + `; RETURN NEW; END; $$;
        CREATE TRIGGER ol_v3_pressure_check AFTER UPDATE OF ended_at ON public.work_terms
        FOR EACH ROW WHEN (OLD.ended_at IS NULL AND NEW.ended_at IS NOT NULL)
        EXECUTE FUNCTION public.ol_v3_pressure_probe()`)
	failed := p.check("space unavailable", p.send(1, leave, ticket), 503)
	require.NotContains(t, failed, "result")
	require.NotContains(t, failed, "state")
	details := failed["error"].(reviewJSON)["details"].(reviewJSON)
	require.Equal(t, "temporary_failure", details["reason"])
	for _, v := range []string{term, p.item, "53100", "ol_v3_pressure", "/var/lib/"} {
		require.NotContains(t, reviewsWire(t, failed), v)
	}
	require.Equal(t, "open", p.get("L", ref, 200)["state"])
	p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND ended_at IS NULL AND version=1", term)
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND 'J'||revision::text=$2", p.item, original)
	require.Len(t, p.get("L", "/access/terms", 200)["items"], 1)
	p.exec("DROP TRIGGER ol_v3_pressure_check ON public.work_terms; DROP TABLE public.ol_v3_pressure_pad")
	result := p.result(leave, ticket, p.send(0, leave, ticket), 200, false)
	require.Equal(t, reviewJSON{"outcome": "ended"}, result)
	require.Equal(t, result, p.result(leave, ticket, p.send(1, leave, ticket), 200, true))
	p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND ended_at IS NOT NULL AND version=2", term)
	require.Empty(t, p.get("L", "/access/terms", 200)["items"])
	t.Log("Y18-a pressure_mib=4 sqlstate=53100 first=503 ticket=open ended_before=0 retry=200 replay=200 ended_after=1")
}
