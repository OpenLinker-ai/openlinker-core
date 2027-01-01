package collaboration

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func plansDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("PLANS_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set PLANS_TEST_DATABASE_URL to a disposable Core PostgreSQL 16 database")
	}
	cfg, err := pgxpool.ParseConfig(url)
	require.NoError(t, err)
	cfg.MaxConns = 12
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "12000"
	p, err := pgxpool.NewWithConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(p.Close)
	return p
}

func plansMigration(t *testing.T, version string) string {
	t.Helper()
	raw, err := os.ReadFile("../../migrations/117_work_plans." + version + ".sql")
	require.NoError(t, err)
	return strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(string(raw)), "BEGIN;"), "COMMIT;")
}

func plansRejectSQL(t *testing.T, tx pgx.Tx, code, sql string, args ...any) {
	t.Helper()
	sub, e := tx.Begin(t.Context())
	require.NoError(t, e)
	_, e = sub.Exec(t.Context(), sql, args...)
	var pe *pgconn.PgError
	require.ErrorAs(t, e, &pe)
	require.Equal(t, code, pe.Code, pe.Message)
	require.NoError(t, sub.Rollback(t.Context()))
}

func TestPlansRollbackAndMigrationGuards(t *testing.T) {
	up, down := plansMigration(t, "up"), plansMigration(t, "down")
	p := plansDB(t)
	ctx := t.Context()
	tx, err := p.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	var applied bool
	require.NoError(t, tx.QueryRow(ctx, "select to_regclass('public.work_plans') is not null").Scan(&applied))
	if !applied {
		_, err = tx.Exec(ctx, up)
		require.NoError(t, err)
	}
	var populated bool
	require.NoError(t, tx.QueryRow(ctx, "select exists(select 1 from work_plans) or exists(select 1 from work_rosters) or exists(select 1 from work_plan_connections) or exists(select 1 from work_plan_principals)").Scan(&populated))
	if populated {
		_, err = tx.Exec(ctx, `CREATE SCHEMA plan_migration_reserve;
		 ALTER TRIGGER work_plan_retire_account ON public.users RENAME TO plan_migration_reserve_user;
		 ALTER FUNCTION public.work_plan_retire_account() SET SCHEMA plan_migration_reserve`)
		require.NoError(t, err)
		for _, name := range []string{"work_plan_principals", "work_plans", "work_plan_rules", "work_plan_connections", "work_plan_objects", "work_plan_bindings", "work_plan_deliveries", "work_plan_jobs", "work_plan_periods", "work_plan_occurrences", "work_rosters", "work_roster_members", "work_roster_events", "work_roster_reports"} {
			_, err = tx.Exec(ctx, "ALTER TABLE public."+pgx.Identifier{name}.Sanitize()+" SET SCHEMA plan_migration_reserve")
			require.NoError(t, err)
		}
		_, err = tx.Exec(ctx, up)
		require.NoError(t, err)
	}
	_, err = tx.Exec(ctx, down)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, up)
	require.NoError(t, err)
	var tables int
	require.NoError(t, tx.QueryRow(ctx, `select count(*) from pg_tables where schemaname='public' and tablename=any($1)`, []string{"work_plans", "work_plan_rules", "work_plan_periods", "work_plan_occurrences", "work_plan_jobs", "work_plan_deliveries", "work_plan_bindings", "work_plan_connections", "work_rosters", "work_roster_members", "work_roster_events", "work_roster_reports"}).Scan(&tables))
	require.Equal(t, 12, tables)
	r := uuid.NewString()
	_, err = tx.Exec(ctx, "insert into work_rosters(id,name) values ($1,'sample')", r)
	require.NoError(t, err)
	plansRejectSQL(t, tx, "P0001", down)
	first := uuid.NewString()
	_, err = tx.Exec(ctx, `insert into work_roster_members(roster_id,user_id,account_generation,role,joined_at) values ($1,$2,1,'manager',clock_timestamp())`, r, first)
	require.NoError(t, err)
	plansRejectSQL(t, tx, "23505", `insert into work_roster_members(roster_id,user_id,account_generation,role,joined_at) values ($1,$2,1,'manager',clock_timestamp())`, r, uuid.NewString())
	plansRejectSQL(t, tx, "23505", `insert into work_roster_members(roster_id,user_id,account_generation,role,joined_at) values ($1,$2,1,'member',clock_timestamp())`, r, first)
	plansRejectSQL(t, tx, "23514", `insert into work_roster_members(roster_id,user_id,account_generation,role,joined_at) values ($1,$2,1,'owner',clock_timestamp())`, r, uuid.NewString())
	plansRejectSQL(t, tx, "23514", `insert into work_roster_members(roster_id,user_id,account_generation,role,joined_at) values ($1,$2,1,'member',null)`, r, uuid.NewString())
	plansRejectSQL(t, tx, "23514", `insert into work_rosters(id,name) values ($1,' ')`, uuid.NewString())
	var version int
	require.NoError(t, tx.QueryRow(ctx, "show server_version_num").Scan(new(string)))
	require.NoError(t, tx.QueryRow(ctx, "select current_setting('server_version_num')::int/10000").Scan(&version))
	require.GreaterOrEqual(t, version, 16)
}

func TestPlansIdentityLifetimes(t *testing.T) {
	p := plansDB(t)
	tx, err := p.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	ctx := t.Context()
	u := uuid.NewString()
	_, err = tx.Exec(ctx, "insert into users(id,email,display_name,password_hash) values ($1,$2,'Tester','test')", u, u+"@example.test")
	require.NoError(t, err)
	for _, step := range []struct {
		sql        string
		generation int
	}{
		{"UPDATE users SET display_name='Name' WHERE id=$1", 1},
		{"UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", 2},
		{"UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", 2},
		{"UPDATE users SET disabled_at=NULL WHERE id=$1", 2},
		{"UPDATE users SET deleted_at=clock_timestamp() WHERE id=$1", 3},
		{"UPDATE users SET deleted_at=NULL WHERE id=$1", 3},
		{"DELETE FROM users WHERE id=$1", 4},
	} {
		_, err = tx.Exec(ctx, step.sql, u)
		require.NoError(t, err)
		var gen int
		require.NoError(t, tx.QueryRow(ctx, "select coalesce((select generation from work_plan_principals where user_id=$1),1)", u).Scan(&gen))
		require.Equal(t, step.generation, gen)
	}
}

func TestPlansStorageRejectsMultipleWinners(t *testing.T) {
	p := plansDB(t)
	ctx := t.Context()
	tx, err := p.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	at := time.Now().UTC().Truncate(time.Microsecond)
	key := at.Format(time.DateOnly)
	plan, owner := uuid.NewString(), uuid.NewString()
	_, err = tx.Exec(ctx, `insert into work_plans(id,owner_id,owner_epoch,account_generation,name,goal,calendar,zone,enabled,active_from,incarnation) values ($1,$2,1,1,'sample','draft','day','UTC',false,$3,1)`, plan, owner, at)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `insert into work_plan_rules(plan_id,version,local_time,day_no,template,effective_from,enabled) values ($1,1,'01:02',1,'{}',$2,false)`, plan, at)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `insert into work_plan_periods(plan_id,period_key,starts_at,ends_at) values ($1,$2,$3,$4)`, plan, key, at, at.Add(time.Hour))
	require.NoError(t, err)
	q := `insert into work_plan_occurrences(plan_id,period_key,rule_version,source,status,chosen_at) values($1,$2,1,$3,'skipped_overlap',$4)`
	_, err = tx.Exec(ctx, q, plan, key, "timer", at)
	require.NoError(t, err)
	plansRejectSQL(t, tx, "23505", q, plan, key, "external", at)
	plansRejectSQL(t, tx, "23503", q, plan, at.AddDate(0, 0, 1).Format(time.DateOnly), "timer", at)
	plansRejectSQL(t, tx, "23514", q, plan, key, "manual", at)
	plansRejectSQL(t, tx, "23514", `update work_plan_rules set effective_to=effective_from where plan_id=$1`, plan)
}

func TestPlansLegacyUserWriter(t *testing.T) {
	p := plansDB(t)
	ctx := t.Context()
	tx, err := p.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	var privileged bool
	require.NoError(t, tx.QueryRow(ctx, "select rolsuper from pg_roles where rolname=current_user").Scan(&privileged))
	if !privileged {
		t.Skip("legacy role fixture requires a disposable PostgreSQL superuser")
	}
	u := uuid.NewString()
	_, err = tx.Exec(ctx, "insert into users(id,email,display_name,password_hash) values ($1,$2,'Writer','test')", u, u+"@example.test")
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `grant select,update,delete on public.users to pg_monitor;
	grant select,update on public.registry_projection_settings to pg_monitor;
	grant select on public.skill_packages,public.agents to pg_monitor;
	set local role pg_monitor`)
	require.NoError(t, err)
	var unsafe bool
	require.NoError(t, tx.QueryRow(ctx, `select has_function_privilege(current_user,'public.work_plan_retire_account()','execute') or
	has_table_privilege(current_user,'public.work_plan_principals','insert') or
	has_table_privilege(current_user,'public.work_plan_principals','update')`).Scan(&unsafe))
	require.False(t, unsafe)
	for _, sql := range []string{
		"update public.users set disabled_at=clock_timestamp() where id=$1",
		"update public.users set disabled_at=null where id=$1",
		"update public.users set deleted_at=clock_timestamp() where id=$1",
		"update public.users set deleted_at=null where id=$1",
		"delete from public.users where id=$1",
	} {
		tag, e := tx.Exec(ctx, sql, u)
		require.NoError(t, e)
		require.EqualValues(t, 1, tag.RowsAffected())
	}
	_, err = tx.Exec(ctx, "reset role")
	require.NoError(t, err)
	var generation int64
	require.NoError(t, tx.QueryRow(ctx, "select generation from public.work_plan_principals where user_id=$1", u).Scan(&generation))
	require.EqualValues(t, 4, generation)
	require.NoError(t, tx.QueryRow(ctx, `select not prosecdef or not coalesce(proconfig @> array['search_path=pg_catalog, public'],false) from pg_proc where oid='public.work_plan_retire_account()'::regprocedure`).Scan(&unsafe))
	require.False(t, unsafe)
}
