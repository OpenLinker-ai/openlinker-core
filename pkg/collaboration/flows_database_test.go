package collaboration

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func flowDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("WORK_FLOW_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("WORK_FLOW_TEST_DATABASE_URL requires a disposable Core PostgreSQL database")
	}
	pool, err := pgxpool.New(t.Context(), dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func flowRejectDB(t *testing.T, tx pgx.Tx, code, stmt string, args ...any) {
	t.Helper()
	inner, err := tx.Begin(t.Context())
	require.NoError(t, err)
	_, err = inner.Exec(t.Context(), stmt, args...)
	var e *pgconn.PgError
	require.ErrorAs(t, err, &e)
	require.Equal(t, code, e.Code, e.Message)
	require.NoError(t, inner.Rollback(t.Context()))
}

func TestFlowSchemaRollbackOccupancyAndFences(t *testing.T) {
	p := flowDB(t)
	sql := func(direction string) string {
		b, err := os.ReadFile("../../migrations/114_work_flows." + direction + ".sql")
		require.NoError(t, err)
		return strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(string(b)), "BEGIN;"), "COMMIT;")
	}
	up, down := sql("up"), sql("down")
	ctx := t.Context()
	tx, err := p.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	do := func(stmt string, args ...any) {
		t.Helper()
		_, err := tx.Exec(ctx, stmt, args...)
		require.NoError(t, err)
	}
	var exists, busy bool
	require.NoError(t, tx.QueryRow(ctx, "SELECT to_regclass('public.work_flows') IS NOT NULL").Scan(&exists))
	if !exists {
		do(up)
	}
	require.NoError(t, tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM work_flows) OR EXISTS (SELECT FROM workflow_private_runs) OR EXISTS (SELECT FROM work_flow_incidents) OR EXISTS (SELECT FROM workflow_stage_incidents)`).Scan(&busy))
	if !busy {
		do(down)
		do(up)
	}
	owner, lead, i, term, f := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	for _, u := range []string{owner, lead} {
		do("INSERT INTO users(id,email,password_hash,display_name) VALUES($1,$2,'fixture','flow')", u, u+"@example.invalid")
	}
	do("INSERT INTO work_items(id,item_code,owner_id,state,mode,policy,brief,brief_ref) VALUES($1,$2,$3,'working','request','independent','{}',$2)", i, uuid.NewString(), owner)
	do("INSERT INTO work_terms(id,item_id,slot,user_id,epoch,term_code,person_ref,from_seq) VALUES($1,$2,'L',$3,1,$4,$4,1)", term, i, lead, uuid.NewString())
	do("INSERT INTO work_terms(item_id,slot,user_id,epoch,term_code,person_ref,from_seq) VALUES($1,'O',$2,1,$3,$3,1)", i, owner, uuid.NewString())
	insert := "INSERT INTO work_flows(id,item_id,executor_term,session_id,incarnation,delivery_version,status) VALUES($1,$2,$3,$4,1,1,$5)"
	do(insert, f, i, term, uuid.NewString(), "planning")
	flowRejectDB(t, tx, "P0001", down)
	for _, state := range []string{"planning", "waiting_decision", "ready_for_executor", "running", "launching", "stopping", "reconciling", "needs_replan"} {
		do("UPDATE work_flows SET status=$2 WHERE id=$1", f, state)
		flowRejectDB(t, tx, "23505", insert, uuid.NewString(), i, term, uuid.NewString(), "planning")
	}
	flowRejectDB(t, tx, "23514", "UPDATE work_flows SET status='unknown_status' WHERE id=$1", f)
	stage := uuid.NewString()
	stageSQL := `INSERT INTO work_stages(id,flow_id,ordinal,generation,workflow_id,definition_id,version,expected_current_version,input,input_ref,max_attempts,policy)
         VALUES($1,$2,1,$3,$4,$5,1,$6,'{}','ref',1,'p')`
	do(stageSQL, stage, f, 1, uuid.NewString(), uuid.NewString(), 1)
	flowRejectDB(t, tx, "23505", stageSQL, uuid.NewString(), f, 1, uuid.NewString(), uuid.NewString(), 1)
	flowRejectDB(t, tx, "23514", stageSQL, uuid.NewString(), f, 2, uuid.NewString(), uuid.NewString(), 2)
	flowRejectDB(t, tx, "23514", "UPDATE work_stages SET input='{\"rewritten\":true}' WHERE id=$1", stage)
	key := uuid.NewString()
	do("INSERT INTO work_launches(id,flow_id,stage_id,ordinal,generation,deployment) SELECT $1,$2,$3,1,1,deployment FROM work_mode", key, f, stage)
	flowRejectDB(t, tx, "23514", "UPDATE work_launches SET state='bound',run_id=engine_id WHERE id=$1", key)
	do("UPDATE work_launches SET state='sealed' WHERE id=$1", key)
	flowRejectDB(t, tx, "23514", "UPDATE work_launches SET state='reserved' WHERE id=$1", key)
	flowRejectDB(t, tx, "23514", "UPDATE work_launches SET engine_id=gen_random_uuid() WHERE id=$1", key)
	do("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", lead)
	var interrupted bool
	require.NoError(t, tx.QueryRow(ctx, "SELECT EXISTS(SELECT FROM work_flow_interrupts WHERE flow_id=$1)", f).Scan(&interrupted))
	require.True(t, interrupted)
	do("UPDATE users SET disabled_at=NULL WHERE id=$1", lead)
	require.NoError(t, tx.QueryRow(ctx, "SELECT EXISTS(SELECT FROM work_flow_interrupts WHERE flow_id=$1)", f).Scan(&interrupted))
	require.True(t, interrupted)
}
