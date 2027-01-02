package collaboration

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

func FlowQuestionAtLimitForTest(t *testing.T, pool *pgxpool.Pool, itemID, flowID, member string, input M) time.Time {
	t.Helper()
	cfg, err := config.Load()
	require.NoError(t, err)
	tx, err := pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	c := &command{ctx: t.Context(), pool: pool, tx: tx, cfg: cfg, realm: "work", kind: "flow.question"}
	require.NoError(t, c.loadMode(" FOR SHARE", false))
	i, err := c.item(itemID)
	require.NoError(t, err)
	f, allowed, err := flowForItem(c, i, flowID)
	require.NoError(t, err)
	require.True(t, allowed)
	s := f.current()
	require.Equal(t, int64(2), s.Ordinal)
	require.Nil(t, s.Gate)
	require.NoError(t, c.resample())
	end := c.now.Add(2 * time.Second)
	question, evidence, upstream := str(input, "question"), str(input, "evidence"), f.Stages[0].Generation
	g := &flowGate{ID: id(), Stage: s.ID, Round: 1, Version: 1, Revision: f.Revision, Upstream: &upstream, Answer: str(input, "answer_term"), Member: member,
		Question: &question, Evidence: &evidence, Options: list(input, "options"), Status: "pending", Created: end.Add(-48 * time.Hour), AnswerBy: &end}
	require.NoError(t, flowStoreGate(c, i, f, s, g))
	require.NoError(t, flowUpdate(c, f, "waiting_decision"))
	require.NoError(t, tx.Commit(c.ctx))
	return end
}

func FlowUnmappedLaunchForTest(t *testing.T, pool *pgxpool.Pool, flowID string, valid bool) string {
	t.Helper()
	cfg, err := config.Load()
	require.NoError(t, err)
	tx, err := pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	c := &command{ctx: t.Context(), pool: pool, tx: tx, cfg: cfg}
	require.NoError(t, c.loadMode(" FOR SHARE", false))
	f, err := flowLoad(c, flowID)
	require.NoError(t, err)
	s := f.current()
	g := s.Gate
	ref := c.digest("flow.input", []any{g.Binding, *g.Choice, flowSelection(g, *g.Choice)})
	if !valid {
		ref = c.digest("flow.input", []any{g.Binding, *g.Choice, M{"other": "new"}})
	}
	_, err = tx.Exec(c.ctx, "UPDATE work_gates SET status='consumed',version=version+1,consumed_at=clock_timestamp() WHERE id=$1", g.ID)
	require.NoError(t, err)
	_, err = tx.Exec(c.ctx, "UPDATE work_launches SET state='unknown',input_ref=$2,gate_id=$3 WHERE id=$1", s.Launch.ID, ref, g.ID)
	require.NoError(t, err)
	require.NoError(t, flowStageStatus(c, s, "unknown"))
	require.NoError(t, flowUpdate(c, f, "reconciling"))
	require.NoError(t, tx.Commit(c.ctx))
	return s.Launch.Key
}
