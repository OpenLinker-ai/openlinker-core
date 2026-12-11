package task_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/skill"
	"github.com/OpenLinker-ai/openlinker-core/pkg/task"
)

type catalogSkillRecommender struct {
	inner *skill.Service
}

func (r catalogSkillRecommender) ListAll(ctx context.Context) ([]db.Skill, error) {
	return r.inner.ListAll(ctx)
}

func (r catalogSkillRecommender) RecommendAgentsBySkills(ctx context.Context, skillIDs []string, limit int) ([]task.AgentMatch, error) {
	matches, err := r.inner.RecommendAgentsBySkills(ctx, skillIDs, limit)
	if err != nil {
		return nil, err
	}
	out := make([]task.AgentMatch, len(matches))
	for i := range matches {
		out[i] = task.AgentMatch{AgentID: matches[i].AgentID, MatchCount: matches[i].MatchCount}
	}
	return out, nil
}

type failingLLM struct{}

func (failingLLM) Complete(context.Context, string, string) (string, error) {
	return "", errors.New("503 SERVICE_UNAVAILABLE")
}

type fitFixture struct {
	pool      *pgxpool.Pool
	userID    uuid.UUID
	creatorID uuid.UUID
}

func newFitFixture(t *testing.T) fitFixture {
	t.Helper()
	pool := setupTaskTestDB(t)
	return fitFixture{pool: pool, userID: insertTaskUser(t, pool), creatorID: insertTaskCreator(t, pool)}
}

func (f fitFixture) service(llmClient bool) *task.Service {
	recommender := catalogSkillRecommender{inner: skill.NewService(f.pool)}
	if llmClient {
		return task.NewService(f.pool, failingLLM{}, recommender)
	}
	return task.NewService(f.pool, nil, recommender)
}

func (f fitFixture) healthyAgent(t *testing.T, slug string, skillIDs ...string) uuid.UUID {
	t.Helper()
	agentID := f.unprovenAgent(t, slug, skillIDs...)
	_, err := f.pool.Exec(context.Background(),
		`INSERT INTO agent_availability_snapshots (agent_id, availability_status, last_checked_at)
		 VALUES ($1, 'healthy', NOW())`, agentID)
	require.NoError(t, err)
	return agentID
}

func (f fitFixture) unprovenAgent(t *testing.T, slug string, skillIDs ...string) uuid.UUID {
	t.Helper()
	agentID := insertTaskAgent(t, f.pool, f.creatorID, slug+"-"+uuid.NewString()[:8], "approved")
	insertTaskAgentSkills(t, f.pool, agentID, skillIDs...)
	return agentID
}

func recommendedAgentIDs(resp *task.RecommendResponse) []string {
	ids := make([]string, 0, len(resp.Recommendations))
	for _, rec := range resp.Recommendations {
		ids = append(ids, rec.Agent.ID)
	}
	return ids
}

func templateIDs(items []task.TaskTemplateResponse) []string {
	ids := make([]string, 0, len(items))
	for _, item := range items {
		ids = append(ids, item.ID)
	}
	return ids
}

func TestTemplateTaskSkipsAgentsMatchingOnlyGeneralSkillsAndOffersGeneralAgent(t *testing.T) {
	f := newFitFixture(t)
	viral := f.healthyAgent(t, "viral-breakdown", "content/summarization", "content/structured-data")
	general := f.healthyAgent(t, "codex-general", "ai/agent-orchestration")

	resp, err := f.service(true).Recommend(context.Background(), f.userID, &task.RecommendRequest{
		TemplateID: "support-review",
		Query:      "请复盘这段客服对话，输出问题分类、客户情绪、根因和下一步动作。",
	})
	require.NoError(t, err)

	assert.Equal(t, []string{"content/summarization", "content/structured-data"}, resp.ParsedSkills)
	assert.NotContains(t, recommendedAgentIDs(resp), viral.String())
	require.Equal(t, []string{general.String()}, recommendedAgentIDs(resp))
	assert.Equal(t, "general", resp.Recommendations[0].MatchKind)
	assert.Contains(t, resp.Recommendations[0].Why, "通用")
	assert.Nil(t, resp.NextAction)

	require.NoError(t, f.service(false).Choose(context.Background(), resp.TaskID, f.userID, general))
	detail, err := f.service(false).GetByID(context.Background(), resp.TaskID, f.userID)
	require.NoError(t, err)
	require.Len(t, detail.Recommendations, 1)
	assert.Equal(t, "general", detail.Recommendations[0].MatchKind)
	assert.Contains(t, detail.Recommendations[0].Why, "通用")
}

func TestSpecificSkillMatchOutranksAgentsMatchingMoreGeneralSkills(t *testing.T) {
	f := newFitFixture(t)
	viral := f.healthyAgent(t, "viral-breakdown", "content/summarization", "content/structured-data")
	reviewer := f.healthyAgent(t, "code-reviewer", "dev/code-review")
	general := f.healthyAgent(t, "codex-general", "ai/agent-orchestration")

	resp, err := f.service(false).Recommend(context.Background(), f.userID, &task.RecommendRequest{
		Query:    "请审查这段 diff，指出潜在 bug，并给出摘要",
		SkillIDs: []string{"content/summarization", "content/structured-data", "dev/code-review"},
	})
	require.NoError(t, err)

	ids := recommendedAgentIDs(resp)
	require.Equal(t, []string{reviewer.String()}, ids)
	assert.NotContains(t, ids, viral.String())
	assert.NotContains(t, ids, general.String())
	assert.Equal(t, "skill", resp.Recommendations[0].MatchKind)
	assert.Greater(t, resp.Recommendations[0].MatchScore, float32(0))
}

func TestGeneralOnlyTaskWithoutGeneralAgentKeepsConnectAgentAction(t *testing.T) {
	f := newFitFixture(t)
	f.healthyAgent(t, "viral-breakdown", "content/summarization", "content/structured-data")
	f.unprovenAgent(t, "offline-general", "ai/agent-orchestration")

	resp, err := f.service(false).Recommend(context.Background(), f.userID, &task.RecommendRequest{
		TemplateID: "support-review",
		Query:      "请复盘这段客服对话，输出问题分类、客户情绪、根因和下一步动作。",
	})
	require.NoError(t, err)

	assert.Empty(t, resp.Recommendations)
	require.NotNil(t, resp.NextAction)
	assert.Equal(t, "connect_agent", resp.NextAction.Type)
}

func TestPreferredAgentMatchingOnlyGeneralSkillsStaysRecommended(t *testing.T) {
	f := newFitFixture(t)
	viralSlug := "viral-preferred-" + uuid.NewString()[:8]
	viral := insertTaskAgent(t, f.pool, f.creatorID, viralSlug, "approved")
	insertTaskAgentSkills(t, f.pool, viral, "content/summarization", "content/structured-data")
	_, err := f.pool.Exec(context.Background(),
		`INSERT INTO agent_availability_snapshots (agent_id, availability_status, last_checked_at)
		 VALUES ($1, 'healthy', NOW())`, viral)
	require.NoError(t, err)

	resp, err := f.service(false).Recommend(context.Background(), f.userID, &task.RecommendRequest{
		Query:      "请拆解这篇爆款文章的结构",
		SkillIDs:   []string{"content/summarization"},
		AgentSlugs: []string{viralSlug},
	})
	require.NoError(t, err)

	require.NotEmpty(t, resp.Recommendations)
	assert.Equal(t, viral.String(), resp.Recommendations[0].Agent.ID)
	assert.Equal(t, "skill", resp.Recommendations[0].MatchKind)
}

func TestTaskTemplatesHideWhenNoAgentCanTakeThem(t *testing.T) {
	f := newFitFixture(t)
	f.healthyAgent(t, "viral-breakdown", "content/summarization", "content/structured-data")
	f.healthyAgent(t, "code-reviewer", "dev/code-review")

	templates, err := f.service(false).ListTaskTemplates(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []string{"code-review"}, templateIDs(templates))
}

func TestTaskTemplatesStayWhenGeneralAgentIsAvailable(t *testing.T) {
	f := newFitFixture(t)
	f.healthyAgent(t, "codex-general", "ai/agent-orchestration")

	templates, err := f.service(false).ListTaskTemplates(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []string{"support-review", "code-review", "data-summary", "competitor-pricing", "contract-risk"}, templateIDs(templates))
}

func TestTaskTemplatesEmptyWithoutAnyCallableAgent(t *testing.T) {
	f := newFitFixture(t)
	f.unprovenAgent(t, "offline-general", "ai/agent-orchestration")
	f.unprovenAgent(t, "offline-reviewer", "dev/code-review")

	templates, err := f.service(false).ListTaskTemplates(context.Background())
	require.NoError(t, err)
	assert.Empty(t, templates)
}

func TestGeneralAgentDeclaringBroadSkillStaysGeneralInDetail(t *testing.T) {
	f := newFitFixture(t)
	general := f.healthyAgent(t, "codex-general", "ai/agent-orchestration", "content/summarization")

	resp, err := f.service(false).Recommend(context.Background(), f.userID, &task.RecommendRequest{
		TemplateID: "support-review",
		Query:      "请复盘这段客服对话，输出问题分类、客户情绪、根因和下一步动作。",
	})
	require.NoError(t, err)
	require.Equal(t, []string{general.String()}, recommendedAgentIDs(resp))
	assert.Equal(t, "general", resp.Recommendations[0].MatchKind)

	detail, err := f.service(false).GetByID(context.Background(), resp.TaskID, f.userID)
	require.NoError(t, err)
	require.Len(t, detail.Recommendations, 1)
	assert.Equal(t, "general", detail.Recommendations[0].MatchKind)
	assert.Equal(t, float32(0), detail.Recommendations[0].MatchScore)
	assert.Empty(t, detail.Recommendations[0].MatchedSkills)
}

func TestPendingExplicitSkillKeepsConnectAgentEvenWithGeneralAgent(t *testing.T) {
	f := newFitFixture(t)
	f.healthyAgent(t, "codex-general", "ai/agent-orchestration")

	resp, err := f.service(false).Recommend(context.Background(), f.userID, &task.RecommendRequest{
		Query:    "I need an Agent for a missing capability",
		SkillIDs: []string{"ai/custom-capability"},
	})
	require.NoError(t, err)
	assert.Empty(t, resp.Recommendations)
	require.NotNil(t, resp.NextAction)
	assert.Equal(t, "connect_agent", resp.NextAction.Type)
	assert.Equal(t, "no_public_agent", resp.NextAction.ReasonCode)
}

func TestAgentMatchingMoreRequestedSkillsRanksFirst(t *testing.T) {
	f := newFitFixture(t)
	full := f.healthyAgent(t, "sql-and-analysis", "data/sql-query", "data/analysis")
	sqlOnly := f.healthyAgent(t, "sql-only", "data/sql-query")
	busy := make([]uuid.UUID, 0, 3)
	for i := 0; i < 3; i++ {
		busy = append(busy, f.healthyAgent(t, "sql-busy", "data/sql-query"))
	}
	_, err := f.pool.Exec(context.Background(), `UPDATE agents SET total_calls = 50 WHERE id = ANY($1)`, append(busy, sqlOnly))
	require.NoError(t, err)

	resp, err := f.service(false).Recommend(context.Background(), f.userID, &task.RecommendRequest{
		Query:    "请帮我做 SQL 查询和数据分析",
		SkillIDs: []string{"data/sql-query", "data/analysis"},
	})
	require.NoError(t, err)
	require.Len(t, resp.Recommendations, 3)
	assert.Equal(t, full.String(), resp.Recommendations[0].Agent.ID)
	for _, rec := range resp.Recommendations[1:] {
		assert.Less(t, rec.MatchScore, resp.Recommendations[0].MatchScore)
	}
}
