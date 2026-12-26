package task

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog/log"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/llm"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runoutput"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

const (
	maxTaskSkillRefs        = 5
	maxTaskMCPTools         = 5
	maxTaskAgentRefs        = 5
	maxTaskRecommendations  = 3
	recommendCandidateLimit = 10
	templateAvailabilityTTL = time.Minute
	skillCatalogTTL         = 5 * time.Minute
	taskVisibilityPrivate   = "private"
	generalAgentSkillID     = "ai/agent-orchestration"
	generalAgentWhy         = "没有专门匹配的 Agent，这个通用 Agent 可以直接处理该任务"
	matchKindSkill          = "skill"
	matchKindGeneral        = "general"
)

var broadSkillIDs = map[string]struct{}{
	"content/summarization":   {},
	"content/structured-data": {},
	"data/analysis":           {},
}

var explicitSkillIDPattern = regexp.MustCompile(`^[a-z][a-z0-9]*(?:[/_-][a-z0-9]+)*$`)

var mcpToolCatalog = []MCPToolRef{
	{Name: "create_task", Description: "创建私有任务，解析 Skill 和 MCP 引用并返回 Agent 推荐"},
	{Name: "search_agents", Description: "按关键词或标签查找 Agent"},
	{Name: "get_agent", Description: "读取 Agent 详情、能力声明和示例"},
	{Name: "run_agent", Description: "调用 Agent 并保存运行记录"},
	{Name: "start_agent_run", Description: "异步启动 Agent 调用并立即返回运行记录"},
	{Name: "get_run", Description: "查询运行状态和结果"},
	{Name: "list_run_events", Description: "查询运行事件、保留边界和完成状态"},
	{Name: "list_run_artifacts", Description: "查询运行产生的持久化产物"},
	{Name: "cancel_run", Description: "取消仍在执行的运行"},
}

// AgentMatch skill 模块返回给推荐器的最小信息。
//
// 本模块独立定义同名结构是为避免 internal/task 与 internal/skill 的潜在循环依赖，
// 调用方（main.go）需把 internal/skill 的实现适配到 SkillRecommender 接口。
type AgentMatch struct {
	AgentID    uuid.UUID
	MatchCount int32
}

// SkillRecommender skill 模块对外暴露给本模块的能力。由 internal/skill.Service 实现。
//
//	ListAll                     — 启动时取全部 skill catalog（用于 LLM prompt + 规则匹配）
//	RecommendAgentsBySkills     — 给定 skill_id 列表，返回命中数量最多的 Agent
type SkillRecommender interface {
	ListAll(ctx context.Context) ([]db.Skill, error)
	RecommendAgentsBySkills(ctx context.Context, skillIDs []string, limit int) ([]AgentMatch, error)
}

// RuntimeStarter 是任务直接运行 Agent 时需要的最小 runtime 能力。
type RuntimeStarter interface {
	StartRun(ctx context.Context, userID uuid.UUID, req *runtime.RunRequest, source string) (*runtime.RunResponse, error)
}

// Service 任务驱动 A 形态业务逻辑。
//
// allSkills 在 NewService 时预热，并按 TTL 刷新，避免运营更新长期滞后。
type Service struct {
	pool              *pgxpool.Pool
	queries           *db.Queries
	llm               llm.Client
	skillSvc          SkillRecommender
	runner            RuntimeStarter
	allSkills         []db.Skill
	allSkillsLoadedAt time.Time

	templateMu       sync.Mutex
	templateIDs      map[string]struct{}
	templateLoadedAt time.Time
}

// NewService 构造 Service，并立即预热 skill catalog。
//
// 任何启动期失败（skillSvc.ListAll 出错）记 warn 但仍返回 Service —— 后续 Recommend
// 调用会重新尝试加载，避免启动顺序耦合。
func NewService(pool *pgxpool.Pool, llmClient llm.Client, skillSvc SkillRecommender) *Service {
	s := &Service{
		pool:     pool,
		queries:  db.New(pool),
		llm:      llmClient,
		skillSvc: skillSvc,
	}
	if pool == nil || skillSvc == nil {
		log.Warn().Msg("task.NewService: skip skill warmup without database or skill recommender")
		return s
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	skills, err := skillSvc.ListAll(ctx)
	if err != nil {
		log.Warn().Err(err).Msg("task.NewService: warmup ListAll failed")
		return s
	}
	s.allSkills = skills
	s.allSkillsLoadedAt = time.Now()
	log.Info().Int("skill_count", len(skills)).Bool("llm_enabled", llmClient != nil).
		Msg("task service ready")
	return s
}

// SetRunStarter 注入 runtime.Service，使任务详情可以直接启动一次 Agent run。
func (s *Service) SetRunStarter(runner RuntimeStarter) {
	s.runner = runner
}

func (s *Service) skills(ctx context.Context) ([]db.Skill, error) {
	now := time.Now()
	if len(s.allSkills) > 0 && (s.allSkillsLoadedAt.IsZero() || now.Sub(s.allSkillsLoadedAt) < skillCatalogTTL) {
		return s.allSkills, nil
	}
	if s.skillSvc == nil {
		if len(s.allSkills) > 0 {
			return s.allSkills, nil
		}
		return nil, httpx.Internal("加载 skill 列表失败")
	}
	skills, err := s.skillSvc.ListAll(ctx)
	if err != nil {
		if len(s.allSkills) > 0 {
			log.Warn().Err(err).Msg("task.skills: ListAll stale fallback")
			return s.allSkills, nil
		}
		log.Error().Err(err).Msg("task.skills: ListAll")
		return nil, httpx.Internal("加载 skill 列表失败")
	}
	s.allSkills = skills
	s.allSkillsLoadedAt = now
	return skills, nil
}

// Recommend 主流程：解析 → 推荐 → 回填 → 持久化。
func (s *Service) Recommend(ctx context.Context, userID uuid.UUID, req *RecommendRequest) (*RecommendResponse, error) {
	if req == nil {
		return nil, httpx.Unprocessable("请求体不能为空")
	}
	query := strings.TrimSpace(req.Query)
	if err := validateRecommendQuery(query); err != nil {
		return nil, err
	}

	tmpl, err := s.taskTemplateByID(ctx, req.TemplateID)
	if err != nil {
		return nil, err
	}

	// 0. 兜底刷新 catalog（启动时 warmup 失败的场景）
	skills, err := s.skills(ctx)
	if err != nil {
		return nil, err
	}
	skillByID := skillCatalogByID(skills)

	explicitSkills, err := normalizeExplicitSkillIDs(req.SkillIDs, skillByID)
	if err != nil {
		return nil, err
	}
	explicitSkills = mergeTemplateSkillIDs(tmpl, explicitSkills)
	mcpTools, err := normalizeMCPTools(req.MCPTools)
	if err != nil {
		return nil, err
	}
	mcpTools = mergeTemplateMCPTools(tmpl, mcpTools)
	preferredSlugs, err := normalizePreferredAgentSlugs(req.AgentSlugs)
	if err != nil {
		return nil, err
	}

	// 1. 解析 skill：优先 LLM；失败/未配置 → 规则
	var parsed []string
	if s.llm != nil {
		out, err := llmParse(ctx, s.llm, query, skills)
		if err != nil {
			log.Warn().Err(err).Str("query", query).Bool("template", tmpl != nil).Msg("task.Recommend: llmParse failed")
		} else {
			parsed = out
		}
	}
	if len(parsed) == 0 && tmpl == nil {
		parsed = ruleParse(query, skills)
	}
	parsed = mergeSkillIDs(explicitSkills, parsed, maxTaskSkillRefs)
	recommendSkillIDs := parsed
	pendingExplicit := hasPendingExplicitSkillID(explicitSkills, skillByID)
	if pendingExplicit {
		recommendSkillIDs = explicitSkills
	}

	resp := &RecommendResponse{
		Visibility:      taskVisibilityPrivate,
		ParsedSkills:    parsed,
		ParsedSkillRefs: skillRefsForIDs(parsed, skillByID),
		MCPTools:        append([]string{}, mcpTools...),
		MCPToolRefs:     mcpToolRefsForNames(mcpTools),
		Recommendations: []Recommendation{},
	}

	reasonCode, reason := "skill_not_identified", "暂未识别到明确的 Skill，任务已保存且仅自己可见"
	recs := []Recommendation{}
	if len(recommendSkillIDs) > 0 {
		recs, reasonCode, reason, err = s.skillRecommendations(ctx, recommendSkillIDs, preferredSlugs)
		if err != nil {
			return nil, err
		}
	}
	if len(recs) == 0 && !pendingExplicit {
		recs, err = s.generalAgentRecommendations(ctx)
		if err != nil {
			return nil, err
		}
	}

	storedIDs := make([]uuid.UUID, 0, len(recs))
	for i := range recs {
		id, _ := uuid.Parse(recs[i].Agent.ID)
		storedIDs = append(storedIDs, id)
	}
	taskID, err := s.persist(ctx, userID, query, parsed, mcpTools, storedIDs)
	if err != nil {
		return nil, err
	}
	resp.TaskID = taskID
	resp.Recommendations = recs
	if len(recs) == 0 {
		resp.NextAction = nextActionForNeedsAgent(query, parsed, reasonCode, reason)
	}
	return resp, nil
}

func (s *Service) skillRecommendations(ctx context.Context, recommendSkillIDs, preferredSlugs []string) ([]Recommendation, string, string, error) {
	if s.skillSvc == nil {
		return []Recommendation{}, "no_public_agent", "已识别 Skill，但当前市场没有可直接调用的匹配 Agent", nil
	}
	var matches []AgentMatch
	if specific := specificSkillIDs(recommendSkillIDs); len(specific) > 0 {
		var err error
		matches, err = s.skillSvc.RecommendAgentsBySkills(ctx, specific, recommendCandidateLimit)
		if err != nil {
			log.Error().Err(err).Strs("skills", specific).Msg("task.Recommend: RecommendAgentsBySkills")
			return nil, "", "", httpx.Internal("推荐 Agent 失败")
		}
	}

	preferredAgentIDs, err := s.preferredAgentIDsBySlug(ctx, preferredSlugs)
	if err != nil {
		return nil, "", "", err
	}
	orderedAgentIDs := mergePreferredAndMatchedAgentIDs(preferredAgentIDs, matches, recommendCandidateLimit)
	if len(orderedAgentIDs) == 0 {
		return []Recommendation{}, "no_public_agent", "已识别 Skill，但当前市场没有可直接调用的匹配 Agent", nil
	}

	rows, err := s.queries.GetAgentsByIDs(ctx, orderedAgentIDs)
	if err != nil {
		log.Error().Err(err).Msg("task.Recommend: GetAgentsByIDs")
		return nil, "", "", httpx.Internal("加载 Agent 详情失败")
	}
	byID := make(map[uuid.UUID]*db.GetAgentsByIDsRow, len(rows))
	for i := range rows {
		byID[rows[i].ID] = &rows[i]
	}

	preferred := make(map[uuid.UUID]struct{}, len(preferredAgentIDs))
	for _, id := range preferredAgentIDs {
		preferred[id] = struct{}{}
	}
	parsedCount := float32(len(recommendSkillIDs))
	recs := make([]Recommendation, 0, len(orderedAgentIDs))
	preferredCount := 0
	for _, agentID := range orderedAgentIDs {
		row, ok := byID[agentID]
		if !ok {
			continue
		}
		matchedSkills, err := s.matchedSkillRefs(ctx, agentID, recommendSkillIDs)
		if err != nil {
			log.Error().Err(err).Str("agent_id", agentID.String()).Msg("task.Recommend: ListAgentSkills")
			return nil, "", "", httpx.Internal("加载 Agent Skill 详情失败")
		}
		if len(matchedSkills) == 0 {
			continue
		}
		score := float32(len(matchedSkills)) / parsedCount
		if score > 1 {
			score = 1
		}
		if _, ok := preferred[agentID]; ok {
			preferredCount++
		}
		recs = append(recs, Recommendation{
			Agent:         toAgentSummary(row),
			MatchScore:    score,
			Why:           buildWhy(matchedSkills),
			MatchedSkills: matchedSkills,
			MatchKind:     matchKindSkill,
		})
	}
	if len(recs) == 0 {
		return recs, "candidates_unavailable", "候选 Agent 当前不可调用或已不可用", nil
	}
	matched := recs[preferredCount:]
	sort.SliceStable(matched, func(i, j int) bool { return matched[i].MatchScore > matched[j].MatchScore })
	if len(recs) > maxTaskRecommendations {
		recs = recs[:maxTaskRecommendations]
	}
	return recs, "", "", nil
}

func (s *Service) generalAgentRecommendations(ctx context.Context) ([]Recommendation, error) {
	if s.skillSvc == nil {
		return []Recommendation{}, nil
	}
	matches, err := s.skillSvc.RecommendAgentsBySkills(ctx, []string{generalAgentSkillID}, maxTaskRecommendations)
	if err != nil {
		log.Error().Err(err).Msg("task.Recommend: general RecommendAgentsBySkills")
		return nil, httpx.Internal("推荐 Agent 失败")
	}
	if len(matches) == 0 {
		return []Recommendation{}, nil
	}
	ids := mergePreferredAndMatchedAgentIDs(nil, matches, maxTaskRecommendations)
	rows, err := s.queries.GetAgentsByIDs(ctx, ids)
	if err != nil {
		log.Error().Err(err).Msg("task.Recommend: general GetAgentsByIDs")
		return nil, httpx.Internal("加载 Agent 详情失败")
	}
	byID := make(map[uuid.UUID]*db.GetAgentsByIDsRow, len(rows))
	for i := range rows {
		byID[rows[i].ID] = &rows[i]
	}
	recs := make([]Recommendation, 0, len(ids))
	for _, id := range ids {
		row, ok := byID[id]
		if !ok {
			continue
		}
		recs = append(recs, generalAgentRecommendation(row))
	}
	return recs, nil
}

func generalAgentRecommendation(row *db.GetAgentsByIDsRow) Recommendation {
	return Recommendation{
		Agent:         toAgentSummary(row),
		Why:           generalAgentWhy,
		MatchedSkills: []SkillRef{},
		MatchKind:     matchKindGeneral,
	}
}

func hasSpecificSkillRef(refs []SkillRef) bool {
	for _, ref := range refs {
		if _, broad := broadSkillIDs[ref.ID]; !broad {
			return true
		}
	}
	return false
}

func specificSkillIDs(ids []string) []string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if _, broad := broadSkillIDs[id]; !broad {
			out = append(out, id)
		}
	}
	return out
}

func (s *Service) hasCallableAgent(ctx context.Context, skillIDs []string) (bool, error) {
	if len(skillIDs) == 0 || s.skillSvc == nil {
		return false, nil
	}
	matches, err := s.skillSvc.RecommendAgentsBySkills(ctx, skillIDs, 1)
	if err != nil {
		log.Error().Err(err).Strs("skills", skillIDs).Msg("task.hasCallableAgent: RecommendAgentsBySkills")
		return false, httpx.Internal("加载任务模板失败")
	}
	return len(matches) > 0, nil
}

// Choose 用户在推荐里选定一个 Agent。校验：
//
//   - task_id 必须属于该 user（否则 404，不暴露存在性）
//   - agent_id 必须出现在 recommended_agent_ids 里（否则 400）
func (s *Service) Choose(ctx context.Context, taskID, userID, agentID uuid.UUID) error {
	t, err := s.queries.GetTaskQuery(ctx, taskID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return httpx.NotFound("任务不存在")
		}
		log.Error().Err(err).Str("task_id", taskID.String()).Msg("task.Choose: GetTaskQuery")
		return httpx.Internal("查询任务失败")
	}
	if t.UserID != userID {
		return httpx.NotFound("任务不存在")
	}

	in := false
	for _, id := range t.RecommendedAgentIDs {
		if id == agentID {
			in = true
			break
		}
	}
	if !in {
		return httpx.BadRequest("agent_id 不在推荐列表里")
	}

	if _, err := s.queries.MarkTaskQueryChosen(ctx, db.MarkTaskQueryChosenParams{
		ID:            taskID,
		UserID:        userID,
		ChosenAgentID: agentID,
	}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return httpx.NotFound("任务不存在")
		}
		log.Error().Err(err).Str("task_id", taskID.String()).Msg("task.Choose: MarkTaskQueryChosen")
		return httpx.Internal("更新任务失败")
	}
	return nil
}

// RunTask 从私有任务详情启动一次运行。任务必须属于调用者，且 Agent
// 必须先从推荐结果中选定；运行结果由 Run 资源本身承载。
func (s *Service) RunTask(ctx context.Context, taskID, userID uuid.UUID, req *RunTaskRequest) (*RunTaskResponse, error) {
	if s.runner == nil {
		return nil, httpx.Internal("任务运行服务未配置")
	}
	if req == nil {
		return nil, httpx.Unprocessable("请求体不能为空")
	}
	if req.AgentID == uuid.Nil {
		return nil, httpx.Unprocessable("agent_id 不能为空")
	}
	if _, err := runtime.HashIdempotencyKey(req.IdempotencyKey); err != nil {
		class, _ := runtime.IdempotencyErrorClassOf(err)
		return nil, httpx.NewError(http.StatusUnprocessableEntity, httpx.ErrorCode(class), err.Error())
	}
	t, err := s.queries.GetTaskQuery(ctx, taskID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, httpx.NotFound("任务不存在")
	}
	if err != nil {
		log.Error().Err(err).Str("task_id", taskID.String()).Msg("task.RunTask: GetTaskQuery")
		return nil, httpx.Internal("查询任务失败")
	}
	if t.UserID != userID {
		return nil, httpx.NotFound("任务不存在")
	}
	if t.ChosenAgentID != nil {
		if *t.ChosenAgentID != req.AgentID {
			return nil, httpx.Conflict("只能运行任务中已选择的 Agent")
		}
	} else {
		return nil, httpx.Conflict("请先选择 Agent")
	}

	input := req.Input
	if input == nil {
		input = map[string]interface{}{"text": t.Query}
	}
	metadata := map[string]interface{}{
		"task_id": taskID.String(),
		"source":  "task",
	}
	if usedTools := taskRunUsedMCPTools(t.MCPTools); len(usedTools) > 0 {
		metadata["used_mcp_tools"] = usedTools
	}

	resp, err := s.runner.StartRun(ctx, userID, &runtime.RunRequest{
		AgentID:          req.AgentID.String(),
		Input:            input,
		Metadata:         metadata,
		IdempotencyKey:   req.IdempotencyKey,
		CreationProtocol: "task",
		CreationMethod:   "run",
	}, "web")
	if err != nil {
		return nil, err
	}
	return &RunTaskResponse{
		TaskID: taskID.String(),
		Status: taskStatus(&t),
		Run:    resp,
	}, nil
}

// ListMine 用户最近 limit 条任务历史（默认上限 20）。
func (s *Service) ListMine(ctx context.Context, userID uuid.UUID, limit int32) ([]HistoryItem, error) {
	if limit <= 0 || limit > 20 {
		limit = 20
	}
	resp, err := s.ListMinePage(ctx, userID, "", "", "created_desc", 1, limit)
	if err != nil {
		return nil, err
	}
	return resp.Items, nil
}

// ListMinePage returns task history with server-side search, filters, sorting, and pagination.
func (s *Service) ListMinePage(ctx context.Context, userID uuid.UUID, query, status, sort string, page, size int32) (*HistoryListResponse, error) {
	page, size = normalizeTaskHistoryPage(page, size)
	query = normalizeTaskHistoryQuery(query)
	status = normalizeTaskHistoryStatus(status)
	sort = normalizeTaskHistorySort(sort)
	offset := (page - 1) * size

	rows, err := s.queries.ListTaskQueriesByUser(ctx, db.ListTaskQueriesByUserParams{
		UserID: userID,
		Query:  query,
		Status: status,
		Sort:   sort,
		Limit:  size,
		Offset: offset,
	})
	if err != nil {
		log.Error().Err(err).Str("user_id", userID.String()).Msg("task.ListMine: query")
		return nil, httpx.Internal("查询任务历史失败")
	}
	total, err := s.queries.CountTaskQueriesByUser(ctx, db.CountTaskQueriesByUserParams{
		UserID: userID,
		Query:  query,
		Status: status,
	})
	if err != nil {
		log.Error().Err(err).Str("user_id", userID.String()).Msg("task.ListMine: count")
		return nil, httpx.Internal("查询任务历史失败")
	}
	redacted, err := s.projectCompletionSummaries(ctx, userID, rows)
	if err != nil {
		return nil, err
	}
	out := make([]HistoryItem, 0, len(rows))
	for i := range rows {
		item := toHistoryItem(&rows[i])
		item.CompletionSummaryRedacted = redacted[rows[i].ID]
		out = append(out, item)
	}
	return &HistoryListResponse{
		Items:        out,
		Total:        total,
		Page:         page,
		Size:         size,
		Query:        query,
		Sort:         sort,
		StatusFilter: status,
	}, nil
}

func normalizeTaskHistoryPage(page, size int32) (int32, int32) {
	if page < 1 {
		page = 1
	}
	if size < 1 {
		size = 20
	}
	if size > 50 {
		size = 50
	}
	return page, size
}

func validateRecommendQuery(query string) error {
	if n := utf8.RuneCountInString(strings.TrimSpace(query)); n < 4 || n > 500 {
		return httpx.Unprocessable("query 长度需在 4-500 字符之间")
	}
	return nil
}

func normalizeTaskHistoryQuery(query string) string {
	query = strings.TrimSpace(query)
	if len([]rune(query)) > 200 {
		query = string([]rune(query)[:200])
	}
	return query
}

func normalizeTaskHistoryStatus(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "completed", "matched", "needs_agent", "open":
		return strings.ToLower(strings.TrimSpace(status))
	default:
		return ""
	}
}

func normalizeTaskHistorySort(sort string) string {
	switch strings.ToLower(strings.TrimSpace(sort)) {
	case "created_asc":
		return "created_asc"
	default:
		return "created_desc"
	}
}

// GetByID 取单个任务 + 回填推荐卡。用于冷链接（sessionStorage 缓存丢失）。
//
// 权限：task 必须属于该 user，否则 404。
// recommendations 按 recommended_agent_ids 顺序回填，跳过已下架/找不到的 agent。
// parsed_skills 用于生成 Why 文案，保持与 Recommend 一致。
func (s *Service) GetByID(ctx context.Context, taskID, userID uuid.UUID) (*DetailResponse, error) {
	t, err := s.queries.GetTaskQuery(ctx, taskID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.NotFound("任务不存在")
		}
		log.Error().Err(err).Str("task_id", taskID.String()).Msg("task.GetByID: GetTaskQuery")
		return nil, httpx.Internal("查询任务失败")
	}
	if t.UserID != userID {
		return nil, httpx.NotFound("任务不存在")
	}

	rows := []db.TaskQuery{t}
	redacted, err := s.projectCompletionSummaries(ctx, userID, rows)
	if err != nil {
		return nil, err
	}
	detail, err := s.detailFromTask(ctx, &rows[0])
	if err != nil {
		return nil, err
	}
	detail.CompletionSummaryRedacted = redacted[t.ID]
	return detail, nil
}

// projectCompletionSummaries 就地替换要返回给 viewerID 的摘要，返回内容有变化的任务。查询失败时不返回原文。
func (s *Service) projectCompletionSummaries(ctx context.Context, viewerID uuid.UUID, rows []db.TaskQuery) (map[uuid.UUID]bool, error) {
	runIDs := make([]uuid.UUID, 0, len(rows))
	for i := range rows {
		if rows[i].CompletionSummary != nil && rows[i].CompletionRunID != nil {
			runIDs = append(runIDs, *rows[i].CompletionRunID)
		}
	}
	if len(runIDs) == 0 {
		return nil, nil
	}
	sources, err := s.queries.ListTaskCompletionSources(ctx, runIDs)
	if err != nil {
		log.Error().Err(err).Str("viewer_id", viewerID.String()).Msg("task.projectCompletionSummaries")
		return nil, httpx.Internal("查询任务失败")
	}
	byRun := make(map[uuid.UUID]*runoutput.CompletionSource, len(sources))
	for _, source := range sources {
		byRun[source.RunID] = &runoutput.CompletionSource{
			Output: source.Output, CreatorID: source.CreatorID, EndpointToken: source.EndpointAuthHeader,
		}
	}
	redacted := make(map[uuid.UUID]bool, len(rows))
	for i := range rows {
		if rows[i].CompletionSummary == nil || rows[i].CompletionRunID == nil {
			continue
		}
		summary, changed := runoutput.ProjectCompletionSummary(viewerID, *rows[i].CompletionSummary, byRun[*rows[i].CompletionRunID])
		rows[i].CompletionSummary = &summary
		redacted[rows[i].ID] = changed
	}
	return redacted, nil
}

func (s *Service) detailFromTask(ctx context.Context, t *db.TaskQuery) (*DetailResponse, error) {
	resp := &DetailResponse{
		ID:           t.ID.String(),
		Query:        t.Query,
		Visibility:   taskVisibilityPrivate,
		ParsedSkills: append([]string{}, t.ParsedSkills...),
		MCPTools:     append([]string{}, t.MCPTools...),
		MCPToolRefs:  mcpToolRefsForNames(t.MCPTools),
		Status:       taskStatus(t),
		CreatedAt:    t.CreatedAt.UTC().Format(time.RFC3339),

		Recommendations: []Recommendation{},
	}
	if t.ChosenAgentID != nil {
		s := t.ChosenAgentID.String()
		resp.ChosenAgentID = &s
	}
	if t.ChosenAt != nil {
		ts := t.ChosenAt.UTC().Format(time.RFC3339)
		resp.ChosenAt = &ts
	}
	attachPrivateTaskCompletion(t, &resp.CompletionRunID, &resp.CompletedAt, &resp.CompletionSummary)
	// 用 catalog 回填 Why 文案（与 Recommend 一致）
	skills, err := s.skills(ctx)
	if err != nil {
		log.Warn().Err(err).Msg("task.detailFromTask: skills")
	}
	skillByID := skillCatalogByID(skills)
	resp.ParsedSkillRefs = skillRefsForIDs(t.ParsedSkills, skillByID)

	if len(t.RecommendedAgentIDs) == 0 {
		resp.NextAction = nextActionForNeedsAgent(t.Query, t.ParsedSkills, "no_recommendable_agent", "当前任务没有可直接调用的匹配 Agent")
		return resp, nil
	}

	rows, err := s.queries.GetAgentsByIDs(ctx, t.RecommendedAgentIDs)
	if err != nil {
		log.Error().Err(err).Msg("task.GetByID: GetAgentsByIDs")
		return nil, httpx.Internal("加载 Agent 详情失败")
	}
	byID := make(map[uuid.UUID]*db.GetAgentsByIDsRow, len(rows))
	for i := range rows {
		byID[rows[i].ID] = &rows[i]
	}
	parsedCount := float32(len(t.ParsedSkills))
	if parsedCount == 0 {
		parsedCount = 1
	}
	for _, aid := range t.RecommendedAgentIDs {
		row, ok := byID[aid]
		if !ok {
			continue
		}
		matchedSkills, err := s.matchedSkillRefs(ctx, aid, t.ParsedSkills)
		if err != nil {
			log.Error().Err(err).Str("agent_id", aid.String()).Msg("task.GetByID: ListAgentSkills")
			return nil, httpx.Internal("加载 Agent Skill 详情失败")
		}
		if !hasSpecificSkillRef(matchedSkills) {
			general, err := s.matchedSkillRefs(ctx, aid, []string{generalAgentSkillID})
			if err != nil {
				log.Error().Err(err).Str("agent_id", aid.String()).Msg("task.GetByID: ListAgentSkills")
				return nil, httpx.Internal("加载 Agent Skill 详情失败")
			}
			if len(general) > 0 {
				resp.Recommendations = append(resp.Recommendations, generalAgentRecommendation(row))
				continue
			}
		}
		score := float32(len(matchedSkills)) / parsedCount
		if score > 1 {
			score = 1
		}
		resp.Recommendations = append(resp.Recommendations, Recommendation{
			Agent:         toAgentSummary(row),
			MatchScore:    score,
			Why:           buildWhy(matchedSkills),
			MatchedSkills: matchedSkills,
			MatchKind:     matchKindSkill,
		})
	}
	if len(resp.Recommendations) == 0 {
		resp.NextAction = nextActionForNeedsAgent(t.Query, t.ParsedSkills, "historical_candidates_unavailable", "历史候选 Agent 当前不可调用")
	}
	return resp, nil
}

// persist 写入 task_queries 并返回 id；recommended 为 nil 时存空数组。
func (s *Service) persist(ctx context.Context, userID uuid.UUID, query string, parsed []string, mcpTools []string, recommended []uuid.UUID) (uuid.UUID, error) {
	if recommended == nil {
		recommended = []uuid.UUID{}
	}
	if parsed == nil {
		parsed = []string{}
	}
	if mcpTools == nil {
		mcpTools = []string{}
	}
	t, err := s.queries.CreateTaskQuery(ctx, db.CreateTaskQueryParams{
		UserID:              userID,
		Query:               query,
		ParsedSkills:        parsed,
		MCPTools:            mcpTools,
		RecommendedAgentIDs: recommended,
	})
	if err != nil {
		log.Error().Err(err).Str("user_id", userID.String()).Msg("task.persist: CreateTaskQuery")
		return uuid.Nil, httpx.Internal("保存任务记录失败")
	}
	return t.ID, nil
}

// buildWhy 只根据当前 Agent 实际命中的 Skill 生成说明。
func buildWhy(matchedSkills []SkillRef) string {
	parts := make([]string, 0, len(matchedSkills))
	for _, skill := range matchedSkills {
		name := strings.TrimSpace(skill.Name)
		if name == "" {
			name = skill.ID
		}
		parts = append(parts, name)
	}
	if len(parts) == 0 {
		return ""
	}
	return "匹配 " + strings.Join(parts, " + ")
}

func skillCatalogByID(skills []db.Skill) map[string]db.Skill {
	out := make(map[string]db.Skill, len(skills))
	for i := range skills {
		out[skills[i].ID] = skills[i]
	}
	return out
}

func normalizeExplicitSkillIDs(ids []string, byID map[string]db.Skill) ([]string, error) {
	if len(ids) > maxTaskSkillRefs {
		return nil, httpx.Unprocessable("skill_ids 最多关联 5 个")
	}
	out := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, raw := range ids {
		id := strings.TrimSpace(raw)
		if id == "" {
			return nil, httpx.Unprocessable("skill_ids 不能包含空值")
		}
		if _, ok := seen[id]; ok {
			continue
		}
		if _, ok := byID[id]; !ok {
			if !explicitSkillIDPattern.MatchString(id) {
				return nil, httpx.Unprocessable("未知 Skill: " + id)
			}
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out, nil
}

func hasPendingExplicitSkillID(ids []string, byID map[string]db.Skill) bool {
	for _, id := range ids {
		if _, ok := byID[id]; !ok {
			return true
		}
	}
	return false
}

func mergeSkillIDs(explicit []string, parsed []string, max int) []string {
	if max <= 0 {
		return []string{}
	}
	out := make([]string, 0, max)
	seen := make(map[string]struct{}, max)
	add := func(id string) {
		if len(out) >= max {
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	for _, id := range explicit {
		add(id)
	}
	for _, id := range parsed {
		add(id)
	}
	return out
}

func normalizeMCPTools(names []string) ([]string, error) {
	if len(names) > maxTaskMCPTools {
		return nil, httpx.Unprocessable("mcp_tools 最多关联 5 个")
	}
	byName := mcpToolCatalogByName()
	out := make([]string, 0, len(names))
	seen := make(map[string]struct{}, len(names))
	for _, raw := range names {
		name := strings.TrimSpace(raw)
		if name == "" {
			return nil, httpx.Unprocessable("mcp_tools 不能包含空值")
		}
		if _, ok := seen[name]; ok {
			continue
		}
		if _, ok := byName[name]; !ok {
			return nil, httpx.Unprocessable("未知 MCP 工具: " + name)
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	return out, nil
}

func normalizePreferredAgentSlugs(slugs []string) ([]string, error) {
	if len(slugs) > maxTaskAgentRefs {
		return nil, httpx.Unprocessable("agent_slugs 最多关联 5 个")
	}
	out := make([]string, 0, len(slugs))
	seen := make(map[string]struct{}, len(slugs))
	for _, raw := range slugs {
		slug := strings.TrimSpace(raw)
		if slug == "" {
			return nil, httpx.Unprocessable("agent_slugs 不能包含空值")
		}
		if len(slug) > 120 {
			return nil, httpx.Unprocessable("agent_slugs 单项不能超过 120 字符")
		}
		if _, ok := seen[slug]; ok {
			continue
		}
		seen[slug] = struct{}{}
		out = append(out, slug)
	}
	return out, nil
}

func (s *Service) preferredAgentIDsBySlug(ctx context.Context, slugs []string) ([]uuid.UUID, error) {
	if len(slugs) == 0 || s.queries == nil {
		return []uuid.UUID{}, nil
	}
	out := make([]uuid.UUID, 0, len(slugs))
	seen := make(map[uuid.UUID]struct{}, len(slugs))
	for _, slug := range slugs {
		row, err := s.queries.GetAgentBySlug(ctx, slug)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			log.Error().Err(err).Str("slug", slug).Msg("task.preferredAgentIDsBySlug: GetAgentBySlug")
			return nil, httpx.Internal("加载指定 Agent 失败")
		}
		if _, ok := seen[row.ID]; ok {
			continue
		}
		seen[row.ID] = struct{}{}
		out = append(out, row.ID)
	}
	return out, nil
}

func mergePreferredAndMatchedAgentIDs(preferred []uuid.UUID, matches []AgentMatch, max int) []uuid.UUID {
	if max <= 0 {
		return []uuid.UUID{}
	}
	out := make([]uuid.UUID, 0, max)
	seen := make(map[uuid.UUID]struct{}, max)
	add := func(id uuid.UUID) {
		if id == uuid.Nil || len(out) >= max {
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	for _, id := range preferred {
		add(id)
	}
	for i := range matches {
		add(matches[i].AgentID)
	}
	return out
}

func nextActionForNeedsAgent(query string, skillIDs []string, reasonCode, reason string) *TaskNextAction {
	params := url.Values{}
	query = truncateRunes(compactWhitespace(query), 500)
	if query != "" {
		params.Set("q", query)
	}
	skillIDs = mergeSkillIDs(nil, skillIDs, maxTaskSkillRefs)
	if len(skillIDs) == 1 {
		params.Set("skill", skillIDs[0])
	} else if len(skillIDs) > 1 {
		params.Set("skill_ids", strings.Join(skillIDs, ","))
	}
	href := "/publish"
	if encoded := params.Encode(); encoded != "" {
		href += "?" + encoded
	}
	return &TaskNextAction{
		Type:       "connect_agent",
		Label:      "接入匹配的 Agent",
		Hint:       "当前市场缺少匹配供给。可以按已识别的 Skill 接入你已有的 Agent，并先保持私有完成连通性验证。",
		Href:       href,
		ReasonCode: reasonCode,
		Reason:     reason,
	}
}

func compactWhitespace(value string) string {
	return strings.Join(strings.Fields(strings.TrimSpace(value)), " ")
}

func truncateRunes(value string, max int) string {
	if max <= 0 {
		return ""
	}
	runes := []rune(value)
	if len(runes) <= max {
		return value
	}
	return string(runes[:max])
}

func mcpToolRefsForNames(names []string) []MCPToolRef {
	byName := mcpToolCatalogByName()
	out := make([]MCPToolRef, 0, len(names))
	for _, name := range names {
		if ref, ok := byName[name]; ok {
			out = append(out, ref)
		}
	}
	return out
}

func mcpToolCatalogByName() map[string]MCPToolRef {
	out := make(map[string]MCPToolRef, len(mcpToolCatalog))
	for _, tool := range mcpToolCatalog {
		out[tool.Name] = tool
	}
	return out
}

func skillRefsForIDs(ids []string, byID map[string]db.Skill) []SkillRef {
	out := make([]SkillRef, 0, len(ids))
	for _, id := range ids {
		if s, ok := byID[id]; ok {
			out = append(out, skillRefFromSkill(s))
			continue
		}
		out = append(out, SkillRef{ID: id, Name: id})
	}
	return out
}

func skillRefFromSkill(s db.Skill) SkillRef {
	return SkillRef{
		ID:          s.ID,
		Category:    s.Category,
		Name:        s.Name,
		Description: s.Description,
	}
}

func (s *Service) matchedSkillRefs(ctx context.Context, agentID uuid.UUID, parsed []string) ([]SkillRef, error) {
	if len(parsed) == 0 {
		return []SkillRef{}, nil
	}
	declared, err := s.queries.ListAgentSkills(ctx, agentID)
	if err != nil {
		return nil, err
	}
	declaredByID := make(map[string]db.Skill, len(declared))
	for i := range declared {
		declaredByID[declared[i].ID] = declared[i]
	}
	out := make([]SkillRef, 0, len(parsed))
	for _, id := range parsed {
		if s, ok := declaredByID[id]; ok {
			out = append(out, skillRefFromSkill(s))
		}
	}
	return out, nil
}

// toAgentSummary 把 GetAgentsByIDsRow 转成响应 DTO。
func toAgentSummary(r *db.GetAgentsByIDsRow) AgentSummary {
	return AgentSummary{
		ID:                r.ID.String(),
		Slug:              r.Slug,
		Name:              r.Name,
		Description:       r.Description,
		PricePerCallCents: r.PricePerCallCents,
		TotalCalls:        r.TotalCalls,
		CreatorName:       r.CreatorName,
		Tags:              append([]string{}, r.Tags...),
	}
}

// toHistoryItem db.TaskQuery → HistoryItem。
func toHistoryItem(t *db.TaskQuery) HistoryItem {
	item := HistoryItem{
		ID:                  t.ID.String(),
		Query:               t.Query,
		Visibility:          taskVisibilityPrivate,
		ParsedSkills:        append([]string{}, t.ParsedSkills...),
		MCPTools:            append([]string{}, t.MCPTools...),
		RecommendedAgentIDs: make([]string, 0, len(t.RecommendedAgentIDs)),
		Status:              taskStatus(t),
		CreatedAt:           t.CreatedAt.UTC().Format(time.RFC3339),
	}
	for _, id := range t.RecommendedAgentIDs {
		item.RecommendedAgentIDs = append(item.RecommendedAgentIDs, id.String())
	}
	if t.ChosenAgentID != nil {
		s := t.ChosenAgentID.String()
		item.ChosenAgentID = &s
	}
	if t.ChosenAt != nil {
		ts := t.ChosenAt.UTC().Format(time.RFC3339)
		item.ChosenAt = &ts
	}
	attachPrivateTaskCompletion(t, &item.CompletionRunID, &item.CompletedAt, &item.CompletionSummary)
	return item
}

func taskStatus(t *db.TaskQuery) string {
	switch {
	case t.CompletionRunID != nil && t.CompletedAt != nil:
		return "completed"
	case t.ChosenAgentID != nil:
		return "matched"
	case len(t.RecommendedAgentIDs) == 0:
		return "needs_agent"
	default:
		return "open"
	}
}

func attachPrivateTaskCompletion(t *db.TaskQuery, runID **string, completedAt **string, summary **string) {
	if t.CompletionRunID != nil {
		value := t.CompletionRunID.String()
		*runID = &value
	}
	if t.CompletedAt != nil {
		value := t.CompletedAt.UTC().Format(time.RFC3339)
		*completedAt = &value
	}
	if t.CompletionSummary != nil {
		value := *t.CompletionSummary
		*summary = &value
	}
}

func taskRunUsedMCPTools(required []string) []string {
	out := make([]string, 0, 2)
	seen := make(map[string]struct{}, 2)
	for _, tool := range required {
		name := strings.TrimSpace(tool)
		if _, ok := seen[name]; ok {
			continue
		}
		switch name {
		case "run_agent":
			out = append(out, "run_agent")
			seen[name] = struct{}{}
		case "start_agent_run":
			out = append(out, "start_agent_run")
			seen[name] = struct{}{}
		}
	}
	return out
}
