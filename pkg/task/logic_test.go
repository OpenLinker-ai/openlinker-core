package task

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"regexp"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestTokenizeAndRuleParse(t *testing.T) {
	tokens := tokenize("SQL2 R2 API a I 7 é 数据分析 中, SQL2!")
	require.ElementsMatch(t, []string{"sql2", "r2", "api", "é", "数据分析", "数据", "据分", "分析", "中"}, tokens)

	skills := []db.Skill{
		{ID: "data/sql", Name: "SQL Query", Description: "schema analysis"},
		{ID: "dev/review", Name: "Code Review", Description: "bug risk review"},
		{ID: "content/summary", Name: "Summary", Description: "meeting notes"},
		{ID: "data/chart", Name: "Chart", Description: "analysis dashboard sql"},
	}

	got := ruleParse("sql review analysis", skills)
	require.Equal(t, []string{"data/sql", "dev/review", "data/chart"}, got)
	require.Empty(t, ruleParse("unknown", skills))
	require.Empty(t, ruleParse("sql", nil))
	require.Empty(t, ruleParse("", skills))

	require.Empty(t, ruleParse("I need an Agent for a missing capability", []db.Skill{
		{ID: "ops/web-scraping", Name: "网页抓取", Description: "抓取站点 / API / 监控 / 价格追踪"},
		{ID: "data/sql-query", Name: "SQL 查询", Description: "自然语言转 SQL、慢查询优化、schema 解读"},
	}))
}

func TestRuleParseChineseQueriesAgainstCatalog(t *testing.T) {
	skills := []db.Skill{
		{ID: "ai/safety-eval", Name: "安全评测", Description: "幻觉检测、jailbreak 测试、合规审查"},
		{ID: "content/translation", Name: "翻译", Description: "中英互译、多语言翻译、术语库本地化"},
		{ID: "content/summarization", Name: "摘要", Description: "长文压缩、要点提取、会议纪要生成"},
		{ID: "content/copywriting", Name: "文案", Description: "营销文案、社媒推文、产品描述、广告创意"},
		{ID: "content/proofreading", Name: "校对润色", Description: "错别字、语法、风格统一、SEO 优化"},
		{ID: "data/data-cleaning", Name: "数据清洗", Description: "去重 / 补全 / 类型转换 / 异常值检测"},
		{ID: "data/analysis", Name: "数据分析", Description: "统计 / 趋势 / 同比环比、生成洞察文字"},
		{ID: "data/forecasting", Name: "预测", Description: "时序预测、销量 / 流量 / 库存预估"},
		{ID: "dev/code-generation", Name: "代码生成", Description: "按 spec 生成函数 / 测试 / 脚手架"},
		{ID: "dev/test-generation", Name: "测试生成", Description: "单测 / 集成测试 / mock 数据生成"},
		{ID: "dev/devops-ci", Name: "CI/CD", Description: "GitHub Actions、流水线、部署脚本"},
		{ID: "media/image-generate", Name: "图像生成", Description: "文生图、产品图、海报、avatar"},
		{ID: "ops/document-generate", Name: "文档生成", Description: "PDF / Word / 报告 / 合同 / 简历"},
		{ID: "ops/email-process", Name: "邮件处理", Description: "分类 / 自动回复 / 内容抽取 / 抄送决策"},
	}

	// 单字不再误命中“预测”“安全评测”，场景前缀不改变结果。
	want := []string{"data/data-cleaning", "data/analysis"}
	require.Equal(t, want, ruleParse("汇总一份月度销售指标的趋势和异常", skills))
	require.Equal(t, want, ruleParse("验收测试：汇总一份月度销售指标的趋势和异常", skills))
	require.Equal(t, want, ruleParse("验收测试: 汇总一份月度销售指标的趋势和异常", skills))

	require.Equal(t, "dev/test-generation", ruleParse("帮我写集成测试", skills)[0])
	require.Equal(t, []string{"data/forecasting"}, ruleParse("预测", skills))
	require.Empty(t, ruleParse("验收", skills))

	// 非场景前缀是任务本身，不能被丢弃。
	require.Equal(t, "content/translation", ruleParse("翻译：销量下降", skills)[0])
	require.Equal(t, "content/translation", ruleParse("翻译：hello world", skills)[0])
	require.Contains(t, ruleParse("测试：数据清洗模块", skills), "dev/test-generation")
	require.Contains(t, ruleParse("任务：测试：数据清洗模块", skills), "dev/test-generation")
	require.Contains(t, ruleParse("文档：翻译、校对润色", skills), "content/translation")

	// 单独就能表达能力的汉字。
	require.Equal(t, "content/translation", ruleParse("中译英", skills)[0])
	require.Equal(t, "content/translation", ruleParse("将下面中文翻成英语", skills)[0])
	require.Equal(t, "content/proofreading", ruleParse("帮我润一下这段话", skills)[0])

	// 同分时专门词优先于“生成”这样的通用词。
	require.Equal(t, "media/image-generate", ruleParse("内容：请生成一张海报", skills)[0])
	require.Contains(t, ruleParse("请生成一张海报并配上文案", skills), "media/image-generate")

	// 盘符、编号不算前缀。
	require.Empty(t, ruleParse(`C:\reports\monthly.csv`, skills))
	require.Equal(t, []string{"content/translation"}, ruleParse("C: 帮我翻译这段话", skills))
}

func TestContextualQueryBody(t *testing.T) {
	body, ok := contextualQueryBody("验收测试：汇总指标")
	require.True(t, ok)
	require.Equal(t, "汇总指标", body)

	body, ok = contextualQueryBody("Task: summarize metrics")
	require.True(t, ok)
	require.Equal(t, "summarize metrics", body)

	for _, query := range []string{"没有冒号", "：只有正文", "验收测试：", "翻译：销量下降", "测试：数据清洗模块"} {
		_, ok := contextualQueryBody(query)
		require.False(t, ok, query)
	}
}

func TestLLMParsingBuildsPromptFiltersAndLimits(t *testing.T) {
	skills := []db.Skill{
		{ID: "known-1", Name: "One", Description: "first"},
		{ID: "known-2", Name: "Two", Description: "second"},
		{ID: "known-3", Name: "Three", Description: "third"},
		{ID: "known-4", Name: "Four", Description: "fourth"},
	}

	system := buildLLMSystem(skills)
	require.Contains(t, system, "严格只输出 JSON")
	require.Contains(t, system, "known-1: One")

	ids, err := parseLLMResp("prefix ```json\n{\"skills\":[\"known-1\",\"known-2\"]}\n``` suffix")
	require.NoError(t, err)
	require.Equal(t, []string{"known-1", "known-2"}, ids)
	ids, err = parseLLMResp("```json\n{\"skills\":[\"known-3\"]}\n```")
	require.NoError(t, err)
	require.Equal(t, []string{"known-3"}, ids)
	ids, err = parseLLMResp("```\n{\"skills\":[\"known-4\"]}\n```")
	require.NoError(t, err)
	require.Equal(t, []string{"known-4"}, ids)
	ids, err = parseLLMResp(`{"other":[]}`)
	require.NoError(t, err)
	require.Empty(t, ids)
	_, err = parseLLMResp("no json here")
	require.Error(t, err)
	_, err = parseLLMResp(`{"skills":`)
	require.Error(t, err)
	_, err = parseLLMResp(`{"skills":[}`)
	require.Error(t, err)

	client := &fakeLLMClient{response: `{"skills":["known-1","unknown","known-2","known-3","known-4"]}`}
	ids, err = llmParse(context.Background(), client, "route this", skills)
	require.NoError(t, err)
	require.Equal(t, []string{"known-1", "known-2", "known-3"}, ids)
	require.Contains(t, client.system, "known-4")
	require.Equal(t, "用户任务：route this", client.user)

	_, err = llmParse(context.Background(), &fakeLLMClient{response: `{"skills":["unknown"]}`}, "route", skills)
	require.Error(t, err)
	_, err = llmParse(context.Background(), &fakeLLMClient{err: errors.New("offline")}, "route", skills)
	require.Error(t, err)
}

func TestNormalizeAndMergeReferences(t *testing.T) {
	byID := skillCatalogByID([]db.Skill{
		{ID: "data/sql", Name: "SQL"},
		{ID: "dev/review", Name: "Review"},
	})

	got, err := normalizeExplicitSkillIDs([]string{" data/sql ", "data/sql", "dev/review"}, byID)
	require.NoError(t, err)
	require.Equal(t, []string{"data/sql", "dev/review"}, got)
	_, err = normalizeExplicitSkillIDs([]string{""}, byID)
	require.Error(t, err)
	got, err = normalizeExplicitSkillIDs([]string{"ai/missing-capability"}, byID)
	require.NoError(t, err)
	require.Equal(t, []string{"ai/missing-capability"}, got)
	_, err = normalizeExplicitSkillIDs([]string{"Missing Skill"}, byID)
	require.Error(t, err)
	_, err = normalizeExplicitSkillIDs([]string{"a", "b", "c", "d", "e", "f"}, byID)
	require.Error(t, err)

	require.Equal(t, []string{"a", "b", "c"}, mergeSkillIDs([]string{"a", "b"}, []string{"b", "c", "d"}, 3))
	require.Empty(t, mergeSkillIDs([]string{"a"}, []string{"b"}, 0))

	tools, err := normalizeMCPTools([]string{" create_task ", "run_agent", "run_agent"})
	require.NoError(t, err)
	require.Equal(t, []string{"create_task", "run_agent"}, tools)
	_, err = normalizeMCPTools([]string{""})
	require.Error(t, err)
	_, err = normalizeMCPTools([]string{"missing"})
	require.Error(t, err)
	_, err = normalizeMCPTools([]string{"a", "b", "c", "d", "e", "f"})
	require.Error(t, err)

	refs := mcpToolRefsForNames([]string{"run_agent", "missing", "get_run"})
	require.Equal(t, []string{"run_agent", "get_run"}, []string{refs[0].Name, refs[1].Name})
	require.Contains(t, mcpToolCatalogByName(), "create_task")
}

func TestPrivateTaskIntentAndTemplateHelpers(t *testing.T) {
	require.Equal(t, "a b c", compactWhitespace("  a\tb\nc  "))
	require.Equal(t, "数据", truncateRunes("数据分析", 2))
	require.Equal(t, "", truncateRunes("abc", 0))

	svc := &Service{allSkills: []db.Skill{{ID: "content/summarization", Category: "content", Name: "摘要"}}}
	tmpl, err := svc.taskTemplateByID(context.Background(), "support-review")
	require.NoError(t, err)
	require.NotNil(t, tmpl)
	resp := taskTemplateResponse(*tmpl, skillCatalogByID(svc.allSkills))
	require.Equal(t, "support-review", resp.ID)
	require.Equal(t, taskVisibilityPrivate, resp.DefaultVisibility)
	require.NotSame(t, &tmpl.RequiredSkillIDs[0], &resp.RequiredSkillIDs[0])
	require.Equal(t, "Support ticket review", resp.Translations["en"].Title)
	resp.Translations["en"] = TaskTemplateTranslation{Title: "changed"}
	require.Equal(t, "Support ticket review", tmpl.Translations["en"].Title)
	require.Equal(t, mergeSkillIDs(tmpl.RequiredSkillIDs, []string{"extra"}, maxTaskSkillRefs), mergeTemplateSkillIDs(tmpl, []string{"extra"}))
	require.Equal(t, []string{"extra"}, mergeTemplateSkillIDs(nil, []string{"extra"}))
	require.Equal(t, []string{"run_agent"}, mergeTemplateMCPTools(&taskTemplate{RequiredMCPTools: []string{"run_agent"}}, nil))
	require.Equal(t, []string{"get_agent"}, mergeTemplateMCPTools(nil, []string{"get_agent"}))
	require.Equal(t,
		[]string{"run_agent", "search_agents", "get_agent", "create_task", "get_run"},
		mergeTemplateMCPTools(
			&taskTemplate{RequiredMCPTools: []string{"run_agent", "search_agents"}},
			[]string{"run_agent", "get_agent", "create_task", "get_run", "ignored"},
		),
	)
	empty, err := svc.taskTemplateByID(context.Background(), " ")
	require.NoError(t, err)
	require.Nil(t, empty)
	_, err = svc.taskTemplateByID(context.Background(), "missing")
	require.Error(t, err)

	items := make([]TaskTemplateResponse, 0, len(taskTemplateCatalog))
	for _, tmpl := range taskTemplateCatalog {
		items = append(items, taskTemplateResponse(tmpl, map[string]db.Skill{}))
	}
	han := regexp.MustCompile(`\p{Han}`)
	for _, item := range items {
		require.True(t, han.MatchString(item.Title+item.Summary+item.ExampleQuery), item.ID)
		en, ok := item.Translations["en"]
		require.True(t, ok, item.ID)
		require.NotEmpty(t, en.Title, item.ID)
		require.NotEmpty(t, en.Summary, item.ID)
		require.NotEmpty(t, en.ExampleQuery, item.ID)
		require.False(t, han.MatchString(en.Title+en.Summary+en.ExampleQuery), item.ID)
	}
}

func TestTaskServiceWithoutSkillRecommenderDoesNotPanic(t *testing.T) {
	svc := &Service{allSkills: []db.Skill{{ID: "content/summarization", Category: "content", Name: "摘要"}}}
	items, err := svc.ListTaskTemplates(context.Background())
	require.NoError(t, err)
	require.Len(t, items, len(taskTemplateCatalog))

	recs, err := svc.generalAgentRecommendations(context.Background())
	require.NoError(t, err)
	require.Empty(t, recs)

	recs, reasonCode, _, err := svc.skillRecommendations(context.Background(), []string{"dev/code-review"}, nil)
	require.NoError(t, err)
	require.Empty(t, recs)
	require.Equal(t, "no_public_agent", reasonCode)
}

func TestTaskTemplateAvailabilityIsCachedBriefly(t *testing.T) {
	fake := &fakeTaskSkillRecommender{matches: []AgentMatch{{AgentID: uuid.New(), MatchCount: 1}}}
	svc := &Service{allSkills: []db.Skill{{ID: "content/summarization", Category: "content", Name: "摘要"}}, skillSvc: fake}
	for i := 0; i < 3; i++ {
		items, err := svc.ListTaskTemplates(context.Background())
		require.NoError(t, err)
		require.Len(t, items, len(taskTemplateCatalog))
	}
	require.Equal(t, 1, fake.recommendCalls)
}

func TestTaskDTOHelpers(t *testing.T) {
	created := time.Date(2026, 6, 20, 10, 0, 0, 0, time.FixedZone("CST", 8*60*60))
	later := created.Add(30 * time.Minute)
	taskID := uuid.New()
	agentID := uuid.New()

	tq := db.TaskQuery{
		ID:                  taskID,
		Query:               "private task",
		ParsedSkills:        []string{"data/sql", "missing"},
		MCPTools:            []string{"run_agent"},
		RecommendedAgentIDs: []uuid.UUID{agentID},
		ChosenAgentID:       &agentID,
		ChosenAt:            &later,
		CreatedAt:           created,
	}

	require.Equal(t, "matched", taskStatus(&tq))
	require.Equal(t, []string{"run_agent"}, taskRunUsedMCPTools([]string{"search_agents", "run_agent", "run_agent"}))
	require.Equal(t, []string{"start_agent_run", "run_agent"}, taskRunUsedMCPTools([]string{"start_agent_run", "run_agent", "start_agent_run"}))
	require.Empty(t, taskRunUsedMCPTools([]string{" search_agents ", " get_run "}))

	history := toHistoryItem(&tq)
	require.Equal(t, taskID.String(), history.ID)
	require.Equal(t, "matched", history.Status)
	require.Equal(t, "private", history.Visibility)
	require.Equal(t, []string{agentID.String()}, history.RecommendedAgentIDs)
	require.Equal(t, "2026-06-20T02:00:00Z", history.CreatedAt)
	require.Equal(t, "2026-06-20T02:30:00Z", *history.ChosenAt)

	require.Equal(t, "matched", taskStatus(&db.TaskQuery{ChosenAgentID: &agentID}))
	require.Equal(t, "needs_agent", taskStatus(&db.TaskQuery{}))
	require.Equal(t, "open", taskStatus(&db.TaskQuery{RecommendedAgentIDs: []uuid.UUID{agentID}}))

	action := nextActionForNeedsAgent("  audit   the data  ", []string{"data/sql", "ops/audit"}, "no_public_agent", "no agent")
	require.Equal(t, "connect_agent", action.Type)
	require.Equal(t, "no_public_agent", action.ReasonCode)
	require.Equal(t, "/publish?q=audit+the+data&skill_ids=data%2Fsql%2Cops%2Faudit", action.Href)
	require.NotContains(t, action.Hint, "公开摘要")

	agent := toAgentSummary(&db.GetAgentsByIDsRow{
		Agent: db.Agent{
			ID:                agentID,
			Slug:              "agent",
			Name:              "Agent",
			Description:       "desc",
			PricePerCallCents: 12,
			TotalCalls:        3,
			Tags:              []string{"data"},
		},
		CreatorName: "Creator",
	})
	require.Equal(t, "agent", agent.Slug)
	require.Equal(t, []string{"data"}, agent.Tags)
	agent.Tags[0] = "changed"
	require.Equal(t, []string{"data"}, toAgentSummary(&db.GetAgentsByIDsRow{Agent: db.Agent{Tags: []string{"data"}}}).Tags)
	require.Equal(t, "匹配 SQL + missing", buildWhy([]SkillRef{{ID: "data/sql", Name: "SQL"}, {ID: "missing"}}))
	require.Equal(t, "", buildWhy(nil))
	require.Equal(t, []SkillRef{{ID: "missing", Name: "missing"}}, skillRefsForIDs([]string{"missing"}, nil))
}

func TestTaskServiceConstructionAndSkillLoading(t *testing.T) {
	svc := NewService(nil, nil, nil)
	require.NotNil(t, svc)
	require.NotNil(t, svc.queries)
	require.Nil(t, svc.runner)

	runner := &fakeTaskRuntimeStarter{}
	svc.SetRunStarter(runner)
	require.Same(t, runner, svc.runner)

	cachedSkill := db.Skill{ID: "cached", Name: "Cached"}
	svc.allSkills = []db.Skill{cachedSkill}
	got, err := svc.skills(context.Background())
	require.NoError(t, err)
	require.Equal(t, []db.Skill{cachedSkill}, got)

	loadedSkill := db.Skill{ID: "loaded", Name: "Loaded"}
	recommender := &fakeTaskSkillRecommender{skills: []db.Skill{loadedSkill}}
	svc = &Service{skillSvc: recommender}
	got, err = svc.skills(context.Background())
	require.NoError(t, err)
	require.Equal(t, []db.Skill{loadedSkill}, got)
	require.Equal(t, 1, recommender.listCalls)
	require.Equal(t, []db.Skill{loadedSkill}, svc.allSkills)

	refreshedSkill := db.Skill{ID: "refreshed", Name: "Refreshed"}
	recommender = &fakeTaskSkillRecommender{skills: []db.Skill{refreshedSkill}}
	svc = &Service{
		skillSvc:          recommender,
		allSkills:         []db.Skill{cachedSkill},
		allSkillsLoadedAt: time.Now().Add(-skillCatalogTTL - time.Second),
	}
	got, err = svc.skills(context.Background())
	require.NoError(t, err)
	require.Equal(t, []db.Skill{refreshedSkill}, got)
	require.Equal(t, 1, recommender.listCalls)

	recommender = &fakeTaskSkillRecommender{err: errors.New("offline")}
	svc = &Service{
		skillSvc:          recommender,
		allSkills:         []db.Skill{cachedSkill},
		allSkillsLoadedAt: time.Now().Add(-skillCatalogTTL - time.Second),
	}
	got, err = svc.skills(context.Background())
	require.NoError(t, err)
	require.Equal(t, []db.Skill{cachedSkill}, got)

	svc = &Service{skillSvc: &fakeTaskSkillRecommender{err: errors.New("offline")}}
	_, err = svc.skills(context.Background())
	require.Error(t, err)
	var httpErr *httpx.HTTPError
	require.True(t, errors.As(err, &httpErr))
	require.Equal(t, http.StatusInternalServerError, httpErr.Status)
}

func TestTaskUserIDFromCtx(t *testing.T) {
	e := echo.New()
	c := e.NewContext(httptest.NewRequest(http.MethodGet, "/api/v1/tasks/me", nil), httptest.NewRecorder())

	_, err := userIDFromCtx(c)
	var httpErr *httpx.HTTPError
	require.True(t, errors.As(err, &httpErr))
	require.Equal(t, http.StatusUnauthorized, httpErr.Status)

	c.Set(string(httpx.CtxKeyUserID), "not-a-uuid")
	_, err = userIDFromCtx(c)
	require.True(t, errors.As(err, &httpErr))
	require.Equal(t, "token 无效", httpErr.Message)

	want := uuid.New()
	c.Set(string(httpx.CtxKeyUserID), want.String())
	got, err := userIDFromCtx(c)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestTaskHandlersValidateBeforeServiceDispatch(t *testing.T) {
	validUser := uuid.NewString()
	validID := uuid.NewString()
	validAgent := uuid.NewString()

	tests := []struct {
		name      string
		call      func(*Handler, echo.Context) error
		method    string
		path      string
		body      string
		userID    string
		paramID   string
		wantHTTP  int
		wantError string
	}{
		{name: "recommend missing user", call: (*Handler).Recommend, method: http.MethodPost, path: "/api/v1/tasks/recommend", body: `{"query":"valid query"}`, wantHTTP: http.StatusUnauthorized, wantError: "认证失败"},
		{name: "recommend invalid json", call: (*Handler).Recommend, method: http.MethodPost, path: "/api/v1/tasks/recommend", body: `{`, userID: validUser, wantHTTP: http.StatusBadRequest, wantError: "请求体格式错误"},
		{name: "recommend validation", call: (*Handler).Recommend, method: http.MethodPost, path: "/api/v1/tasks/recommend", body: `{"query":"abc"}`, userID: validUser, wantHTTP: http.StatusUnprocessableEntity, wantError: "Query"},
		{name: "choose invalid task id", call: (*Handler).Choose, method: http.MethodPost, path: "/api/v1/tasks/bad/choose", body: `{"agent_id":"` + validAgent + `"}`, userID: validUser, paramID: "bad", wantHTTP: http.StatusBadRequest, wantError: "id 不是合法 uuid"},
		{name: "choose invalid body", call: (*Handler).Choose, method: http.MethodPost, path: "/api/v1/tasks/" + validID + "/choose", body: `{`, userID: validUser, paramID: validID, wantHTTP: http.StatusBadRequest, wantError: "请求体格式错误"},
		{name: "choose validation", call: (*Handler).Choose, method: http.MethodPost, path: "/api/v1/tasks/" + validID + "/choose", body: `{}`, userID: validUser, paramID: validID, wantHTTP: http.StatusUnprocessableEntity, wantError: "AgentID"},
		{name: "run validation", call: (*Handler).Run, method: http.MethodPost, path: "/api/v1/tasks/" + validID + "/run", body: `{}`, userID: validUser, paramID: validID, wantHTTP: http.StatusUnprocessableEntity, wantError: "AgentID"},
		{name: "get by id invalid id", call: (*Handler).GetByID, method: http.MethodGet, path: "/api/v1/tasks/bad", userID: validUser, paramID: "bad", wantHTTP: http.StatusNotFound, wantError: "任务不存在"},
		{name: "list mine missing user", call: (*Handler).ListMine, method: http.MethodGet, path: "/api/v1/tasks/me?limit=100", wantHTTP: http.StatusUnauthorized, wantError: "认证失败"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := echo.New()
			req := taskJSONRequest(tt.method, tt.path, tt.body)
			c := e.NewContext(req, httptest.NewRecorder())
			if tt.userID != "" {
				c.Set(string(httpx.CtxKeyUserID), tt.userID)
			}
			if tt.paramID != "" {
				c.SetParamNames("id")
				c.SetParamValues(tt.paramID)
			}

			err := tt.call(NewHandler(nil), c)
			require.Error(t, err)

			var httpErr *httpx.HTTPError
			require.True(t, errors.As(err, &httpErr), "expected *httpx.HTTPError, got %T", err)
			require.Equal(t, tt.wantHTTP, httpErr.Status)
			require.Contains(t, httpErr.Message, tt.wantError)
		})
	}
}

func TestTaskHandlerRoutesAndTemplates(t *testing.T) {
	e := echo.New()
	h := NewHandler(&Service{
		allSkills: []db.Skill{{ID: "content/summarization", Category: "content", Name: "摘要"}},
		skillSvc:  &fakeTaskSkillRecommender{matches: []AgentMatch{{AgentID: uuid.New(), MatchCount: 1}}},
	})
	h.RegisterProtected(e.Group("/api/v1"), func(next echo.HandlerFunc) echo.HandlerFunc { return next })

	routes := map[string]bool{}
	for _, route := range e.Routes() {
		routes[route.Method+" "+route.Path] = true
	}
	for _, key := range []string{
		http.MethodGet + " /api/v1/task-templates",
		http.MethodPost + " /api/v1/tasks/recommend",
		http.MethodPost + " /api/v1/tasks/:id/choose",
		http.MethodPost + " /api/v1/tasks/:id/run",
		http.MethodGet + " /api/v1/tasks/me",
		http.MethodGet + " /api/v1/tasks/:id",
	} {
		require.True(t, routes[key], key)
	}
	for _, key := range []string{
		http.MethodGet + " /api/v1/tasks/board",
		http.MethodPost + " /api/v1/tasks/:id/publish",
		http.MethodPost + " /api/v1/tasks/:id/unpublish",
		http.MethodPost + " /api/v1/tasks/:id/claim",
		http.MethodPost + " /api/v1/tasks/:id/complete",
		http.MethodPost + " /api/v1/tasks/:id/accept",
		http.MethodPost + " /api/v1/tasks/:id/revision",
	} {
		require.False(t, routes[key], key)
	}

	rec := httptest.NewRecorder()
	c := e.NewContext(httptest.NewRequest(http.MethodGet, "/api/v1/task-templates", nil), rec)
	require.NoError(t, h.ListTaskTemplates(c))
	require.Equal(t, http.StatusOK, rec.Code)
	var catalog struct {
		Items []TaskTemplateResponse `json:"items"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &catalog))
	require.Len(t, catalog.Items, 5)
	require.Equal(t, "客服工单复盘", catalog.Items[0].Title)
	require.Equal(t, "Support ticket review", catalog.Items[0].Translations["en"].Title)
	require.NotEmpty(t, catalog.Items[0].Translations["en"].Summary)
	require.NotEmpty(t, catalog.Items[0].Translations["en"].ExampleQuery)
}

func taskJSONRequest(method, target, body string) *http.Request {
	req := httptest.NewRequest(method, target, bytes.NewBufferString(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	return req
}

type fakeLLMClient struct {
	response string
	err      error
	system   string
	user     string
}

func (f *fakeLLMClient) Complete(_ context.Context, system, user string) (string, error) {
	f.system = system
	f.user = user
	return f.response, f.err
}

type fakeTaskSkillRecommender struct {
	skills         []db.Skill
	matches        []AgentMatch
	err            error
	listCalls      int
	recommendCalls int
}

func (f *fakeTaskSkillRecommender) ListAll(context.Context) ([]db.Skill, error) {
	f.listCalls++
	if f.err != nil {
		return nil, f.err
	}
	return append([]db.Skill{}, f.skills...), nil
}

func (f *fakeTaskSkillRecommender) RecommendAgentsBySkills(context.Context, []string, int) ([]AgentMatch, error) {
	f.recommendCalls++
	return append([]AgentMatch{}, f.matches...), nil
}

type fakeTaskRuntimeStarter struct{}

func (f *fakeTaskRuntimeStarter) StartRun(context.Context, uuid.UUID, *runtime.RunRequest, string) (*runtime.RunResponse, error) {
	return nil, nil
}
