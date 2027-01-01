package agent

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog/log"

	"github.com/OpenLinker-ai/openlinker-core/pkg/browserpolicy"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/mcpclient"
	coreruntime "github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

// slugPattern 与 schema CHECK 约束一致：以小写字母/数字开头结尾，中间允许连字符。
var slugPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*[a-z0-9]$`)

// minSlugLen / maxSlugLen 与 dto validator 保持一致。
const (
	minSlugLen            = 3
	maxSlugLen            = 80
	maxAgentExamples      = 20
	maxAgentSkillIDs      = 5
	defaultAgentListLimit = int32(25)
	maxAgentListLimit     = int32(100)
)

var (
	creatorAgentListStatusValues        = map[string]bool{"active": true, "online": true, "offline": true, "degraded": true, "disabled": true, "review": true}
	creatorAgentListVisibilityValues    = map[string]bool{"public": true, "unlisted": true, "private": true}
	creatorAgentListCertificationValues = map[string]bool{"unreviewed": true, "pending": true, "certified": true, "rejected": true}
	creatorAgentListSortValues          = map[string]bool{"calls_this_month": true, "lifetime_calls": true, "name": true, "created_at": true}
)

// Service Agent 注册 / 公开状态业务逻辑层。
type Service struct {
	queries                   *db.Queries
	pool                      *pgxpool.Pool
	cfg                       *config.Config
	dryRunner                 DryRunner
	runtimeAttachReadOnlyMode bool
	// availabilityResultBeforeCommit is a test hook run inside the monitor's
	// guarded result transaction just before commit; nil in production.
	availabilityResultBeforeCommit func(ctx context.Context, agentID uuid.UUID)
}

// NewRuntimeAttachReadOnlyService constructs the creator inventory reader
// used during a release handoff. In this mode GET onboarding must never lazily
// insert missing status rows; provisioning preflight owns that invariant.
func NewRuntimeAttachReadOnlyService(pool *pgxpool.Pool, cfg *config.Config) *Service {
	service := NewService(pool, cfg)
	service.runtimeAttachReadOnlyMode = true
	return service
}

// DryRunner Agent endpoint 探活调用接口；由 runtime.Service 实现。
//
// 抽象到接口避免 internal/agent 直接依赖 internal/runtime（保留交叉依赖出口）。
// 返回 (output, errMsg)：errMsg 为空字符串视为通过。
type DryRunner interface {
	DryRun(ctx context.Context, agent *db.Agent, input map[string]interface{}) (map[string]interface{}, string)
}

// NewService 构造 Service。
func NewService(pool *pgxpool.Pool, cfg *config.Config) *Service {
	return &Service{
		queries: db.New(pool),
		pool:    pool,
		cfg:     cfg,
	}
}

// SetDryRunner 注入 endpoint 探活器；为 nil 时 RunDryRun 返回 503。
//
// 构造时不接收 DryRunner 是为了保留 main.go 中循环依赖的解耦点：
// agent 和 runtime 互不引用，必要时由 cmd/api/main.go 在两者都构造完成后串起来。
func (s *Service) SetDryRunner(r DryRunner) {
	s.dryRunner = r
}

// CreateAgent 创作者新建 Agent。
//
// 流程：
//  1. 校验用户存在且 is_creator=true → 否则 Forbidden
//  2. 校验 slug 格式 → 否则 Unprocessable
//  3. CheckSlugAvailable → 否则 Conflict
//  4. INSERT agents（省略 visibility 时默认 private，可显式选择 public/unlisted）；UNIQUE 兜底再次 Conflict
func (s *Service) CreateAgent(ctx context.Context, creatorID uuid.UUID, req *CreateAgentRequest) (*AgentResponse, error) {
	return s.CreateAgentWithin(ctx, creatorID, req, nil)
}

func (s *Service) CreateAgentWithin(ctx context.Context, creatorID uuid.UUID, req *CreateAgentRequest, within func(context.Context, pgx.Tx, uuid.UUID) error) (*AgentResponse, error) {
	user, err := s.queries.GetUserByID(ctx, creatorID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.NotFound("用户不存在")
		}
		log.Error().Err(err).Str("user_id", creatorID.String()).Msg("agent.CreateAgent: GetUserByID")
		return nil, httpx.Internal("查询用户失败")
	}
	if user.DisabledAt != nil {
		return nil, httpx.Unauthorized("账号已禁用")
	}
	if !user.IsCreator {
		return nil, httpx.Forbidden("仅创作者可创建 Agent")
	}

	slug := strings.TrimSpace(req.Slug)
	if !isValidSlug(slug) {
		return nil, httpx.Unprocessable("slug 格式不合法：仅允许小写字母 / 数字 / 连字符，3..80 字符，且不能以连字符开头或结尾")
	}
	connection, err := normalizeConnectionSettings(
		slug,
		req.EndpointURL,
		req.ConnectionMode,
		req.MCPToolName,
		s.cfg.AllowLocalHTTPEndpoints,
	)
	if err != nil {
		return nil, err
	}
	createHeaderName := req.EndpointAuthHeaderName
	connection, err = connection.withMCPCallShape(req.MCPTransport, &createHeaderName)
	if err != nil {
		return nil, err
	}

	avail, err := s.queries.CheckSlugAvailable(ctx, slug)
	if err != nil {
		log.Error().Err(err).Msg("agent.CreateAgent: CheckSlugAvailable")
		return nil, httpx.Internal("查询 slug 失败")
	}
	if !avail {
		return nil, httpx.Conflict("slug 已被占用")
	}
	skillIDs, err := s.normalizeCreateAgentSkillIDs(ctx, req.SkillIDs)
	if err != nil {
		return nil, err
	}

	authHeader := normalizeAuthHeader(req.EndpointAuthHeader)
	visibility := strings.TrimSpace(req.Visibility)
	if visibility == "" {
		// New Agents start private: they are listed only after the owner
		// verifies them and publishes explicitly.
		visibility = "private"
	}
	var created db.Agent
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		qtx := s.queries.WithTx(tx)
		var createErr error
		created, createErr = qtx.CreateAgent(ctx, db.CreateAgentParams{
			CreatorID:              creatorID,
			Slug:                   slug,
			Name:                   strings.TrimSpace(req.Name),
			Description:            strings.TrimSpace(req.Description),
			EndpointURL:            connection.EndpointURL,
			EndpointAuthHeader:     authHeader,
			PricePerCallCents:      req.PricePerCallCents,
			Tags:                   normalizeTagsForInsert(req.Tags),
			Visibility:             visibility,
			ConnectionMode:         connection.Mode,
			MCPToolName:            connection.MCPToolName,
			MCPTransport:           connection.MCPTransport,
			EndpointAuthHeaderName: connection.EndpointAuthHeaderName,
		})
		if createErr != nil {
			return createErr
		}
		if within != nil {
			if err := within(ctx, tx, created.ID); err != nil {
				return err
			}
		}
		if len(skillIDs) == 0 {
			return nil
		}
		return db.ReplaceAgentSkills(ctx, tx, created.ID, skillIDs)
	})
	var hookErr *httpx.HTTPError
	if errors.As(err, &hookErr) {
		return nil, err
	}
	if err != nil {
		// UNIQUE violation 兜底（并发场景）
		if isUniqueViolation(err) {
			return nil, httpx.Conflict("slug 已被占用")
		}
		// CHECK violation（如 slug 格式 / endpoint_url）
		if isCheckViolation(err) {
			return nil, httpx.Unprocessable("Agent 字段不符合约束")
		}
		log.Error().Err(err).Msg("agent.CreateAgent: insert")
		return nil, httpx.Internal("创建 Agent 失败")
	}

	resp := s.toAgentResponseWithReadiness(ctx, &created)
	s.ensureOnboardingStatusBestEffort(ctx, created.ID)
	return &resp, nil
}

// UpdateAgent 创作者编辑 Agent 基础信息（含 visibility）。
//
// SQL 仅在 lifecycle_status='active' 且 creator_id 匹配时返回；
// RETURNING 命中 0 行 → pgx.ErrNoRows，service 层再用 GetAgentByIDForOwner 区分两种 case：
//   - 不存在 / 不属于该 creator → NotFound
//   - disabled → Forbidden
//
// Visibility 空串视为不改（默认沿用旧值）；显式传值则按 public/unlisted/private 校验。
//
// 读取、沿用省略字段、校验与写入在同一事务内完成，读取时锁定 Agent 行，
// 并发的可见性 / 连接修改要么先提交并被本次读取看到，要么等待本次提交，
// 不会被本次请求用旧值覆盖。
//
// 连接目标（connection_mode / endpoint_url / mcp_tool_name）变化时，同一事务内
// 让旧目标的就绪证据失效：可用性快照与 dry-run 回到未验证，已认证回到 pending，
// Skill Benchmark 汇总回到 pending。仅调用凭据（endpoint_auth_header）变化时
// 只重置可用性与 dry-run。其他字段的编辑不触碰任何证据。
func (s *Service) UpdateAgent(ctx context.Context, agentID, creatorID uuid.UUID, req *UpdateAgentRequest) (*AgentResponse, error) {
	var updated db.Agent
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		qtx := s.queries.WithTx(tx)
		existing, err := qtx.GetAgentByIDForOwnerForUpdate(ctx, db.GetAgentByIDForOwnerParams{
			ID:        agentID,
			CreatorID: creatorID,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return httpx.NotFound("Agent 不存在")
			}
			log.Error().Err(err).Msg("agent.UpdateAgent: GetAgentByIDForOwner")
			return httpx.Internal("查询 Agent 失败")
		}
		if existing.LifecycleStatus == "disabled" {
			return httpx.Forbidden("已下架的 Agent 不可编辑")
		}

		connectionMode := req.ConnectionMode
		if connectionMode == "" {
			connectionMode = existing.ConnectionMode
		}
		endpointURL := req.EndpointURL
		if endpointURL == "" {
			endpointURL = existing.EndpointURL
		}
		mcpToolName := req.MCPToolName
		if mcpToolName == "" && existing.MCPToolName != nil && connectionMode == existing.ConnectionMode {
			mcpToolName = *existing.MCPToolName
		}
		connection, err := normalizeConnectionSettings(
			existing.Slug,
			endpointURL,
			connectionMode,
			mcpToolName,
			s.cfg.AllowLocalHTTPEndpoints,
		)
		if err != nil {
			return err
		}
		// Omitted transport / header name keep the stored values while the
		// Agent stays mcp_server; leaving mcp_server resets them.
		mcpTransport := req.MCPTransport
		headerName := req.EndpointAuthHeaderName
		if existing.ConnectionMode == ConnectionModeMCPServer && connection.Mode == ConnectionModeMCPServer {
			if mcpTransport == "" {
				mcpTransport = existing.MCPTransport
			}
			if headerName == nil {
				headerName = existing.EndpointAuthHeaderName
			}
		}
		connection, err = connection.withMCPCallShape(mcpTransport, headerName)
		if err != nil {
			return err
		}
		authHeader := nextEndpointAuthHeader(existing.EndpointAuthHeader, req.EndpointAuthHeader, req.ClearEndpointAuth)
		visibility := strings.TrimSpace(req.Visibility)
		if visibility == "" {
			visibility = existing.Visibility
		}
		if err := requireBrowserAgentPrivateVisibility(ctx, qtx, agentID, visibility); err != nil {
			return err
		}
		invalidation := evidenceInvalidationForUpdate(&existing, connection, authHeader)
		updated, err = qtx.UpdateAgentDraft(ctx, db.UpdateAgentDraftParams{
			ID:                     agentID,
			Name:                   strings.TrimSpace(req.Name),
			Description:            strings.TrimSpace(req.Description),
			EndpointURL:            connection.EndpointURL,
			EndpointAuthHeader:     authHeader,
			PricePerCallCents:      req.PricePerCallCents,
			Tags:                   normalizeTagsForInsert(req.Tags),
			CreatorID:              creatorID,
			Visibility:             visibility,
			ConnectionMode:         connection.Mode,
			MCPToolName:            connection.MCPToolName,
			MCPTransport:           connection.MCPTransport,
			EndpointAuthHeaderName: connection.EndpointAuthHeaderName,
		})
		if err != nil || !invalidation.any() {
			return err
		}
		// Evidence describes the previous connection target; supersede it in
		// this transaction so no reader sees the new target with old evidence.
		if err := invalidateAgentEvidence(ctx, qtx, agentID, invalidation); err != nil {
			log.Error().Err(err).Str("agent_id", agentID.String()).Msg("agent.UpdateAgent: invalidate evidence")
			return httpx.Internal("更新 Agent 失败")
		}
		event := log.Info().Str("agent_id", agentID.String()).
			Bool("reachability_evidence_reset", invalidation.Reachability).
			Bool("trust_evidence_reset", invalidation.Trust)
		if invalidation.Trust && existing.CertificationStatus == "certified" {
			event = event.Str("previous_certification_status", existing.CertificationStatus)
			if existing.CertifiedAt != nil {
				event = event.Time("previous_certified_at", *existing.CertifiedAt)
			}
		}
		event.Msg("agent.UpdateAgent: connection change superseded readiness evidence")
		if invalidation.Trust {
			// Certification may have been reopened; return the committed row.
			updated, err = qtx.GetAgentByIDForOwner(ctx, db.GetAgentByIDForOwnerParams{
				ID:        agentID,
				CreatorID: creatorID,
			})
		}
		return err
	})
	if err == nil {
		resp := s.toAgentResponseWithReadiness(ctx, &updated)
		return &resp, nil
	}
	var httpErr *httpx.HTTPError
	if errors.As(err, &httpErr) {
		return nil, err
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		if isBrowserExecutionProfileRuntimeViolation(err) {
			return nil, httpx.Conflict("Browser Agent 必须保持 runtime 连接模式")
		}
		if isBrowserExecutionProfileVisibilityViolation(err) {
			return nil, httpx.Conflict("Browser Agent 必须保持 private")
		}
		if isCheckViolation(err) {
			return nil, httpx.Unprocessable("Agent 字段不符合约束")
		}
		log.Error().Err(err).Msg("agent.UpdateAgent: UpdateAgentDraft")
		return nil, httpx.Internal("更新 Agent 失败")
	}

	// RETURNING 0 行：可能不存在 / 不属于该 creator / 状态不允许编辑
	existing, err := s.queries.GetAgentByIDForOwner(ctx, db.GetAgentByIDForOwnerParams{
		ID:        agentID,
		CreatorID: creatorID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.NotFound("Agent 不存在")
		}
		log.Error().Err(err).Msg("agent.UpdateAgent: GetAgentByIDForOwner")
		return nil, httpx.Internal("查询 Agent 失败")
	}
	if existing.LifecycleStatus == "disabled" {
		return nil, httpx.Forbidden("已下架的 Agent 不可编辑")
	}
	// 理论上 active 应当命中 RETURNING；走到这里说明并发导致状态变化
	return nil, httpx.Conflict("Agent 状态已变化，请刷新后重试")
}

// SetVisibility 仅变更市场可见范围，避免客户端为了改状态而重传 endpoint 凭据。
func (s *Service) SetVisibility(ctx context.Context, agentID, creatorID uuid.UUID, visibility string) (*AgentResponse, error) {
	existing, err := s.queries.GetAgentByIDForOwner(ctx, db.GetAgentByIDForOwnerParams{
		ID:        agentID,
		CreatorID: creatorID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.NotFound("Agent 不存在")
		}
		log.Error().Err(err).Msg("agent.SetVisibility: GetAgentByIDForOwner")
		return nil, httpx.Internal("查询 Agent 失败")
	}
	if existing.LifecycleStatus == "disabled" {
		return nil, httpx.Forbidden("已下架的 Agent 不可编辑")
	}
	visibility = strings.TrimSpace(visibility)
	if err := requireBrowserAgentPrivateVisibility(ctx, s.queries, agentID, visibility); err != nil {
		return nil, err
	}
	if err := s.queries.SetAgentVisibilityForOwner(ctx, db.SetAgentVisibilityForOwnerParams{
		ID:         agentID,
		CreatorID:  creatorID,
		Visibility: visibility,
	}); err != nil {
		if isBrowserExecutionProfileVisibilityViolation(err) {
			return nil, httpx.Conflict("Browser Agent 必须保持 private")
		}
		if isCheckViolation(err) {
			return nil, httpx.Unprocessable("可见性不符合约束")
		}
		log.Error().Err(err).Msg("agent.SetVisibility: update")
		return nil, httpx.Internal("更新可见性失败")
	}
	updated, err := s.queries.GetAgentByIDForOwner(ctx, db.GetAgentByIDForOwnerParams{
		ID:        agentID,
		CreatorID: creatorID,
	})
	if err != nil {
		log.Error().Err(err).Msg("agent.SetVisibility: refresh")
		return nil, httpx.Internal("查询 Agent 失败")
	}
	if updated.Visibility != visibility {
		return nil, httpx.Conflict("Browser Agent 必须保持 private")
	}
	resp := s.toAgentResponseWithReadiness(ctx, &updated)
	return &resp, nil
}

func (s *Service) UpdateBrowserInteractionPolicy(
	ctx context.Context,
	agentID, creatorID uuid.UUID,
	req *UpdateBrowserInteractionPolicyRequest,
) (*BrowserInteractionPolicyResponse, error) {
	if req == nil {
		return nil, httpx.BadRequest("Browser 交互策略不能为空")
	}
	owned, err := s.queries.GetAgentByIDForOwner(ctx, db.GetAgentByIDForOwnerParams{
		ID: agentID, CreatorID: creatorID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.NotFound("Agent 不存在")
		}
		log.Error().Err(err).Str("agent_id", agentID.String()).
			Msg("agent.UpdateBrowserInteractionPolicy: get Agent")
		return nil, httpx.Internal("查询 Agent 失败")
	}
	policy := strings.TrimSpace(req.InteractionPolicy)
	canonical, digest, err := browserpolicy.Canonicalize(
		policy,
		req.BrowserMutationOrigins,
	)
	if err != nil {
		return nil, httpx.Unprocessable("Browser 交互策略或变更 Origin 不合法")
	}
	current, err := s.queries.GetRuntimeAgentExecutionProfile(ctx, agentID)
	if errors.Is(err, pgx.ErrNoRows) {
		if owned.Visibility != "private" || owned.ConnectionMode != "runtime" {
			return nil, httpx.Conflict("首次配置 Browser 策略需要 private Runtime Agent")
		}
		intent, stageErr := s.queries.StageRuntimeAgentBrowserPolicyIntentForOwner(
			ctx,
			db.StageRuntimeAgentBrowserPolicyIntentForOwnerParams{
				AgentID:                agentID,
				ConfiguredByUserID:     creatorID,
				InteractionPolicy:      policy,
				BrowserMutationOrigins: canonical,
			},
		)
		if stageErr == nil {
			return browserInteractionPolicyIntentResponse(intent, digest), nil
		}
		if !errors.Is(stageErr, pgx.ErrNoRows) {
			log.Error().Err(stageErr).Str("agent_id", agentID.String()).
				Msg("agent.UpdateBrowserInteractionPolicy: stage initial policy")
			return nil, httpx.Internal("保存初始 Browser 交互策略失败")
		}
		// Classification may have won the shared advisory-lock race. Re-read
		// the execution profile and continue through the ordinary update path.
		current, err = s.queries.GetRuntimeAgentExecutionProfile(ctx, agentID)
	}
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.Conflict("请先结束 Browser Run 并排空 Runtime Session 后再修改策略")
		}
		log.Error().Err(err).Str("agent_id", agentID.String()).
			Msg("agent.UpdateBrowserInteractionPolicy: get profile")
		return nil, httpx.Internal("查询 Browser 执行配置失败")
	}
	if current.ExecutionProfile != "browser" {
		return nil, httpx.Conflict("Agent 当前不是 Browser 执行配置")
	}
	if current.InteractionPolicy == policy &&
		equalStringSlices(current.BrowserMutationOrigins, canonical) {
		return browserInteractionPolicyResponse(current, digest), nil
	}
	updated, err := s.queries.UpdateRuntimeAgentBrowserInteractionPolicyForOwner(
		ctx,
		db.UpdateRuntimeAgentBrowserInteractionPolicyForOwnerParams{
			AgentID:                agentID,
			InteractionPolicy:      policy,
			BrowserMutationOrigins: canonical,
			ChangedByUserID:        creatorID,
		},
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.Conflict("请先结束 Browser Run 并排空 Runtime Session 后再修改策略")
		}
		log.Error().Err(err).Str("agent_id", agentID.String()).
			Msg("agent.UpdateBrowserInteractionPolicy: update profile")
		return nil, httpx.Internal("更新 Browser 交互策略失败")
	}
	validatedDigest, err := browserpolicy.ValidateCanonical(
		updated.InteractionPolicy,
		updated.BrowserMutationOrigins,
	)
	if err != nil || validatedDigest != digest ||
		updated.InteractionPolicyGeneration <= current.InteractionPolicyGeneration {
		return nil, httpx.Internal("Browser 交互策略持久化校验失败")
	}
	return browserInteractionPolicyResponse(updated, validatedDigest), nil
}

func (s *Service) GetBrowserInteractionPolicy(
	ctx context.Context,
	agentID,
	ownerID uuid.UUID,
) (*BrowserInteractionPolicyResponse, error) {
	owned, err := s.queries.GetAgentByIDForOwner(ctx, db.GetAgentByIDForOwnerParams{
		ID:        agentID,
		CreatorID: ownerID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, httpx.NotFound("Agent 不存在")
	}
	if err != nil {
		log.Error().Err(err).Str("agent_id", agentID.String()).
			Msg("agent.GetBrowserInteractionPolicy: get Agent")
		return nil, httpx.Internal("读取 Browser 交互策略失败")
	}
	if owned.Visibility != "private" || owned.ConnectionMode != "runtime" {
		return nil, httpx.Conflict("Browser Agent 必须保持 private Runtime 配置")
	}
	profile, err := s.queries.GetRuntimeAgentExecutionProfile(ctx, agentID)
	if errors.Is(err, pgx.ErrNoRows) {
		intent, intentErr := s.queries.GetRuntimeAgentBrowserPolicyIntent(ctx, agentID)
		switch {
		case intentErr == nil:
			digest, validateErr := browserpolicy.ValidateCanonical(
				intent.InteractionPolicy,
				intent.BrowserMutationOrigins,
			)
			if validateErr != nil {
				return nil, httpx.Internal("初始 Browser 交互策略持久化校验失败")
			}
			return browserInteractionPolicyIntentResponse(intent, digest), nil
		case errors.Is(intentErr, pgx.ErrNoRows):
			_, digest, _ := browserpolicy.Canonicalize(browserpolicy.Restricted, []string{})
			return &BrowserInteractionPolicyResponse{
				InteractionPolicy:            browserpolicy.Restricted,
				InteractionPolicyGeneration:  1,
				BrowserMutationOrigins:       []string{},
				BrowserMutationOriginsSHA256: digest,
				ChangedAt:                    owned.CreatedAt.UTC().Format(time.RFC3339Nano),
			}, nil
		default:
			log.Error().Err(intentErr).Str("agent_id", agentID.String()).
				Msg("agent.GetBrowserInteractionPolicy: get initial intent")
			return nil, httpx.Internal("读取初始 Browser 交互策略失败")
		}
	}
	if err == nil && profile.ExecutionProfile != "browser" {
		return nil, httpx.Conflict("Agent 未配置 Browser 执行配置")
	}
	if err != nil {
		log.Error().Err(err).Str("agent_id", agentID.String()).
			Msg("agent.GetBrowserInteractionPolicy: get profile")
		return nil, httpx.Internal("读取 Browser 交互策略失败")
	}
	digest, err := browserpolicy.ValidateCanonical(
		profile.InteractionPolicy,
		profile.BrowserMutationOrigins,
	)
	if err != nil {
		return nil, httpx.Internal("Browser 交互策略持久化校验失败")
	}
	return browserInteractionPolicyResponse(profile, digest), nil
}

func browserInteractionPolicyResponse(
	profile db.RuntimeAgentExecutionProfile,
	digest string,
) *BrowserInteractionPolicyResponse {
	return &BrowserInteractionPolicyResponse{
		InteractionPolicy:            profile.InteractionPolicy,
		InteractionPolicyGeneration:  profile.InteractionPolicyGeneration,
		BrowserMutationOrigins:       append([]string{}, profile.BrowserMutationOrigins...),
		BrowserMutationOriginsSHA256: digest,
		ChangedAt: profile.InteractionPolicyChangedAt.UTC().
			Format(time.RFC3339Nano),
	}
}

func browserInteractionPolicyIntentResponse(
	intent db.RuntimeAgentBrowserPolicyIntent,
	digest string,
) *BrowserInteractionPolicyResponse {
	return &BrowserInteractionPolicyResponse{
		InteractionPolicy:            intent.InteractionPolicy,
		InteractionPolicyGeneration:  1,
		BrowserMutationOrigins:       append([]string{}, intent.BrowserMutationOrigins...),
		BrowserMutationOriginsSHA256: digest,
		ChangedAt:                    intent.ConfiguredAt.UTC().Format(time.RFC3339Nano),
	}
}

func equalStringSlices(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

func requireBrowserAgentPrivateVisibility(
	ctx context.Context,
	queries *db.Queries,
	agentID uuid.UUID,
	visibility string,
) error {
	if visibility == "private" {
		return nil
	}
	profile, err := queries.GetRuntimeAgentExecutionProfile(ctx, agentID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		log.Error().Err(err).Str("agent_id", agentID.String()).
			Msg("agent.requireBrowserAgentPrivateVisibility")
		return httpx.Internal("检查 Agent 执行配置失败")
	}
	if profile.ExecutionProfile == "browser" {
		return httpx.Conflict("Browser Agent 必须保持 private")
	}
	return nil
}

// DisableAgent 创作者主动下架。
func (s *Service) DisableAgent(ctx context.Context, agentID, creatorID uuid.UUID) error {
	rows, err := s.queries.DisableAgent(ctx, db.DisableAgentParams{
		ID:        agentID,
		CreatorID: creatorID,
	})
	if err != nil {
		log.Error().Err(err).Msg("agent.DisableAgent: DisableAgent")
		return httpx.Internal("下架失败")
	}
	if rows == 0 {
		return httpx.NotFound("Agent 不存在")
	}
	return nil
}

// ListMyAgents 创作者中心列表。
func (s *Service) ListMyAgents(ctx context.Context, creatorID uuid.UUID) ([]AgentResponse, error) {
	rows, err := s.queries.ListAgentsByCreator(ctx, creatorID)
	if err != nil {
		log.Error().Err(err).Str("user_id", creatorID.String()).Msg("agent.ListMyAgents")
		return nil, httpx.Internal("查询 Agent 列表失败")
	}
	out := make([]AgentResponse, 0, len(rows))
	for i := range rows {
		out = append(out, s.toAgentResponseWithReadiness(ctx, &rows[i]))
	}
	return out, nil
}

func (s *Service) ListMyAgentsPage(ctx context.Context, creatorID uuid.UUID, opts AgentListOptions) (*AgentListResponse, error) {
	opts = normalizeAgentListOptions(opts)
	params := db.ListAgentsByCreatorPageParams{
		CreatorID:           creatorID,
		Query:               opts.Query,
		Status:              opts.Status,
		Visibility:          opts.Visibility,
		CertificationStatus: opts.CertificationStatus,
		SortBy:              opts.SortBy,
		Limit:               opts.Limit,
		Offset:              opts.Offset,
		SkillIds:            opts.SkillIDs,
	}
	rows, err := s.queries.ListAgentsByCreatorPage(ctx, params)
	if err != nil {
		log.Error().Err(err).Str("user_id", creatorID.String()).Msg("agent.ListMyAgentsPage")
		return nil, httpx.Internal("查询 Agent 列表失败")
	}
	total, err := s.queries.CountAgentsByCreatorFiltered(ctx, db.CountAgentsByCreatorFilteredParams{
		CreatorID:           creatorID,
		Query:               opts.Query,
		Status:              opts.Status,
		Visibility:          opts.Visibility,
		CertificationStatus: opts.CertificationStatus,
		SkillIds:            opts.SkillIDs,
	})
	if err != nil {
		log.Error().Err(err).Str("user_id", creatorID.String()).Msg("agent.ListMyAgentsPage: count")
		return nil, httpx.Internal("查询 Agent 总数失败")
	}
	buckets, err := s.queries.CountAgentBucketsByCreator(ctx, creatorID)
	if err != nil {
		log.Error().Err(err).Str("user_id", creatorID.String()).Msg("agent.ListMyAgentsPage: buckets")
		return nil, httpx.Internal("查询 Agent 统计失败")
	}
	out := make([]AgentResponse, 0, len(rows))
	for i := range rows {
		out = append(out, s.agentListRowToResponse(&rows[i]))
	}
	if s.agentPresenceEnabled() {
		targets := make([]connectionStateTarget, 0, len(out))
		for i := range out {
			item := &out[i]
			targets = append(targets, connectionStateTarget{
				agentID:        rows[i].ID,
				connectionMode: item.ConnectionMode,
				assign:         func(state string) { item.ConnectionState = state },
			})
		}
		attachConnectionStates(ctx, s.queries, targets)
	}
	return &AgentListResponse{
		Items:  out,
		Total:  total,
		Limit:  opts.Limit,
		Offset: opts.Offset,
		Counts: AgentCounts{
			Total:    buckets.Total,
			Online:   buckets.Online,
			Public:   buckets.Public,
			Unlisted: buckets.Unlisted,
			Private:  buckets.Private,
			Pending:  buckets.Pending,
		},
	}, nil
}

// GetMyAgent 创作者按 id 查自己的 Agent（编辑前预填用）。
func (s *Service) GetMyAgent(ctx context.Context, agentID, creatorID uuid.UUID) (*AgentResponse, error) {
	a, err := s.queries.GetAgentByIDForOwner(ctx, db.GetAgentByIDForOwnerParams{
		ID:        agentID,
		CreatorID: creatorID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.NotFound("Agent 不存在")
		}
		log.Error().Err(err).Msg("agent.GetMyAgent: GetAgentByIDForOwner")
		return nil, httpx.Internal("查询 Agent 失败")
	}
	resp := s.toAgentResponseWithReadiness(ctx, &a)
	if s.agentPresenceEnabled() {
		attachConnectionStates(ctx, s.queries, []connectionStateTarget{{
			agentID:        a.ID,
			connectionMode: a.ConnectionMode,
			assign:         func(state string) { resp.ConnectionState = state },
		}})
	}
	return &resp, nil
}

// GetAgentOnboarding 查询创作者侧接入完成度、能力声明和 examples。
func (s *Service) GetAgentOnboarding(ctx context.Context, agentID, creatorID uuid.UUID) (*OnboardingResponse, error) {
	agentRow, err := s.queries.GetAgentByIDForOwner(ctx, db.GetAgentByIDForOwnerParams{
		ID:        agentID,
		CreatorID: creatorID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.NotFound("Agent 不存在")
		}
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("agent.GetAgentOnboarding: GetAgentByIDForOwner")
		return nil, httpx.Internal("查询 Agent 失败")
	}
	if !s.runtimeAttachReadOnlyMode {
		s.ensureOnboardingStatusBestEffort(ctx, agentID)
	}

	status, err := s.queries.GetOnboardingStatusForOwner(ctx, db.GetOnboardingStatusForOwnerParams{
		AgentID:   agentID,
		CreatorID: creatorID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.NotFound("Agent 不存在")
		}
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("agent.GetAgentOnboarding: GetOnboardingStatusForOwner")
		return nil, httpx.Internal("查询接入状态失败")
	}

	var capability *CapabilityResponse
	capRow, err := s.queries.GetAgentCapabilityByAgentID(ctx, agentID)
	if err == nil {
		resp := toCapabilityResponse(&capRow)
		capability = &resp
	} else if !errors.Is(err, pgx.ErrNoRows) {
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("agent.GetAgentOnboarding: GetAgentCapabilityByAgentID")
		return nil, httpx.Internal("查询能力声明失败")
	}

	exampleRows, err := s.queries.ListAgentExamplesByAgentID(ctx, agentID)
	if err != nil {
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("agent.GetAgentOnboarding: ListAgentExamplesByAgentID")
		return nil, httpx.Internal("查询示例失败")
	}
	examples := make([]ExampleResponse, 0, len(exampleRows))
	for i := range exampleRows {
		examples = append(examples, toExampleResponse(&exampleRows[i]))
	}

	return &OnboardingResponse{
		Status:       toOnboardingStatusResponse(&status),
		Capability:   capability,
		Examples:     examples,
		Availability: s.agentAvailability(ctx, agentID, agentRow.ConnectionMode),
	}, nil
}

// UpsertCapability 保存 Agent input/output JSON Schema。
func (s *Service) UpsertCapability(ctx context.Context, agentID, creatorID uuid.UUID, req *UpsertCapabilityRequest) (*CapabilityResponse, error) {
	if req == nil || req.InputSchema == nil || req.OutputSchema == nil {
		return nil, httpx.Unprocessable("input_schema 和 output_schema 必填")
	}
	if err := s.ensureAgentOwner(ctx, agentID, creatorID); err != nil {
		return nil, err
	}
	prepared, err := prepareCapability(req)
	if err != nil {
		return nil, err
	}

	s.ensureOnboardingStatusBestEffort(ctx, agentID)
	var row db.AgentCapability
	if s.pool != nil {
		// The Agent row lock is the mutual exclusion point shared with
		// visibility/lifecycle changes and with workflow external-execution
		// launches, which re-check eligibility and the contract hash under
		// a share lock on the same row.
		err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			var locked int
			if err := tx.QueryRow(ctx, `SELECT 1 FROM agents WHERE id = $1 FOR UPDATE`, agentID).Scan(&locked); err != nil {
				return err
			}
			var upsertErr error
			row, upsertErr = s.queries.WithTx(tx).UpsertAgentCapability(ctx, prepared.upsertParams(agentID, creatorID))
			return upsertErr
		})
	} else {
		row, err = s.queries.UpsertAgentCapability(ctx, prepared.upsertParams(agentID, creatorID))
	}
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.NotFound("Agent 不存在")
		}
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("agent.UpsertCapability: UpsertAgentCapability")
		return nil, httpx.Internal("保存能力声明失败")
	}
	if _, err := s.queries.MarkCapabilitiesSet(ctx, agentID); err != nil {
		log.Warn().Err(err).Str("agent_id", agentID.String()).Msg("agent.UpsertCapability: MarkCapabilitiesSet")
	}
	resp := toCapabilityResponse(&row)
	return &resp, nil
}

// CreateExample 新增 Agent 输入/输出示例。
func (s *Service) CreateExample(ctx context.Context, agentID, creatorID uuid.UUID, req *CreateExampleRequest) (*ExampleResponse, error) {
	if err := validateExampleShape(req); err != nil {
		return nil, err
	}
	if err := s.ensureAgentOwner(ctx, agentID, creatorID); err != nil {
		return nil, err
	}
	count, err := s.queries.CountAgentExamplesByAgentID(ctx, agentID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("agent.CreateExample: CountAgentExamplesByAgentID")
		return nil, httpx.Internal("查询示例数量失败")
	}
	if count >= maxAgentExamples {
		return nil, errAgentExampleLimit()
	}
	if err := s.validateExampleWithCapability(ctx, agentID, req.InputJSON, req.ExpectedOutputJSON); err != nil {
		return nil, err
	}
	prepared, err := prepareExample(req)
	if err != nil {
		return nil, err
	}

	s.ensureOnboardingStatusBestEffort(ctx, agentID)
	row, err := s.queries.CreateAgentExample(ctx, prepared.createParams(agentID, creatorID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.NotFound("Agent 不存在")
		}
		if isCheckViolation(err) {
			return nil, httpx.Unprocessable("示例字段不符合约束")
		}
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("agent.CreateExample: CreateAgentExample")
		return nil, httpx.Internal("创建示例失败")
	}
	if _, err := s.queries.MarkExamplesSet(ctx, db.MarkExamplesSetParams{
		AgentID:     agentID,
		ExamplesSet: true,
	}); err != nil {
		log.Warn().Err(err).Str("agent_id", agentID.String()).Msg("agent.CreateExample: MarkExamplesSet")
	}
	resp := toExampleResponse(&row)
	return &resp, nil
}

// DeleteExample 删除 Agent 示例。
func (s *Service) DeleteExample(ctx context.Context, agentID, exampleID, creatorID uuid.UUID) error {
	rows, err := s.queries.DeleteAgentExampleForOwner(ctx, db.DeleteAgentExampleForOwnerParams{
		ID:        exampleID,
		AgentID:   agentID,
		CreatorID: creatorID,
	})
	if err != nil {
		log.Error().Err(err).Str("example_id", exampleID.String()).Msg("agent.DeleteExample: DeleteAgentExampleForOwner")
		return httpx.Internal("删除示例失败")
	}
	if rows == 0 {
		return httpx.NotFound("示例不存在")
	}
	count, err := s.queries.CountAgentExamplesByAgentID(ctx, agentID)
	if err != nil {
		log.Warn().Err(err).Str("agent_id", agentID.String()).Msg("agent.DeleteExample: CountAgentExamplesByAgentID")
		return nil
	}
	if _, err := s.queries.MarkExamplesSet(ctx, db.MarkExamplesSetParams{
		AgentID:     agentID,
		ExamplesSet: count > 0,
	}); err != nil {
		log.Warn().Err(err).Str("agent_id", agentID.String()).Msg("agent.DeleteExample: MarkExamplesSet")
	}
	return nil
}

// RunDryRun 用首条 example 的 input 调用创作者 endpoint，更新 onboarding 状态。
//
// 流程：
//  1. 校验 Agent 归属（GetAgentByIDForOwner）
//  2. 取首条 example.input_json
//  3. 调 DryRunner（不计费；Runtime 通过持久化 Run 派发）
//  4. 把结果写到 agent_onboarding_status.dry_run_*
//  5. 返回 DryRunResponse
func (s *Service) RunDryRun(ctx context.Context, agentID, creatorID uuid.UUID) (*DryRunResponse, error) {
	return s.runDryRun(ctx, agentID, creatorID, nil)
}

// runDryRun implements RunDryRun. The availability monitor passes a guard so a
// probe result is stored only while the Agent row is still the version that
// was probed and the monitor still holds the Agent's check lock; otherwise it
// returns errAvailabilityResultDiscarded without writing anything.
func (s *Service) runDryRun(
	ctx context.Context,
	agentID, creatorID uuid.UUID,
	guard *availabilityResultGuard,
) (*DryRunResponse, error) {
	if s.dryRunner == nil {
		return nil, httpx.ServiceUnavailable("dry-run 暂不可用")
	}

	agentRow, err := s.queries.GetAgentByIDForOwner(ctx, db.GetAgentByIDForOwnerParams{
		ID:        agentID,
		CreatorID: creatorID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.NotFound("Agent 不存在")
		}
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("agent.RunDryRun: GetAgentByIDForOwner")
		return nil, httpx.Internal("查询 Agent 失败")
	}

	rawInput, err := s.queries.GetFirstExampleInputByAgentID(ctx, agentID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.Unprocessable("请先添加至少 1 条示例后再执行 dry-run")
		}
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("agent.RunDryRun: GetFirstExampleInputByAgentID")
		return nil, httpx.Internal("查询示例失败")
	}

	input := map[string]interface{}{}
	if err := json.Unmarshal(rawInput, &input); err != nil {
		return nil, httpx.Unprocessable("示例 input 不是合法 JSON object，无法 dry-run")
	}
	capability, err := s.queries.GetAgentCapabilityByAgentID(ctx, agentID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.Unprocessable("请先保存能力声明后再执行 dry-run")
		}
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("agent.RunDryRun: GetAgentCapabilityByAgentID")
		return nil, httpx.Internal("查询能力声明失败")
	}
	inputSchema := decodeJSONMap(capability.InputSchema)
	if err := validateJSONAgainstSchema(input, inputSchema, "input_json"); err != nil {
		return nil, httpx.Unprocessable("示例 input 不匹配 input_schema：" + err.Error())
	}
	outputSchema := decodeJSONMap(capability.OutputSchema)

	s.ensureOnboardingStatusBestEffort(ctx, agentID)

	output, errMsg := s.dryRunner.DryRun(ctx, &agentRow, input)
	if errMsg == "" {
		if err := validateJSONAgainstSchema(output, outputSchema, "output"); err != nil {
			errMsg = "output 不匹配 output_schema：" + err.Error()
		}
	}
	result := "pass"
	var errPtr *string
	if errMsg != "" {
		result = "fail"
		e := errMsg
		errPtr = &e
	}

	var availability Availability
	if guard != nil {
		var stored bool
		availability, stored = s.recordGuardedAvailabilityResult(ctx, &agentRow, *guard, result, errMsg,
			&db.UpdateDryRunResultParams{AgentID: agentID, Result: result, Error: errPtr})
		if !stored {
			return nil, errAvailabilityResultDiscarded
		}
	} else {
		availability, err = s.recordCreatorDryRunResult(ctx, &agentRow, result, errMsg, errPtr)
		if err != nil {
			return nil, err
		}
	}

	return &DryRunResponse{
		Result:       result,
		Error:        errPtr,
		Output:       output,
		Availability: availability,
		RepairHints:  repairHintsForDryRun(&agentRow, errMsg),
	}, nil
}

func (s *Service) validateExampleWithCapability(
	ctx context.Context,
	agentID uuid.UUID,
	input map[string]interface{},
	expectedOutput map[string]interface{},
) error {
	capability, err := s.queries.GetAgentCapabilityByAgentID(ctx, agentID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("agent.validateExampleWithCapability")
		return httpx.Internal("查询能力声明失败")
	}
	return validateExampleAgainstSchemas(
		input,
		expectedOutput,
		decodeJSONMap(capability.InputSchema),
		decodeJSONMap(capability.OutputSchema),
	)
}

// CheckSlug 提交前实时校验 slug 是否可用。
func (s *Service) CheckSlug(ctx context.Context, slug string) (*SlugCheckResponse, error) {
	slug = strings.TrimSpace(slug)
	if !isValidSlug(slug) {
		// 格式不合法直接返回 not available（前端拿到 false 给出对应提示）
		return &SlugCheckResponse{Slug: slug, Available: false}, nil
	}
	avail, err := s.queries.CheckSlugAvailable(ctx, slug)
	if err != nil {
		log.Error().Err(err).Msg("agent.CheckSlug: CheckSlugAvailable")
		return nil, httpx.Internal("查询 slug 失败")
	}
	return &SlugCheckResponse{Slug: slug, Available: avail}, nil
}

// BecomeCreator 设置 user.is_creator=true（一键，无审核）。
//
// 成为创作者不经过审核；creator_verified 由实例运营方单独维护。
func (s *Service) BecomeCreator(ctx context.Context, userID uuid.UUID) error {
	rows, err := s.queries.UpdateUserBecomeCreator(ctx, userID)
	if err != nil {
		log.Error().Err(err).Str("user_id", userID.String()).Msg("agent.BecomeCreator: UpdateUserBecomeCreator")
		return httpx.Internal("设置创作者身份失败")
	}
	if rows == 0 {
		return httpx.NotFound("用户不存在")
	}
	return nil
}

// === Admin 接口 ===

// ListPendingForAdmin admin/运营人工处理队列。
func (s *Service) ListPendingForAdmin(ctx context.Context) ([]AgentResponse, error) {
	rows, err := s.queries.ListPendingAgents(ctx)
	if err != nil {
		log.Error().Err(err).Msg("agent.ListPendingForAdmin")
		return nil, httpx.Internal("查询待处理 Agent 失败")
	}
	out := make([]AgentResponse, 0, len(rows))
	for _, r := range rows {
		resp := toAgentResponse(&r.Agent)
		resp.Creator = &Creator{
			ID:          r.CreatorID.String(),
			Email:       r.CreatorEmail,
			DisplayName: r.CreatorName,
		}
		out = append(out, resp)
	}
	return out, nil
}

// RequestCertification 创作者发起认证申请。unreviewed/rejected → pending。
func (s *Service) RequestCertification(ctx context.Context, agentID, creatorID uuid.UUID) error {
	rows, err := s.queries.RequestCertification(ctx, db.RequestCertificationParams{
		ID:        agentID,
		CreatorID: creatorID,
	})
	if err != nil {
		log.Error().Err(err).Msg("agent.RequestCertification")
		return httpx.Internal("申请认证失败")
	}
	if rows == 0 {
		// 区分：不属于该 creator vs 状态不允许重复触发
		a, getErr := s.queries.GetAgentByIDForOwner(ctx, db.GetAgentByIDForOwnerParams{
			ID:        agentID,
			CreatorID: creatorID,
		})
		if getErr != nil {
			if errors.Is(getErr, pgx.ErrNoRows) {
				return httpx.NotFound("Agent 不存在")
			}
			log.Error().Err(getErr).Msg("agent.RequestCertification: GetAgentByIDForOwner")
			return httpx.Internal("查询 Agent 失败")
		}
		return httpx.Conflict("当前认证状态 " + a.CertificationStatus + " 不允许重复申请")
	}
	return nil
}

// CertifyAgent 运营授予认证。pending → certified。
func (s *Service) CertifyAgent(ctx context.Context, agentID uuid.UUID) error {
	rows, err := s.queries.CertifyAgent(ctx, agentID)
	if err != nil {
		log.Error().Err(err).Msg("agent.CertifyAgent")
		return httpx.Internal("授予认证失败")
	}
	if rows == 0 {
		a, getErr := s.queries.GetAgentByID(ctx, agentID)
		if getErr != nil {
			if errors.Is(getErr, pgx.ErrNoRows) {
				return httpx.NotFound("Agent 不存在")
			}
			log.Error().Err(getErr).Msg("agent.CertifyAgent: GetAgentByID")
			return httpx.Internal("查询 Agent 失败")
		}
		return httpx.Conflict("当前认证状态 " + a.CertificationStatus + " 不允许授予认证")
	}
	return nil
}

// RejectCertification 运营拒绝认证申请。pending → rejected。
func (s *Service) RejectCertification(ctx context.Context, agentID uuid.UUID, reason string) error {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return httpx.BadRequest("拒绝原因不能为空")
	}
	rows, err := s.queries.RejectCertification(ctx, db.RejectCertificationParams{
		ID:              agentID,
		RejectionReason: reason,
	})
	if err != nil {
		log.Error().Err(err).Msg("agent.RejectCertification")
		return httpx.Internal("拒绝认证失败")
	}
	if rows == 0 {
		a, getErr := s.queries.GetAgentByID(ctx, agentID)
		if getErr != nil {
			if errors.Is(getErr, pgx.ErrNoRows) {
				return httpx.NotFound("Agent 不存在")
			}
			log.Error().Err(getErr).Msg("agent.RejectCertification: GetAgentByID")
			return httpx.Internal("查询 Agent 失败")
		}
		return httpx.Conflict("当前认证状态 " + a.CertificationStatus + " 不允许拒绝认证")
	}
	return nil
}

// isValidSlug 校验 slug 满足长度 + 字符 regex。
func isValidSlug(s string) bool {
	if len(s) < minSlugLen || len(s) > maxSlugLen {
		return false
	}
	return slugPattern.MatchString(s)
}

// normalizeAuthHeader 空串 → nil（schema 列允许 NULL）。
func normalizeAuthHeader(s string) *string {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	return &s
}

func nextEndpointAuthHeader(existing *string, incoming string, clear bool) *string {
	if clear {
		return nil
	}
	if strings.TrimSpace(incoming) == "" {
		return existing
	}
	return normalizeAuthHeader(incoming)
}

func (s *Service) normalizeCreateAgentSkillIDs(ctx context.Context, in []string) ([]string, error) {
	if len(in) == 0 {
		return []string{}, nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, raw := range in {
		skillID := strings.TrimSpace(raw)
		if skillID == "" {
			continue
		}
		if _, ok := seen[skillID]; ok {
			continue
		}
		seen[skillID] = struct{}{}
		out = append(out, skillID)
	}
	if len(out) > maxAgentSkillIDs {
		return nil, httpx.BadRequest("最多只能声明 5 个 skill")
	}
	for _, skillID := range out {
		if _, err := s.queries.GetSkill(ctx, skillID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, httpx.BadRequest("skill_id 不存在: " + skillID)
			}
			log.Error().Err(err).Str("skill_id", skillID).Msg("agent.CreateAgent: GetSkill")
			return nil, httpx.Internal("校验 skill 失败")
		}
	}
	return out, nil
}

// normalizeTagsForInsert 去前后空格、过滤空 tag、转小写。
// validator 已约束长度 / 数量；这里保证写入数据规范。
//
// 与 market_service.go 中的 normalizeTags（输出归一化）职责不同：
// 此函数处理输入；那边处理输出，故拆成两个函数。
func normalizeTagsForInsert(in []string) []string {
	out := make([]string, 0, len(in))
	for _, t := range in {
		t = strings.ToLower(strings.TrimSpace(t))
		if t == "" {
			continue
		}
		out = append(out, t)
	}
	return out
}

func normalizeAgentListOptions(opts AgentListOptions) AgentListOptions {
	opts.Query = strings.TrimSpace(opts.Query)
	opts.Status = normalizeAgentListFilter(opts.Status, creatorAgentListStatusValues)
	opts.Visibility = normalizeAgentListFilter(opts.Visibility, creatorAgentListVisibilityValues)
	opts.CertificationStatus = normalizeAgentListFilter(opts.CertificationStatus, creatorAgentListCertificationValues)
	opts.SortBy = normalizeAgentListFilter(opts.SortBy, creatorAgentListSortValues)
	opts.SkillIDs = normalizeAgentListSkillIDs(opts.SkillIDs)
	if opts.SortBy == "" {
		opts.SortBy = "created_at"
	}
	if opts.Limit <= 0 {
		opts.Limit = defaultAgentListLimit
	}
	if opts.Limit > maxAgentListLimit {
		opts.Limit = maxAgentListLimit
	}
	if opts.Offset < 0 {
		opts.Offset = 0
	}
	return opts
}

func normalizeAgentListSkillIDs(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, value := range in {
		value = strings.TrimSpace(strings.ToLower(value))
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
		if len(out) >= 5 {
			break
		}
	}
	return out
}

func normalizeAgentListFilter(value string, allowedValues map[string]bool) string {
	value = strings.TrimSpace(strings.ToLower(value))
	if allowedValues[value] {
		return value
	}
	return ""
}

// toAgentResponse db.Agent → API DTO。
//
// Status 字段从三维状态机派生，保留给老前端读：
//   - lifecycle=disabled         → "disabled"
//   - cert=pending               → "pending"
//   - cert=rejected              → "rejected"
//   - 否则                       → "approved"
//
// 新前端应直接读 lifecycle_status / visibility / certification_status。
func toAgentResponse(a *db.Agent) AgentResponse {
	resp := AgentResponse{
		ID:                  a.ID.String(),
		Slug:                a.Slug,
		Name:                a.Name,
		Description:         a.Description,
		EndpointURL:         a.EndpointURL,
		PricePerCallCents:   a.PricePerCallCents,
		Tags:                normalizeTags(a.Tags),
		Status:              deriveLegacyStatus(a),
		LifecycleStatus:     a.LifecycleStatus,
		Visibility:          a.Visibility,
		CertificationStatus: a.CertificationStatus,
		RejectionReason:     a.RejectionReason,
		TotalCalls:          a.TotalCalls,
		TotalRevenueCents:   a.TotalRevenueCents,
		ConnectionMode:      a.ConnectionMode,
		MCPToolName:         a.MCPToolName,
		CreatedAt:           a.CreatedAt.UTC().Format(time.RFC3339),
	}
	// Only non-default call shapes are shown, so the response for every
	// existing Agent is byte-for-byte what it was before transports existed.
	// An absent mcp_transport means legacy_json; an absent header name means
	// the default credential routing.
	if a.ConnectionMode == ConnectionModeMCPServer {
		if transport := mcpclient.NormalizeTransport(a.MCPTransport); transport != mcpclient.TransportLegacyJSON {
			resp.MCPTransport = transport
		}
		if a.EndpointAuthHeaderName != nil && strings.TrimSpace(*a.EndpointAuthHeaderName) != "" {
			name := strings.TrimSpace(*a.EndpointAuthHeaderName)
			resp.EndpointAuthHeaderName = &name
		}
	}
	if a.CertifiedAt != nil {
		ts := a.CertifiedAt.UTC().Format(time.RFC3339)
		resp.CertifiedAt = &ts
	}
	return resp
}

func (s *Service) agentListRowToResponse(row *db.ListAgentsByCreatorPageRow) AgentResponse {
	resp := toAgentResponse(&row.Agent)
	availability := availabilityResponse(
		row.AvailabilityStatus,
		row.AvailabilityLastSuccessfulRunAt,
		row.AvailabilityLastFailedRunAt,
		row.AvailabilityLastCheckedAt,
		row.AvailabilityConsecutiveFailures,
	)
	if isQueuedRuntimeConnectionMode(row.ConnectionMode) {
		availability = availabilityForRuntimeSession(availability, row.RuntimeOnline)
	}
	readiness := readinessForAgent(
		row.Slug,
		row.LifecycleStatus,
		row.Visibility,
		row.CertificationStatus,
		availability,
		0,
		nil,
	)
	resp.Availability = &availability
	resp.Readiness = &readiness
	resp.CallsThisMonth = row.CallsThisMonth
	resp.RevenueThisMonth = row.RevenueThisMonth
	resp.SkillIDs = append([]string(nil), row.SkillIds...)
	return resp
}

// deriveLegacyStatus 用三维字段还原老的 status 文案（仅给老消费者读）。
func deriveLegacyStatus(a *db.Agent) string {
	switch {
	case a.LifecycleStatus == "disabled":
		return "disabled"
	case a.CertificationStatus == "pending":
		return "pending"
	case a.CertificationStatus == "rejected":
		return "rejected"
	default:
		return "approved"
	}
}

// recordCreatorDryRunResult stores a creator-triggered dry-run result (the
// onboarding dry-run row, then the availability snapshot) in one transaction
// that first share-locks the Agent while it still has the probed connection
// target and endpoint credential. If the owner repointed the Agent while the
// probe ran, nothing is stored and the caller gets a Conflict: the result
// describes a target the Agent no longer uses. Other persistence failures stay
// best-effort as before: they are logged and the current availability is
// returned.
func (s *Service) recordCreatorDryRunResult(
	ctx context.Context,
	agent *db.Agent,
	result, errMsg string,
	errPtr *string,
) (Availability, error) {
	var snapshot db.AgentAvailabilitySnapshot
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.queries.WithTx(tx)
		if err := lockReachabilityEvidenceTarget(ctx, q, agent); err != nil {
			return err
		}
		if _, err := q.UpdateDryRunResult(ctx, db.UpdateDryRunResultParams{
			AgentID: agent.ID,
			Result:  result,
			Error:   errPtr,
		}); err != nil {
			return err
		}
		var err error
		if result == "pass" {
			snapshot, err = q.MarkAgentAvailabilitySuccess(ctx, agent.ID)
		} else {
			snapshot, err = q.MarkAgentAvailabilityFailure(ctx, agent.ID)
		}
		return err
	})
	if errors.Is(err, errEvidenceTargetChanged) {
		log.Info().Str("agent_id", agent.ID.String()).
			Msg("agent.RunDryRun: connection changed during dry-run, result discarded")
		return Availability{}, httpx.Conflict("Agent 连接设置在 dry-run 期间已变化，结果未保存，请重新执行 dry-run")
	}
	if err != nil {
		log.Warn().Err(err).Str("agent_id", agent.ID.String()).Str("result", result).Str("error", errMsg).
			Msg("agent.RunDryRun: record result")
		return s.agentAvailability(ctx, agent.ID, agent.ConnectionMode), nil
	}
	return s.runtimeAwareAvailability(ctx, agent.ID, agent.ConnectionMode, availabilityFromSnapshot(snapshot)), nil
}

// recordGuardedAvailabilityResult writes a monitor result the same way the
// creator path does (the onboarding dry-run row when dryRunResult is set, then
// the availability snapshot), in one transaction on the session that holds the
// Agent's check lock: if that session is lost the transaction cannot commit,
// so another replica that takes over the lock never races this write. The
// Agent row must still have the updated_at the check read and stays
// share-locked until commit. Any guard or persistence failure reports false
// and writes nothing; the caller then sends no alert.
func (s *Service) recordGuardedAvailabilityResult(
	ctx context.Context,
	agent *db.Agent,
	guard availabilityResultGuard,
	result, errMsg string,
	dryRunResult *db.UpdateDryRunResultParams,
) (Availability, bool) {
	var snapshot db.AgentAvailabilitySnapshot
	var err error
	if guard.lockConn == nil {
		err = errors.New("availability check lock connection is closed")
	} else {
		err = pgx.BeginFunc(ctx, guard.lockConn, func(tx pgx.Tx) error {
			q := s.queries.WithTx(tx)
			if _, err := q.LockAgentIfUnchangedSince(ctx, db.LockAgentIfUnchangedSinceParams{
				ID:        agent.ID,
				UpdatedAt: agent.UpdatedAt,
			}); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return errAvailabilityResultDiscarded
				}
				return err
			}
			if dryRunResult != nil {
				// Unlike the creator path, a failed onboarding write aborts the
				// whole result: nothing is stored and no alert is sent.
				if _, err := q.UpdateDryRunResult(ctx, *dryRunResult); err != nil {
					return err
				}
			}
			var err error
			if result == "pass" {
				snapshot, err = q.MarkAgentAvailabilitySuccess(ctx, agent.ID)
			} else {
				snapshot, err = q.MarkAgentAvailabilityFailure(ctx, agent.ID)
			}
			if err != nil {
				return err
			}
			if s.availabilityResultBeforeCommit != nil {
				s.availabilityResultBeforeCommit(ctx, agent.ID)
			}
			return nil
		})
	}
	if errors.Is(err, errAvailabilityResultDiscarded) {
		log.Info().Str("agent_id", agent.ID.String()).
			Msg("agent.RunDueAvailabilityChecks: agent changed during check, result discarded")
		return Availability{}, false
	}
	if err != nil {
		log.Warn().Err(err).Str("agent_id", agent.ID.String()).Str("result", result).Str("error", errMsg).
			Msg("agent.RunDueAvailabilityChecks: result not stored, discarded")
		return Availability{}, false
	}
	return s.runtimeAwareAvailability(ctx, agent.ID, agent.ConnectionMode, availabilityFromSnapshot(snapshot)), true
}

func availabilityFromSnapshot(snapshot db.AgentAvailabilitySnapshot) Availability {
	return availabilityResponse(
		snapshot.AvailabilityStatus,
		snapshot.LastSuccessfulRunAt,
		snapshot.LastFailedRunAt,
		snapshot.LastCheckedAt,
		snapshot.ConsecutiveFailures,
	)
}

func (s *Service) agentAvailability(ctx context.Context, agentID uuid.UUID, connectionMode string) Availability {
	return currentAgentAvailability(ctx, s.queries, agentID, connectionMode)
}

func (s *Service) runtimeAwareAvailability(ctx context.Context, agentID uuid.UUID, connectionMode string, availability Availability) Availability {
	return runtimeAwareAvailabilityFor(ctx, s.queries, agentID, connectionMode, availability)
}

func (s *Service) toAgentResponseWithReadiness(ctx context.Context, a *db.Agent) AgentResponse {
	return agentResponseWithReadiness(ctx, s.queries, a)
}

// currentAgentAvailability reads the stored availability snapshot (unknown
// when absent) and applies the live Runtime Session signal.
func currentAgentAvailability(ctx context.Context, q *db.Queries, agentID uuid.UUID, connectionMode string) Availability {
	snapshot, err := q.GetAgentAvailabilitySnapshot(ctx, agentID)
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			log.Warn().Err(err).Str("agent_id", agentID.String()).Msg("agent.agentAvailability")
		}
		return runtimeAwareAvailabilityFor(ctx, q, agentID, connectionMode, availabilityResponse("unknown", nil, nil, nil, 0))
	}
	return runtimeAwareAvailabilityFor(ctx, q, agentID, connectionMode, availabilityFromSnapshot(snapshot))
}

func runtimeAwareAvailabilityFor(ctx context.Context, q *db.Queries, agentID uuid.UUID, connectionMode string, availability Availability) Availability {
	if !isQueuedRuntimeConnectionMode(connectionMode) {
		return availability
	}
	hasRuntime, err := q.HasActiveRuntimeSessionForAgent(ctx, agentID)
	if err != nil {
		log.Warn().Err(err).Str("agent_id", agentID.String()).Msg("agent.runtimeAwareAvailability")
		return availability
	}
	return availabilityForRuntimeSession(availability, hasRuntime)
}

// agentResponseWithReadiness is the owner-facing Agent DTO with current
// availability, readiness and declared skill IDs (best effort).
func agentResponseWithReadiness(ctx context.Context, q *db.Queries, a *db.Agent) AgentResponse {
	resp := toAgentResponse(a)
	availability := currentAgentAvailability(ctx, q, a.ID, a.ConnectionMode)
	readiness := readinessForAgent(
		a.Slug,
		a.LifecycleStatus,
		a.Visibility,
		a.CertificationStatus,
		availability,
		0,
		nil,
	)
	resp.Availability = &availability
	resp.SessionIsolation = currentAgentSessionIsolation(ctx, q, a.ID, a.ConnectionMode)
	resp.Readiness = &readiness
	attachAgentSkillIDsBestEffort(ctx, q, &resp, a.ID)
	return resp
}

func currentAgentSessionIsolation(ctx context.Context, q *db.Queries, agentID uuid.UUID, connectionMode string) string {
	status, err := coreruntime.AgentSessionIsolation(ctx, q, agentID, connectionMode)
	if err != nil {
		log.Warn().Err(err).Str("agent_id", agentID.String()).Msg("agent.currentAgentSessionIsolation")
	}
	return status
}

func attachAgentSkillIDsBestEffort(ctx context.Context, q *db.Queries, resp *AgentResponse, agentID uuid.UUID) {
	skills, err := q.ListAgentSkills(ctx, agentID)
	if err != nil {
		log.Warn().Err(err).Str("agent_id", agentID.String()).Msg("agent.attachAgentSkillIDs")
		return
	}
	resp.SkillIDs = make([]string, 0, len(skills))
	for _, skill := range skills {
		resp.SkillIDs = append(resp.SkillIDs, skill.ID)
	}
}

func repairHintsForDryRun(agent *db.Agent, errMsg string) []string {
	if strings.TrimSpace(errMsg) == "" {
		return nil
	}
	hints := []string{}
	switch agent.ConnectionMode {
	case ConnectionModeRuntime:
		hints = append(hints,
			"确认 Runtime Worker 使用 mTLS 设备证书和含 agent:pull scope 的 Agent Token 建立 Runtime Session。",
			"只需配置 OPENLINKER_URL；Runtime Worker 会自动发现连接地址。建议使用 auto：优先建立 WebSocket，网络不适合时自动切换到长轮询，并沿用同一 Session、lease、ACK、resume 与本地 spool。",
		)
	case ConnectionModeMCPServer:
		hints = append(hints,
			"确认 MCP Server 地址可被 OpenLinker 访问，且工具名与 mcp_tool_name 配置一致。",
			"检查示例 input 是否能被目标 MCP tool 接受，并返回 JSON object。",
		)
	default:
		hints = append(hints,
			"确认 endpoint_url 可访问、认证头有效，并在超时时间内返回 2xx。",
			"确认响应是 JSON object；如返回 { output: {...} }，平台会自动读取 output。",
		)
	}
	if strings.Contains(errMsg, "schema") || strings.Contains(errMsg, "不匹配") {
		hints = append(hints, "根据当前 input_schema / output_schema 调整示例或 Agent 输出字段。")
	}
	if strings.Contains(strings.ToLower(errMsg), "timeout") || strings.Contains(errMsg, "超时") {
		hints = append(hints, "缩短 Agent 首包响应时间，或把长任务改成先返回运行已接收再通过事件上报进度。")
	}
	return hints
}

func (s *Service) ensureOnboardingStatusBestEffort(ctx context.Context, agentID uuid.UUID) {
	if err := s.queries.EnsureOnboardingStatus(ctx, agentID); err != nil && !isUndefinedTable(err) {
		log.Warn().Err(err).Str("agent_id", agentID.String()).Msg("agent.ensureOnboardingStatusBestEffort")
	}
}

func (s *Service) ensureAgentOwner(ctx context.Context, agentID, creatorID uuid.UUID) error {
	if _, err := s.queries.GetAgentByIDForOwner(ctx, db.GetAgentByIDForOwnerParams{
		ID:        agentID,
		CreatorID: creatorID,
	}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return httpx.NotFound("Agent 不存在")
		}
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("agent.ensureAgentOwner")
		return httpx.Internal("查询 Agent 失败")
	}
	return nil
}

func toCapabilityResponse(c *db.AgentCapability) CapabilityResponse {
	return CapabilityResponse{
		ID:           c.ID.String(),
		AgentID:      c.AgentID.String(),
		InputSchema:  decodeJSONMap(c.InputSchema),
		OutputSchema: decodeJSONMap(c.OutputSchema),
		Summary:      c.Summary,
		Version:      c.Version,
		PublishedAt:  c.PublishedAt.UTC().Format(time.RFC3339),
		UpdatedAt:    c.UpdatedAt.UTC().Format(time.RFC3339),
	}
}

func toExampleResponse(e *db.AgentExample) ExampleResponse {
	resp := ExampleResponse{
		ID:        e.ID.String(),
		AgentID:   e.AgentID.String(),
		Title:     e.Title,
		InputJSON: decodeJSONMap(e.InputJSON),
		SortOrder: e.SortOrder,
		CreatedAt: e.CreatedAt.UTC().Format(time.RFC3339),
		UpdatedAt: e.UpdatedAt.UTC().Format(time.RFC3339),
	}
	if len(e.ExpectedOutputJSON) > 0 {
		resp.ExpectedOutputJSON = decodeJSONMap(e.ExpectedOutputJSON)
	}
	return resp
}

func toOnboardingStatusResponse(s *db.AgentOnboardingStatus) OnboardingStatusResponse {
	resp := OnboardingStatusResponse{
		AgentID:          s.AgentID.String(),
		EndpointSet:      s.EndpointSet,
		CapabilitiesSet:  s.CapabilitiesSet,
		ExamplesSet:      s.ExamplesSet,
		DryRunPassed:     s.DryRunPassed,
		DryRunLastResult: s.DryRunLastResult,
		DryRunError:      s.DryRunError,
		UpdatedAt:        s.UpdatedAt.UTC().Format(time.RFC3339),
	}
	if s.DryRunAt != nil {
		ts := s.DryRunAt.UTC().Format(time.RFC3339)
		resp.DryRunAt = &ts
	}
	return resp
}

func decodeJSONMap(raw []byte) map[string]interface{} {
	out := map[string]interface{}{}
	if len(raw) == 0 {
		return out
	}
	_ = json.Unmarshal(raw, &out)
	return out
}

// isUniqueViolation Postgres UNIQUE 约束冲突（SQLSTATE 23505）。
func isUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	type sqlState interface{ SQLState() string }
	var ss sqlState
	if errors.As(err, &ss) {
		return ss.SQLState() == "23505"
	}
	return false
}

// isCheckViolation Postgres CHECK 约束冲突（SQLSTATE 23514）。
func isCheckViolation(err error) bool {
	if err == nil {
		return false
	}
	type sqlState interface{ SQLState() string }
	var ss sqlState
	if errors.As(err, &ss) {
		return ss.SQLState() == "23514"
	}
	return false
}

func isBrowserExecutionProfileVisibilityViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) &&
		pgErr.Code == "23514" &&
		pgErr.ConstraintName == "agents_browser_execution_profile_private"
}

func isBrowserExecutionProfileRuntimeViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) &&
		pgErr.Code == "23514" &&
		pgErr.ConstraintName == "agents_browser_execution_profile_runtime"
}

func isUndefinedTable(err error) bool {
	if err == nil {
		return false
	}
	type sqlState interface{ SQLState() string }
	var ss sqlState
	if errors.As(err, &ss) {
		return ss.SQLState() == "42P01"
	}
	return false
}
