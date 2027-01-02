# 多人协作使用与接口契约

本文对应当前 Core 源码和 PostgreSQL 16 迁移链。部署者先看开关和收尾流程，客户端开发者可从创建事项的两次请求开始。功能是否可用取决于目标实例、主库和当前身份，本文不代表任何版本已发布或部署。

## 选择要开放的能力

个人的 Task、Run、终端、凭据和未分享的会话仍按各自权限访问。把一次运行的结论交给同事时，可以只写事项和证据摘要。确实需要对方调用 Agent、看到会话历史或确认工具调用时，分别办理相应授权。

| 能力 | 入口及依赖 | 允许的协作范围 |
|---|---|---|
| M 事项 | `WORK_ITEMS_MODE=on` | 发起、接任、交付、验收和个人待办。通知另开 `WORK_NOTICES_ENABLED=true` |
| S 来源 | M 加 `WORK_SOURCES_ENABLED=true` | 从本人合格运行中选择来源。引用受邀调用还要 P1 和 `WORK_P1_SOURCES_ENABLED=true` |
| P1 私有 Agent | `AGENT_SHARING_MODE=on`，可独立启用 | 指定 Agent 的调用权及有限管理摘要 |
| B1 分工 | M 加 `parts:on` | 子事项、片段同意、组装和评论 |
| B2 联审与文件 | M 加 `consensus:on` 或 `files:on`，两项分别控制 | 多席一致验收、交付文件 |
| C1 / P2 共享会话 | M 加 `sessions:on` | 在专用会话中观察或提议，所有者决定是否发出 |
| C1 / P3 机器交互 | `interactions:on`，可独立启用 | 执行中提问和工具审批，按 Agent 策略与 Worker 能力决定 |
| C2 分阶段执行 | M、`sessions:on,flows:on` 和可执行的 Workflow | 执行人逐阶段确认，独立判断是否交付 |
| C3 周期计划 | M 加 `plans:on` | 本人生成草稿或定期调用一个符合条件的 Agent |
| D 名册 | M 加 `rosters:on` | 成员管理、受限统计和个人交接。名册不授予事项、运行、会话或 Agent 权限 |

## 自托管配置

1. 按 [迁移说明](../migrations/README.md) 核实前置状态、停写窗口和恢复预案。使用与 API 相同的 Core 源码，先注入服务需要的环境变量。在 Core 根目录执行以下命令，`up` 会写目标库。协作相关变更从 110 到 118，须执行完整链并确保所有 Runtime 消费实例兼容当前契约。

   ```sh
   go run ./cmd/api migrate check
   MIGRATIONS_DIR=./migrations go run ./cmd/api migrate up
   go run ./cmd/api migrate check
   ```

   确认 `up` 成功且 `check` 显示 `current`。`check` 只核验结构，无法证明账号回填完成。新库迁移后仍处于 `hard_maintenance`。按受控 Runtime 切换流程退出维护，停掉旧契约实例，确认 `/readyz` 成功后再接流。共享部署还须分别核实 Core 和 Cloud 的迁移状态。

2. [环境模板](../.env.example) 默认关闭 Agent 分享和事项，三个布尔开关均为 `false`，扩展列表为空。`WORK_EXTENSIONS` 是逗号分隔的 `名称:状态`，不要加空格或重复名称。`on` 开放，`finishing` 仅允许该扩展支持的收尾动作，`disabled` 或本机省略即禁用。关闭功能不会自动降低已发布的验收要求。启用流程时请同时启用会话。
3. 所有副本设置同一个独立的 `WORK_BINDING_SECRET`，非空值至少 32 字节。API 留空时依次回退到 `RUNTIME_PKI_MASTER_SECRET` 和 `JWT_SECRET`，运维命令必须显式注入有效值。避免随意轮换导致确认和外部证据无法核验。可选 `WORK_DEPLOYMENT_ID` 须精确匹配 `work_mode.deployment`，不匹配会拒绝服务。不要把真实密钥或账号清单提交到仓库。
4. **在首次开放前决定试点范围。** 普通 API 启动时准备账号并核验主库，只在 `mode=off`、`mode_epoch=1`、`incarnation=1` 时初始化模式。`WORK_PILOT_USERS` 用逗号分隔非零、小写、带连字符的账号 UUID，空值或 `*` 默认全员。主库仍为 `off`、未曾进入 `on` 或 `blocked`、`invite_epoch=1`、`incarnation=1` 且没有显式名单时，Core 的 `WORK_ITEMS_MODE=on` 或 `work-admin mode` 请求 `on` 会在同一事务内登记非空名单，保留已撤出的账号限制。若先单开 P3 推进了 `mode_epoch`，后续 Core 启动可登记首次名单，但模式仍为 `off`，须再用 `work-admin mode` 显式开放。以后改环境并重启不会覆盖名单。切换前在可信管理连接中核实默认范围及已治理的账号例外。

   ```sql
   SELECT mode, mode_epoch, invite_epoch, incarnation, ready, verified,
          pilot_users IS NULL AS all_by_default
   FROM work_mode WHERE singleton
   ```

5. 主库负责后续变更。各实例的本地配置可进一步收紧入口。向每个入口查询 `GET /.well-known/openlinker.json`，检查 `features` 下的 `agent_sharing`、`work_items`、`work_notices_v1`、`work_sources_v1`、`work_p1_sources_v1`、`work_extensions_v1`。字段缺失按不可用处理。再用实际试点和非试点账号检查授权。发现文档不保证某个对象可读写。

## M 客户端写入与断线恢复

本节及后文的事项、会话、计划等路径相对 `/api/v1/collaboration`。使用当前 Web 登录会话，恰好一个 `Authorization: Bearer <登录令牌>` 请求头。普通 User Token 不可代替该登录会话。公共路由和请求校验见 [HTTP 入口](../pkg/collaboration/http.go)，操作票状态与重放规则见 [操作票实现](../pkg/collaboration/operations.go)。响应按 `private, no-store` 处理。P1 和 P3 有独立接口，见下文。

先读 `GET /capabilities`，核对 `schema`、`deployment`、`account_ref`、`login_version`、`mode`、`features` 和 `allowed_actions`。后两项列出可见能力和动作，具体对象仍按任期和当前状态核验。切换账号、登录版本或部署后，清除旧会话中的待提交数据。

### 从草稿开始

第一次请求为 `POST /operations`，使用 `Content-Type: application/json`。`intent_id` 拼接 `/capabilities` 返回的 `intent_window`、一个点和客户端新生成的 UUID。示例中的尖括号均须用真实返回值替换。`target` 只含路由参数，`condition` 填服务端修订字符串，无条件时为 `null`。

```json
{
  "schema": 1,
  "intent_id": "<intent_window>.eab9d0c9-80bc-4825-9c07-6734f6554f51",
  "kind": "item.create",
  "target": {},
  "condition": null,
  "input": {
    "create_id": null,
    "draft": {
      "title": "核对月报",
      "criteria": [{"text": "汇总金额与明细相符"}],
      "due_at": null,
      "due_zone": null,
      "external_ref": null
    }
  }
}
```

首次签发返回 201，记录 `op_ref`、`create_id`，仅本次取得 `key`。第二次请求为 `POST /items`，同一身份，增加 `X-Collaboration-Schema: 1`、`Idempotency-Key: <key>`。只发送原 `input`，将 `create_id` 换成签发值。

```json
{
  "create_id": "<create_id>",
  "draft": {
    "title": "核对月报",
    "criteria": [{"text": "汇总金额与明细相符"}],
    "due_at": null,
    "due_zone": null,
    "external_ref": null
  }
}
```

成功响应含 `schema, op_ref, kind, state, replayed, result`，从 `result.item_id` 取事项。后续每个动作都重新申请操作票。例如取 `GET /items/:item_id` 的 `revision` 为 `J1` 时，发布票用 `target={"item_id":"<item_id>"}` 和 `condition="J1"`，实际发布请求带 `If-Match: "J1"`，双引号必填。无条件动作省略该头。写请求禁止附带查询参数。

### 不确定时先查，再决定是否重试

- 意图窗口及新票的准入期各为 24 小时，以 `window_expires_at` 和 `admit_until` 为准。票保留 30 天，见 `retain_until`。重复签发同一意图且输入相同返回 200，不再给 `key`。用 `GET /operations?intent_id=…` 或 `GET /operations/:op_ref` 核实，草稿另可用 `GET /creations` 查找。
- `open` 且仍持有密钥时，只能用同一键、目标、条件和输入重试。若已丢失密钥或决定放弃，向 `POST /operations/:op_ref/settle` 发 `{}`，确认已变为 `closed_unused` 后再决定是否新建意图。签发和结清均不带幂等键及版本头。
- `committed` 表示已提交。原键重放成功返回 200 和 `replayed=true`，可见信息仍受当前权限约束。邀请片段、核对码、披露预览和确认值等一次性内容不会通过重放补发。`rejected` 应按拒绝原因修正。网络中断、503 或查不到记录不能证明一次执行从未发生。
- 404 可表示当前不可见，409 包括意图、键或版本冲突，410 可能是票已失效，422 检查字段与业务约束，428 检查条件头，429 遵守 `Retry-After`。冲突后重新读取对象并让操作者核对变更。密钥、邀请、确认值及正文都不要写入日志或 URL。

## M 从发布到验收

下文用 `I` 代表 `/items/:item_id`，`D` 代表 `I/deliveries/:delivery_id`。除明确标出 GET、PATCH、PUT 外，动作均用 POST。括号中的字母是条件前缀。例如 `J` 使用完整事项修订 `J1`，`F` 使用 `F` 加邀请的当前 `version`。席位 `O` 为发起人，`L` 为负责人，`R1` 到 `R5` 为验收席。任期标识从当前响应取，不能用账号标识代替。

### 发布与接任

- 用 `GET /items`、`GET I`、`GET I/activity` 和 `GET I/staffing` 查看列表、详情、动态和席位。`item.edit` 用 `PATCH I`（J）提交 `{"draft":…}`。验收标准为 1 至 20 条，截止时间和时区同时为空或同时提供带偏移的时间和匹配的 IANA 时区。
- `item.publish` 发送到 `I/publish`（J）。下面示例由发起人兼任验收，另请一人负责。`mode/policy/initial_reviewer` 还接受 `request/assignable/pending`、`request/independent/pending`、`self/independent/pending`。自办由发起人兼任 L，独立验收排除发起人及历任 L。

```json
{
  "owner_term": "<当前 O 任期>",
  "mode": "request",
  "policy": "assignable",
  "initial_reviewer": "owner",
  "brief_ref": "<当前 brief_ref>",
  "extensions": {}
}
```

1. O 用 `offer.issue` 向 `I/offers`（J）首次邀请 L，输入 `{"owner_term":"<O>","slot":"L","incumbent":null,"replace":null,"reason_code":"initial"}`。换任时带当前 `incumbent` 的 `term_id, term_version`，原因用 `handoff` 或 `availability`。替换旧邀请还要带 `replace` 的 `offer_id, version`。
2. 将一次性 `fragment` 私下交给对方。对方登录后用 `offer.apply` 向 `/offers/apply` 提交 `{"token":"<fragment>"}`。申请人通过 `GET /offers?view=mine` 和 `GET /offers/:offer_id` 查看申请及核对码。O 在 `GET I/staffing` 的 `offers` 中核对对应席位。
3. O 通过独立通道核实申请人和核对码，再用 `offer.verify` 向 `/offers/:offer_id/verify`（F）发送 `owner_term, slot, applicant_ref, check_code`。对方检查最新简报和影响，用 `offer.accept` 向同一邀请的 `/accept`（F）发送 `slot, brief_ref, effects_ref`。接任成功才切换任期。拒绝与撤销分别用 `offer.decline` 的 `/decline`（F，空对象）和 `offer.revoke` 的 `/revoke`（F，`owner_term`）。
4. 需要补验收人时按席位重复邀请。允许发起人自任验收时，`seat.take` 用 `I/take-review`（J），带 `owner_term, slot, reason_code, close_offer`，原因是 `owner_take`。新任期不会继承前任的交付查看权，历史内容仍要求原披露范围和当前任期同时满足。

### 提问、交付和决定

L 读 `GET I/work` 取得当前 `lead_term`、修订和标准。阻塞事项经 `GET I/blockers` 查看。`blocker.open` 用 `I/blockers`（J），输入 `lead_term, kind, mode, text`，类别可选 `access, material, execution, other`，模式为记录 `record` 或询问他人 `ask_owner`。O 用 `blocker.answer` 向 `I/blockers/:blocker_id/answer`（J）答复，L 用 `blocker.resolve` 向 `/resolve`（J）结束，均绑定双方任期和 `blocker_version`。

L 用 `delivery.preview` 向 `I/previews`（J）发以下输入。每项 `criterion_id` 必须取自 `GET I/work` 的 `criteria[].id`，按简报的原顺序逐个填写，结果为 `met`、`unmet` 或 `unchecked`。

```json
{
  "lead_term": "<当前 L 任期>",
  "draft": {
    "summary": "已核对本月所有明细",
    "findings": [
      {"criterion_id": "<标准 UUID>", "result": "met", "evidence": "汇总和明细合计均为 260", "evidence_ref": null}
    ],
    "source_ref": null,
    "extensions": {}
  }
}
```

查阅返回的 `disclosure`，确认接收人、正文、附件和关闭影响。在 10 分钟有效期内用 `delivery.submit` 向 `I/deliveries`（J）提交同一输入，顶层补上 `preview_id` 与 `confirmation`。内容、版本、席位或来源变化时重新预览。运行成功、文件就绪或流程结束均不能自动交付。

- 用 `GET I/deliveries`、`GET D`、`GET D/body` 和 `GET I/reviews/:review_id` 查看。单席 `review.decide` 用 `I/reviews/:review_id/decision`（J），输入为原样返回的 `base` 及 `decision`。所有标准均满足时可用 `{"outcome":"accepted","criterion_ids":["<标准 UUID>"],"reason":null}`，须列出全部标准。退修用 `changes_requested`，按原顺序列出至少一条且覆盖所有未满足或未核对项，并填写原因。
- 仍在待审时，L 可用 `review.withdraw` 或 `round.withdraw` 向对应评审或会签轮次的 `/withdraw`（J）提交 `{"base":…}`。撤回、作废、退修和签收须分别展示。凭据通过 `GET /proofs/:proof_ref` 核验。
- O 取消用 `item.cancel` 向 `I/cancel`（J）发 `owner_term, reason_code`。放弃草稿为 `abandon`，发布后为 `no_longer_needed` 或 `changed_scope`。`term.end` 用 `I/terms/:term_id/end`（T），输入 `actor_term, reason_code`。本人离任填 `leave`，O 移除他人填 `remove`。
- 即使事项常规入口关闭，已核验的登录用户仍可用 `GET /access/terms` 查本人可结束的非 O 任期。使用该响应的独立窗口，在 `/access/operations` 办理签发、查询和结清。`access.end` 用 `/access/terms/:term_ref/end`（T），输入 `{"authority":"self","reason_code":"leave"}` 或 `{"authority":"owner","reason_code":"remove"}`。恢复未核验时不能绕过隔离。账号恢复或重新加入试点不会恢复旧任期。

### 个人待办和通知

`GET /actions` 可按 `view=visible`、`snoozed`、`all`、`verify` 或 `offers` 筛选，`sort` 取 `priority` 或 `oldest`。分页传 `limit` 和服务端游标 `cursor`，更改条件后从第一页重查。`GET /preferences/:subject` 后用 `preference.set` 执行 PUT（P 加 `preference_version`），传 `type, value`。按动作暂缓、按事项归档，通知开启后可调整 `subscribe`。

开启通知后用 `GET /notices`、`GET /notices/:notice_id` 和 `GET /notices/:notice_id/target`。`notice.read` 向 `/notices/:notice_id/read`（N 加 `notice_version`）发送 `{}`，`notice.range` 向 `/notices/read-through`（N 加 `snapshot_version`）发送 `scope, snapshot_ref, page_ref`。仅本页设 `page`，全部筛选结果设 `filtered` 且 `page_ref=null`。归档、已读和订阅只影响本人视图，打开目标时重新授权。

## S 与 P1 来源和受邀调用

**S** 开启后，`GET /eligible-runs` 仅列出符合条件的本人 Web 直接运行。只有创建时已记录来源、成功结束且在 180 天有效期内的同步或异步调用可选，不为历史或重放补记。交付草稿的 `source_ref` 使用列表返回值，预览和提交都会重新检查。披露事实限于成功状态与秒级完成时间。不要在摘要中粘贴原始请求、运行定位符或凭据。

**P1** 以下路径相对 `/api/v1`。所有者通过 `PUT /creator/agents/:id/owner-settings` 确认风险并启用邀请，`POST /creator/agents/:id/collaborators/invitations` 选择 `caller` 或 `manager`。申请人用 Web 会话调用 `POST /collaboration/invitations/preview` 和 `/apply`，所有者核对账号及短码后向 `/creator/agents/:id/collaborators/:grantId/confirm` 提交当前版本。`GET /collaboration/shared-agents` 查看已获授权对象。两种角色均可调用，管理者额外读取有限摘要。受邀运行用作 S 来源时须同时开启 `WORK_SOURCES_ENABLED`、`WORK_P1_SOURCES_ENABLED` 和 `AGENT_SHARING_MODE=on`。

Runtime 执行宿主须先隔离工作目录、凭据、日志和会话，再显式接受受邀调用并声明 `collab_callers.v1`。Browser 不在范围内。`AGENT_PRESENCE_ENABLED` 独立控制在线状态。P1 的 User Token 范围、授权快照、撤销和停用前检查见 [私有 Agent 分享](agent-sharing.md)。

## B1 分工、组装和评论

发布子项直接占用发起人和部署的未结额度，不消耗中间草稿名额。保存相同内容或重复确认相同用途不重复计正文。交付时由承办人承担本次写入的用量。除规范化请求外，Core 会计入实际复制的非空贡献正文和来源事实，以及完整文件清单超过原始引用的字节。文件分片另计。额度不足时本次交付整体回滚，可在预览与许可仍有效时重试。历史已计入的用量不追溯重算。

1. 发布时可提供 `extensions.parts`，元素含 `criterion_ids, requirement`。L 也可经 `GET I/parts` 查看，再用 `part.create` 向 `I/parts`（J）补建，最多 10 个。`part.child` 用 `I/parts/:part_id/children`（J），提交 `lead_term, generation, draft, purpose, accept_dual_role`。父项 L 明确同意兼任子项 O 和唯一验收人。子项成员没有父项的通用查看权。
2. 子项交付时通过 `draft.extensions.assembly` 声明 `link_ref, ranges, sole_author, can_disclose`。每段指定 `field, criterion_id, start, end`。按服务端文本的 Unicode 码点计算左闭右开区间，边界不得切断字形簇。不要使用 UTF-8 字节或 JavaScript 的 UTF-16 索引。
3. 父项 L 用 `assembly.create` 向 `I/assemblies`（J）提交 `lead_term, target_version, draft, selections`。从 `GET I/assemblies/current` 读取，`assembly.edit` 用 `PATCH /assemblies/:draft_id`（A），`assembly.request` 和 `assembly.abandon` 分别用 `/request-consent`、`/abandon`（A）。
4. 作者读 `GET /inclusions` 和 `GET /inclusions/:inclusion_id`，通过同一资源下 `/agree`、`/decline`、`/revoke`（K，`inclusion.*`）选择。每次绑定 `draft_id, content_rev, disclosure_ref`，内容变化要重新取得同意。父项使用当前组装返回的 `submission` 填入交付的 `draft.extensions.assembly`。已消费授权的作者须回避相应验收。
5. `part.detach` 用 `I/parts/:part_id/detach`（J）。脱离后通过子项 `I/standalone-purpose`、`I/confirm-standalone`（J，`part.purpose`、`part.confirm`）重新明确独立用途。评论用 `GET D/comments`、`comment.create` 向 `D/comments` 写入、`comment.resolve` 向 `D/comments/:comment_id/resolve` 结束，新评论串用 `C0`，回复或解决用当前线程版本。提及不扩权。

## B2 会签和交付文件

**会签。** 发布的 `extensions` 设 `review_mode="unanimous"`、`reviewer_count` 为 2 至 5，发起人占席时还要指定 `owner_slot`。读 `GET I/rounds/:round_id`，每席用 `round.vote` 向 `I/rounds/:round_id/votes` 提交 `base, decision`，条件为 `V` 加自己的 `seat_version`。`recorded` 只代表该票已记录。全席签收才通过，首个退修即结束本轮。席位失效可能令待审轮次作废，关闭扩展不会降为单席。

**文件。** 发布时可在 `extensions.file_requirements` 指定每条 `criterion_id, min_count`。交付文件分块存入 PostgreSQL，与普通运行附件目录隔离。仅支持 `text/plain` 和 `image/png`，单个最多 10 MiB，每次交付最多 5 个且不超过 25 MiB。

1. `file.reserve` 用 `I/files`（J）提交 `lead_term, target_version, criterion_id, name, media_type, size, sha256, expires_at`。`GET I/files` 和 `GET I/files/:file_id` 查询状态及已收到的块。
2. `file.chunk` 的票输入为 `upload_generation, offset, length, sha256`，摘要用本块的小写十六进制 SHA-256。用 `PUT I/files/:file_id/chunks/:index`（C 加 `upload_generation`）发送未经压缩的 `application/octet-stream` 原文。`index` 从 0 起，票的路径参数用字符串。除末块外每块 1 MiB。
3. `file.complete` 或 `file.cancel` 在文件下调用 `/complete` 或 `/cancel`（U 加文件版本），输入 `upload_generation`。只有 `ready` 的文件可列入交付的 `draft.extensions.files`，每项含 `file_id, version, criterion_id`。用 `GET D/files`、`GET D/files/:file_id/chunks/:index` 分块读取，每次重新核权。可用性不明时暂停相关决定，确认丢失可使待审作废，既有签收不会被改写。

## C1 共享会话与机器交互

### P2 共享会话

- 用 `session.create` 向 `/sessions` 发 `agent_id, title`。目标须是会话所有者当前有权调用的非 Browser Agent。若依赖私有 Agent 的 P1 授权，仍需单独通过 P1 核验。读 `GET /sessions`、`GET /sessions/:session_id`、会话下的 `/turns` 与 `/events`，或 `GET /session-events`。旧根会话若标为 `shareable=false`，不可邀请。新成员会看到此前可分享的历史，邀请前请审阅内容。
- 所有者通过会话下 `/invitations`（S，`session.invite`）邀请 `observer` 或 `proposer`，显式给 `share_history=true`。受邀人向 `/session-invitations/apply` 发 `token`（`session.apply`）。申请人通过 `GET /session-invitations` 查看核对码，所有者核对会话详情中的 `members` 后，向会话下 `/members/:member_id/confirm`（G，`session.confirm`）提交 `applicant_ref, check_code, share_history`。同一成员的 `/remove` 及 `/session-invitations/:member_id/leave`（G）用于移除或退出。
- 提议人用 `session.propose` 向会话下 `/proposals` 发 `member_id, text`，可通过 `/proposals/:proposal_id/withdraw`（Q）撤回。所有者用 `/proposals/:proposal_id/adopt`（Q，`session.adopt`）提交相同 `member_id, text` 采纳原文，或经 `/messages`（`session.send`）发送 `text, reference`。重发有独立动作 `session.resend` 和 `/turns/:turn_id/resend` 路由。所有者可向 `/rename` 或 `/archive`（S）提交 `title` 或 `archived`。仅所有者能触发运行。分享历史不授予私有执行详情、文件或代答权限。

### P3 机器交互

以下路径相对 `/api/v1`。P3 独立于 M、P1 和 P2。需要主库已就绪且恢复已核验。启用 `interactions:on` 后仍须配置目标 Agent 并核实真实 Worker 能力。

1. 所有者用 `GET /creator/agents/:id/interaction-policy` 查看 `supported`，用 PUT 传 `version, enabled, owner, invited, public`。三组策略分别含 `question, bound_mcp, sandbox_tool, sandbox_approver`。沙箱提问由执行者回答。沙箱工具设 `ask` 时可指定 `owner` 或 `executor`，外部或使用所有者凭据的绑定 MCP 只能由所有者批准。策略限制随身份重新核验。
2. 使用符合条件的 `POST /runs` 异步运行。同步调用、Workflow、重放、共享根会话不作为这一入口。宿主按受信任的执行身份处理 `POST /agent-runtime/runs/:id/interactions`，须支持 `interaction.v1` 及对应子能力。客户端不得伪造尝试、租约或身份。
3. 决策人用 Web 会话查 `GET /interactions` 及 `GET /interactions/:id`，核对参数、环境和时限，再向 `POST /interactions/:id/answer` 提交 `decision, args_binding, policy_version`。提问选择 `answer` 时另给 `answer` 文本，审批用 `approve`，拒绝用 `deny`。`GET /runs/:id/interactions` 仅供状态查询。答复成功不表示工具已执行成功。出现 `execution_unknown` 时核查外部效果，切勿自动重试。
4. `finishing` 允许处理已有请求并停用策略。先让所有者停用相应策略，防止已配置的运行因无法继续交互而受阻。关闭时显式把 `interactions` 改为 `disabled`，只关 M 不能停止 P3。

## C2 分阶段执行

L 在进行中的事项使用本人拥有的共享会话及可执行 Workflow，各节点 Agent 也须属于执行人。`flow.create` 向 `I/flows`（J）提交 `lead_term, session_id, stages`。计划含 1 至 10 个阶段，每个阶段传 `workflow_id, definition_id, version, expected_current_version, input, max_attempts`。预期当前版本必须等于选定版本，尝试次数为 1 至 10。按工作流执行环境隔离，不能借用 P1 授权、Browser、Webhook 或重放路径。阶段确认不授予 P3 工具审批权。

- 用 `GET I/flows`、`GET I/flows/:flow_id` 查进度。私有阶段的输入输出、执行历史和事件按原任期和会话限读，不会自动进入普通运行记录、Webhook 或通知。`flow.question` 通过 `/flows/:flow_id/stages/:stage_id/questions`（W）指定答复任期、问题、材料和候选输入。
- 答复人用 `GET /gates?view=mine`、`GET /gates/:gate_id`，再以 `gate.answer` 调用 `/gates/:gate_id/answer`（G）。输入 `answer_term, outcome, choice, note`，`select` 选择既有选项，`supplement` 或 `reject` 要求 `choice=null`。备注不作为工作流输入。执行人以 `gate.confirm` 调用 `/gates/:gate_id/confirm`（G），传 `lead_term, generation, plan_revision`。首阶段也需明确确认。
- 用 `flow.pause`、`flow.resume`、`flow.cancel` 调用 `/flows/:flow_id` 下对应动作（W），绑定执行任期、代次与计划修订。`flow.retry` 的 `/retry`（W）还要提供 `stage_id, stages`。`stopping`、`reconciling` 时先核实已有启动及停止结果，不能重启或越过核对直接交付。收尾模式只允许取消流程。

重新规划须从受影响阶段开始，依次列出该阶段及其后全部阶段的完整定义。前面的阶段须已成功。旧版未用的放行会被封存，原来已回答的问题不会授权新版。重试前选择并核实新的当前定义，重新取得所需选择和确认。已取消的流程、有未决运行或存在更新流程时，旧入口不能再次启动。执行结果与正式交付分别记录。

## C3 周期计划与 D 名册

**个人计划。** 用 `GET /plans?view=mine`、`GET /plans/:plan_id` 查看。`plan.create` 向 `/plans` 发送以下输入。`draft` 生成本人草稿，仍由本人决定是否发布。`agent` 由本人调用一个活跃的非 Browser Agent，可选自有、`public` 或 `unlisted` 的目标。模板改为 `{"agent_id":"<目标 Agent UUID>","input":{}}`，输入须符合目标契约且不带附件。计划不使用 P1 授权，也不会取得 S 来源资格。

```json
{
  "name": "每周对账",
  "goal": "draft",
  "calendar": "week",
  "zone": "Asia/Singapore",
  "rule": {
    "local_time": "09:00",
    "day": 1,
    "template": {
      "title": "核对周报",
      "criteria": [{"text": "核对全部明细"}],
      "due_at": null,
      "due_zone": null,
      "external_ref": null
    }
  }
}
```

- 日、周、月用 `day, week, month`，`rule.day` 分别为 1、1 至 7（周一起）、1 至 31。`zone` 用 IANA 时区，`local_time` 用 `HH:MM`。月份缺少对应日期或当地时间不存在时跳过该期。`plan.edit` 用 `PATCH /plans/:plan_id`（A）修改 `name, rule`。启停或删除用 `/enable`、`/disable`、`/delete`（A，空对象）。目标 `goal` 在创建后固定。切换日历或时区用 `/replace`（A）提交同一目标的完整新计划。原计划立即停止并解除事件来源绑定，新计划从下一个尚未覆盖的周期边界生效。如需继续接收事件，由本人重新绑定。
- 列表与详情都返回 `replaced` 和 `successor_id`。普通停用的计划可重新启用。已替换的计划返回 `replaced=true`、`enabled=false` 和 `next_at=null`，仍可查看规则、历史期次或删除。后继计划仍可读时可通过 `successor_id` 进入，后继删除后该字段为 `null`，原计划仍保持已替换状态。
- `GET /plans/:plan_id/periods` 查看期次。`period_key` 是当地期首日期 `YYYY-MM-DD`。替换后原计划不再生成后续空白期次。`plan.manual` 通过 `/plans/:plan_id/periods/:period_key/manual`（K）提交 `manual_id, seen_count, reason`，每期最多 3 次。`manuals` 中每次补跑单独保留触发时的 `rule_version` 和当前 `status`（`pending`、`created`、`missed`、`needs_check`），不改变正常期次的状态。已过启动截止时间且仍未确认的补跑显示为 `needs_check`。请先核实已有结果，避免重复启动。
- 用 `GET /plan-connections` 核实已获准的外部对象。加上 `?plan_id=<计划 UUID>` 可查询本人尚未替换的草稿计划可绑定的对象，服务端在分页前排除该计划全部现有绑定。只有本人可以通过 `plan.bind` 向自己的草稿计划 `/plans/:plan_id/bindings`（A）提交 `connection_id, object_ref`。用 `GET /plans/:plan_id/bindings` 查看绑定，用 `plan.unbind` 调用该列表下 `/:binding_id/remove`（A）解除。本人通过 `GET /plans/:plan_id/events` 和期次查看处理结果。登记和已有回执都不会自动建立绑定。
- 管理员使用 [本地受控入口](../cmd/work-admin/README.md) 的 `plan-register` 登记一个对象及独立公钥，`plan-deliver` 接收适配器的签名摘要，`plan-revoke` 在主库精确撤销对象并封闭未处理的外部作业。适配器无需数据库权限。投递沿用 `ReceivePlanDelivery` 的验证与去重规则，不能读取事项、代发草稿或触发 Agent。当前没有通用公开的事件接收接口。

**退出试点后的个人排期**。网页从账号控制页进入 `/my/collaboration?view=personal-plans`。进入前调用 `GET /personal-plans/capabilities` 获取本人意图窗口。本人有现存个人 Agent 计划或仍保留本代删除回执时，可用 `GET /personal-plans` 核对名称、时区、状态和修订。`GET /plans/:plan_id/periods` 的可补跑次数为零。使用普通工作域操作票执行 `plan.disable` 或 `plan.delete`，只对本人、当前账号代次的个人 Agent 计划生效。响应丢失时用原票或精确意图查验，禁止重新发送不明状态的操作。这个入口不提供协作草稿、重新启用、编辑、创建或补跑，也不接受独立控制域的操作票。计划扩展关闭、账号失效或恢复未核实时，不能据此继续访问。

**名册与交接**。通过 `GET /rosters` 查阅名册，`roster.create` 向 `/rosters` 提交 `name`。维护人通过 `/rosters/:roster_id/invitations`（R，`roster.invite`）提交 `account_ref`。从名册下 `GET /members` 读取关系，`/members/:membership_id` 下的 `/accept`、`/remove`、`/leave`、`/transfer` 和名册的 `/close` 对应同名 `roster.*` 动作（R，空对象）。使用名册下 `GET /events/:event_ref` 或独立的 `GET /roster-events/:event_ref` 核实事件，后者只需回执编号。本人离开仍可核实自己的回执。维护人只能核实其连续管理期间获准的事件，继任者不继承旧事件的权限。

当前维护人可从名册下 `GET /stats` 读取固定月份结果。通过 [work-admin 受控审批](../cmd/work-admin/README.md#名册统计审批与月度封存) 独立批准统计范围和当期快照。未获批、样本太小、成员不稳定或无结果的响应统一显示 `insufficient`。获准时只披露缺口人数区间。

`GET /my/transition` 只列本人可核实的交接事实。它不会转让凭据或接管任务。移出试点、账号停用和删除分别处理。移出试点不会自动销毁独立名册与个人计划，退出前须逐项检查存量责任。

## 收窄、恢复和报告

[受控运维](../cmd/work-admin/README.md) 说明独立管理进程的角色、信任根、签认格式和失败处置。使用与目标 Core 相同版本，在专用环境注入 `WORK_ADMIN_DATABASE_URL`、`WORK_ADMIN_DIR` 和 `WORK_BINDING_SECRET`。目录权限 0700，库外信任记录和证据文件权限 0600。普通 HTTP、MCP 和用户令牌无法执行这些命令。

```sh
go build -mod=readonly -o ./work-admin ./cmd/work-admin
./work-admin inventory </dev/null
```

- 通过 `inventory.capacity` 查看正文、交付额度、预览、快照、票、回执、事件和文件占位。普通正文达八成停扩大试点，九成停新建，满额停止普通扩容。用 [容量核查与演练](../cmd/work-admin/README.md#容量核查与演练) 中的 `./work-admin capacity-check < capacity.json` 复算控制与增长预算。演练通过不能证明磁盘已预留，也不授予准入权限。
- 变更能力用 `./work-admin mode < mode.json`，带最新 `mode_epoch`、`incarnation` 和需要更新的 `features`。增减单人用 `pilot-impact` 和 `pilot-confirm`，先核实会被冻结的事项数。提前封闭整项用 `close-impact` 和双人签认的 `close`。
- 正常关停按 `on → drain → off`，先用 `{"mode":"drain"}` 停止新准入。保留处理既有事项和撤权的兼容实例，检查 `inventory` 的阻断项，确认 `drained=true` 后才能转 `off`。紧急 `blocked` 只能先退回 `drain`。离开 `on` 会关闭来源与 P1 联验，恢复开放时须显式重开。P1 另须所有副本先转 `drain` 并核实受邀运行已结清。P3 另行收尾和停用。
- 恢复前先从外部隔离旧实例和消费者，保留独立信任根及库外证据。按运维手册执行 `restore-isolate`、双人签认的 `restore-begin`、`restore-check` 和另行签认的 `restore-finish`。无法确认执行结果、旧写入者、证据连续性或代次时保持隔离。恢复完成只回到 `drain`，逐项复核后再开放。
- 恢复未核验时，普通请求返回 503。任一协作开关打开，或已设置 `WORK_DEPLOYMENT_ID` 时，逐个请求核验。全部开关关闭且库中 `mode=off`、`extensions` 为空时，每个进程每秒核验一次，读取失败沿用上次结论。此时执行 `restore-isolate`，读取约一秒内停止，创建运行等受保护的写入立即拒绝。两种情况都须先从外部隔离。
- 使用 [聚合报表](../cmd/work-metrics/README.md) 查看匿名指标。`report` 独立读取 `WORK_METRICS_DATABASE_URL`，建议使用只读角色。批次按 UTC 日期左闭右开。合成样本验证计算方式，不代表真实效果。

```sh
go run ./cmd/work-metrics examples
go run ./cmd/work-metrics evidence < cmd/work-metrics/testdata/authorized-synthetic.json
go run ./cmd/work-metrics report 2026-12-01 2026-12-16
```

## 可重复验证

在 Core 根目录、有匹配的 Go 工具链和模块依赖时，可先检查配置、发现、交互逻辑及路由注册。以下两条命令不覆盖数据库行为。

```sh
go test -p 1 -count=1 ./pkg/config ./pkg/discovery ./pkg/interaction
go test -p 1 -count=1 -run '^Test(InteractionRoutes|CollaborationRoutes)' ./pkg/coreapi
```

在包含各子模块的 OpenLinker 主仓根目录执行以下命令做 PostgreSQL 联验。需要 Python 3.9 以上、Go 依赖缓存、Unicode 17.0 的 Node.js、本机 Docker 和已缓存的 `postgres:16-alpine` 镜像。竞态检查还需要 C 工具链。

```sh
bash scripts/validate-collaboration-backend.sh
GOWORK=off bash scripts/validate-collaboration-backend.sh --race
```

每次创建新的隔离会话并串行运行，有些套件会清表或更改治理状态。禁止使用业务库。核对 `.openlinker-dev/v3/backend/run-*/report.json` 中 `status=passed`、`cleanup=closed`、测试名称、二进制摘要和统计。任何跳过、遗漏预期用例或清理失败都应视为未通过。此联验选跑 Core API、Runtime 和 Workflow 的相关入口，真实 Worker、模型宿主、浏览器和生产部署须另行验证。
