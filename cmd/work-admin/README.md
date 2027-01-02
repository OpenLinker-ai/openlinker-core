# 协作事项受控运维

`work-admin` 是 Core 的独立进程。它直接在可信主库执行受限事务，不注册 HTTP、MCP、Web 或常规用户 CLI 入口。普通账号、平台令牌、P1 授权都不能用来运行这些命令。只有已有数据库运维权限的人员可以在隔离的管理环境上调用。离线审批和恢复的两名签认人各自保管私钥。

## 准备

Core 119–135 的首次准入、名单及策略变更、实例退役、独立查停交接和检查点恢复见[多人协作的变更与恢复](collaboration-next.md)。失联普通委派与批次槽位另见[失联委派的独立核停](delegation-stop.md)。

从 Core 根目录构建与当前生产 Core 相同版本的二进制，在已完成相应迁移的 PostgreSQL 16 写主上使用。

```sh
go build -mod=readonly -o ./work-admin ./cmd/work-admin
./work-admin --help
```

使用部署已有的密钥注入机制向独立管理进程提供环境，不在命令行、日志和普通服务账户中分发运维凭据。

| 环境 | 要求 |
|---|---|
| `WORK_ADMIN_DATABASE_URL` | 明确指定目标写主。连接须以登录角色本身运行，继承 `work_mode`、`work_items`、`work_accounts`、`work_operations` 的所有者权限，并能查询控制文件系统号、时间线和 WAL 位置。命令不回退到 `DATABASE_URL`。 |
| `WORK_BINDING_SECRET` | 与该部署一致且至少 32 字节。保护确认码及库外记录，随意更换会使旧记录无法验证。 |
| `WORK_ADMIN_DIR` | 位于被恢复数据库及备份之外的绝对目录。所属运维用户独享目录 0700，文件 0600。拒绝目录自身或记录为符号链接、组或其他用户可访问的文件。 |
| `AGENT_SHARING_MODE` | 显式打开 `p1_sources` 时必须为 `on`。这是本次运维填写的 P1 前提。各实例仍会按实际部署配置和本人授权逐次核验。 |
| `WORK_PILOT_USERS` | 仅用于尚未开放的初始名单。逗号分隔的小写标准账号 UUID，不加空格，禁止零值。空值或 `*` 不建立限定名单，默认全员。 |

首次启用前，由部署保管人独立登记部署 UUID、初始恢复代次、PostgreSQL 系统号、时间线和公钥。将以下结构的 `trust.json` 放在专用目录。占位符须换为独立核实的值。之后的恢复代次由命令维护，禁止从待恢复的快照临时重建信任根。为目录配置单一写入者和防回滚保管，限制父目录的写权限，妥善留存审批原件及独立证据。丢失整个外部记录集或遭整体回滚时，不能用数据库自身证明连续性。

```json
{
  "deployment": "<部署 UUID>",
  "incarnation": 1,
  "system_identifier": "<十进制系统号字符串>",
  "timeline": 1,
  "keys": [
    {"key_id": "<治理人 UUID>", "role": "governance", "ed25519": "<标准 Base64 公钥>"},
    {"key_id": "<恢复人 UUID>", "role": "recovery", "ed25519": "<标准 Base64 公钥>"},
    {"key_id": "<复核人 UUID>", "role": "reviewer", "ed25519": "<标准 Base64 公钥>"}
  ]
}
```

每个公钥为原始 32 字节 Ed25519 公钥，使用带填充的标准 Base64。各键及编号不可复用。两把钥匙必须由不同责任人独立控制。程序能验证角色和签名，个人身份及职责分离由部署的授权流程保证。

请求为一个 UTF-8 JSON 对象，只从标准输入读取，最多 64 KiB。拒绝重复字段、未知字段和多余位置参数。UUID 使用小写带连字符的标准形式。`inventory`、`restore-isolate`、`restore-check` 使用空输入。成功时退出码 0 并在标准输出提供 JSON。退出码 2 表示命令、配置或输入方式有误，3 表示受控拒绝，1 表示连接、执行或结果未能核实。失败时标准错误仅提供错误类别。

**连接中断、输出失败或提交结果未定时，不得宣称撤权、封闭或恢复完成。** 以匿名案件编号记录待核实状态。先核对主库和外部记录，再按现状重新预览或走恢复流程。库外证据先独占创建并持久化，随后提交数据库。证据文件本身只说明收到核准，不能证明数据库已经提交。碰到半写记录、同名文件、代次冲突或证据丢失时保持隔离，交由独立保管人核实。不得删除记录来重试。

## 匿名清单与能力变更

```sh
./work-admin inventory </dev/null
./work-admin mode < mode.json
```

`inventory` 在同一主库快照返回 `as_of`、`mode`、`mode_epoch`、`incarnation`、`features`、`capacity` 和 `categories`。类别按 `count`、`oldest_seconds`、`blocks_off` 展示，不含账号、事项、正文、文件或运行定位符。各类别分别统计，不能相加当作独立事项数。

- `drafts / unfinished / frozen` 表示未结草稿、其余未结、已冻结。`offers / tickets / in_flight / revocations` 表示有效邀请、普通可执行票、持锁事务、控制票或待收敛失效。
- `inbound / extensions / stops / unknown_executions` 表示当前入站、未结扩展、停止和未知执行责任。同一主执行同时存在未知启动与未知停止记录时只计一次，子执行单独计数。未知执行只能继续核对。处置不明时保持原停止责任并升级。
- `pending_deletions / overdue_deletions / deletion_receipts` 分列未清介质、超过 24 小时待升级以及已销毁定位符的回执。后续清理和已完成凭据不阻断正常关停。工单定位或完成回执缺失、互相矛盾时，清单和关停均拒绝。即使事项已消失，仍须独立重试、逐日复核。未轮换备份按“尚存，隔离”处理。
- `capacity` 分列普通正文、交付和数据库占用。普通池 4 GiB，达到八成出现 `hold_enrollment` 并停止扩大试点，九成 `hold_creation`，满额 `hold_growth`。移出试点不消耗普通准入配额。值班人还须[核查物理容量和收尾预算](#容量核查与演练)。

总模式可单独提交 `{"mode":"drain"}`。常规退出按 `on → drain`，检查 `drained=true` 后提交 `{"mode":"off"}`。控制器在排他锁内重新核算，任一阻断项非零即拒绝。长期未结时可恢复 `on`，或明确选择紧急 `blocked`。从 `blocked` 只能先回 `drain`。禁用普通访问后仍须保留经核实的独立退出、失效、清理和停止处理。

能力修改必须携带最新 `inventory` 中的两项代次。下面只改明确列出的字段，例中的数字须按当前值替换。

```json
{
  "mode": "on",
  "mode_epoch": 17,
  "incarnation": 2,
  "features": {
    "sources": true,
    "p1_sources": true,
    "notices": true,
    "extensions": {"sessions": "on", "flows": "on", "files": "finishing", "parts": "disabled"}
  }
}
```

来源仅在 `on` 下可启用。联验要求来源与 P1 同时可用。离开 `on` 会关闭来源和联验，单改总模式回 `on` 不会恢复这两项。通知仅可在 `on / drain` 启用。扩展包括 `parts, files, consensus, sessions, interactions, flows, plans, rosters`，每项取 `on / finishing / disabled`。启用流程还须启用会话。已有约束按原强度处理，关闭能力不会减少验收席位或跳过文件检查。切换时封旧空票，相关意图按原控制器收敛。重复同一状态不增加模式代次。并发使用旧代次时重新取清单核实，勿覆盖其他值班人的变更。

初次开放应先核实试点范围与所有入口、消费者的能力。仅当主库仍为 `off`、从未进入 `on` 或 `blocked`、`incarnation=1` 且没有显式名单时，Core 配置 `WORK_ITEMS_MODE=on` 或本命令请求 `{"mode":"on"}` 会在事务内登记首次限定名单。给实际执行首次开放的进程注入 `WORK_PILOT_USERS`，已有的单人撤出不会因此撤销。若先启用了独立 P3，`mode_epoch` 已推进，此时 Core 启动可登记首次名单，主库仍保持 `off`，核实范围后再显式执行 `mode` 开放。

后续通过单人影响确认调整名单。服务重启不会重放旧配置覆盖已治理状态。`features` 表示主库开关，各实例本地配置仍可单独收紧。参见 [多人协作配置与契约](../../docs/collaboration.md)。

机器交互 P3 独立于事项总模式。保持事项 `off` 时仍可显式设定 `{"mode":"off","mode_epoch":17,"incarnation":2,"features":{"extensions":{"interactions":"on"}}}`。关闭 P3 要显式提交 `interactions=disabled`。恢复期间 `verified=false` 仍阻止 P3 放行。

## 容量核查与演练

`inventory` 和 `capacity-check` 使用只读、可重复读事务，按主库采样时间 `as_of` 统计。查询需要扫描相关表，适合受控巡检。普通试点申请只查询既有逻辑账本。未安装完整文件或收件箱表时，容量清单可标记 `inventory_complete=false`，预算演练拒绝继续。已开启能力缺表时，清单本身也可能拒绝。

| `capacity` 字段 | 如何解读 |
|---|---|
| `ordinary_bytes`、`reserved_bytes` | 按已记账命令的规范化输入计 UTF-8 字节。普通池每人 128 MiB、每项 8 MiB、每部署 4 GiB。普通池不够容纳整笔交付时，整笔改用该项独立的 1 MiB 交付额度。`reserved_bytes` 是已用交付额度，`remaining_delivery_bytes` 是各未结事项余量之和。两者均不能证明控制写入已有物理预留。 |
| `accounts_over_limit`、`ordinary_items_over_limit`、`delivery_items_over_limit` | 已超限的账号或事项数。达到创建门槛后，普通创建、分工子事项和计划起稿都暂停。签收、退修、退出、取消走独立控制路径。 |
| `previews`、`snapshots` | 分列全部行、未过期未用预览、未过期快照、收件箱快照及其分段和分页。过期对象在清除前仍占空间。 |
| `tickets`、`receipts`、`events` | 票按未到期的普通与控制、已到期仍开放、已提交分列。另列结果大小、交付与决定引用、删除回执、未完成删除工单、事项事件及通知出站。开放计数只看状态和期限，不能据此推断仍有执行权限。 |
| `files` | `reserved_bytes` 是未核销文件占位，包含已排队的 `queued_bytes`。`chunk_bytes` 是现存分块内容，`unfilled_bytes` 是占位减去实写，两者之和等于占位。`removed_bytes` 仅累计现存已核销记录中的清除字节。文件占位与交付额度相互独立。 |

每组 `allocated_bytes` 取对应 PostgreSQL 表、TOAST 和索引的关系分配量。回执所在表同时存放交付及决定数据，该数字覆盖整表。JSON 结果及引用按数据库文本形式计字节，文件分块按二进制长度计。正文、引用、占位和分配量口径有重叠，不能相加得出磁盘需求。关系大小会随并发写入或维护变化，既不等于剩余空间，也不涵盖全部数据库、WAL、归档或备份。

在独立测试环境准备 `capacity.json`，执行 `./work-admin capacity-check < capacity.json`。下面是**模拟材料**，须将部署、代次、时间和摘要换成当前演练记录。模拟材料不能作为物理预留凭证。

```json
{
  "deployment": "<信任根中的部署 UUID>",
  "mode_epoch": 17,
  "incarnation": 1,
  "source": "drill",
  "observed_at": "<当前 UTC 时间，格式 YYYY-MM-DDTHH:MM:SSZ>",
  "evidence_sha256": "<库外记录的 64 位非全零小写十六进制 SHA-256>",
  "write_budget_bytes": 21474836480,
  "free_bytes": 19327352832,
  "reserved_control_bytes": 2147483648,
  "write_amplification_milli": 1500,
  "worst_case_bytes": {
    "exit": 65536,
    "closure": 131072,
    "delete": 65536,
    "decision": 131072,
    "vote": 65536
  }
}
```

若设置了 `WORK_DEPLOYMENT_ID`，必须与信任根和请求一致。两项代次取最新清单。采样时间用 UTC 整秒或去掉末尾零的 RFC 3339 小数秒，以 `Z` 结束，不能超前或早于主库采样五分钟以上。所有预算值为正整数。`source` 只接受 `drill` 或 `measurement`。后者表示操作者申报实测数据，需在库外保管并独立核对原始记录。程序只检查摘要格式及入参关系，无法鉴别材料真伪。

1. 从目标存储的可用写入预算 `write_budget_bytes` 中核实当前可用量 `free_bytes`。可用量包含已隔离给收尾使用的 `reserved_control_bytes`。三者应依次不增。先扣除其他业务、预览、分页、票、回执、WAL、维护及安全余量，避免一份空间承诺给多个用途。
2. `worst_case_bytes` 是每次控制动作的最坏物理增量，需包含控制行、索引、票、事件、出站、回执和关联任务。`control_counts` 保守统计全部在任席位的退出、每未结事项一次收尾、每个留存事项及未完成删除工单和文件占位各一次删除。每未结事项另计一次决定与全部验收席位票，待验中的当前轮再计一次。次数与对应增量逐项相乘求和得到 `control_workload_bytes`。`control_min_bytes` 取此值与写入预算的十分之一向上取整两者中的较大值。
3. 对普通池余量、未结交付余量、文件部署上限减去现存分块的合计，乘以实测最坏写放大千分值再除以 1000，向上取整得到 `required_growth_bytes`。千分值至少为 1000。文件差额已经覆盖尚未填满的占位。控制动作使用物理增量，不再重复放大。
4. 控制预留低于下限、扣除整份控制预留后可用量不足、已有账本超限、证据过期或算术超界均非零退出。退出码 0 只表示申报值通过本次预算计算，输出始终有 `physical_verified=false` 和 `admission_granted=false`。命令不划拨磁盘、不修改开关，也不替代每次实际交付的收尾保障。

扩大试点、接受下一次交付或重交前须在目标环境重新核实增长和收尾余量。独立控制容量未落实或不足时停止准入。写盘失败时从部署侧隔离写入和消费者，按阻断流程核实主库及库外事实，保持结果待核实。此命令无法自动隔离磁盘或在写盘失败时保证模式变更已提交。

## 调整一名试点成员

```sh
./work-admin pilot-impact < member.json
./work-admin pilot-confirm < confirmation.json
```

先用 `{"user_id":"<账号 UUID>","action":"withdraw"}` 取影响。清单返回 `affected_items`、`active_terms`、`open_offers`、`owner_freezes` 和其中的 `frozen_drafts`。一人兼任时事项去重，任期分别计。用户被移出时，未结负责人事项可能冻结。控制人应先在正式渠道核实对象和冻结后果，再将原请求、准确冻结数和本次确认码通过受控标准输入提交。

```json
{"user_id":"<账号 UUID>","action":"withdraw","owner_freezes":2,"confirmation":"<本次确认码>"}
```

确认码有效五分钟。人员、动作、资格、事项修订、受影响的具体任期与邀请、模式代次或冻结数变化时重新预览。成功后原账号代次立即失效，既有失效处理负责后续收敛。命令不改账号登录状态，不替他人结束、签收或取消。重新纳入时两步都改为 `enroll`，仍须核实影响。已停用账号不会因此获得访问，重新纳入也不会恢复旧任。

## 周期计划的外部事件

适用于低频、受控的本地入站。外部适配器只持自己的 Ed25519 私钥并提交签名摘要。可信本地进程核实来源和部署后，从标准输入执行固定的 `plan-deliver` 子命令。严禁将数据库连接、运维目录、部署密钥、任意命令选择权或环境变量交给适配器。三个命令均沿用本页的管理员权限、库外信任根、主库与恢复核验，没有对外 HTTP 路由。

### 1. 登记一个对象

在可信管理环境中注入与服务相同的 `WORK_ITEMS_MODE=on`、包含 `plans:on` 的 `WORK_EXTENSIONS`。省略时按关闭处理。主库也必须已开启事项和计划，任一端正在收尾时都不能登记或投递。`WORK_DEPLOYMENT_ID` 如有设置，必须与信任根及目标主库相符。用 `./work-admin inventory </dev/null` 核实当前代次，再执行 `./work-admin plan-register < registration.json`。下列占位符和示例数字都要替换。

```json
{
  "deployment": "<已独立核实的部署 UUID>",
  "mode_epoch": 17,
  "incarnation": 2,
  "registration_id": "<本次登记新生成的 UUID>",
  "user_id": "<目标账号 UUID>",
  "account_ref": "<本人从 GET /api/v1/collaboration/capabilities 取得的当前 account_ref>",
  "object_ref": "project-17",
  "label": "项目 17 发布事件",
  "ed25519": "<适配器 32 字节公钥的标准 Base64>",
  "expires_at": "<不超过 30 天的 UTC RFC3339 时间>"
}
```

先确认账号、公开显示的来源名称、对象范围和独立取得的公钥。只可登记仍有资格的对应本人。每次只准入一个对象，`object_ref` 和 `label` 分别最多 128 和 120 个字符。不得复用治理、恢复或复核密钥。时间用 UTC、`Z` 结尾，最多六位小数。连接寿命限制在投递去重记录的 30 天保留期内。

成功只返回 `connection_id`。原样重试有效登记可取回同一编号，改动范围、用户、公钥、显示名或截止时间会冲突。撤销的登记不会重新启用。轮换、续期或恢复后须生成新的 `registration_id`，重新登记并由本人重新绑定。只把返回的 `connection_id` 与已批准的 `object_ref` 交给适配器。

### 2. 由本人绑定草稿计划

本人登录后通过 `GET /api/v1/collaboration/plan-connections` 核实对象。在本人草稿计划中显式执行 [`plan.bind`](../../docs/collaboration.md)，确认绑定存在。登记不会替本人绑定。连接不能看事项、修改模板、代为发布、启动 Agent 或指定计划。未匹配任何绑定的已验签投递可产生回执，后续绑定不会补触发该投递。

### 3. 接受一次投递

适配器对 [`PlanDelivery.SigningBytes()`](../../pkg/collaboration/plans_events.go) 的返回字节进行 Ed25519 签名。签名包含连接、投递编号、对象、事件原始时间、来源版本、内容摘要和回退标记。不要直接签整个请求、格式化的对象或额外的换行。以下 Go 片段中 `event` 是已构造的 `collaboration.PlanDelivery`，`key` 是适配器自身的私钥。

```go
data, err := event.SigningBytes()
if err != nil {
    return err
}
signature := base64.StdEncoding.EncodeToString(ed25519.Sign(key, data))
```

由本地进程填写当前 `deployment, mode_epoch, incarnation`，仅接纳约定对象的 `event` 和 `signature`，执行 `./work-admin plan-deliver < delivery.json`。示例用合成事件，不接受正文、附件、计划、用户或运行参数。

```json
{
  "deployment": "<部署 UUID>",
  "mode_epoch": 17,
  "incarnation": 2,
  "event": {
    "connection_id": "<登记返回的 UUID>",
    "delivery_id": "release-42",
    "object_ref": "project-17",
    "occurred_at": "2026-12-27T01:02:03Z",
    "source_version": 42,
    "content_digest": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    "regression": false
  },
  "signature": "<适配器 64 字节签名的标准 Base64>"
}
```

`content_digest` 使用 64 位小写十六进制 SHA-256。`delivery_id` 最多 128 个字符。`source_version` 用 0 至 9007199254740991 的整数。缺少可信时间或版本时将相应字段设为 `null`，不可用接收时间代替。缺失值或 `regression=true` 按现有规则交由本人核实。签名不符、对象未获准、账号失效、连接到期或撤销都会拒绝。

成功只返回 `receipt`，表示已经入库。相同连接与投递编号的相同签名内容返回原回执，内容不同返回 `delivery_conflict`。后台按业务时间、授权、来源版本和期次裁定。由本人在计划的 `/events` 与 `/periods` 检查最终结果。发生超时只重试同一请求，切勿更换编号来重发同一事件。

### 4. 精确撤销

执行 `./work-admin plan-revoke < revocation.json`。核验部署与最新代次，精确指定原账号、连接和对象。禁止省略目标。正常停用、紧急封锁或用户退出时仍可撤销，未核验恢复状态时须走恢复流程。

```json
{
  "deployment": "<部署 UUID>",
  "mode_epoch": 17,
  "incarnation": 2,
  "user_id": "<原账号 UUID>",
  "connection_id": "<登记返回的 UUID>",
  "object_ref": "project-17"
}
```

成功返回 `{"status":"revoked"}`。同一撤销可重复提交。撤销结束相应绑定，关闭尚未处理的外部作业，保留既有草稿和计划本身的定时规则。另有获准对象的旧连接只撤销指定对象。恢复时 `restore-begin` 封闭所有旧来源、绑定和待投递任务，`restore-check` 核对无有效旧连接，旧签名不能用于新登记。

## 受限审批格式

`close`、`roster-approval` 与 `roster-report` 各需要治理责任人和独立复核人。`restore-begin` 与 `restore-finish` 各需要恢复责任人和独立复核人。每一步都签自己的原始声明，恰好两个签名。正式工单保留核准人、法律或治理依据、具体范围和证据。命令只接收不含正文的随机工单 UUID 案号与最小范围。

```json
{
  "action": "close",
  "deployment": "<部署 UUID>",
  "mode_epoch": 17,
  "incarnation": 2,
  "case_ref": "<外部工单 UUID>",
  "scope": {"item_id": "<事项 UUID>", "revision": 8, "erase_proof": false},
  "issued_at": "2026-12-27T02:00:00Z",
  "expires_at": "2026-12-27T02:30:00Z"
}
```

上例时间仅示意。使用 UTC RFC3339 的 `Z` 表示法，以数据库时间判定，起点包含、终点不包含，最长一小时。声明原文最多 32 KiB。两个签名人各自在离线环境核验同一份 `statement.json` 原始字节，包括换行。可使用支持 Ed25519 的 OpenSSL 在各自环境签认，私钥永不交给命令执行者。

```sh
openssl pkeyutl -sign -rawin -inkey "$OFFLINE_SIGNING_KEY" -in statement.json -out approval.sig
```

由执行者收取两份独立的 64 字节签名文件，按对应编号组装。禁止对声明重新序列化、改变换行或将签名当作普通登录凭据。示例使用 `jq`。

```sh
umask 077
jq -n --rawfile raw statement.json \
  --arg principal "$PRINCIPAL_KEY_ID" --arg reviewer "$REVIEWER_KEY_ID" \
  --arg p "$(openssl base64 -A -in principal.sig)" \
  --arg r "$(openssl base64 -A -in reviewer.sig)" \
  '{statement:($raw|@base64),approvals:[{key_id:$principal,signature:$p},{key_id:$reviewer,signature:$r}]}' > approved.json
```

## 名册统计审批与月度封存

本节使用上述签认流程。统计负责人须另向各资源持有人取得当期交接缺口结论。名册维护人没有代查其他资源的权限。审批、提交快照和读取结果是三个独立动作。已关闭的名册不能继续使用。操作人从可信清单核对部署、恢复代次和当前名册修订，`R8` 在签名范围内写成整数 `8`。

1. **审批或撤回**。声明的 `action` 设为 `roster-approval`，`scope` 仅含 `{"roster_id":"<名册 UUID>","revision":8,"enabled":true}`。开启需要本机和主库均允许事项及名册，管理进程配置 `WORK_ITEMS_MODE=on` 和包含 `rosters:on` 的 `WORK_EXTENSIONS`。撤回使用新工单、最新修订和 `enabled=false`，允许本机先行收窄。执行 `./work-admin roster-approval < approved.json`，成功后结果含 `enabled` 或 `disabled` 以及新修订。生效时间由主库确定，不能补批过去的月份。撤回后立即停止披露。
2. **固定月份**。只接受主库 UTC 当前月往前两个月。例如 12 月提交 10 月。批准时间不能晚于 10 月 1 日零点。快照覆盖 10 月末仍在册的每个成员关系，键为小写规范的关系 UUID，值为布尔型的缺口结论。`true` 表示有缺口，`false` 表示没有。未取得结论时不得当作 `false`。不提交姓名、账号、工作内容、原因或个体任务清单。
3. **核对并签认**。`snapshot_sha256` 取快照对象按键升序排列、无额外空白和末尾换行的 UTF-8 JSON 的 SHA-256 小写十六进制。对已经逐项校验且无重复键的 `snapshot.json`，可用 `jq -cSj . snapshot.json | shasum -a 256` 复核。两名签认人核对同一份快照后，签认新的 `action="roster-report"` 声明，`scope` 仅含 `roster_id`、最新 `revision`、`month`（形如 `2026-10`）及 `snapshot_sha256`。整个输入最多 65,536 字节，声明仍受 32 KiB 上限约束。

```sh
umask 077
jq -c --slurpfile snapshot snapshot.json \
  'if ($snapshot|length)==1 then . + {snapshot:$snapshot[0]} else error("one snapshot required") end' \
  approved.json | ./work-admin roster-report
```

4. **只看封存结果**。成功只返回 `outcome=sealed` 和月份。名单缺项、多项、同人重复、月份不符、签名不符或修订过旧会拒绝。一次封存后不允许替换或追加。系统要求该月和前一个月成员稳定，账号有效，至少 10 人，且有缺口和没有缺口各至少 5 人。达不到披露条件的结果仍封存。只有当前有效维护人能经 `GET /api/v1/collaboration/rosters/:roster_id/stats` 读取本期区间或 `insufficient`，不能改选月份、按人查询或取出快照。签名、快照与审批原件仅留在受控管理环境。

## 整项提前封闭

```sh
./work-admin close-impact < item.json
./work-admin close < approved.json
```

`item.json` 只含 `{"item_id":"<事项 UUID>"}`。`close-impact` 先执行必要的到期收敛，返回 `revision`、`incarnation`、`mode_epoch`、`body_closed`，不读取审批人可见的正文。以此填入上面的 `close` 声明。签认窗口内发生新修订、收敛或模式变化时，重新核实范围并重新核准。

- `erase_proof=false` 将整项正文截止 B 提前到当前。未结事项系统取消，未决验收作废为 `governance_closed`，绑定执行按停止流程收敛。已签收、已取消的事项保留原结论。
- 仅在独立授权明确覆盖最小关系证明时使用 `erase_proof=true`，同时提前 H。后续单独清 H 应重新取版本，另用核准案号。命令独占创建 `close-<case_ref>.json`，保留签名与声明摘要，不复制目标编号或正文。
- 不逐段篡改历史，不代签，不级联销毁原运行或已获得独立保留依据的父版、子项。每个独立副本须单独核对并按范围处置。跨 H 的清除工单、备份轮换、介质删除和停止未知必须继续跟踪。

## 从库外证明恢复到 drain

Core 119 起，先按[新增的恢复核对](collaboration-next.md#在原恢复流程上增加核对)保存受信写主的检查点。下面的基础声明需要按实际版本补入检查点和有未退役实例时的撤出证明。127 起在清理后核对外部证明水位。

1. **先在数据库外隔离整个部署。** 值班人锁定旧主及全部旧消费者，关闭路由、旧标签、下载、缓存与写入，核实依赖该库的其他产品也没有放行。保管人独立查明旧主、系统号、时间线、归档覆盖、对象版本、删除工单、唯一可写候选及可信时钟。以下命令只控制所连数据库，无权切换基础设施。无法证明连续性时，受影响历史不得从该快照复开。
2. 在隔离后的候选写主执行 `./work-admin restore-isolate </dev/null`。命令以 `blocked`、`verified=false` 封住普通能力，返回当代 `mode_epoch`、`incarnation`、本次 `isolation_ref` 和 `isolated_at`。协作开关全部关闭的进程约一秒内停止读取，受保护的写入立即停止。旧库自报的 ready 不足以放行。再次隔离将更换挑战值，使先前的核准失效。
3. 隔离后按审批格式签认 `action=restore-begin`。沿用隔离返回的两项代次，签认时间不得早于隔离时间。`scope` 采用下列结构。摘要均为对应外部证据原件的 64 位小写十六进制 SHA-256，不接受全零。LSN 为大写十六进制 PostgreSQL 位置。

```json
{
  "isolation_ref": "<本轮挑战 UUID>",
  "next_incarnation": 3,
  "system_identifier": "<十进制系统号字符串>",
  "source_timeline": 1,
  "candidate_timeline": 2,
  "isolated": true,
  "consumers_stopped": true,
  "routes_closed": true,
  "single_writer": true,
  "clock_checked": true,
  "continuous": true,
  "coverage": "archive",
  "last_commit_lsn": "0/7800000",
  "replayed_lsn": "0/7800000",
  "continuity_sha256": "<完整连续归档证明摘要>",
  "objects_sha256": "<对象版本清单摘要>",
  "deletions_sha256": "<删除工单覆盖摘要>"
}
```

`next_incarnation` 必须为当前值加一。归档方式要求最后提交位置不晚于已追平位置，后者不晚于候选主库当前 WAL。无法取得旧主最终位置时，仅允许经独立证实覆盖所有已确认提交的同步副本和提交记录。此时改为 `"coverage":"synchronous"`、`"last_commit_lsn":null`，并增加 `synchronous_replica_sha256` 与 `commit_log_sha256`。程序核验主库系统号、时间线、位置、签名及摘要格式。归档无缺口、独立提交记录、唯一写主、对象和删除介质的真实性必须由两名责任人核验，不能仅凭现有数据库推断。

4. 执行 `./work-admin restore-begin < approved-begin.json`。在新的恢复代次封两域旧空票、旧邀请、预览、来源、旧游标和未消费的执行意图，按主控制器的钩子重施到期、失效、冻结、清理与停止。未决停止保留到后续对账，不重发命令，不改既有签收和有效提交。成功仍为 `blocked`，保存本步返回的 `begin_sha256`、`mode_epoch`、`incarnation` 和 `cleaned_at`。
5. 在隔离环境执行 `./work-admin restore-check </dev/null`。命令按当代事实核验身份、交付、存储和票，重新汇总预留与普通账本、删除和执行责任。出现差异、遗留可执行意图、在途或待撤权时保持隔离。保留输出 `check_sha256` 并独立执行下列拒绝及允许对照，将核验方法和结果交给复核人。`true` 表示该对照已实测且结果符合预期。命令不会代为访问外部存储或模拟现场客户端。
6. 用同一 `case_ref`、清理后的两项代次和新时间签认 `action=restore-finish`。`scope` 必须完整涵盖以下各项。核准时间不得早于清理完成，任一差异不为零均不得签认。

```json
{
  "begin_sha256": "<restore-begin 的声明摘要>",
  "check_sha256": "<restore-check 的对账摘要>",
  "evidence_sha256": "<独立对照与四类核验记录摘要>",
  "denied": {
    "revoked_term": true, "old_offer": true, "erased_body": true, "old_ticket": true,
    "invalid_source": true, "expired_file": true, "stale_execution": true, "old_consumer": true
  },
  "allowed": {
    "current_term": true, "prior_acceptance": true, "authorized_read": true,
    "precise_end": true, "cleanup_receipt": true
  },
  "differences": {
    "identity_access": 0, "delivery_decisions": 0, "deletion_storage": 0, "execution_tickets": 0
  }
}
```

7. 执行 `./work-admin restore-finish < approved-finish.json`。命令锁后复算，对账摘要改变需重新核实。成功只到 `drain`，各能力仍关闭。`anchor.json` 及 `restore-begin-<代次>.json`、`restore-finish-<代次>.json` 必须在库外持续保管。保管人核实最新代次、旧任务未复活、原有决定可查、未知执行只允许对账，再按批准顺序逐项使用 `mode` 开放。任何新旧实例、介质或消费者不能证明遵守代次时保持外部隔离。

## 本地复验

完整测试使用预先迁移至 135 的两个独立 PostgreSQL 16 空库，库名以 `_ops` 结尾。第二个为空白恢复模板，名称还需含 `recovery`，仅限回环或本地套接字，测试角色须能创建和回收自己的临时库。118 用于旧版兼容对照。普通套件会改变模式和恢复代次，创建合成账号、事项、未启动的流程和匿名清除回执。测试进程在临时目录编译并实际运行本命令，生成一次性测试密钥，断言数据库事实及输出。每次运行均核对空库前提，禁止共库并发复跑或提供生产配置。

```sh
export GOVERNANCE_TEST_DATABASE_URL="$DB_OPS"
export GOVERNANCE_RECOVERY_TEST_DATABASE_URL="$DB_RECOVERY_OPS"
export WORK_ADMIN_TEST_EVIDENCE=1
go test -p 1 -count=1 -json -run '^(TestWorkAdmin|TestGovernance|TestNextRecovery)' ./cmd/work-admin ./pkg/collaboration > workspace.jsonl
export GOVERNANCE_TEST_DATABASE_URL="$DB_ISOLATED_OPS"
GOWORK=off go test -p 1 -count=1 -json -run '^(TestWorkAdmin|TestGovernance|TestNextRecovery)' ./cmd/work-admin ./pkg/collaboration > isolated.jsonl
```

单独复验预算演练可运行 `go test -count=1 -v -run '^TestWorkAdminPostgres$/^(capacity|capacity_evidence|restore_files)$' ./cmd/work-admin`。覆盖临界字节、控制预留、重复计量、错误代次、过期及缺项、溢出、文件占位和清理。所有材料均为合成样本。

单独复验外部事件可运行 `go test -count=1 -v -run '^TestWorkAdminPostgres$/^plan_' ./cmd/work-admin`。应看到 `plan_sources`、`plan_limits`、`plan_race` 和 `plan_recovery` 四组通过，分别覆盖真实登录与绑定、配置和身份限制、并发重放与撤销、恢复代次失效。使用编译后的管理进程、测试库和合成适配器签名，未接入任何外部服务。

核对每次结果中 `TestWorkAdminPostgres` 及其子用例都通过。`WORK_ADMIN_TEST_EVIDENCE=1` 启用脱敏的 `WORK_ADMIN_PROOF` 记录，按用例依次拼接 Go 测试事件中的 `Output` 后可提取每步的构建摘要、数据库时间、代次、计数和返回字段名。未提供测试连接时实库组会跳过，跳过不可作为通过凭据。此测试覆盖 CLI 与真实数据库、临时签名及隔离例程，外部故障切换、真实归档连续性、介质销毁和线上准入仍须在目标部署单独核实。

