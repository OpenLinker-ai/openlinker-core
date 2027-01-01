# 协作试点指标

这是 Core 运维命令。每次只处理一个部署的汇总，输出一份 JSON。不注册用户 API，不读取交付正文、姓名、运行载荷、聊天记录或操作票。不输出部署号、用户、事项、任期、来源、执行人和执行实例标识。报告仍可能含很小的试点组，按运维权限处理，禁止公开分发。

## 运行

在 Core 根目录执行。前两条离线运行。第三条需要运维环境已注入仅供报表的 `WORK_METRICS_DATABASE_URL`，值为带主机和数据库名的 PostgreSQL URL，建议用受限只读角色。不要把凭据写入参数、脚本或报告。

```sh
go run ./cmd/work-metrics examples
go run ./cmd/work-metrics evidence < cmd/work-metrics/testdata/authorized-synthetic.json
go run ./cmd/work-metrics report 2026-12-01 2026-12-16
```

`report` 不回退到业务 `DATABASE_URL`。日期是 UTC 零点，发布批次为左闭右开，截止日期至多为明日。观察点 T 取主库的 `transaction_timestamp()`。全程单个 `REPEATABLE READ READ ONLY` 事务，要求 `work_mode` 在就绪且恢复已核验的状态，拒绝恢复中的数据库。失败返回非零状态和固定错误码，隐藏连接串、SQL 细节和入参。命令不初始化模式，不运行清扫，不补写历史。

若逐列授权，待审文件的失效核对需要 `work_delivery_files` 的 `item_id, delivery_id, file_id` 和 `work_files` 的 `id, item_id, expires_at, availability, unavailable_at, fact_order`。无需文件名、摘要、存储位置和分块内容。缺少必要读取权限会使整份报告失败。

`deployment=single_database` 表示该次连接的单一部署。不同部署的报告由运维分开保管。时间以秒输出，一日固定 86400 秒。`no_samples` 表示分母或样本为空，`unavailable` 表示缺少证据，`partial` 表示只能观察保留部分。空集合的最大年龄和分位数为 `null`。数据库报告只覆盖 T 时尚未达到 H 的事项。复跑会随当前年龄、授权状态与既有清理计划变化，不能据此还原已经删除的批次。

## 统计口径

| 项目 | 事实来源与处理 |
|---|---|
| 分层 | `work_items` 的发布时模式、策略、评审方式和席位数。`work_metric_publications` 在发布或子事项建立的同一事务写入生效能力、匿名试点范围及代次。全员、例外和名单分别用 `all`、`exceptions`、`list` 表示。仅报告能力名称与状态，历史缺口独立归入 `unavailable`。不给旧数据补套当前开关。 |
| 签收 | 以 `published_at + 336h ≤ T` 的全部发布事项为分母。`closed_at` 和 `closure` 在各自 14 日半开窗内分签收、用户取消、系统处置。冻结取 `frozen_at`，未清扫时按下述规则计算原 O 失效时刻。其余为未结。窗内未见 L 任期另计。窗后退出不撤销原签收。未满窗单列数量及最大年龄。 |
| 参与 | 成熟批次按 T 前 `work_terms` 中实际任职的账号去重。O 兼 R、自办、L 换人和同一 R 席换人另列。`authorized_authors` 是每项已消费授权作者数对应的事项数，按 `part_delivery_authors.author_key` 在数据库内去重。作者记录不可用的事项列在 `b1.unavailable_items`。 |
| 首版 | 成熟批次只看各自 14 日窗内的 `work_deliveries.version=1`。`work_reviews` 关联 `work_decisions.decided_at` 或会签 `round_results.decided_at`。正式决定为签收与退修，撤回、其他作废及窗末仍待审单列。后续版本不改首版。 |
| 业务等待 | 成熟批次截至 T。发布到首个 L、首个 L 到 V1、各次实交到正式决定、退修到下一个实交。自办零时长单列，撤回和作废为终止原因。尚未发生的后继动作给未结数量和最大年龄。已完成样本以微秒计，升序取第 `ceil(p*n)` 位。 |
| 动作等待 | 整个发布批次截至 T。`work_inbox_entries.available_since` 到本人实际完成。处理前在业务事务中匹配旧动作、资格代次、席位、原对象及新事实。`work_metric_waits` 每事项每动作种类最多保存 128 个微秒样本，额外完成量计入 `omitted` 和 `n`，有遗漏时不给分位数。`action_unavailable_items` 计缺发布快照的事项。开放年龄只观察仍有业务依据及资格的当前动作投影，无法恢复消失条目的终止原因。 |
| 交接 | 每次有效正常替换 L 的 `work_offers` 独立从发邀起观察 336 小时。按同一事项、原任结束原因、交替时刻和修订号、候选账号代次及 `accepted_term` 认定实际任期交替。只认新任期当窗内实际提交过一次以上，另列初次发邀、补空、紧急移除和自办。非成功邀请关闭 720 小时后可以清除，发布满 720 小时或已达 B 时保守标记 `incomplete_items`，仅给留存样本。 |
| B1 | 所有仍有 `work_parts` 或已消费作者事实的父版独立统计，含未满 14 日的父版。`part_delivery_authors` 来自同一版组装与同意的原子消费。按版区分至少两名不同作者、父版签收和两者同时满足。库内来源结束时间不足以证明并行，因此 `executions=null`。执行区间另用经授权的脱敏合成文件。 |

动作分为补位、验申请、回应邀请、回答、核对答复、跟进、准备、修改、评审。补位用发邀创建或本人任职时间，验申请用本次事件时间，回应邀请用本人接受或拒绝的关闭时间。问答用 `work_blockers.updated_at`，提交用 `work_deliveries.created_at`，单签用 `work_decisions.decided_at`，会签逐席匹配 `review_votes.seat_term` 和 `created_at`，包括未形成最终决定的票。暂缓、提醒、标读、撤权、删除及后台清扫不计本人完成。

### 清扫尚未完成时

已结事项沿用正式结论。未结事项按仍在任的 O、L 和各 R 的账号及代次核对 `work_invalidations`。当前待审版本绑定的文件明确丢失或撤销时，取早于文件期限的 `unavailable_at`。同一事项内，正数 `fact_order` 相同的失效共用该批最晚时刻，再与 T 比较。其他事项、不同事务和文件自然到期各自计时。`unknown` 本身不算作废，仍受文件期限约束。

最早生效的失效结束当前待审，业务等待记作废并排除已失效的评审动作。恰在第 14 日结束的首版在窗内仍计待审。报表不补造清扫后才生成的新动作。原 O 失效另行冻结事项。发布事项在冻结满 30 日时系统关单，再过 90 日到正文期限 B，关单满 365 日到最终期限 H。草稿只参与当前风险。原 O 在草稿到期前失效时按冻结满 30 日关单，正文期限取关单与草稿到期的较早时刻。否则按草稿到期关单。

B 到期即排除快照、作者、邀请和动作历史，提前治理清除时同步删除快照和时长，H 到期即排除该事项。清扫延迟不会延长期限。不为复跑新增长期事件表。已清理或未启用采集时不推断动作处理和试点历史。

## 当前风险

`current_risks` 覆盖连接部署当前留存的事实，独立于发布批次。每类给计数和最大年龄。

| 字段 | 计数单位与起点 |
|---|---|
| `invalidation_backlog` | 尚未清扫的同代失效引用，按每个未结束任期或有效期内未关闭申请逐条计，从各自登记的失效时刻算。申请到 B、任期到 H 即排除。清扫后计数可减少。 |
| `pending_media_deletion` | 未完成的 `work_deletion_jobs` 和已请求未完成的 `work_file_erasure`，从创建或请求时刻算。 |
| `unknown_stop` | `work_stops.status=unknown` 的请求，从请求创建时刻算。首次进入未知状态的时间不可得。 |
| `duplicate_reminder` | 同条目同等级保留的多余 `work_notices`，从多余入站时刻算。受唯一约束和留存期限制。 |
| `late_reminder` | 能匹配同条目同等级且仍在 168 小时保留期的已处理 `work_outbox`，仅计实际入站晚于 `run_at` 的通知，从入站时刻算。未覆盖已清理、未入站、外部投递和客户端展示。 |
| `unreachable_action`、`uncertain_operation`、`restore_failure` | 分别需要入口探针、客户端确认及恢复验证证据。数据库报告标为不可用。不得拿待办、未结票或未就绪状态推断失败。 |

## 独立合成证据

`evidence` 只接受标准输入，完整例子见 [授权合成样本](testdata/authorized-synthetic.json)。`source=authorized_synthetic` 是提供者对来源和授权的声明，命令无法证明声明真实。输入和 PostgreSQL 报告相互独立。示例中的探针数是检查算法的固定值，不能作为线上事故基线。

- 版本号 `schema=1`，`as_of` 和每个起止时间均须用 UTC 的 RFC 3339 格式。整个文档最多 1 MiB。拒绝重复键、未知键、空值、冲突实例及额外 JSON。
- `versions` 每行只对应一个父版。`authors` 只填已消费的作者序号，`accepted` 必须显式给出，`executions` 仅填可核验原区间。作者、执行人、实例使用文件内 1 到 65535 的局部正整数序号。不得输入真实账号或运行号。最多 1024 版，每版最多 10 个作者条目、64 个执行区间。
- 同一版、不同执行人、不同执行实例且 `max(start) < min(finish)` 才计一次真实重叠。接触端点计串行，缺少合法配对计 `insufficient`。`accepted_parallel` 另要求该版至少两名作者的授权已消费且签收。禁止从同意或签收推算区间。
- `probes` 每类最多出现一次，`ages_seconds` 是每起已观察事件的非负整秒年龄，最多 10000 起。空数组表示实测为零，未给该类表示没有证据。至少提供一个版本或一类探针。

## 复跑验证

在已从当前 Core 执行过 `migrate up` 和 `migrate check` 的空白、独占 PostgreSQL 16 合成库上，通过环境变量 `WORK_METRICS_TEST_DATABASE_URL` 指定名为 `ol_v3_metrics` 的数据库。测试会写入合成记录，短时切换模式并清理夹具，禁止使用业务库。未提供专用连接时，数据库测试会跳过。

```sh
go test -p 1 -count=1 -v ./pkg/workmetrics ./cmd/work-metrics
go test -p 1 -count=1 -v ./pkg/collaboration -run '^TestMetricsHTTP'
GOWORK=off go test -race -p 1 -count=1 ./pkg/workmetrics ./cmd/work-metrics
GOWORK=off go test -race -p 1 -count=1 ./pkg/collaboration -run '^TestMetricsHTTP'
```

固定组的 M1、M4 设为 O、外部 L 与独立 R，M2 为 O 自办加 R，M3、M5 仅 O。`examples` 应得签收 2/5、未满窗 1、从未接手 2、首版 1/3、已决定首版 1/2、外部接手中位 86400 秒和 P90 259200 秒。第 14 日整签收改为 1/5。独立交接组为 2/3、1/3、1/2。真实重合与端点相触分别为 1 和 0。PG 测试另有独立的发布批次和风险样本，断言结果见 [PostgreSQL 集成测试](../../pkg/workmetrics/postgres_test.go)。

[清扫前后对照](../../pkg/workmetrics/normalization_postgres_test.go)可用 `go test -p 1 -v -count=1 -run '^TestPostgresPending' ./pkg/workmetrics` 单独复跑。测试用真实 PostgreSQL 事务分组，在业务清扫器运行前后核对 8 组评审样本。5 组发布保留样本应始终只计 4 项，未清扫的失效引用从 3 降到 0。另测草稿到期前、到期时与到期后失效，并在同一只读快照里用指定观察时刻验证批次、文件、B 和 H 的微秒边界。指定观察时刻仅用于测试。

## 第二版证据与阶段核对

沿用旧报表时继续使用 `report`。新的 `next-report` 读取事先登记的一个窗口，参数是小写标准 UUID。运行环境提供只读的 `WORK_METRICS_DATABASE_URL`，支持数据库主机或查询参数中的绝对 Unix 套接字目录。窗口必须属于当前部署及恢复代，并且开始前已登记。合成部署只能读取工程和演练窗口。

```sh
work-metrics next-report "$WINDOW"
work-metrics next-load < load.json
work-metrics next-probes < probes.json
work-metrics next-parallel < parallel.json
work-metrics next-history < history.json
work-metrics next-trial < trial.json
work-metrics next-gate < gate.json
```

`next-report` 返回 `observed`、`partial` 或 `no_samples`。同时检查 `complete_window`、`discarded` 和 `missing`。读探针、访问和费用需要各自的独立证据。数据库报表不会推断页面显示或补造已删历史。

其余六个命令从标准输入读取单份 UTF-8 JSON，使用 `schema=2`。拒绝重复键、未知字段和多份拼接输入。采集方先脱敏，禁止提交原正文、凭证、业务定位或个人标识。各命令的输入和输出口径如下。

| 命令 | 独立证据与核对范围 |
| --- | --- |
| [next-load](../../pkg/workmetrics/next_load.go) | 每端每工况各一份。`entry` 取 `hosted` 或 `self`。工程正常组为 `normal`，演练组分别为 `degraded` 和 `authority`。故障来源 1–5 依次对应工作、流程、会话、授权和名册。逐次核对首屏请求、重试、错误、超时和拒绝。保留结果中的 `sample` 及其原始输入摘要。 |
| [next-probes](../../pkg/workmetrics/next_observation.go) | 同一人、资格代、水位与权限范围下的原域和汇总逐项比对，另列生效到服务端可查的时序上界、逾期及未核清责任。 |
| [next-parallel](../../pkg/workmetrics/next_parallel.go) | 分组核对实际运行槽、每次尝试、消费者、传输、并发和可比较的执行时段。仅排队或区间端点相接不计重合。 |
| [next-history](../../pkg/workmetrics/next_history.go) | 根据预先登记的日期范围和事项类别核对分日样本，保留分桶边界导致的区间不确定性。 |
| [next-trial](../../pkg/workmetrics/next_trial.go) | 分别观察原入组及当前入口，核对完整周期、跨组变化、独立对照、时钟和费用。 |
| [next-gate](../../pkg/workmetrics/next_gate.go) | 输入包含目标、阶段、目录和共同绑定、逐格证据、套件、各类证据包及阶段签认。`engineering` 核对工程与故障演练，`pilot` 增加基线，`expansion` 另需同类、无交叠的试点窗口。按实际入口复核，不能跨构建、跨阶段或跨包复用回执。 |

离线命令只在 `status=pass` 时返回 0。格式、参数、读取或输出失败返回 1。有可解析的报告但结果为 `unknown`、`fail` 或 `stop` 时返回 2，按 `reasons` 核对缺证和失败。`next-gate` 不授予权限、不切换功能。使用已构建的二进制运行 `work-metrics next-gate < cmd/work-metrics/testdata/next-pending.json` 可核对未完成样例，应得退出码 2、`status=unknown` 及 `authorized=false`。

