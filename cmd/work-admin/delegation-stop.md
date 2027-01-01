# 失联委派的独立核停

适用于已安装 135 版委派执行模块的 Core。执行账户、父任务、子任务和 Runtime Worker 都无权调用此命令。使用[受控运维环境](README.md)已登记的写主、部署、库外保管目录和 Ed25519 公钥。仅在隔离管理环境操作，保管原始证明并限制访问。准备、签署和复核由三个独立责任人完成。

## 何时升级

从 `work-admin inventory` 查看包 135 的 `unknown`、`unresolved` 及最早时间。已接收的尝试失约、宿主退出未确认或返回 `STOP_UNCONFIRMED` 时，值班人应把未核实的执行交给独立管理方。先看原 Runtime 停止和结果证据。能按正常路径确认的工作由原控制面处理。控制面仍在重试、子运行没有终态、某次尝试仍未结束或独立证据不齐时必须保留占用。

普通委派也会出现首次尝试失约、随后新尝试成功的情况。第二次成功只能证明第二次执行已经完成。关闭前必须覆盖第一次尝试。主库运行超时、告警消失、服务重启、会话断开、机器租约过期和宿主自报均不足以解除隔离。

如没有独立监管能力，保留额度隔离，关闭该宿主的批次准入并升级给部署保管人。禁止为消除计数而清表、重置代次、改写终态或更换槽键。

## 取得最小核对资料

在同一个只读快照中确定待核工作与每一次接收。以下查询仅供受控管理人员发现需要核对的对象。结果不得进入业务日志或公开报告。这里只读现有运行身份，原始停止事实须另由独立监管方取得。

```sql
SELECT c.work_ref, c.parent_run_id, c.parent_attempt_id, c.child_run_id,
       r.terminal_event_id, x.id AS attempt_id, x.node_id, x.runtime_session_id,
       x.lease_id, x.fencing_token, x.finished_at,
       encode(sha256(convert_to(x.runtime_worker_id, 'UTF8')), 'hex') AS worker_sha256
FROM public.runtime_delegation_capacity c
JOIN public.runs r ON r.id = c.child_run_id
JOIN public.run_attempts x ON x.run_id = r.id
WHERE c.active AND c.released_at IS NULL AND c.kind IN ('single', 'slot')
  AND r.status <> 'running' AND x.accepted_at IS NOT NULL
ORDER BY c.work_ref, x.offer_no
```

仅核清存在于委派额度账且仍实际占用的一项。先比对唯一直属关系、工作编号、父尝试及子运行。复核方必须从可信管理平面逐次取得已经停止的收据，确认相应进程、容器及其下游执行均已关闭，旧执行也不能恢复。将独立系统的收据号及原件摘要与每次执行身份逐项对应。既有普通调用无此额度账时，该命令不能为它创建新记录或改变旧的预算口径。

## 提交独立证明

声明和签名封装遵循 `work-admin` 的标准审批格式。声明包含 `action`、`deployment`、`incarnation`、`mode_epoch`、`case_ref`、`scope`、`issued_at`、`expires_at`。时间为带 Z 的 UTC RFC 3339，时窗最长 1 小时，右端点失效。两份声明使用同一新案件 UUID、当前部署、化身与模式代。每份原始声明均使用标准 Base64，签名覆盖编码前的确切 UTF-8 字节。

1. 独立监管责任人使用预先登记的 `recovery` 键，与 `reviewer` 共同签署 `delegation-stopped`。只允许在独立控制面核实原件后签名。将签名封装以 0600 权限放入 `WORK_ADMIN_DIR/delegation-stopped-<case_ref>.json`。该目录须独立于数据库及其备份。
2. 治理人使用 `governance` 键，与上一步同一复核键共同签署 `next-delegation-stop`。作用域仅含 `receipt_sha256`，取第一份完整签名封装规范 JSON 的 SHA-256 小写十六进制值。规范序列化使用 UTF-8、键名排序、无额外空白、无行尾换行。治理签发不得早于独立证明。三个登记角色及公钥必须独立。
3. 在当前写主运行 `./work-admin next-delegation-stop < approved.json`。命令不接收账号令牌或 HTTP 请求。主库锁定委派后逐项核对每次尝试。释放名额前和写审计前各重读一次独立证明，并复核签名封装摘要和两份声明的有效期。等锁时文件被替换、丢失或声明到期都会拒绝本次核停。一次事务只解除一项活动占用。并发或重复提交至多一次成功。

独立证明的 `scope` 确切字段如下。

| 字段 | 取值 |
| --- | --- |
| `work_ref`、`parent_run_id`、`parent_attempt_id`、`child_run_id`、`terminal_event_id` | 现有工作、父运行、父尝试、唯一直属子运行及子运行终态事件的标准小写 UUID |
| `state` | 仅接受 `stopped` |
| `observed_at` | 监管方查实全部执行均已停止的 UTC 时刻，不早于子运行和全部尝试结束，不晚于独立证明签发，签发时距观察不超过 1 小时 |
| `attempts` | 非空。按主库 `offer_no` 升序覆盖所有已接受尝试，包括早先失约和随后成功的尝试 |

每项尝试严格包含 `attempt_id`、`node_id`、`runtime_session_id`、`lease_id`、`worker_sha256`、`fencing_token`、`receipt_ref`、`termination_sha256`。前四项为对应 UUID。工作进程摘要使用原 Worker 标识的 UTF-8 字节。栅栏是主库的精确整数。最后两项为独立控制面的唯一收据 UUID 与原始停止凭据的 SHA-256 小写十六进制摘要。收据号和摘要均不得跨尝试或跨工作复用。文件不含正文、输出、私钥、访问凭据或用户资料。

## 结果与后续复核

返回 `outcome=cleared` 后核对原额度账。活动位释放一次，既有费用和原始 Run 终态保持不变。批次槽按原运行关闭为失败或已取消，父结果继续服从汇合规则。独立核停不授予创建、重试、读取输出或修改判定的权限。

同时保管两份独立文件。命令写入不可覆盖的 `delegation-cleared-<work_ref>.json`，记录治理审批、核验时刻、真实释放时刻和绑定摘要。以后执行清点或恢复时，控制面按原代次和核验时刻复验签名，并与主库实际释放相核对。丢失任一文件、错配或伪造记录、库外记录未对应真实释放、缺少执行模块但保留核销审计，均会阻止继续。遇到写入中断或存储异常时保留全部证据，交由部署保管人独立核实，禁止覆盖文件或修改主库来强行通过。

[真实 CLI 与 Runtime 联验](next_delegation_test.go)使用 PostgreSQL 16 空模板及每例独立克隆。它覆盖失约再成功、未核清、错配凭据、[重复使用与锁后复核](next_delegation_race_test.go)、并发、恢复隔离和凭据丢失。测试凭据为本机合成材料，真实部署须另行核实宿主监管权限。
