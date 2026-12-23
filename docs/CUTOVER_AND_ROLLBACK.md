# Goldbach 独立适配器停服切换与回滚操作单（Cutover-2A）

本操作单作为 `ProofMesh#1017`（摘除主仓 13.2k 行 Goldbach 耦合代码）的前置通行证，覆盖基于本地 SQLite（`dev` 单写入方 fencing 状态机 + append-only 结算账本）的计划停服切流、状态迁移、冒烟验证与回滚步骤。

## 1. 环境变量映射（对齐主仓 `docs/HOST_CONFIG_REFERENCE.md` 15 项 Goldbach 变量）

| 主仓变量 | 独立适配器映射 | 说明 |
| --- | --- | --- |
| `GOLDBACH_SITE` | `GOLDBACH_SITE` | 外部 Goldbach 主站 HTTPS 根地址（仅允许 HTTPS 或测试用字面回环地址） |
| `PROOFMESH_GOLDBACH_SENDER` | `PROOFMESH_GOLDBACH_DESK` + `PROOFMESH_WRITER_ID` | 按 `(desk, submission_id)` 隔离结算批次；`desk` 禁止含 `:` |
| `PROOFMESH_REPORT_SECRET` | `PROOFMESH_REPORT_SECRET` | 仅用于对 `POST /api/internal/proofmesh/distributions` 计算 `X-PM-Time`/`X-PM-Signature` HMAC-SHA256 |
| `PROOFMESH_RUST_GOLDBACH_CLI` | `PROOFMESH_RUST_GOLDBACH_CLI` | 运维预装的受控 `goldbach` CLI 绝对路径（空环境、null stdin、超时与输出上限） |
| `PROOFMESH_RUST_GOLDBACH_STATE_DIR` | `PROOFMESH_RUST_GOLDBACH_STATE_DIR` | 受控 CLI 使用的每题 checkout 绝对路径目录 |
| `PROOFMESH_RUST_GOLDBACH_SYNC_INTERVAL_SECS` | `PROOFMESH_RUST_GOLDBACH_SYNC_INTERVAL_SECS` | 双层同步 Full 周期（默认 300s）；Priority 周期由 `PROOFMESH_RUST_GOLDBACH_PRIORITY_INTERVAL_SECS` 控制（默认 15s） |
| `PROOFMESH_RUST_GOLDBACH_SYNC_STAGING_ALLOW` | 由 `Adapter::authorize_project` 显式授权替代 | 仅对明确授权项目与版本建单与派发，不再使用主仓内置临时白名单 |
| `PROOFMESH_RUST_GOLDBACH_ACCEPT_INTERVAL_SECS` | `PROOFMESH_ADAPTER_DAEMON_INTERVAL_SECS` | 合并到独立适配器守护进程周期中的 `ingest` + `reconcile/dispatch` + `settle` |
| `PROOFMESH_RUST_GOLDBACH_GAPS_FILE` | 退役（走 `catalogue-status` + `/api/task`） | 不再读取主仓本地 gaps 文件 |
| `PROOFMESH_RUST_GOLDBACH_GAPS_REVISION` | SQLite `catalogue_cache.revision` / `sync_checkpoints` | 游标与目录修订号由适配器本地 SQLite CAS 维护 |
| `PROOFMESH_RUST_GOLDBACH_IMPORT_INTERVAL_SECS` | 合并到 `PROOFMESH_RUST_GOLDBACH_SYNC_INTERVAL_SECS` | 随 Full 同步周期导入缺失且符合分值门槛的 gap |
| `PROOFMESH_RUST_GOLDBACH_IMPORT_PROGRAMS` | 按 `PROOFMESH_PROJECT_ID` 绑定项目范围 | 独立适配器按项目隔离，不跨项目混排 |
| `PROOFMESH_RUST_GOLDBACH_IMPORT_TRACKS` | 按 `PROOFMESH_BENCH_ID` / `PROOFMESH_WORK_KIND` 映射 | 通过 `/api/v4/projects/{project}/work` 的 `NewWork` 契约声明研究台与工作类型 |
| `PROOFMESH_RUST_GOLDBACH_IMPORT_MIN_POINTS` | `PROOFMESH_RUST_GOLDBACH_IMPORT_MIN_POINTS` | 最低导入分值门槛（默认 `0`） |
| `PROOFMESH_RUST_GOLDBACH_IMPORT_MAX` | `PROOFMESH_RUST_GOLDBACH_IMPORT_MAX` | 单轮 Full 同步最大导入条数（默认 `25`） |

### 独立适配器新增边界配置与凭证隔离
- `PROOFMESH_ADAPTER_DB_PATH`：本仓本地 SQLite 数据库路径（单文件容纳 `checkpoint`、`receipts`、`sync_checkpoints`、`catalogue_cache`、`staged_passes`、`score_ledger_events` 与快照表）。**零主库直连，严禁传入主仓 PostgreSQL 连接串。**
- `PROOFMESH_BASE_URL` + `PROOFMESH_TOKEN`：仅用于访问 ProofMesh Host 公开 HTTP API；**绝不回退或复用为外部 `GOLDBACH_TOKEN`**。
- `GOLDBACH_TOKEN`（可选）：仅发往 `GOLDBACH_SITE`。
- `PROOFMESH_REPORT_SIGNER_UID`：对应 `X-PM-Uid` 签名头。
- `PROOFMESH_PROJECT_ID` / `PROOFMESH_BENCH_ID` / `PROOFMESH_MANIFEST_VERSION` / `PROOFMESH_WORK_KIND`：映射 `/api/v4/projects/{project}/work` 的 `NewWork` 契约字段。
- `PROOFMESH_SETTLEMENT_SINK_URL`（可选）：ProofMesh Host 公开积分回流接口地址（必须与 `PROOFMESH_BASE_URL` 同源，防止 `PROOFMESH_TOKEN` 跨源泄露；见第 2 节契约缺口说明）。

---

### 多研究台与 Planner 整题提交

- 设置 `PROOFMESH_GOLDBACH_DESKS=goldbach,erdos` 让同步轮询两个研究台。未设置时沿用单台配置。跨台出现相同题号会中止本轮同步。
- 默认使用 v4 delivery。仅在 Host 已提供 `/api/admin/goldbach` 的 `preflight_candidates` 和任务详情、`PROOFMESH_TOKEN` 有 Planner 权限且已明确授权该项目时，设置 `PROOFMESH_GOLDBACH_TASK_GATEWAY=1` 改读整题。使用独立的 SQLite 文件和工作目录，切换前先对账并停用同一批题目的其他提交进程。
- 整题模式仅接收已通过完整源码预检的 Lean 单文件任务，限 2 MiB。Host 须开启派发，配置提交账号、`source` 格式及 `before_submit` 或 `on_progress` 模式。预检回执与 v4 的 `l2_merged` 证据分开判断，不生成 KProof。
- 运维为每题在 `$PROOFMESH_RUST_GOLDBACH_STATE_DIR/<题号>` 预置独立、干净的官方 Git 仓库和对应 Lean 目录，确保受控 CLI 能在清空环境后使用指定账号。未挂载时延后派发。适配器按研究台申请租约，只在本地提交租约指定的 Lean 文件，随后调用官方 CLI 的 `submit --no-kproof`。
- 首轮核查 `status` 中的研究台和模式。仅收到登记号时继续用 `status --json` 对账，等同一题的 `ACCEPTED` 回执再记通过。回滚前保留对应 checkout 与 SQLite 以便继续对账。

## 2. 公开 HTTP API 契约清单与主仓缺口说明

### 已存在的 ProofMesh Host `/api/v4/projects` 契约（零主库直连）
- `GET /api/v4/projects/{project}`：检查项目存在性与可见性。
- `GET /api/v4/projects/{project}/work?limit=50&after=...`：分页列出已有工单，保障导入幂等与拥塞扫描。
- `POST /api/v4/projects/{project}/work`：按 `pm_domain::projects::NewWork` 契约创建经 `public_gap()` 规范化校验的 Goldbach 证明工单。
- `GET /api/v4/projects/{project}/deliveries?limit=50&after=...` 返回包含旧版本的列表。只有项目一致、`is_current=true`、已复核接受的交付才可作为新候选。
- `GET /api/v4/projects/{project}/work/{work}` 提供当前工单和锁定的研究台清单。核对项目、工单、`work_version`、`delivery_id`、`ACCEPTED` 状态及配置的研究台和工单类型。适配器导入的根工单以 `spec.task_id == work_id` 绑定外部题目。缺少绑定的历史工单暂停发送，需人工核实来源。
- `GET /api/v4/projects/{project}/deliveries/{delivery}` 提供指定版本的详情。核对交付标识、工单、版本、复核结果、证据等级和内容摘要。按原始正文 UTF-8 字节重算 SHA-256，结果须同时匹配交付摘要和本地提交意图。

当清单为该交付类型声明 `auto_verify_capability` 时，工单和交付详情的 `verification_status` 均须为 `verified`。自动验证尚未完成的交付留待复核。纯人工复核类型沿用 `accepted` 和 `l2_merged` 条件。主仓 v4 列表不提供 `root`，交付详情也不提供 `is_current`，请使用上述工单接口确认身份与当前版本。

### 外部 Goldbach 主站契约（严格对齐上游）
- `GET /api/task?lemma=<gap_id>`：公开题目详情读取（尊重 `429 Retry-After`，1 MiB 流式响应上限，禁止重定向）。
- `POST /api/internal/proofmesh/distributions`：携带 `X-PM-Uid`、`X-PM-Time`、`X-PM-Signature`（`POST\n/api/internal/proofmesh/distributions\n{time}\n{body}` 的 HMAC-SHA256），正文按 `contract_version=1` 与 `UNIT_SCALE=1_000_000` 冻结后先落 SQLite 再发送（64 KiB 请求/响应上限，禁止重定向，不自动重试 POST）。
- 受控 `goldbach` CLI：`catalogue-status --problem goldbach`、`status --json`、`submit --model <m> --harness <h>`（空环境、null stdin、独立工作目录）。

### 主仓公开 API 最小缺口（Cutover-2B `#1017` 摘除主仓账本写路径前需补齐）
- 当前 `ProofMesh/dev` 主仓尚未向外部适配器暴露写入 `internal_score_events` 的公开 HTTP 端点。
- 最小补充契约建议在 `ProofMesh` 提单新增幂等接口 `POST /api/v4/projects/{project}/settlements`（受独立服务 Bearer Token 鉴权），接收 `{event_id, source, member_id, subject, points, reversal_of, idempotency_key, created_at}` 并按 `idempotency_key` 幂等落库（兼容 `problem_pass` 与 `reversal` 事件）。
- 本适配器已通过 `PROOFMESH_SETTLEMENT_SINK_URL` 对接该契约，并在本地 SQLite `score_ledger_events.host_pushed_at` 精确跟踪每笔已回流/待回流事件，2xx 确认前绝不丢弃。

---

## 3. 停服切换前检查清单

1. 确认 `cargo fmt --all -- --check`、`cargo clippy --locked --all-targets -- -D warnings`、`cargo test --locked` 全部通过。
2. 确认待切换的 `PROOFMESH_ADAPTER_DB_PATH` 所在磁盘具备持久存储与定期 SQLite 一致性备份能力。
3. 核对凭证严格隔离：`PROOFMESH_TOKEN`、`PROOFMESH_REPORT_SECRET`、`GOLDBACH_TOKEN` 各自独立，确认日志与 `status` 输出不包含明文凭据。
4. 在计划停服窗口内停止主仓内置 Goldbach 同步/上传/报备循环（确保新旧写入方绝不同时运行）。
5. 对主仓现有 `goldbach_outbox`、`problem_pass_staging`、`internal_score_events` 与 `github_members` 导出只读快照备份。

---

## 4. 状态迁移与切流步骤

1. **停服排空**：停止主仓旧 Goldbach 后台循环，确认无在途 `goldbach submit` 子进程。
2. **初始化并导入基线**：
   - 使用新 `PROOFMESH_WRITER_EPOCH`（首次切流为 `1`，接管时严格递增）初始化 `PROOFMESH_ADAPTER_DB_PATH`。
   - 将主仓只读快照中的活跃 `cluster_roster`、`staged_passes`（含已冻结的 `frozen_request_body` 与 `frozen_uid_members`）及已确认的 `score_ledger_events` 导入本地 SQLite。
   - 任何处于 `DISPATCHING` 或无官方 `submission_id` 的历史记录**严禁直接重发**，导入为 `UNCERTAIN_AWAITING_QUERY`，交由首次 `reconcile` 查证。
3. **干跑与首轮切流**：
   - 先执行 `pm-goldbach-adapter status` 确认 `writer.epoch`、`staged_passes`、`ledger_events` 一致。
   - 依次执行 `pm-goldbach-adapter sync` -> `ingest` -> `reconcile` -> `settle` 观察首轮输出无异常。
   - 若需针对特定批次复核撤回或更正结算，执行 `pm-goldbach-adapter settle --recheck <desk>:<receipt_key>`。
4. **启动常驻守护进程**：启动 `pm-goldbach-adapter daemon`（支持 `SIGINT`/`SIGTERM` 优雅停机，单轮网络瞬态失败自动记录并重试而不崩溃退出）。

---

## 5. 冒烟验证

- `sync`：成功将合法 gap 通过 `POST /api/v4/projects/{project}/work` 导入，重复执行保持幂等且不重复建单。
- `ingest` 与 `dispatch` 在复核及每次发送前重新读取交付和当前工单，确认原授权版本仍有效。工单换版、撤权、复核变更或摘要不符时不得发送，也不得增加尝试次数。授权轮换或撤销时，尚未发送的意图在轮询时持久化为 `Paused`。恢复原版本授权后须重新复核，不得把旧事件重签为新版本。
- 将 `Dispatching` 和唯一 UUIDv4 `guard_id` 先写入 SQLite，再调用 Host 的 `POST /api/v4/projects/{project}/work/{work}/dispatch-guard`。请求绑定 delivery、work version、lease epoch、manifest version、`work.kind`、bench 与正文 SHA-256。只有 Host 返回相同 `guard_id` 且 `active: true` 才允许调用 Gateway；Host 必须在创建 guard 的同一原子操作中核验当前工单/交付/研究台仍启用且所有绑定字段相同。
- guard 覆盖整个 Gateway 调用。已知发送结果先持久化到 adapter SQLite，再调用 `/dispatch-guard/release`。释放请求须按 `guard_id` 幂等；Host 对已释放 guard 保留 tombstone，避免重放或乱序释放重新激活。
- `OutcomeUnknown`、查询不可用或进程在途时保留 guard，不得仅凭超时释放或再次提交。恢复后按原提交身份查询 Gateway：`Found` 或权威 `NotFound` 的结果先落盘，再重试释放；查询仍不可用时继续保留 guard。若 release 失败，adapter 保留持久 guard ID，下轮只重试 release，不能重复 submit。
- 同一 adapter DB 的 dispatch/reconcile tick 由旁路 SQLite `BEGIN IMMEDIATE` 独占锁串行化；竞争实例快速失败。获得锁后重新读取 Adapter 状态，防止等待中的旧实例覆盖或恢复另一实例的在途 guard。锁随进程崩溃由 SQLite 释放。
- 部署依赖 Host 提供并启用上述 acquire/release 端点、原子绑定校验、项目 owner 授权以及幂等 release/tombstone 语义。Host 未部署该协议、端点拒绝或响应格式不匹配时，adapter fail closed，不会调用 Gateway；不要切换流量。
- 发生超时或结果不明时，重启后按原项目、工单、交付、版本和摘要查询已发请求。即使工单已换版，仍应能找回原回执。对账查询不能直接触发重发。
- `settle`：首次 `posted` 生成 `{desk}:{submission_id}:settle:{member_id}`；主站 `reversed` 后生成 `reversal:{event_id}` 冲销事件使净额归零；后续更正 `posted` 生成 `:g2`、`:g3` 代次键，且成员解绑后仍凭 `frozen_uid_members` 精确归属与冲销；不同 `desk` 同 `receipt_key` 严格隔离。
- `congestion` / `breaker` / `status`：输出健康 JSON 且不含任何 Token 或 HMAC 密钥。

---

## 6. 完整回滚预案

1. 停止所有 adapter 实例和调度入口，确认 dispatch tick 已结束且无 Gateway 子进程；DB sidecar dispatch lock 应已释放。
2. 对 `dispatch_guard_id` 非空的记录先用原 project/work/guard ID 重试 Host release；对于 `Dispatching` / `UncertainAwaitingQuery` 记录，先按原身份查询 Gateway 并持久化结果，再 release。release 未确认时不得在 Host 侧移除 guard 功能或强制清除 guard。
3. 使用 SQLite 一致性备份（`sqlite3 "$PROOFMESH_ADAPTER_DB_PATH" ".backup /secure/backup/adapter-rollback.sqlite3"`）保留完整现场（含 `score_ledger_events`、`staged_passes` 和 guard 状态）。
4. 核对所有 `status IN ('DISPATCHING', 'UNCERTAIN_AWAITING_QUERY')` 意图与 `unpushed_ledger_events` 清单：
   - 所有已获官方回执（`Reconciled`）的提交绝不可由旧主仓重发；
   - 所有本地已落账但尚未回流到主仓的 `problem_pass` / `reversal` 事件按 `idempotency_key` 补齐至主仓 `internal_score_events`，保留 `frozen_uid_members` 历史映射；
   - 禁止删改 append-only `score_ledger_events`。
4. 确认主仓旧 Goldbach 循环恢复前已完成只读对账，再逐步开启主仓同步与派发开关；若后续重新切回独立适配器，必须递增 `PROOFMESH_WRITER_EPOCH` 接管。
