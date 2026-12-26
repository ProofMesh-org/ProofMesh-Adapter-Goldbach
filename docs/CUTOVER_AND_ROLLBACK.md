# Goldbach 独立适配器停服切换与回滚操作单（Cutover-2B）

本操作单作为 `ProofMesh#1017`（摘除主仓 13.2k 行 Goldbach 耦合代码）的前置通行证，覆盖**在线 Cutover-2A 运行时**基于本地 SQLite（`dev` 单写入方 fencing 状态机 + append-only 结算账本）的边界规范、计划停服切流、状态迁移、冒烟验证与回滚步骤。

- **离线状态机 vs 在线运行时**：纯离线命令（`preview` / `replay`）不读环境变量、不访问网络与外部 CLI、无外部写副作用，详见 [README.md](../README.md)；本操作单仅描述在线运行时命令（`status` / `sync` / `ingest` / `reconcile` / `dispatch` / `settle` / `congestion` / `breaker` / `once` / `daemon`）。
- **单一契约源（禁止手改生成物）**：本仓全部环境变量名、出站 HTTP 路由、CLI 子命令与退出码由 `tools/contract_dump.py` 从 `src/` 派生到 [contracts/interface.json](../contracts/interface.json)，状态机迁移矩阵由 `tests/contract_states.rs` 固定到 [contracts/states.json](../contracts/states.json)，生成与 CI 校验策略见 [CONTRACT_POLICY.md](CONTRACT_POLICY.md)。
- **跨仓边界**：ProofMesh Host 侧过时运维与接口说明的清理追踪在 `ProofMesh-org/ProofMesh#1165`；本文仅维护适配器侧边界与最小依赖契约，不重复复制主仓内部实现细节。

## 1. 环境变量映射（历史主仓 `docs/HOST_CONFIG_REFERENCE.md` 15 项变量对齐）

> 下表记录从主仓迁移时的历史变量对照；当前适配器完整环境变量集合（全部 `PROOFMESH_*` / `GOLDBACH_*`）以 [contracts/interface.json](../contracts/interface.json) 为准。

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

### 独立适配器边界配置与凭证隔离
- `PROOFMESH_ADAPTER_DB_PATH`：本仓本地 SQLite 数据库路径（默认 `./goldbach-adapter.sqlite3`，单文件容纳 `checkpoint`、`receipts`、`sync_checkpoints`、`catalogue_cache`、`staged_passes`、`score_ledger_events` 与快照表；旁路 `<canonical_db>.dispatch-lock` 串行化写入）。**零主库直连，严禁传入主仓 PostgreSQL 连接串。**
- `PROOFMESH_BASE_URL` + `PROOFMESH_TOKEN`：`PROOFMESH_BASE_URL` 必须为根路径 Origin（仅接受 HTTPS 或测试用字面回环地址 `localhost` / `127.0.0.1` / `[::1]`，禁止 userinfo、query、fragment 或非根路径）。`PROOFMESH_TOKEN`（可选 Bearer）仅发往 `PROOFMESH_BASE_URL` 及同源 `PROOFMESH_SETTLEMENT_SINK_URL`，**绝不发往 `GOLDBACH_SITE`，也不与 `GOLDBACH_TOKEN` 互相回退**。
- `GOLDBACH_SITE` + `GOLDBACH_TOKEN`（可选）：`GOLDBACH_SITE` 默认 `https://www.goldbach.tech`（同样执行根路径 Origin 校验）；`GOLDBACH_TOKEN` 仅发往 `GOLDBACH_SITE` 的题目读取端点。
- `PROOFMESH_REPORT_SECRET` + `PROOFMESH_REPORT_SIGNER_UID`：仅用于对 `POST /api/internal/proofmesh/distributions` 计算 `X-PM-Uid` / `X-PM-Time` / `X-PM-Signature` HMAC-SHA256；任一缺失时，`settle` 返回 `{"state":"parked","reason":"missing_report_secret_or_signer_uid"}`，不发未签名请求。
- `PROOFMESH_PROJECT_ID` / `PROOFMESH_BENCH_ID` / `PROOFMESH_MANIFEST_VERSION` / `PROOFMESH_WORK_KIND`：映射 `/api/v4/projects/{project}/work` 的 `NewWork` 契约字段。
- `PROOFMESH_SETTLEMENT_SINK_URL`（可选）：ProofMesh Host 公开积分回流接口完整 URL（允许非根路径，仍强制 HTTPS 或字面回环并禁止凭据/query/fragment，且**必须与 `PROOFMESH_BASE_URL` 同源**，否则配置校验与发送前校验均拒绝；见第 2 节最小缺口说明）。
- `PROOFMESH_RUST_GOLDBACH_CLI` + `PROOFMESH_RUST_GOLDBACH_STATE_DIR`：必须均为绝对路径，且 CLI 规范化路径不得位于 `state_dir` 内。`sync` / `reconcile` / `dispatch` / `once` / `daemon` 强制要求。
- `PROOFMESH_GOLDBACH_ACCOUNT`：多研究台模式（`PROOFMESH_GOLDBACH_DESKS` 非默认单台 `goldbach`）必填，用于绑定每题租约账号句柄；设置时禁止为空白。
- `PROOFMESH_ADAPTER_MAX_LIST_PAGES`：Host 分页列表扫描最大页数上限（默认 `2000`，必须 `>= 1`），超限时 fail-loud 返回截断错误而非静默丢页。
- `PROOFMESH_GOLDBACH_TASK_GATEWAY`：已退役。只要传入非空值，启动配置解析就显式拒绝，并提示迁移到 v4 delivery。该变量不能触发兼容分支，也不能被静默忽略。

---

### 多研究台与 v4 delivery

- 设置 `PROOFMESH_GOLDBACH_DESKS=goldbach,erdos` 让同步轮询多个研究台（逗号分隔的唯一小写 slug）。未设置时沿用单台 `goldbach` 配置。跨台出现相同题号会中止本轮同步。
- 适配器统一使用 v4 delivery。同步通过 `catalogue-status`、主站题目详情与 ProofMesh Host 的 `/api/v4/projects/{project}/work` 建立或复用工单，发送前重新读取 delivery 与 work，并由 dispatch guard 绑定版本、租约、研究台和正文摘要。
- 适配器不再调用 Host `/api/admin/goldbach`，也不再识别整题 TASK_GATEWAY 语义。旧环境变量 `PROOFMESH_GOLDBACH_TASK_GATEWAY` 只用于启动时拒绝并给出迁移提示。
- 受控 `goldbach` CLI 继续负责 `catalogue-status`、`status --json` 和 `submit`。未挂载 checkout、租约不匹配或正文校验失败会延迟派发，不记录为远端确认缺失，不消耗派发尝试。
- 首轮核查 `status` 中的研究台、v4 项目和在途状态。回滚前保留 checkout 与 SQLite 以便继续对账。

## 2. 网络、凭据、写入与重试边界（以及主仓最小缺口）

完整出站路由清单由源码自动生成至 [contracts/interface.json](../contracts/interface.json)；本节定义各命令的读写边界、传输上限、429 与重试语义。

### 命令模式与写入边界

| 命令 | 网络 / 外部 CLI | 本地写入 | 远端写入 |
| --- | --- | --- | --- |
| `preview` / `replay` | 无（纯离线） | 无 | 无 |
| `status` | 无（仅校验运行时环境变量） | 无（无锁只读查询；DB 未初始化时不创建文件，也不抢 `.dispatch-lock`） | 无 |
| `ingest` / `congestion` / `breaker` | 只读 `GET`（Host；题目校验时含主站 `GET`） | 写入本地 SQLite（`ingest` 持 `.dispatch-lock`） | 无 |
| `sync` | 受控 CLI `catalogue-status` + 主站 `GET` + Host `GET`/`POST` | 更新本地 SQLite 目录缓存与同步检查点 | `POST /api/v4/projects/{project}/work` |
| `reconcile` / `dispatch`（同一实现） | Host `GET`/`POST` + 受控 CLI `status`/`submit` + 主站 `GET` | 写入本地 SQLite（持 `.dispatch-lock`）及按模式暂存每题 checkout 文件 | Host `POST .../dispatch-guard` & `.../release` + CLI `submit` |
| `approve-roster` | Host 名册 `GET` | 持写锁冻结指定回执的均分份额、分配请求和 UID 映射 | 无 |
| `settle` | 主站签名 `POST` + 可选 Host 同源 `POST` | 更新本地 SQLite `staged_passes` 与 append-only `score_ledger_events` | `POST /api/internal/proofmesh/distributions` + 可选 `POST $PROOFMESH_SETTLEMENT_SINK_URL` |
| `once` / `daemon` | 依次执行 `sync` → `ingest` → `reconcile` → `settle` → `congestion` → `breaker` | 同上 | 同上（`daemon` 按 `PROOFMESH_ADAPTER_DAEMON_INTERVAL_SECS` 循环，默认 15s） |

### 空份额回执补录

捕获回执时若既无正余额也无名册，`status` 的 `pending_roster_approvals` 会计入该批次。已有数据库中的空份额回执也能识别。正常结算和 `settle --recheck` 都会跳过待补记录，不消耗尝试次数。缺少运行号、版本或分值的回执要先通过 `reconcile` 恢复元数据。

1. 在 `status` 的 `pending_roster_batches` 中查看研究台、回执和捕获时间，核对历史记录。确认当时应按名册均分，并核准**全部**历史成员及其 GitHub 数字 UID。若无法确认完整名单，请保留待补状态。
2. 以合成批次为例，执行 `pm-goldbach-adapter approve-roster D1:R-demo alice:101 bob:102`。命令只用实时 Host 名册核对指定绑定及获取登录名。请求失败、绑定不符或重复时不冻结。不会纳入未指定的成员，也不会使用后来入账的余额。
3. 返回 `state=frozen` 时，份额、分配请求和 UID 映射已一次性写入本地，尚未发送。重复授权会被拒绝。下次 `settle` 或守护进程结算时发送该请求，重启、重试和冲销均沿用冻结内容。若命令异常退出，先检查 `status` 及该批次的冻结状态。

### 已存在的 ProofMesh Host 契约（零主库直连）
- `GET /api/v4/projects/{project}`：检查项目存在性与可见性。
- `GET /api/v4/projects/{project}/roster`：拉取项目成员 GitHub 绑定名册并缓存至本地 SQLite `cluster_roster`（空响应或网络错误不覆盖已有缓存）。
- `GET /api/v4/projects/{project}/work?limit=50&after=...`：分页列出已有工单，保障导入幂等与拥塞/熔断扫描。
- `POST /api/v4/projects/{project}/work`：按 `pm_domain::projects::NewWork` 契约创建经 `public_gap()` 规范化校验的 Goldbach 证明工单。
- `GET /api/v4/projects/{project}/deliveries?limit=50&after=...` 返回包含旧版本的列表。只有项目一致、`is_current=true`、已复核接受的交付才可作为新候选。
- `breaker` 统计同一项目、同一工单历次 `needs_revision` 中 `review_failure_class` 精确为 `STATEMENT_FALSE` 的交付。支持此字段的 Host 复核时可将 `note` 写成 `STATEMENT_FALSE` 或以 `STATEMENT_FALSE:` 开头并附说明。旧版 Host 缺少该字段时，退回原因按未知处理，不计入阈值，也不逐条读取详情。先升级 Host，再用合成交付验证第 10 次明确反例触发告警、普通退回不触发。默认 `PROOFMESH_BREAKER_AUTO_PAUSE=false`，只告警。
- `GET /api/v4/projects/{project}/work/{work}` 提供当前工单和锁定的研究台清单。核对项目、工单、`work_version`、`delivery_id`、`ACCEPTED` 状态及配置的研究台和工单类型。适配器导入的根工单以 `spec.task_id == work_id` 绑定外部题目。缺少绑定的历史工单暂停发送，需人工核实来源。
- `GET /api/v4/projects/{project}/deliveries/{delivery}` 提供指定版本的详情。核对交付标识、工单、版本、复核结果、证据等级和内容摘要。按原始正文 UTF-8 字节重算 SHA-256，结果须同时匹配交付摘要和本地提交意图。
- `POST /api/v4/projects/{project}/work/{work}/dispatch-guard` 与 `POST /api/v4/projects/{project}/work/{work}/dispatch-guard/release`：v4 模式发送前原子锁定工单/交付代次并在结果落盘后幂等释放（详见第 5 节）。

当清单为该交付类型声明 `auto_verify_capability` 时，工单和交付详情的 `verification_status` 均须为 `verified`。自动验证尚未完成的交付留待复核。纯人工复核类型沿用 `accepted` 和 `l2_merged` 条件。主仓 v4 列表不提供 `root`，交付详情也不提供 `is_current`，请使用上述工单接口确认身份与当前版本。

### 外部 Goldbach 主站与受控 CLI 契约（严格对齐上游）
- `GET /api/task?lemma=<gap_id>`（默认 `goldbach` 题桌）与 `GET /problems/{slug}/api/task?lemma=<gap_id>`（非默认题桌）：公开题目详情读取（尊重 `429 Retry-After`，1 MiB 流式响应上限，禁止重定向；仅在显式设置 `GOLDBACH_TOKEN` 时附带 Bearer）。
- `POST /api/internal/proofmesh/distributions`：携带 `X-PM-Uid`、`X-PM-Time`、`X-PM-Signature`（`POST\n/api/internal/proofmesh/distributions\n{time}\n{body}` 的 HMAC-SHA256），正文按 `contract_version=1` 与 `UNIT_SCALE=1_000_000` 冻结后先落 SQLite 再发送（请求与响应各 64 KiB 上限，禁止重定向，不自动重试 POST）。（原未调用常量 `HEARTBEAT_PATH` 已删除，`tools/contract_dump.py --check` 对 `declared_only: true` 死常量 fail-closed。）
- 受控 `goldbach` CLI：子进程清空环境后仅保留 `GOLDBACH_SITE` 与代理/TLS 白名单变量（大小写 `HTTP_PROXY` / `HTTPS_PROXY` / `ALL_PROXY` / `NO_PROXY`、`SSL_CERT_FILE` / `SSL_CERT_DIR`），stdin 关闭并在独立进程组内限时执行，stderr 上限 64 KiB：
  - `catalogue-status --problem <slug>`：在 CLI 可执行文件父目录运行，超时 120s，stdout 上限 16 MiB；
  - `status --json`（超时 30s）、`submit --model <m> --harness <h>`（超时 300s）：均在 `$PROOFMESH_RUST_GOLDBACH_STATE_DIR/<题号>` 运行，stdout 上限 1 MiB。

### 传输上限、429 与重试边界
- **HTTP 客户端通用上限**：连接超时 10s、单请求超时 30s、禁用重定向（`Policy::none()`）、禁用传输层自动重试（`retry::never()`，绝不盲目重发 POST）；所有响应先流式计数再解析 JSON，错误消息不回显响应体或凭据。
- **`sync` 路径**：主站 HTTP 429 或 CLI stderr 429 提示会按 `Retry-After`（截断至 `[1, 3600]` 秒，默认 60s）写入 `sync_checkpoints` 并返回 `deferred`，到期后再试；单题详情读取的非 429 错误计入 `fetch_errors` 并继续扫描其余题目，而 Host `get_project`/`list_work`/`create_work` 或目录读取非 429 失败直接返回本轮错误。
- **优先同步**每轮最多读取 32 条详情，按研究台轮流取题。检查点的 `priority_cursor` 保存各台上次尝试的题号和最近一次处理的研究台。全量刷新保留游标，重启后从下一条在列题号继续，到末尾后回到开头。旧检查点没有游标时从头开始。遇到 429 时保留此前的进度，限流的题目留待重试。其他读取失败的题目在轮转一周后重试。
- **`reconcile` / `dispatch` 路径**：未知结果（网络超时、CLI 非零退出、输出解析异常、在 `Sending` 阶段崩溃）绝不自动重试，必须先经 `status --json` 对账；仅收到权威 `NotFound` 或明确 `ConfirmedAbsent` 时才允许按状态机退避重试。
- **`settle` 路径**：`POST /api/internal/proofmesh/distributions` 遇 429 时设置 `rate_limited: true` 并中止本轮上报，**不增加 `report_attempts` 且不等待 `Retry-After`**（下次 `settle` 或 `daemon` 周期默认 15s 再试）；其它网络/HTTP 错误会递增 `report_attempts`（达到 `MAX_REPORT_ATTEMPTS = 10` 后标记 `report_stuck = true`）并继续处理后续批次；`POST $PROOFMESH_SETTLEMENT_SINK_URL` 遇错立即中止本轮推送并保留 `host_pushed_at` 为空，下轮按 `idempotency_key` 幂等补推。
- **`daemon` 路径**：单个子 tick 返回错误仅记 stderr 日志并在下一个周期继续调度，不在原地重试，也不导致进程退出。

### 主仓公开 API 最小缺口（Cutover-2B `#1017` 摘除主仓账本写路径前需补齐）
- 当前适配器侧通过可选 `PROOFMESH_SETTLEMENT_SINK_URL` 预留了向 Host 回流 `internal_score_events` 的幂等写入接口（Host 侧清理与契约追踪见 `ProofMesh-org/ProofMesh#1165`）。
- 最小补充契约建议在 `ProofMesh` 提单新增幂等接口 `POST /api/v4/projects/{project}/settlements`（受独立服务 Bearer Token 鉴权），接收 `{event_id, source, member_id, subject, points, reversal_of, idempotency_key, created_at}` 并按 `idempotency_key` 幂等落库（兼容 `problem_pass` 与 `reversal` 事件）。
- 本适配器已在本地 SQLite `score_ledger_events.host_pushed_at` 精确跟踪每笔已回流/待回流事件，2xx 确认前绝不丢弃。

---

## 3. 停服切换前检查清单

1. 确认 `cargo fmt --all -- --check`、`cargo clippy --locked --all-targets -- -D warnings`、`cargo test --locked` 与 `python3 tools/contract_dump.py --check` 全部通过。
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
- 将 `Dispatching`、唯一 UUIDv4 `guard_id` 与阶段 `Acquiring`（含原状态/尝试次数/退避时刻）先写入 SQLite，再复核目标并调用 Host 的 `POST /api/v4/projects/{project}/work/{work}/dispatch-guard`。请求绑定 delivery、work version、lease epoch、manifest version、`work.kind`、bench 与正文 SHA-256。只有 Host 返回相同 `guard_id` 且 `active: true`，且获取后的二次 Host 复核仍完全匹配时，才持久化阶段 `Sending` 并允许调用 Gateway；Host 必须在创建 guard 的同一原子操作中核验当前工单/交付/研究台仍启用且所有绑定字段相同。若在进入 `Sending` 前获取失败、二次复核失配或进程崩溃，恢复时仅幂等调用 `/dispatch-guard/release` 并回滚至原状态与尝试预算，不消耗尝试次数。
- guard 覆盖整个 Gateway 调用。已知发送结果先持久化到 adapter SQLite，再调用 `/dispatch-guard/release`。释放请求须按 `guard_id` 幂等；Host 对已释放 guard 保留 tombstone，避免重放或乱序释放重新激活。
- 一旦进入 `Sending` 后发生 `OutcomeUnknown`、进程崩溃或查询不可用，必须保留 guard 并转为/保持 `UNCERTAIN_AWAITING_QUERY`，不得仅凭超时释放或再次提交。恢复后按原提交身份查询 Gateway：`Found` 或权威 `NotFound` 的结果先落盘，再重试释放；查询仍不可用时继续保留 guard。若 release 失败，adapter 保留持久 guard ID，下轮只重试 release，不能重复 submit。
- 同一 adapter DB 的 dispatch/reconcile tick 由旁路 SQLite `BEGIN IMMEDIATE` 独占锁串行化；竞争实例快速失败。获得锁后重新读取 Adapter 状态，防止等待中的旧实例覆盖或恢复另一实例的在途 guard。锁随进程崩溃由 SQLite 释放。
- 部署依赖 Host 提供并启用上述 acquire/release 端点、原子绑定校验、项目 owner 授权以及幂等 release/tombstone 语义。Host 未部署该协议、端点拒绝或响应格式不匹配时，adapter fail closed，不会调用 Gateway；不要切换流量。
- 发生超时或结果不明时，重启后按原项目、工单、交付、版本和摘要查询已发请求。即使工单已换版，仍应能找回原回执。对账查询不能直接触发重发。
- `settle`：首次 `posted` 生成 `{desk}:{submission_id}:settle:{member_id}`；主站 `reversed` 后生成 `reversal:{event_id}` 冲销事件使净额归零；后续更正 `posted` 生成 `:g2`、`:g3` 代次键，且成员解绑后仍凭 `frozen_uid_members` 精确归属与冲销；不同 `desk` 同 `receipt_key` 严格隔离。
- `congestion` / `breaker` / `status`：输出健康 JSON 且不含任何 Token 或 HMAC 密钥。

---

## 6. 完整回滚预案

1. 停止所有 adapter 实例和调度入口，确认 dispatch tick 已结束且无 Gateway 子进程；DB sidecar dispatch lock 应已释放。
2. 对 `dispatch_guard_id` 非空的记录先用原 project/work/guard ID 重试 Host release；其中仍处于 `Acquiring` 阶段（尚未进入 `Sending`）的记录可直接幂等 release 并回滚原状态，而进入 `Sending` / `UncertainAwaitingQuery` 的记录必须先按原身份查询 Gateway 并持久化结果，再 release。release 未确认时不得在 Host 侧移除 guard 功能或强制清除 guard。
3. 使用 SQLite 一致性备份（`sqlite3 "$PROOFMESH_ADAPTER_DB_PATH" ".backup /secure/backup/adapter-rollback.sqlite3"`）保留完整现场（含 `score_ledger_events`、`staged_passes` 和 guard 状态）。
4. 核对所有 `status IN ('DISPATCHING', 'UNCERTAIN_AWAITING_QUERY')` 意图与 `unpushed_ledger_events` 清单：
   - 所有已获官方回执（`Reconciled`）的提交绝不可由旧主仓重发；
   - 所有本地已落账但尚未回流到主仓的 `problem_pass` / `reversal` 事件按 `idempotency_key` 补齐至主仓 `internal_score_events`，保留 `frozen_uid_members` 历史映射；
   - 禁止删改 append-only `score_ledger_events`。
5. 确认主仓旧 Goldbach 循环恢复前已完成只读对账，再逐步开启主仓同步与派发开关；若后续重新切回独立适配器，必须递增 `PROOFMESH_WRITER_EPOCH` 接管。
