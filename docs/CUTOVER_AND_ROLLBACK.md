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
| 无 | `PROOFMESH_GOLDBACH_V4_STATIC_MIRROR` | 默认关闭。显式设置为 `1`、`true` 或 `yes` 才启用旧研究台工单导入 |
| `PROOFMESH_RUST_GOLDBACH_IMPORT_INTERVAL_SECS` | 合并到 `PROOFMESH_RUST_GOLDBACH_SYNC_INTERVAL_SECS` | 仅镜像开启时随 Full 周期导入符合条件的 gap |
| `PROOFMESH_RUST_GOLDBACH_IMPORT_PROGRAMS` | 按 `PROOFMESH_PROJECT_ID` 绑定项目范围 | 独立适配器按项目隔离，不跨项目混排 |
| `PROOFMESH_RUST_GOLDBACH_IMPORT_TRACKS` | 按 `PROOFMESH_BENCH_ID` / `PROOFMESH_WORK_KIND` 映射 | 通过 `/api/v4/projects/{project}/work` 的 `NewWork` 契约声明研究台与工作类型 |
| `PROOFMESH_RUST_GOLDBACH_IMPORT_MIN_POINTS` | `PROOFMESH_RUST_GOLDBACH_IMPORT_MIN_POINTS` | 最低导入分值门槛（默认 `0`） |
| `PROOFMESH_RUST_GOLDBACH_IMPORT_MAX` | `PROOFMESH_RUST_GOLDBACH_IMPORT_MAX` | 镜像开启时单轮 Full 最大导入条数（默认 `25`），旧预算配置不会单独开启镜像 |

### 独立适配器边界配置与凭证隔离
- `PROOFMESH_ADAPTER_DB_PATH`：本仓本地 SQLite 数据库路径（默认 `./goldbach-adapter.sqlite3`，单文件容纳 `checkpoint`、`receipts`、`sync_checkpoints`、`catalogue_cache`、`staged_passes`、`score_ledger_events` 与快照表；旁路 `<canonical_db>.dispatch-lock` 串行化写入）。**零主库直连，严禁传入主仓 PostgreSQL 连接串。**
- `PROOFMESH_BASE_URL` + `PROOFMESH_TOKEN`：`PROOFMESH_BASE_URL` 必须为根路径 Origin（仅接受 HTTPS 或测试用字面回环地址 `localhost` / `127.0.0.1` / `[::1]`，禁止 userinfo、query、fragment 或非根路径）。`PROOFMESH_TOKEN`（可选 Bearer）仅发往 `PROOFMESH_BASE_URL` 及同源 `PROOFMESH_SETTLEMENT_SINK_URL`，**绝不发往 `GOLDBACH_SITE`，也不与 `GOLDBACH_TOKEN` 互相回退**。
- `GOLDBACH_SITE` + `GOLDBACH_TOKEN`（可选）：`GOLDBACH_SITE` 默认 `https://www.goldbach.tech`（同样执行根路径 Origin 校验）；`GOLDBACH_TOKEN` 仅发往 `GOLDBACH_SITE` 的题目读取端点。
- `PROOFMESH_REPORT_SECRET` + `PROOFMESH_REPORT_SIGNER_UID`：仅用于对 `POST /api/internal/proofmesh/distributions` 计算 `X-PM-Uid` / `X-PM-Time` / `X-PM-Signature` HMAC-SHA256；任一缺失时，`settle` 返回 `{"state":"parked","reason":"missing_report_secret_or_signer_uid"}`，不发未签名请求。
- `PROOFMESH_PROJECT_ID` / `PROOFMESH_BENCH_ID` / `PROOFMESH_MANIFEST_VERSION` / `PROOFMESH_WORK_KIND`：映射 `/api/v4/projects/{project}/work` 的 `NewWork` 契约字段。
- 可选的 `PROOFMESH_SETTLEMENT_SINK_URL` 指向同源 Host 结算接口。v4 路径须与当前项目一致，不能携带凭据、查询参数或片段。
- 可选的 `PROOFMESH_SETTLEMENT_TOKEN` 仅用于当前项目的名册读取和记账。启用时须同时配置当前项目的 v4 结算地址。变量未设置时沿用 `PROOFMESH_TOKEN`。空值、含空白或非 ASCII 字符的值会导致配置校验失败。鉴权失败后不会切换身份重试。
- `PROOFMESH_RUST_GOLDBACH_CLI` + `PROOFMESH_RUST_GOLDBACH_STATE_DIR`：必须均为绝对路径，且 CLI 规范化路径不得位于 `state_dir` 内。`sync` / `reconcile` / `dispatch` / `once` / `daemon` 强制要求。
- `PROOFMESH_GOLDBACH_ACCOUNT`：多研究台模式（`PROOFMESH_GOLDBACH_DESKS` 非默认单台 `goldbach`）必填，用于绑定每题租约账号句柄；设置时禁止为空白。
- `PROOFMESH_ADAPTER_MAX_LIST_PAGES`：Host 分页列表扫描最大页数上限（默认 `2000`，必须 `>= 1`），超限时 fail-loud 返回截断错误而非静默丢页。
- `PROOFMESH_GOLDBACH_TASK_GATEWAY`：已退役。只要传入非空值（包括 `0`、`false`、纯空白和非 UTF-8 值），启动配置解析就显式拒绝，并提示迁移到 v4 delivery。该变量不能触发兼容分支，也不能被静默忽略。

---

### 多研究台与 v4 delivery

- 设置 `PROOFMESH_GOLDBACH_DESKS=goldbach,erdos` 让同步轮询多个研究台（逗号分隔的唯一小写 slug）。未设置时沿用单台 `goldbach` 配置。跨台出现相同题号会中止本轮同步。
- 适配器统一使用 v4 delivery。默认保留目录与现有 Host 工单的状态核对，发送前重新读取 delivery 与 work，并由 dispatch guard 绑定版本、租约、研究台和正文摘要。只在显式开启旧镜像时自动新建工单。
- 适配器不再调用 Host `/api/admin/goldbach`，也不再识别整题 TASK_GATEWAY 语义。旧环境变量 `PROOFMESH_GOLDBACH_TASK_GATEWAY` 只用于启动时拒绝并给出迁移提示。
- 受控 `goldbach` CLI 继续负责 `catalogue-status`、`status --json` 和 `submit`。适配器不会自动领取租约。多研究台须预先挂载与研究台、题号和账号匹配的租约。未挂载 checkout、租约不匹配或正文校验失败会延迟派发，不记录为远端确认缺失，不消耗派发尝试。
- 首轮核查 `status` 中的研究台、v4 项目和在途状态。回滚前保留 checkout 与 SQLite 以便继续对账。

## 2. 网络、凭据、写入与重试边界（以及主仓最小缺口）

完整出站路由清单由源码自动生成至 [contracts/interface.json](../contracts/interface.json)；本节定义各命令的读写边界、传输上限、429 与重试语义。

### 命令模式与写入边界

| 命令 | 网络 / 外部 CLI | 本地写入 | 远端写入 |
| --- | --- | --- | --- |
| `preview` / `replay` | 无（纯离线） | 无 | 无 |
| `status` | 无（仅校验运行时环境变量） | 无（无锁只读查询；DB 未初始化时不创建文件，也不抢 `.dispatch-lock`） | 无 |
| `ingest` / `congestion` / `breaker` | 只读 `GET`（Host；题目校验时含主站 `GET`） | 写入本地 SQLite（`ingest` 持 `.dispatch-lock`） | 无 |
| `sync` | 受控 CLI `catalogue-status` + 主站 `GET` + Host `GET` | 更新本地 SQLite 目录缓存与同步检查点 | 仅显式开启旧镜像时 `POST /api/v4/projects/{project}/work` |
| `reconcile` / `dispatch`（同一实现） | Host `GET`/`POST` + 受控 CLI `status`/`submit` + 主站 `GET` | 写入本地 SQLite（持 `.dispatch-lock`）及按模式暂存每题 checkout 文件 | Host `POST .../dispatch-guard` & `.../release` + CLI `submit` |
| `approve-roster` | Host 名册 `GET` | 持写锁冻结指定回执的均分份额、分配请求和 UID 映射 | 无 |
| `settle` | 主站签名 `POST` + 可选 Host 同源 `POST` | 更新本地 SQLite `staged_passes` 与 append-only `score_ledger_events` | `POST /api/internal/proofmesh/distributions` + 可选 `POST $PROOFMESH_SETTLEMENT_SINK_URL` |
| `once` / `daemon` | 依次执行 `sync` → `ingest` → `reconcile` → `settle` → `congestion` → `breaker` | 同上 | 同上（`daemon` 按 `PROOFMESH_ADAPTER_DAEMON_INTERVAL_SECS` 循环，默认 15s） |

### 空份额回执补录

没有正余额时，派发进程在持锁期间向 Host 获取一次最新名册，供本轮所有均分回执使用。只有读取失败才回退到缓存。Host 成功返回空名册时，本轮均分回执留待人工核准。

捕获回执时若既无正余额也无名册，`status` 的 `pending_roster_approvals` 会计入该批次。已有数据库中的空份额回执也能识别。正常结算和 `settle --recheck` 都会跳过待补记录，不消耗尝试次数。缺少运行号、版本或分值的回执要先通过 `reconcile` 恢复元数据。

1. 在 `status` 的 `pending_roster_batches` 中查看研究台、回执和捕获时间，核对历史记录。确认当时应按名册均分，并核准**全部**历史成员及其 GitHub 数字 UID。若无法确认完整名单，请保留待补状态。
2. 以合成批次为例，执行 `pm-goldbach-adapter approve-roster D1:R-demo alice:101 bob:102`。命令只用实时 Host 名册核对指定绑定及获取登录名。请求失败、绑定不符或重复时不冻结。不会纳入未指定的成员，也不会使用后来入账的余额。
3. 返回 `state=frozen` 时，份额、分配请求和 UID 映射已一次性写入本地，尚未发送。重复授权会被拒绝。下次 `settle` 或守护进程结算时发送该请求，重启、重试和冲销均沿用冻结内容。若命令异常退出，先检查 `status` 及该批次的冻结状态。

### 已存在的 ProofMesh Host 契约（零主库直连）
- `GET /api/v4/projects/{project}`：检查项目存在性与可见性。
- `GET /api/v4/projects/{project}/roster`：拉取项目成员 GitHub 绑定名册并缓存至本地 SQLite `cluster_roster`（空响应或网络错误不覆盖已有缓存）。
- `GET /api/v4/projects/{project}/work?limit=50&after=...`：分页列出已有工单，保障导入幂等与拥塞/熔断扫描。
- `POST /api/v4/projects/{project}/work` 仅供旧镜像模式按 `pm_domain::projects::NewWork` 契约创建经 `public_gap()` 规范化校验的 Goldbach 证明工单。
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
- 研究台返回 `200 pending` 表示奖池尚未结算。`settle` 每轮对同一批次最多核对一次，沿用冻结的请求体，保留原有失败次数。SQLite 的 `distribution_polls` 表按研究台和回执记录等待次数与下次核对时间。间隔从 30 秒起逐次翻倍，加入 ±25% 抖动后最长 15 分钟。等待中的批次不阻塞新批次，重启后保留进度，确认 `posted`、`reversed` 或 `no_credit` 时，在同一事务内清除该批次的等待记录。若单批等待记录保存失败，按本轮 `errors` 计一次，冻结请求体和原有失败次数保持不变。继续处理其他批次和 Host 补推。
- 旧版本已标为 `report_stuck` 的批次不会自动恢复。核对原因并确认奖池已有结果后，可执行 `pm-goldbach-adapter settle --recheck <desk>:<receipt_key>`。这允许提前核对指定批次。若复核仍返回 `pending`，已停报或已入账的状态保持不变。已停报批次不会重新进入自动轮询，待结果确定后需再次手动复核。
- `settle` 收到 429 后置 `rate_limited` 并结束本轮上报，不消耗失败次数。`runtime_snapshots` 保存 `Retry-After` 到期时间（1–3600 秒，缺失或无效时 60 秒），重启后仍有效。到期前跳过名册刷新和批次队列读取，只向 Host 补推已入账事件。`--recheck` 不会排队，因限流未执行的显式复核需在到期后重新运行。回退旧版时可保留新增的表和快照，旧版会忽略等待时间，回退前应先等限流结束。
- 其他通信错误累计到 `MAX_REPORT_ATTEMPTS = 10` 后标记为 `report_stuck`。向 Host 投递的失败另计入 `host_push_errors`。400、409、422 以及带有 `{"error":"settlement_member_not_in_project"}` 的 403 会保留该事件待核对，继续投递独立事件。冲销须等待原入账的 Host 回执写入 SQLite，更正入账（`:g2`、`:g3` 等）须等待上一代冲销的回执写入 SQLite，跨页和重启后仍按此顺序投递。401、其他 403、其余错误和不匹配的回执会暂停本轮投递。下轮使用原幂等键补推。
- **`daemon` 路径**：单个子 tick 返回错误仅记 stderr 日志并在下一个周期继续调度，不在原地重试，也不导致进程退出。

### Host 项目名册与积分回流

[Host v4](https://github.com/ProofMesh-org/ProofMesh/blob/5644156e8738169135319bbaf0f9a7892386457a/rust/crates/pm-router/src/routes/projects.rs#L497-L507) 对名册和结算分别检查管理员读写权限。派发保护要求当前项目负责人。使用双凭据时，常规项目操作继续使用负责人身份。单独的结算凭据只随 `GET /api/v4/projects/{project}/roster` 和 `POST /api/v4/projects/{project}/settlements` 发送。它不会传给研究台或 CLI 子进程。该限制在适配器侧生效，Host 管理员凭据本身仍是高权限凭据。

1. 上线前核对 Host、项目、专用 SQLite 文件及写入者代次。确认负责人可以操作派发保护，核对名册中的成员绑定。名册读取失败时可能使用已有缓存，不能只凭缓存数量判断鉴权成功。
2. 将 `PROOFMESH_SETTLEMENT_SINK_URL` 设为 Host 同源的 `/api/v4/projects/{project}/settlements` 完整地址。需要分离身份时由密钥管理注入 `PROOFMESH_SETTLEMENT_TOKEN`。既有同源自定义接收端可继续使用原单凭据模式和原应答格式。自建 v4 接收端须先升级为 [Host 回执格式](https://github.com/ProofMesh-org/ProofMesh/blob/5644156e8738169135319bbaf0f9a7892386457a/rust/crates/pm-data/src/repo/projects/settlement.rs#L128-L176)。
3. v4 回流只在 HTTP 200 且 `event_id`、`idempotency_key` 与实际发出的值匹配、`deduplicated` 为布尔值时写入 `host_pushed_at`。首次写入和相同事件重放均可确认。单独的 `{"ok":true}` 或 HTTP 202 会保留待推事件。观察 `host_push_errors`、`host_events_pushed` 与 `status` 的 `unpushed_ledger_events`。签名配置缺失时仍可补推本地已有流水。
4. 如需暂停回流，先停止写入进程并同时移除两项结算配置，保留原 SQLite 和幂等键。恢复前按原项目核对待推事件。已有 `host_pushed_at` 的历史记录需人工核对，升级不会自动重发。

### 升级已有结算库

首次启动时，适配器将 Host 源（协议、主机、端口）和项目 ID 写入 SQLite 的 `settlement_target`，即使未配置回流地址也会绑定。来源或项目不符时写入进程拒绝启动。请恢复原配置，或给新项目使用独立数据库。更换令牌不影响绑定。

旧库只要存在 `staged_passes` 或 `score_ledger_events` 记录，就需要显式确认归属。停服并备份数据库，按历史部署记录核实原 Host 和项目，再设置对应的 `PROOFMESH_BASE_URL`、`PROOFMESH_PROJECT_ID` 和 `PROOFMESH_ADAPTER_DB_PATH`。以原 Host 为 `https://host.example`、项目为 `goldbach` 为例，执行以下命令。

```sh
pm-goldbach-adapter settle --bind-legacy https://host.example goldbach
```

参数须与配置匹配，源地址使用规范形式，不带末尾斜线。该命令仅写本地绑定并迁移回执，不发请求，也不能改绑。确认 `status` 后再运行 `settle`。归属不明或混有多个来源时，先人工核对，禁止直接绑定。回滚前须保留升级前备份，旧版不识别按题桌分区的回执表。

回执按 `(desk, receipt_id)` 去重。迁移会从检查点中已对账的提交补建缺失的回执索引。仅当旧回执唯一对应一个已暂存批次且工单标识匹配时，才会补全题桌，其余旧 ID 保持跨桌保留。如果旧库已绑定但缺少回执索引，可使用相同的源和项目再次运行上述命令，然后运行 `reconcile` 补齐结算元数据。

若暂存批次已存在，只有原工单与既有索引能确认同一提交时才可重放。缺少归属证据或归属冲突时，适配器会回滚本次对账并保留原批次。请核对原始提交记录，勿删除暂存批次。

SQLite 仍保存完整代次键和主题。向 Host 投递时，`idempotency_key` 和 `subject` 各自超过 256 字节才会编码为 `sha256:` 加原字段完整 UTF-8 字节的 SHA-256 小写十六进制摘要。人工对账也须使用相同的线上值。

---

## 3. 停服切换前检查清单

1. 确认 `cargo fmt --all -- --check`、`cargo clippy --locked --all-targets -- -D warnings`、`cargo test --locked` 与 `python3 tools/contract_dump.py --check` 全部通过。
2. 确认待切换的 `PROOFMESH_ADAPTER_DB_PATH` 所在磁盘具备持久存储与定期 SQLite 一致性备份能力。
3. 核对 `PROOFMESH_TOKEN`、可选的 `PROOFMESH_SETTLEMENT_TOKEN`、`PROOFMESH_REPORT_SECRET` 和 `GOLDBACH_TOKEN` 的使用范围，确认日志与 `status` 输出不包含明文凭据。
4. 在计划停服窗口内停止主仓内置 Goldbach 同步/上传/报备循环（确保新旧写入方绝不同时运行）。
5. 对主仓现有 `goldbach_outbox`、`problem_pass_staging`、`internal_score_events` 与 `github_members` 导出只读快照备份。

---

## 4. 状态迁移与切流步骤

### 已部署实例停用静态镜像（ProofMesh #1494）

1. 升级前核对项目、服务环境、在途租约和未完成交付。停止旧写入进程并备份本地 SQLite。保留项目、账号、目录与结算配置，保留现有工单和历史回执。
2. 在新版本中省略 `PROOFMESH_GOLDBACH_V4_STATIC_MIRROR` 或显式设为 `0`。用服务的实际配置运行 `pm-goldbach-adapter status`，核对 `v4_static_mirror=false` 后启动唯一写入进程。直接构造 Rust `RuntimeConfig` 的调用方也需设置 `v4_static_mirror: false`。
3. 等待下次成功的 Full。已有 429 退避仍生效，关闭后会重新扫描目录，不再延续旧的半轮建单进度。新发现的无工单条目不再逐题拉取详情，当前 Host 工单列表内的记录保留优先检查。已退出列表的工单仍留在本地防重复导入历史中，但不再因这份历史轮询详情，旧缓存的检查在全量刷新前延续。核对导入数为零，Host 无来自该适配器的创建工单请求，已有交付、下架拦截及回执对账保持有效。
4. 形式化题由证明工作台流程建题，实验项目沿用研究台。此变更不向 `tasks` 自动补题，也不删除或改写 Host 历史工单。存量清理需由 Host 端先审计，保留在途及有交付历史的记录。
5. 如经批准需恢复旧镜像，在目标项目单独显式设为 `1` 并重启，检查下一轮 Full 的导入数量和幂等性。旧版程序不识别该开关，回退旧程序前先设置 `PROOFMESH_RUST_GOLDBACH_IMPORT_MAX=0` 并确认其版本支持该值，防止恢复自动建单。

### 新部署切换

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

- `sync` 默认模式下 Full 返回 `imported=0`，已有工单仍可检查下架。仅在获批的旧镜像测试环境验证合法 gap 导入和重复同步幂等性。
- `ingest` 与 `dispatch` 在复核及每次发送前重新读取交付和当前工单，确认原授权版本仍有效。工单换版、撤权、复核变更或摘要不符时不得发送，也不得增加尝试次数。授权轮换或撤销时，尚未发送的意图在轮询时持久化为 `Paused`。恢复原版本授权后须重新复核，不得把旧事件重签为新版本。
- 将 `Dispatching`、唯一 UUIDv4 `guard_id` 与阶段 `Acquiring`（含原状态/尝试次数/退避时刻）先写入 SQLite，再复核目标并调用 Host 的 `POST /api/v4/projects/{project}/work/{work}/dispatch-guard`。请求绑定 delivery、work version、lease epoch、manifest version、`work.kind`、bench 与正文 SHA-256。只有 Host 返回相同 `guard_id` 且 `active: true`，且获取后的二次 Host 复核仍完全匹配时，才持久化阶段 `Sending` 并允许调用 Gateway；Host 必须在创建 guard 的同一原子操作中核验当前工单/交付/研究台仍启用且所有绑定字段相同。若在进入 `Sending` 前获取失败、二次复核失配或进程崩溃，恢复时仅幂等调用 `/dispatch-guard/release` 并回滚至原状态与尝试预算，不消耗尝试次数。
- guard 覆盖整个 Gateway 调用。已知发送结果先持久化到 adapter SQLite，再调用 `/dispatch-guard/release`。释放请求须按 `guard_id` 幂等；Host 对已释放 guard 保留 tombstone，避免重放或乱序释放重新激活。
- 一旦进入 `Sending` 后发生 `OutcomeUnknown`、进程崩溃或查询不可用，必须保留 guard 并转为/保持 `UNCERTAIN_AWAITING_QUERY`，不得仅凭超时释放或再次提交。恢复后按原提交身份查询 Gateway：`Found` 或权威 `NotFound` 的结果先落盘，再重试释放；查询仍不可用时继续保留 guard。若 release 失败，adapter 保留持久 guard ID，下轮只重试 release，不能重复 submit。
- Unix 上，`submit` 子进程继承数据库同目录下的文件锁（`.pm-send-<数据库规范路径与 guard_id 的短摘要>.lock`）。即使 adapter 被杀，恢复进程也会等待该锁释放，随后重新查询。请保留锁文件，确保 CLI 包装脚本向实际发送进程传递继承的文件描述符。
- 获取 guard 前，adapter 将研究台、绑定模式和账号写入 SQLite。恢复时按原绑定核对 checkout 租约。重试前会核对原研究台、目录和 checkout 租约，发现已停用的研究台时暂停派发。若旧版在途记录缺少可确认的研究台，保留 guard 并暂停该条对账。升级前请尽量先完成旧版在途对账。
- 遇到 `ReceiptConflict` 时保留该条 guard，只查询、不重发。核对原始回执归属后再对账。其余工单和元数据补录继续执行，本轮结束时返回冲突错误。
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
