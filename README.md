# Goldbach 独立适配器

ProofMesh 4.0 的 Goldbach 受控提交前置层：在正式网关之前判断**哪些合成事件值得进入提交意图**，并保证重放、重启、乱序、网关离线与补偿不会导致重复提交。

本仓有两层，别混为一谈：

- **离线状态机**（`preview` / `replay`）：纯本地的规则推导与回放，不读系统时钟、不随机抖动、不发请求、不读凭据，也没有外部写副作用。
- **在线 Cutover-2A 运行时**（`status` / `sync` / `ingest` / `reconcile` / `dispatch` / `settle` / `congestion` / `breaker` / `once` / `daemon`）：会出站 HTTP、调用受控 `goldbach` CLI、使用环境变量里的凭据，写本地 SQLite 和每题 checkout 目录，并对 ProofMesh Host 与 Goldbach 主站产生外部写入。

在线的网络、凭据、写入和重试边界见下文「边界与在线 Cutover-2A 运行时」一节。凭据只从环境变量注入（变量映射见 [docs/CUTOVER_AND_ROLLBACK.md](docs/CUTOVER_AND_ROLLBACK.md)），仓内不存凭据；本仓不生成 KProof。

## 复现

使用 Rust 1.88+ 和 C 编译器。离线构建需要本机已有锁定依赖缓存，包括带 bundled SQLite 的 rusqlite。

```sh
cargo fmt --all -- --check
cargo clippy --offline --locked --all-targets -- -D warnings
cargo test --offline --locked
cargo run --offline --locked --quiet -- replay < examples/replay.json
```

旧的纯筛选契约仍保留：

```sh
cargo run --offline --locked --quiet -- preview < examples/event.json
```

`replay` 的输入是确定性的合成脚本：`authorize`、`ingest`、`fact`、`takeover`。不读系统时钟、不随机抖动、不发请求；输出逐步效果和完整持久化状态。`examples/replay.json` 依次演示：授权、接收根交付、权威复核确认、网关离线延迟发送、恢复后记录一次派发、结果未知先查询、官方回执对账。

## 从主仓迁移的代码

以 ProofMesh `828074bf`（v3.3.0 后清理基线）为源，保留原始 MIT 许可与定向兼容测试：

| 本仓模块 | 主仓来源 | 用途 |
| --- | --- | --- |
| `src/goldbach_outbox.rs` | `pm-domain/src/goldbach_outbox.rs` | 正式提交 outbox 与网关状态的普通迁移规则；终态不得重新提交 |
| `src/submission_identity.rs` | `pm-domain/src/submission_identity.rs` | `submit` 幂等键、工件摘要、确定性 submission UUID，保留旧网关固定向量 |
| `src/goldbach_retry.rs` | `pm-domain/src/goldbach_retry.rs` | 错误分类、指数退避、预算耗尽与人工重开的旧记录规则；未知结果不自动重试 |
| `src/goldbach_receipt.rs` | `pm-domain/src/goldbach_receipt.rs` | 本地提交记录恢复与官方状态观察对账；`submitted` 只表示登记，不代表证明被接受 |

旧函数继续以 `serde_json::Value` 文档操作，供兼容工具与新状态机并行引用；对外仍导出原有的 `outbox_transition`、`gateway_transition`、`preview`。

## 新离线状态机

`src/adapter.rs` 把新的事件入口做成强类型、可持久化状态机，CLI 走 `replay`。

### 1. 事件筛选：先授权，再谈提交

只有同时满足以下条件才建立**待复核的提交意图**：

- 项目已有授权记录且 `authorized=true`；
- 事件 `authorization_version` 等于当前项目授权版本；
- `kind=delivery.accepted`、`root=true`、`evidence_level=l2_merged`；
- `merge_version>0`，且不低于该项目已见最终版本；
- `source_sha256` 是 64 位小写、非全零摘要。

非根交付、草稿/退回/未接受事件、非最终证据、零版本、越权、授权版本过期、旧合并版本都会被消费但只留下 `ignored` 回执，不生成提交意图。根交付被撤回时：未派发的意图转为 `WITHDRAWN`，已经派发/结果未知的只允许查询与对账，绝不继续重试。新最终版本会取代未派发的旧意图；旧版本稍后乱序到达不会复活。

### 2. 业务幂等与原始回执

业务键为 `submit:{delivery_id}:{sha256(["project_id","delivery_id","merge_version"])[..32]}`。同一个键只对应一个意图：重复通知返回 `already_tracked`；同键携带不同源码摘要直接判冲突，不能覆盖。

事件层同时保存：

- 每个 `event_id` 的规范化指纹与原回执：同 ID 同内容重放返回原结果并标 `deduplicated=true`；同 ID 不同内容报 `EventIdConflict`；
- 每个流位置 `position` 的唯一归属：碰撞报 `PositionCollision`；乱序位置仍可处理，连续游标 `contiguous_position` 只在缺口补齐后推进。

状态可落盘并在重启后加载；正式回执 `receipt_id` 与源码摘要绑定写入 `official_receipt`，重复同回执幂等，换回执报冲突。

### 3. 未知结果、退避与熔断

`schema_version=1` 的事件进入 `AWAITING_RECHECK`。只有调用方注入权威复核事实 `RecheckConfirmed` 后才变为 `PENDING` 并产生发送就绪意图；离线状态机自身不向网关发出请求（在线运行时由 `runtime` 在状态机放行后经受控 `goldbach` CLI 发出，见下一节）。`DispatchStarted` 只是记录调用方已经开始的合成派发，增加尝试计数。

- `DispatchRecorded` 和 `QueryGateway` 返回派发轮次 `attempt`。`OutcomeUnknown`、`StatusNotFound`、`ConfirmedAbsent` 必须回传相同的业务键和轮次。每次派发只有一次进入待查询状态的机会，旧轮次的否定结果会被拒绝。旧 JSON 脚本缺失轮次时只按第 1 次派发处理。
- 项目停用期间确认未登记时，可重试的意图进入 `PAUSED`，不增加共享熔断计数。恢复同一版本授权后必须重新复核，仍遵守退避及 `Retry-After`。撤回或已被替代的意图允许补录已核实的正式回执，保留原标记并禁止重发。
- 派发后结果未知 → `UNCERTAIN_AWAITING_QUERY`，效果为 `query_gateway`；此时禁止再次派发、也拒绝把它当作可重试失败。
- 只有官方查询确认未登记（`StatusNotFound`），或受控结果明确证明请求未登记（`ConfirmedAbsent`）时，才能进入重试或死信。
- 可重试错误沿用主仓 `Backoff`：2 秒起步、指数退避、上限 300 秒、±25% 抖动；离线回放把抖动采样固定为 0.5。`Retry-After` 作为相对毫秒下限。
- 408/429/5xx 可重试；其他 4xx 终止；预算耗尽终止。重试预算不会因结果未知而重置。
- 连续可重试失败达到阈值会打开熔断，期间新派发只返回 `deferred`；冷却结束后允许探测。成功官方回执清零连续失败计数。
- 网关离线（`GatewayOffline`）只延迟新派发，不丢意图。离线期间已有派发可通过官方回执/状态对账补偿；迟到但已核实的回执优先于本地不确定状态或失败记录。

所有尝试、下次重试时刻、退避/熔断状态、官方回执、撤回/取代标记都存入状态文件，重启不会把已提交意图当作新单。

### 4. 单一写入方、切换与回滚

写入方由 `writer { id, epoch }` 标识，切换时必须递增 epoch。调用 `Adapter::persist(&mut self, actor, path)` 时，本地 SQLite 在同一个 `BEGIN IMMEDIATE` 事务中校验修订号、插入事件索引并更新快照，使用 `synchronous=FULL`。即使 writer 与 epoch 相同，过期副本也会返回 `Fenced`。遇到冲突应重新加载并核对在途事实。只有成功提交后才可向上游确认游标。

- **首次升级**时停止旧写入方，备份原文件。用 `Adapter::load` 读取不超过 16 MiB 的旧 JSON，按已记录的最大时间修正旧时钟，再向**新路径**调用 `persist`。重新加载并核对游标、回执和待处理意图后切换。旧文件未记录的提前撤回需要从原始事件流复核。
- **正常运行**时始终使用同一个数据库路径。快照包含授权、意图、撤回记录和连续游标。历史事件 ID 与位置独立存表，保留缺口和精确去重信息。定期提交可释放内存中的事件缓冲。历史表随事件数增长，需要监控磁盘用量。尚无保留期约定，当前不自动清理。
- **备份与回滚**使用 SQLite 一致性备份，或停止写入并关闭连接后复制整个数据库。单独序列化内存对象会缺失已提交的事件索引。旧二进制无法读取新格式，回滚前必须停止写入，核对迁移后的新增事实与正式回执，并由兼容版本以更高 epoch 接管。

## 边界与在线 Cutover-2A 运行时

在保留原有 `preview` / `replay` 离线状态机与单文件 SQLite fencing 检查点的前提下，Cutover-2A 迁入了主仓 Goldbach 抓题同步、出站提交对账、拥塞/熔断监测与 `#507/#949` 签名结算冲销闭环，并严守**零 ProofMesh 主库直连**边界。**从这一节开始都是在线行为**：会出站 HTTP、用凭据、写外部，和上面的纯离线状态机不是一回事。

| 本仓模块 | 主仓来源 | 职责与接线 |
| --- | --- | --- |
| `src/goldbach_gap.rs` | `pm-domain/src/goldbach_gap.rs` | 题目公有契约规范化与文本守卫，接线至 `sync_tick` 导入前校验 |
| `src/goldbach_sync.rs` | `pm-domain/src/goldbach_sync.rs` | 双层 `Full` / `Priority` 调度与 429 退避，经 SQLite CAS 持久化 |
| `src/gateway_catalogue.rs` | `pm-domain/src/gateway_catalogue.rs` + `pm-service/src/goldbach/catalogue.rs` | 两遍扫描确认与目录合并，接线至 `sync_tick` |
| `src/problem_pass.rs` | `pm-data/src/problem_pass.rs` | 过题分占比冻结（`ratio_vector`）与 `frozen_uid_members` 捕获 |
| `src/goldbach_report.rs` + `src/goldbach_report/settlement.rs` | `pm-data/src/goldbach_report/*` | `UNIT_SCALE` 权重守恒、HMAC-SHA256 签名、`{desk}:{submission_id}:settle:{member}`、`:g2/:g3` 更正代次与 `reversal:{event_id}` 冲销 |
| `src/reflux_congestion.rs` / `src/task_breaker.rs` | `pm-data/src/reflux_congestion.rs` / `task_breaker.rs` | 拥塞接管清单与毒题熔断快照，持久化至本地 SQLite |
| `src/cutover_store.rs` | 扩展 `dev` 本地 SQLite 存储 | 共享适配器 SQLite 库（`BEGIN IMMEDIATE` + `synchronous=FULL` + append-only 触发器） |
| `src/http_client.rs` + `src/runtime.rs` | 对齐 `pm-router/src/routes/projects.rs`、`host_sync.rs`、`proofmesh_report.rs` | 只调用真实出站面：ProofMesh Host 的 `/api/v4/projects*`（含 `dispatch-guard`）、可选的 `/api/admin/goldbach` 整题网关与 `PROOFMESH_SETTLEMENT_SINK_URL`，Goldbach 主站的 `GET /api/task` 与签名 `POST /api/internal/proofmesh/distributions`，以及受控 `goldbach` CLI；严禁跨信任域回退 Token、严禁自动重试 POST |

### 在线运行时的边界：网络、凭据、写入、重试

**出站目标与凭据**

- ProofMesh Host（`PROOFMESH_BASE_URL`，`Authorization: Bearer $PROOFMESH_TOKEN`）：`/api/v4/projects` 系列读接口、`POST .../work`、`POST .../work/{work}/dispatch-guard` 与 `.../dispatch-guard/release`、可选的 `/api/admin/goldbach`（`PROOFMESH_GOLDBACH_TASK_GATEWAY=1` 打开）。可选的 `PROOFMESH_SETTLEMENT_SINK_URL` 必须与 `PROOFMESH_BASE_URL` 同源，否则配置校验直接拒绝。
- Goldbach 主站（`GOLDBACH_SITE`，可选 `GOLDBACH_TOKEN`）：`GET /api/task?lemma=<id>`（默认题桌）、`GET /problems/{slug}/api/task?lemma=<id>`（非默认题桌）与 HMAC-SHA256 签名的 `POST /api/internal/proofmesh/distributions`（`PROOFMESH_REPORT_SECRET` + `PROOFMESH_REPORT_SIGNER_UID`，请求头 `X-PM-Uid` / `X-PM-Time` / `X-PM-Signature`）。`PROOFMESH_TOKEN` 绝不发往主站；`GOLDBACH_TOKEN` 也不会拿来顶替它。
- 受控 `goldbach` CLI（`PROOFMESH_RUST_GOLDBACH_CLI` 绝对路径 + `PROOFMESH_RUST_GOLDBACH_STATE_DIR`）：子进程环境先清空，只带回 `GOLDBACH_SITE` 和代理/证书类变量（`HTTP(S)_PROXY`、`ALL_PROXY`、`NO_PROXY`、`SSL_CERT_FILE/DIR`），stdin 关闭；`catalogue-status` 在 CLI 可执行文件所在目录跑，`status --json` / `submit` / `claim` 在每题 checkout 里跑。超时：`submit`/`claim` 300 秒、`status` 30 秒、`catalogue-status` 120 秒；stdout 上限 `catalogue-status` 16 MiB、其余 1 MiB，stderr 64 KiB。
- 所有 URL 只接受 HTTPS，或测试用的字面回环地址（`localhost` / `127.0.0.1` / `[::1]`）；HTTP 客户端不开重定向。

**出站 HTTP 的重试与上限**

- 连接超时 10 秒、单请求 30 秒；响应边读边计数，Host 常规 JSON（含整题网关列表 `GET /api/admin/goldbach`）上限 1 MiB，整题详情 `GET /api/admin/goldbach/{id}` 上限 5 MiB；`distributions` 请求与响应各 64 KiB。
- 关闭 reqwest 的自动重试：POST 不会被传输层盲目重发。429 的处理按路径区分：`sync` 读目录/题目时保存 `retry_after`（`Retry-After`，1–3600 秒截断）并返回 `deferred`，到期后再试；`settle` 上报时只置 `rate_limited` 并结束本轮上报、不增加尝试次数，待上报记录会在下一个 daemon 周期（默认 15 秒）再试，不等 `Retry-After`。`settle` 上报遇其它非 2xx（如 5xx）时不结束本轮也不报 tick 错误，而是按批次累加尝试次数并继续处理其它批次，`settle_tick` 仍返回成功（`errors` 只统计本地应用失败，排障要看批次状态）；同一批次累计 10 次（`MAX_REPORT_ATTEMPTS`）后置 `report_stuck`，之后不再自动上报。`sync` 等其它路径的非 2xx 才作为本轮错误返回，`daemon` 记日志后在下一轮 tick 继续，不在原地重试。
- 结果不明（超时、连接中断、CLI 非零退出或输出解析失败）时先对账/查询，再决定是否重试；不确定状态下的 dispatch guard 保留，不靠超时释放。详见 [docs/CUTOVER_AND_ROLLBACK.md](docs/CUTOVER_AND_ROLLBACK.md) 第 5 节。

**写入点（远端 + 本机，就这些）**

| 写入 | 去向 | 触发的命令 |
| --- | --- | --- |
| `POST /api/v4/projects/{project}/work` | ProofMesh Host | `sync` / `once` / `daemon`（导入新工单） |
| `POST .../work/{work}/dispatch-guard` 与 `.../dispatch-guard/release` | ProofMesh Host | `reconcile` / `dispatch` / `once` / `daemon` |
| `POST $PROOFMESH_SETTLEMENT_SINK_URL` | ProofMesh Host（必须同源，可选） | `settle` / `once` / `daemon` |
| `POST /api/internal/proofmesh/distributions` | Goldbach 主站 | `settle` / `once` / `daemon` |
| 受控 `goldbach` CLI 的 `submit` / `claim` | Gateway | `reconcile` / `dispatch` / `once` / `daemon` |
| 写 `proof.lean`（或租约指定的 Lean 文件）并 `git add` / `git commit --only` 该文件 | 本机 `PROOFMESH_RUST_GOLDBACH_STATE_DIR/<题号>` 的官方 checkout | `reconcile` / `dispatch` / `once` / `daemon` 的提交路径 |
| SQLite（`PROOFMESH_ADAPTER_DB_PATH`，含单写入方 dispatch 锁文件） | 本机 | 所有在线命令 |

其余出站都是只读 GET（项目、工单、交付、主站题目；`congestion` / `breaker` 的统计也只读）。`git` 子进程同样以清空环境 + 仅 `PATH` 的方式运行，并带 `-c core.hooksPath=/dev/null`。

**契约文件是生成的，不要手改**

环境变量、出站路由、CLI 子命令与退出码由 `tools/contract_dump.py` 从 `src/` 抽出写到 `contracts/interface.json`；状态机迁移由 `tests/contract_states.rs` 固定到 `contracts/states.json`。CI 用 `python3 tools/contract_dump.py --check` 加契约测试拦漂移；改了代码就按 [docs/CONTRACT_POLICY.md](docs/CONTRACT_POLICY.md) 重新生成再提交，`contracts/*.json` 不要手改。

### 在线 CLI / Daemon 命令

```sh
pm-goldbach-adapter status
pm-goldbach-adapter sync
pm-goldbach-adapter ingest
pm-goldbach-adapter reconcile   # 先对账所有 Dispatching / UncertainAwaitingQuery，再派发
pm-goldbach-adapter dispatch    # 与 reconcile 同一实现
pm-goldbach-adapter settle [--recheck <desk>:<receipt_key>]
pm-goldbach-adapter congestion
pm-goldbach-adapter breaker
pm-goldbach-adapter once
pm-goldbach-adapter daemon      # 支持 SIGINT / SIGTERM 优雅停机
```

完整子命令、退出码和环境变量以 `contracts/interface.json` 为准（从源码生成）；环境变量映射、公开 HTTP API 契约、停服切流与回滚步骤见 [docs/CUTOVER_AND_ROLLBACK.md](docs/CUTOVER_AND_ROLLBACK.md)。
