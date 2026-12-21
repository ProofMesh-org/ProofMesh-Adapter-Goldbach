# Goldbach 离线适配器

ProofMesh 4.0 的 Goldbach 受控提交前置层：在正式网关之前判断**哪些合成事件值得进入提交意图**，并保证重放、重启、乱序、网关离线与补偿不会导致重复提交。

本仓当前只做离线状态机与规则迁移，**不包含网络传输、官方工具、凭据、真实待核验材料或 KProof，也没有任何外部写副作用**。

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

`schema_version=1` 的事件进入 `AWAITING_RECHECK`。只有调用方注入权威复核事实 `RecheckConfirmed` 后才变为 `PENDING` 并产生发送就绪意图；本仓自身不向网关发出请求。`DispatchStarted` 只是记录调用方已经开始的合成派发，增加尝试计数。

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

在保留原有 `preview` / `replay` 离线状态机与单文件 SQLite fencing 检查点的前提下，Cutover-2A 迁入了主仓 Goldbach 抓题同步、出站提交对账、拥塞/熔断监测与 `#507/#949` 签名结算冲销闭环，并严守**零 ProofMesh 主库直连**边界：

| 本仓模块 | 主仓来源 | 职责与接线 |
| --- | --- | --- |
| `src/goldbach_gap.rs` | `pm-domain/src/goldbach_gap.rs` | 题目公有契约规范化与文本守卫，接线至 `sync_tick` 导入前校验 |
| `src/goldbach_sync.rs` | `pm-domain/src/goldbach_sync.rs` | 双层 `Full` / `Priority` 调度与 429 退避，经 SQLite CAS 持久化 |
| `src/gateway_catalogue.rs` | `pm-domain/src/gateway_catalogue.rs` + `pm-service/src/goldbach/catalogue.rs` | 两遍扫描确认与目录合并，接线至 `sync_tick` |
| `src/problem_pass.rs` | `pm-data/src/problem_pass.rs` | 过题分占比冻结（`ratio_vector`）与 `frozen_uid_members` 捕获 |
| `src/goldbach_report.rs` + `src/goldbach_report/settlement.rs` | `pm-data/src/goldbach_report/*` | `UNIT_SCALE` 权重守恒、HMAC-SHA256 签名、`{desk}:{submission_id}:settle:{member}`、`:g2/:g3` 更正代次与 `reversal:{event_id}` 冲销 |
| `src/reflux_congestion.rs` / `src/task_breaker.rs` | `pm-data/src/reflux_congestion.rs` / `task_breaker.rs` | 拥塞接管清单与毒题熔断快照，持久化至本地 SQLite |
| `src/cutover_store.rs` | 扩展 `dev` 本地 SQLite 存储 | 共享适配器 SQLite 库（`BEGIN IMMEDIATE` + `synchronous=FULL` + append-only 触发器） |
| `src/http_client.rs` + `src/runtime.rs` | 对齐 `pm-router/src/routes/projects.rs`、`host_sync.rs`、`proofmesh_report.rs` | 仅调用真实 `/api/v4/projects`、`/api/task`、`/api/internal/proofmesh/distributions` 与受控 `goldbach` CLI；严禁跨信任域回退 Token、严禁自动重试 POST |

### 在线 CLI / Daemon 命令

```sh
pm-goldbach-adapter status
pm-goldbach-adapter sync
pm-goldbach-adapter ingest
pm-goldbach-adapter reconcile   # 先对账所有 Dispatching / UncertainAwaitingQuery，再派发
pm-goldbach-adapter settle [--recheck <desk>:<receipt_key>]
pm-goldbach-adapter congestion
pm-goldbach-adapter once
pm-goldbach-adapter daemon      # 支持 SIGINT / SIGTERM 优雅停机
```

完整环境变量映射、公开 HTTP API 契约清单、停服切流与回滚步骤见 [docs/CUTOVER_AND_ROLLBACK.md](docs/CUTOVER_AND_ROLLBACK.md)。
