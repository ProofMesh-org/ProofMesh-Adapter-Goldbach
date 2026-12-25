# 接口契约管理策略

本仓对外可见的东西有六类：环境变量、出站 HTTP 路由、CLI 子命令与退出码、状态机迁移、
本地 SQLite 持久化结构、以及 `status` 输出的 JSON 字段。它们由**代码派生、CI 校验**，
手写文档只负责语义与决策，不重复列举名字。

## 单一事实源

| 契约面 | 事实源 | 落盘产物 | 校验方式 |
| --- | --- | --- | --- |
| 环境变量（仅 `PROOFMESH_`/`GOLDBACH_` 前缀） | `src/config.rs` 的 `env::var` / `*_env("NAME")` | `contracts/interface.json` | `python3 tools/contract_dump.py --check` |
| 出站 HTTP（`/api/*`、`/problems/*`） | `src/http_client.rs`、`src/goldbach_report.rs` 的调用点与 `*_PATH` 常量 | 同上 | 同上 |
| CLI 子命令、退出码 0/1/2、`preview` stdin 16 KiB 上限（`replay` 为 1 MiB） | `src/main.rs` | 同上 | 同上 |
| 状态机迁移矩阵（outbox / gateway / adapter 离线提交状态） | `src/goldbach_outbox.rs` 的两个函数；`src/adapter.rs` 的 `SubmissionStatus` 与 `src/adapter/facts.rs` | `contracts/states.json` | `cargo test --test contract_states` |
| 本地持久化结构 | `src/cutover_store.rs` | 待补（阶段 2） | — |
| `status` 输出字段 | `src/runtime.rs` | 待补（阶段 2） | — |

**改代码必须连带改契约**：CI 会重新生成并对比，不一致直接失败。

## 更新流程

```sh
# 改了 env / HTTP / CLI 之后
python3 tools/contract_dump.py           # 重生成 contracts/interface.json
git diff contracts/                      # 审阅：这是接口变更的公开记录

# 改了状态机之后
UPDATE_CONTRACT=1 cargo test --offline --locked --test contract_states
git diff contracts/states.json
```

`contracts/*.json` 禁止手改；任何手改都会在下次 `--check` 时被判漂移。

`UPDATE_CONTRACT=1` 只在本地重新生成 `contracts/states.json`；检测到 `CI`/`GITHUB_ACTIONS`
时生成测试会拒绝写盘并失败，避免 CI 静默改契约。`interface.json` 只派生环境变量名、路由与
CLI 面，不校验请求/响应 body 字段或状态码语义；`POST /api/internal/proofmesh/distributions`
的冻结 body 契约由 `tests/cutover_e2e.rs` 的校验型 mock 与请求断言保护（`contract_version`、
desk/gap/submission_id/run_id/version、`total` 缩放、成员 uid/login/weight 与 `Content-Type`）。

## 变更分级

| 级别 | 例子 | 要求 |
| --- | --- | --- |
| 兼容 | 新增可选环境变量、新增只读路由、新增子命令 | 更新契约文件即可 |
| 破坏性 | 改名/删除环境变量、改路由 method、改子命令名、删除状态或迁移边 | 契约 diff 之外，必须在 `docs/CUTOVER_AND_ROLLBACK.md` 的映射表与迁移步骤里同步，并在 PR 正文列出受影响调用方 |

状态机新增迁移边、把 `declared_only` 的常量接上真实调用，都算**语义变更**，需在 PR 说明理由。

## 已发现的问题（本策略的第一次产出）

- `HEARTBEAT_PATH`（`src/goldbach_report.rs`）只定义、无任何引用，契约里标为 `declared_only: true`。
  要么在 runtime 里真的发心跳，要么删掉常量——保留一个没人调的端点声明是文档与实现脱节的典型样本。

## 上游对齐

本仓从 `ProofMesh` 主仓迁移了 20+ 模块（见 README 的两张映射表）。当前只记录了迁移时的
`828074bf` 基线，**没有自动化漂移检测**。阶段 3 计划：在 `contracts/upstream.json` 记下
`{repo, commit, files: [{path, sha256}]}`，由脚本比对上游同名文件的哈希，变了就红，
这样主仓一改 `goldbach_outbox.rs` 这类契约源，本仓能在 CI 里立刻知道。

## 不做什么

- 不手写"接口清单"Markdown 表格来复述 `interface.json` 的内容——那正是会腐烂的部分。
- 不把语义塞进 JSON：`contracts/*.json` 只记可观测事实（名字、动词、路径、上限、允许的迁移），
  "为什么这样设计"写在本文档与 [CUTOVER_AND_ROLLBACK.md](CUTOVER_AND_ROLLBACK.md)。

## 合并冲突时怎么办

同一批合并里若别的 PR 改了 `src/config.rs`、`src/http_client.rs`、`src/main.rs`，合并后的
`contracts/interface.json` 必然过期，CI 的 `interface contract drift` 步骤会红——这是闸在工作，
不是误报。处理方式只有一条：在合并后的树上重新 `python3 tools/contract_dump.py`，审阅
`git diff contracts/` 里新增/删除的 env、路由、子命令，再提交。

实例：PR #15 合并时撞上 #12/#13 同时改 `config.rs`/`http_client.rs`，合并后 `dev` 的 CI 即红
（新增 `PROOFMESH_GOLDBACH_DESKS`、`PROOFMESH_GOLDBACH_TASK_GATEWAY`，新增
`/api/admin/goldbach*`、`dispatch-guard*`、`/problems/{slug}/api/task`；`/api/task` 的方法因改用
`client.get(url)` 被抽取器漏掉）。修复同时把抽取器改成：只收本适配器前缀的 env（不再把进程
`PATH` 当契约）、认 `client.get/post` 调用形态、跳过 `starts_with(` 里的比较串。
