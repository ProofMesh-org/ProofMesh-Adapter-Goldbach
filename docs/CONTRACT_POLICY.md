# 接口契约管理策略

本仓对外可见的契约面涵盖环境变量、出站 HTTP 路由、CLI 子命令/退出码/stdin 上限、
子进程与透传环境变量边界、线上状态机迁移、以及源码文件体量棘轮。它们均由**代码派生、
CI 强校验**，手写文档只负责语义与决策，不重复列举名字。

## 单一事实源

| 契约面 | 事实源 | 落盘产物 | 校验方式 |
| --- | --- | --- | --- |
| 适配器配置环境变量（`PROOFMESH_`/`GOLDBACH_` 前缀） | `src/config.rs` 的 `env::var` / `*_env("NAME")` | `contracts/interface.json` (`env`) | `python3 tools/contract_dump.py --check` |
| 出站 HTTP（静态/模板 `/api/*`、`/problems/*`、`*_PATH` 常量，以及动态结算 `POST ${PROOFMESH_SETTLEMENT_SINK_URL}`） | `src/http_client.rs`、`src/goldbach_report.rs` 的调用点与 `*_PATH` 常量 | `contracts/interface.json` (`http_outbound`) | `python3 tools/contract_dump.py --check`（含 `declared_only: true` 零容忍门禁） |
| CLI 子命令、退出码 0/1/2、stdin 上限（`preview` 16 KiB + `replay` 1 MiB） | `src/main.rs`（AST 精确求值全部 `read_limited(...)`） | `contracts/interface.json` (`cli`) | `python3 tools/contract_dump.py --check` |
| 子进程与跨 `.env_clear()` 透传环境变量（`git` 透传 `PATH`；`goldbach` CLI 透传 `SAFE_CLI_ENV_KEYS` + `GOLDBACH_SITE`） | `src/http_client.rs` 的 `Command::new(...)` 与 `SAFE_CLI_ENV_KEYS` | `contracts/interface.json` (`subprocesses`, `passthrough_env`) | `python3 tools/contract_dump.py --check` |
| 线上状态机迁移矩阵（10 态 `SubmissionStatus` 可达矩阵 + `SubmissionStatus x GatewayFact` 动作矩阵 + 3 态 `DispatchGuardPhase`） | `src/adapter.rs`、`src/adapter/facts.rs`、`src/runtime.rs` | `contracts/states.json` (schema v2) | `cargo test --locked --test contract_states` |
| Rust 源码单文件体量棘轮（新文件 `<= 1000` 行，存量超限文件只减不增） | `src/**/*.rs` + `loc-ratchet.toml` | `loc-ratchet.toml` | `python3 scripts/check_loc_ratchet.py` |
| 本地持久化结构 | `src/cutover_store.rs` | 待补（阶段 2） | — |
| `status` 输出字段 | `src/runtime.rs` | 待补（阶段 2） | — |

**改代码必须连带改契约**：CI 会重新生成并对比，不一致直接失败；任何零生产调用方的
`declared_only: true` HTTP 路径常量在 `--check` 下同样直接失败（exit 1）。

## 更新流程

```sh
# 改了 env / HTTP / CLI / 子进程透传之后
python3 tools/contract_dump.py           # 重生成 contracts/interface.json
python3 tools/contract_dump.py --check   # 确认零漂移且无 declared_only 死常量
git diff contracts/                      # 审阅：这是接口变更的公开记录

# 改了状态机之后
UPDATE_CONTRACT=1 cargo test --offline --locked --test contract_states
git diff contracts/states.json

# 改了 src/**/*.rs 源码体量之后
python3 scripts/check_loc_ratchet.py
```

`contracts/*.json` 禁止手改；任何手改都会在下次 `--check` 或 `contract_states` 测试时被判漂移。

`UPDATE_CONTRACT=1` 只在本地重新生成 `contracts/states.json`；检测到 `CI`/`GITHUB_ACTIONS`
时生成测试会拒绝写盘并失败，避免 CI 静默改契约。`interface.json` 只派生环境变量名、路由与
CLI 面，不校验请求/响应 body 字段或状态码语义；`POST /api/internal/proofmesh/distributions`
的冻结 body 契约由 `tests/cutover_e2e.rs` 的校验型 mock 与请求断言保护（`contract_version`、
desk/gap/submission_id/run_id/version、`total` 缩放、成员 uid/login/weight 与 `Content-Type`）。

## 变更分级

| 级别 | 例子 | 要求 |
| --- | --- | --- |
| 兼容 | 新增可选环境变量、新增只读路由、新增子命令 | 更新契约文件即可 |
| 破坏性 | 改名/删除环境变量、改路由 method、改子命令名、修改 stdin 上限、扩增透传环境变量或子进程、删除状态或迁移边 | 契约 diff 之外，必须在 `docs/CUTOVER_AND_ROLLBACK.md` 的映射表与迁移步骤里同步，并在 PR 正文列出受影响调用方 |

状态机新增迁移边、扩增 `passthrough_env` / `subprocesses`、或接入新动态 URL 均属于**语义变更**，
需在 PR 说明安全边界与理由。

## 已清理的历史契约缺口

- **`HEARTBEAT_PATH`（已删除）**：`src/goldbach_report.rs` 原先声明的未使用常量
  `/api/internal/proofmesh/heartbeat`（零调用方）已删除；同时 `tools/contract_dump.py --check`
  升级为对任意 `declared_only: true` 常量返回非零退出码（fail-closed），防止死端点常量再次残留。
- **已退役 v1 状态机（已删除）**：Wave 2 删除 `src/goldbach_outbox.rs`、`src/goldbach_receipt.rs`、
  `src/submission_identity.rs` 后，`contracts/states.json` 与 `tests/contract_states.rs` 升级为
  schema v2，仅锁定当前真实运行的 10 态 `SubmissionStatus` 与 3 态 `DispatchGuardPhase`
  （不再保留 `legacy_v1_*` 僵尸矩阵）。
- **多 `read_limited` 上限与动态结算路由**：`tools/contract_dump.py` 改为使用 Python `ast` 安全求值
  `src/main.rs` 全部 `read_limited(...)` 调用（同时覆盖 `preview` 16 KiB 与 `replay` 1 MiB），
  并显式追踪 `push_settlement_event` 对 `${PROOFMESH_SETTLEMENT_SINK_URL}` 的动态 `POST`。
- **子进程与透传环境审计**：`contracts/interface.json` 独立记录 `passthrough_env` 与
  `subprocesses`，既保持 `env` 节仅收录 `PROOFMESH_`/`GOLDBACH_` 适配器配置，又对 `git` 透传
  `PATH` 与 `goldbach` CLI 透传 `SAFE_CLI_ENV_KEYS` + `GOLDBACH_SITE` 形成机器可检的安全基线。

## 上游对齐

本仓从 `ProofMesh` 主仓迁移了 20+ 模块（见 README 的映射表）。当前记录了迁移时的 `828074bf`
基线并已完成 Wave 1–2 的 0031 守卫、结算与名册对齐，后续阶段 3 计划在 `contracts/upstream.json`
记下 `{repo, commit, files: [{path, sha256}]}`，由脚本比对上游同名文件的哈希。

## 不做什么

- 不手写“接口清单”Markdown 表格来复述 `interface.json` 的内容——那正是会腐烂的部分。
- 不把语义塞进 JSON：`contracts/*.json` 只记可观测事实（名字、动词、路径、上限、子进程、透传键、允许的迁移），
  “为什么这样设计”写在本文档与 [CUTOVER_AND_ROLLBACK.md](CUTOVER_AND_ROLLBACK.md)。

## 合并冲突时怎么办

同一批合并里若别的 PR 改了 `src/config.rs`、`src/http_client.rs`、`src/main.rs`，合并后的
`contracts/interface.json` 必然过期，CI 的 `interface contract drift` 步骤会红——这是闸在工作，
不是误报。处理方式只有一条：在合并后的树上重新运行 `python3 tools/contract_dump.py` 与
`python3 tools/contract_dump.py --check`，审阅 `git diff contracts/` 里新增/删除的 env、路由、
子命令、透传键或子进程，再提交。

实例：接口迁移涉及 `config.rs` 或 `http_client.rs` 时，合并后的 `dev` CI 会通过契约生成检查发现漂移。处理方式是在合并后的树上重新运行生成脚本，审阅环境变量与出站路由变化。
