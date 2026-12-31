# 外部消费者集成指南（Harness M5）

> 面向对象：任何以独立代码库形态依赖 `open-harness` 的产品工程（架构文档 §31 举了一个消费者示例；本文保持产品中立，措辞遵循 §35.2）。
>
> 对应 harness 版本：`0.7.0`（milestone **M7** 已收口，tag `m7-complete`）。协议设计基线：架构文档 v0.24。本文 M5 叙述保留作历史基线，M6 清账（PR-A…PR-G）增量见 §5/§6/§8；**M7 增量（0.6.0 → 0.7.0：`update/*`、`skill/*`、`audit/*` 三组 RPC、事件 kind 27 → 38、`SCHEMA_VERSION` 12 → 14、错误码扩到 1015、`verify.run` 转正为 L1 默认工具面）见 §11，其为当前权威状态。**

---

## 1. 依赖形态（§35.4 三层次）

| 层次 | 通道 | 当前状态（M5） |
|---|---|---|
| L1 · 嵌入式库 | 消费者 `Cargo.toml` 直接依赖本仓库 crate，同进程调用 | **已就绪**（M4 起含 `harness-plugin` 插件宿主 + `harness-orchestration` 多 agent 编排） |
| L2 · 本地服务 | `harness-server` 起 axum + JSON-RPC 2.0 over WebSocket，SDK 走 §24 方法 | **已就绪 + M5 接入认证**（`[auth]` JWT 签发/验签、claim 派生租户 scope；新增 `harness-mcp` HTTP/SSE MCP server、`@open-harness/sdk` TS 包、React Web UI + Tauri 桌面壳） |
| L3 · 运行时宿主 | Bundle / Profile / OTA（§10.1、§11） | **OTA 自更新 M7 已落**（`update/*` RPC + `update/*` 事件 + V13 `update_manifests`，behind `[update].enabled`）；M4 已落 §5.3 静态插件宿主 + §30 wasmtime 组件宿主 behind `wasm` feature + §14 编排；M7 另落 §11 技能子系统（`skill/*`）；Bundle 打包仍计划后续 |

M4 起 L1 在原有多会话并发 / 持久化 / 流式 / 工具 / 计量之上，新增 **插件系统**（`harness-plugin`：静态注册宏 + 能力声明/校验，完整 wasmtime 组件宿主 behind `wasm` feature，§5.3、§30）与 **多 agent 编排**（`harness-orchestration`：子 agent fork/spawn、agent 团队、workflow DAG、goal 状态机 + Intent/Task，§14）。编排与插件均以库层 + `harness-cli` 子命令暴露；`harness-server` 的 `intent/*`、`task/*` RPC 按 §31.3 归 M6，本里程碑不暴露。L2（跨进程 JSON-RPC 通道 `harness-server`）自 M3 起可用；会话真源仍是 SQLite（WAL），JSONL 仅作导出格式（§7）。安全基础（凭据加密存储、审批策略、密钥遮蔽，§13）随 `harness-security` 落地，工具流水线的 `approval` 阶段已接通。L3 的 Bundle 打包 / OTA 对外契约本文 §6 已提前列出，消费者可据此预埋适配层，但**不要**在生产代码里假设其可用。

**选型对齐**（与架构文档 §26 一致）：tokio 1.x · sqlx 0.9（仅 SQLite，default-features off） · reqwest 0.12（rustls） · thiserror 2.x · async-trait 0.1 · tracing 0.1 · figment 0.10（M3 已接入五层配置层叠，§21） · axum 0.7（`ws`，仅 `harness-server`） · rustls（不用 openssl）。

> 持久化栈不用 rusqlite：M2 的会话写入在 async 上下文里，sqlx 0.9 提供原生 async + WAL PRAGMA 控制。
>
> **sqlx 为什么在 0.9 而不是 0.8**：sqlx-sqlite 0.8 将 `libsqlite3-sys` pin 在 `^0.30.1`，该版本自带的 SQLite < 3.54，命中 RUSTSEC-2026-0459（WAL page-cache 未初始化内存读取）且无范围内修复；sqlx-sqlite 0.9 接受 `>= 0.30.1, < 0.41.0`，当前锁定 0.40.0（SQLite 3.54+）。升级代价是 MSRV 从 1.89 抬到 1.94（见 §2）。
>
> 消费者若沿用 rusqlite，建议自带 `impl SessionPersistence`，避免同一进程内两份 SQLite 实现交叉。

---

## 2. Cargo.toml 依赖块

在消费者 workspace 根：

```toml
[workspace.dependencies]
harness-core    = { version = "0.4", default-features = false }
harness-llm     = { version = "0.4", features = ["openai"] }
harness-tools   = { version = "0.4" }
harness-persist = { version = "0.4" }
harness-sandbox = { version = "0.4" }
harness-context = { version = "0.4" }
harness-security = { version = "0.4" }
# M4：插件宿主与多 agent 编排（均为可选依赖）
harness-plugin = { version = "0.4" }                 # 默认 static；--features wasm 启用 wasmtime 组件宿主
harness-orchestration = { version = "0.4" }          # 子 agent / 团队 / workflow / goal
# M6 PR-B：§18 可观测性（可选；不依赖它也能跑，core 不含 OTel 类型）
harness-telemetry = { version = "0.4" }               # OTel pipeline + Metrics（实现 core 的 UsageSink）
```

或按 crate 引用：

```toml
[dependencies]
harness-core    = "0.4"
harness-llm     = { version = "0.4", default-features = false }
harness-tools   = "0.4"
harness-persist = "0.4"
harness-sandbox = "0.4"
harness-context = "0.4"
harness-security = "0.4"
harness-plugin = { version = "0.4" }                 # 如需组件插件：features = ["wasm"]
harness-orchestration = "0.4"
harness-telemetry = "0.4"                             # 可选：§18 trace/指标；审计链在 harness-persist 里
```

L2 通道由 `harness-server`（`harness-core` / `harness-llm` / `harness-tools` / `harness-persist` / `harness-sandbox` / `harness-context` / `harness-security` 之上的薄层）提供，消费者通过 `harness-server` 二进制（`--host/--port/--profile/--token`，无 token 时需显式 `--insecure`）以进程外方式接入，无需把它当库依赖。

实现 crate（`harness-tools` / `harness-persist` / `harness-sandbox` / `harness-context`）只依赖 `harness-core`，彼此之间没有依赖；`harness-core` 也不会反向依赖任何实现 crate。因此消费者可以只换持久化后端、只换沙箱后端，或自带 `SessionPersistence` / `Sandbox` / `Compaction` 实现。`harness-telemetry`（§18）同样只依赖 `harness-core`，且方向只有一个：core 侧的观测出口是 trait `harness_core::observability::UsageSink`（由 `Metrics` 实现、由宿主注入 `AgentLoop::with_usage_sink`），所以不想要 OTel 依赖树的消费者可以完全不引它，只要自带的 `UsageSink` 实现即可；审计则不需新依赖——`AuditSink` trait 在 `harness-core::audit`，实现 `AuditLog` 在 `harness-persist` 内（迁移 V8）。

**Feature 语义**

| crate | feature | 默认 | 说明 |
|---|---|---|---|
| `harness-llm` | `openai` | on | 打开则拉入 `reqwest`；关掉只保留 `MockAdapter`，适合纯离线测试 |
| `harness-context` | `tiktoken` | off | 打开则提供 `TiktokenEstimator`（真实 BPE 计数）；默认用字符比例估算 |

**约定**

- 版本号区间用语义化（`^0.3` 隐含 `>=0.3.0, <0.4.0`）；`0.x` 阶段的破坏性变更走 minor 号（M2 的 `SessionLog → Session`、`append` 变 async 即走此规则，见 §8）。
- **MSRV = Rust 1.94**（`workspace.package.rust-version`），由依赖树本身决定（`sqlx` 0.9 要求 1.94，否则 `uuid` 1.30 要求 1.89）；CI 有 `msrv` job 跑 `cargo +1.94 check --workspace --all-targets --locked`。提高 MSRV 走 minor。
- **许可**：`MIT OR Apache-2.0` 双许可（正文见仓库根 `LICENSE-MIT` / `LICENSE-APACHE`），消费者自行选一即可使用、修改、再分发；无 CLA，提 PR 默认按同一双许可回流。
- **协议版本 ≠ 实现版本**：事件 payload 的 `@n` 后缀（`turn/start@1`）只随架构文档递增，与本 crate 版本独立。
- 消费者**不得**通过 `path = "../open-harness/..."` 依赖内部路径（§35.5 禁止形态）。

---

## 3. Workspace 布局约束（§35.5）

消费者的 workspace **禁止**：

- 把 `open-harness` 的 crates 加入自身 `[workspace] members`；
- 使用 `#[path = "../open-harness/..."]` 直接引用 harness 源码；
- 在 harness 侧提交任何带具体产品前缀（如 `ade_*`）的 crate 或 profile。

**允许**：

- 独立仓库 + `Cargo.toml` 版本区间依赖；
- 独立仓库提供自己的 profile / bundle crate，通过 `Cargo.toml` 依赖 `harness-core`；
- 通过 §24 JSON-RPC（M3+）或本仓库的 `harness-cli` 二进制走进程外集成。

CI 侧建议：harness 仓库的 `.github/workflows/ci.yml::product-neutral` 已扫描 `crates/**` 中的产品字面量，命中即 fail；消费者仓库可复用同一段 lint。

---

## 4. 嵌入式集成（L1）——M2 最小可用示例

M2 把存储换成 SQLite 真源，会话 API 全部转 async，并给工具通道挂上沙箱、给上下文通道挂上计量与压缩。核心接口：

```rust
use std::sync::Arc;

use harness_core::config::HarnessConfig;
use harness_core::ids::SessionId;
use harness_core::llm::LlmAdapter;
use harness_core::loop_engine::AgentLoop;
use harness_core::session::manager::SessionManager;
use harness_context::ContextWiring;
use harness_llm::build_adapter;
use harness_persist::SqlitePersistence;
use harness_tools::{registry_for, RegistryInvoker};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cfg = HarnessConfig::load();

    // 1) 持久化：SQLite（WAL）是唯一真源，`Session` 绑定一个后端
    let store = SqlitePersistence::open(&cfg.session.db_path).await?;
    let spill = Arc::new(ContextWiring::for_config(&cfg));
    let mgr = SessionManager::new(Arc::new(store))
        // 重放 `compaction/apply@1` 时用它把 summary 引用换回消息（§12）
        .with_compaction_resolver(spill.resolver());
    let session = mgr.open(SessionId::new()).await?;

    // 2) LLM 通道：mock / openai 二选一（openai 从 cfg.llm.api_key_env 取 key）
    let adapter: Arc<dyn LlmAdapter> = build_adapter(&cfg.llm)?;

    // 3) 工具通道：registry 随配置走（`bash` 只在显式开启时注册），
    //    危险工具一律经过 §5.2 沙箱边界
    let sandbox = harness_sandbox::build(&cfg.sandbox, cfg.workspace.clone()).await;
    let registry = Arc::new(registry_for(&cfg));
    let invoker = Arc::new(RegistryInvoker::from_config(&cfg, registry, Some(sandbox)));

    // 4) 跑一个 turn：事件全量落 SQLite，流式增量走另一个通道
    let engine = spill.apply_to(AgentLoop::new(adapter, invoker, &cfg.llm))
        .with_tool_concurrency(cfg.max_tool_concurrency())
        .with_retry(cfg.retry.clone());
    let out = engine.run_turn(&session, "读 README.md 内容").await?;
    println!(
        "{:?} steps, usage {}:{}, final = {}",
        out.steps, out.usage.input_tokens, out.usage.output_tokens, out.final_text
    );
    Ok(())
}
```

需要边跑边看输出时用 `start_turn`：

```rust
use harness_core::loop_engine::TurnUpdate;

let mut handle = engine.start_turn(&session, "读 README.md 内容");
while let Some(update) = handle.updates.recv().await {
    match update {
        TurnUpdate::Event(ev) => {/* 已落盘事件的实时副本 */}
        TurnUpdate::TextDelta { delta, .. } => {/* 仅展示，不入日志 */}
        _ => {}
    }
}
handle.cancel();                  // 可选：中断本轮
let out = handle.join().await?;   // 收尾：本轮真正的 TurnOutcome
```

**关键 API 面**（`harness-core` 根 re-export）：

| 类型 / 函数 | 作用 |
|---|---|
| `HarnessConfig::load()` | defaults + `HARNESS_*` env 覆盖；M3 新增 `HarnessConfig::load_layered(profile, overrides)` 走§21 五层叠（defaults → profile TOML → user TOML → env → CLI） |
| `SessionManager::{new, open, list, get, cancel, recover, export_jsonl}` | 会话生命周期；进程内缓存 `Arc<Session>`（M6 PR-1 后：默认租户由 `with_tenancy` 决定，缺省 `local/default`） |
| `SessionManager::{with_tenancy, create_in, open_in, get_in, list_in}` | **M6 PR-1（仍 0.5.0）**：租户感知入口，嵌入式服务端按连接 scope 建/取会话（见下“租户与 scope 树”） |
| `ScopeId::{parse, segments, tenant, product, leaf, depth, child, parent, is_ancestor_of, is_descendant_of, can_access}` + `assert_access(owner, target, tree)` | **M6 PR-1**：§27 scope 树 API；`Scope` 是 `ScopeId` 别名，序列化形式未变 |
| `Session::{open, append, read_all, derive_history, subscribe, try_begin_turn, record_usage}` | 追加（seq/ts 由后端事务分配）+ 投影派生 + 事件广播 + BUSY 闸 |
| `SessionPersistence`（trait） | 自带后端的桥接口；`SqlitePersistence` / `InMemoryPersistence` 已提供 |
| `AgentLoop::{new, run_turn, start_turn, with_estimator, with_context, with_compaction, with_retry, with_system_prompt, with_max_steps}` | 三层状态机 + §12 预算 + §7-2 重试/取消 |
| `TurnOutcome::{events, status, steps, final_text, usage}` | 一轮的结果 |
| `LlmAdapter::chat_stream(ChatRequest) -> ChunkStream` | 事件流式协议；`ChatChunk::Usage` 会被累加进 `usage` |
| `ToolInvoker::{tool_specs, has_tool, invoke}` | 消费者自定义工具后端的桥接口 |
| `harness_tools::RegistryInvoker::from_config(cfg, registry, sandbox)` | 现成桥实现；默认 registry 含 `fs.read` / `fs.write` / `fs.list` / `fs.grep` / `verify.run`（`verify.run` 自 M7 由 opt-in 转正为默认面工具，见 §11；`bash` 仍默认关） |
| `harness_sandbox::build(&SandboxConfig, workspace)` | `auto` 探测 bwrap，不可用则回退 local |
| `harness_context::ContextWiring::for_config(cfg)` | 一次性构造 estimator / spill / compaction 三件套 |

**扩展工具**：实现 `harness_tools::Tool` trait（`schema() -> ToolSchema` + `async run(ctx, args)`），用 `ToolRegistry::register(Arc<dyn Tool>)` 注入即可。`ctx.workspace_root` 与 `ctx.sandbox` 由流水线注入；`dangerous = true` 的工具必须走 `ctx.sandbox`，缺沙箱时直接失败而不是裸跑。

**自定义 LLM 后端**：`impl harness_core::llm::LlmAdapter for MyAdapter`，无需 fork `harness-llm`。

**自定义持久化 / 压缩**：`impl SessionPersistence`（后端）或 `impl Compaction`（折叠策略），两者都由 core 定义，实现 crate 只是默认值。

**租户与 scope 树（M6 PR-1，未 bump 版本）**：会话不再恒建在 `local/default`——`SessionManager` 现在携带默认租户与可见性规则，嵌入式宿主应把连接 scope 下推：

```rust
use harness_core::ids::ScopeId;
use harness_core::session::manager::SessionManager;

let manager = SessionManager::new(store)
    // 默认租户 = [auth].default_scope；scope_tree = [auth].scope_tree（缺省 false = 严格相等）
    .with_tenancy(ScopeId::new(cfg.auth.default_scope.clone()), cfg.auth.scope_tree);

// 每个连接用它自己的租户（服务端从验签后的 claim 派生，不采信客户端自报）：
let session = manager.create_in(&conn_scope).await?;         // 会话落在 conn_scope
let resumed = manager.open_in(id, &conn_scope).await?;       // 已有会话以磁盘 scope 为准，不可达 → CoreError::ScopeDenied
let visible = manager.list_in(&conn_scope).await?;           // 按可见性过滤（tree 开启后含后代）
```

自带 `impl SessionPersistence` 的后端免费获得租户过滤（`list_sessions_visible` 有默认实现），如需省 IO 可用 `WHERE` 覆盖；`ensure_session` 是幂等的（`ON CONFLICT DO NOTHING`），因此**不要用客户端传来的 scope 覆盖磁盘已有行的 scope**——`open_in` 已以 `session_meta.scope` 为权威。

---

## 5. 事件信封与消费方轨迹映射

M2 落定的事件 schema（§17.1 信封 + §17.2 会话事件 + §17.3 压缩事件）：

```rust
pub struct SessionEvent {
    pub seq: u64,
    pub event_id: Option<EventId>,           // 后端在 append 事务内铸造（M6 PR-3）
    pub ts: i64,
    pub session_id: SessionId,
    pub scope: ScopeId,
    pub parent_event_id: Option<EventId>,   // loop 按 §17.1 规则表真值填充（M6 PR-3）
    pub branch: BranchId,                    // 写入与读回均可用；仍无分支生产者
    pub task_id: Option<TaskId>,             // 由 `Session` 归因槽补齐（M6 PR-3）
    pub intent_version: Option<IntentVersionRef>, // 同上；线上形式为 `[intent_id, version]`
    #[serde(flatten)]
    pub payload: EventPayload,
}
```

**已支持的 payload kind**（27 类，M4 新增末四行八类编排事件；M6 PR-C 新增倒数第三行两类会话事件；M6 清账 PR-D 新增倒数第二行归因事件；M6 清账 PR-E 新增倒数第一行门禁事件；M6 清账 PR-F 新增末行分支提升事件）：

```
turn/start@1        turn/end@1
step/start@1        step/end@1
user/message@1      assistant/message@1
assistant/attempt@1 tool/call@1
tool/result@1       request/header@1
request/context@1   compaction/apply@1
approval/request@1  approval/decision@1
subagent/spawn@1    subagent/result@1     # M4 §14 子 agent
team/assign@1       workflow/phase@1       # M4 §14 团队 / workflow DAG
task/state@1        intent/version@1       # M4 §14 Task / Intent
checkpoint/hit@1    goal/state@1           # M4 §14 检查点 / goal 状态机
system/message@1    session/end-seed@1     # M6 PR-C §17.2：harness 自己的声音 / 历史边界
file/change@1                              # M6 清账 PR-D §17.3/§32：一次写入改了哪几行
gate/result@1                              # M6 清账 PR-E §17.3/§33：一次门禁验证的裁决
session/branch_promoted@1                   # M6 清账 PR-F §17.3/§34：一个重放分支被提升为主干
```

> **M6 PR-C 新增两类的消费约束**：
>
> - `system/message@1` 会**真的出现在派生历史里**（一个 `Role::System` 轮），不再被冒充为 `assistant/*`。三个发出点：压缩提示（`reason=prompt_segment`）、每轮 step 上限截断（`reason=policy`）、崩溃恢复说明（`reason=policy`）。只按 `assistant/message@1` 记对话的客户端会漏句，按 kind 过滤时请含 `system/`。
> - `session/end-seed@1` 是**终止边界，不是普通事件**：`Session::close` 写的 `reason=closed` seed 之后的事件仍可读，但不再折进派生历史；`session/export` 的导出流**末尾**多一帧 `reason=exported` 的 seed（它只封文件、不关会话，重新导入时 `harness-persist` 会丢弃并计入 `ImportReport.sealed`）。因此导出不再是「逐字节相同的一堆行」，而是「原行 + 1 帧 trailer」；自己写导入的客户端需跳过末尾 seed 才能保持旧行为。
>
> SDK 侧不再需要自己维护 kind 字面量：`@open-harness/sdk` 导出 `EVENT_KINDS`（27 项 `as const`，与 `EventPayload::KINDS` 同序），`EventKind` 由它派生。
>
> **M6 清账 PR-D 新增的归因事件（§32）的消费约束**：
>
> - payload 字段：`{change_id, file, old_range, new_range, task_id?, intent_version?, supersedes?}`。`change_id` 是 `chg` 前缀的 uuid（`harness_core::ids::ChangeId`），与 `attribution/lookup` 回复里的 id 逐字节相同。
> - **空区间是标记而不是“零行”**：`start == end + 1` 意为纯插入（`new_range` 空）或纯删除（`old_range` 空）。SDK 直接给了 `rangeIsEmpty()` / `rangeCovers()` 两个值函数，不要在客户端各自推边界。
> - **`branch` 不在 payload 里**：它是 §17.1 信封字段（只有后端知道真值），所以下载一个分支会话的归因请读事件的 `event.branch`，而不是期望 payload 里多一个同名字段。`diff` 本体也不入 payload：差异在事件流里（该事件的 `tool/result@1` 父节点），索引只负责指过去。
> - **只有走 agent loop 的写入会被归因**。`tools/call` 直连工具不经 loop，因此不会产生 `file/change@1`；`[attribution].enabled = false` 时同样一个事件也没有。反过来说，“事件流里没有 `file/change@1`”不等于“这段期间没改文件”，而 `attribution/lookup` 回 **1012** 才是“没人拥有这行”的确切答案。
> - **1012 与空回复是两种不同的“没查到”**：`attribution/lookup` 查不到**报错**（1012，不能当空数组重试），`attribution/history` 查不到回 `count: 0`（空就是完整答案）。
>
> **M6 清账 PR-E 新增的门禁事件（§33）的消费约束**（方法侧与配置侧的完整对账见本节末的 PR-E 注）：
>
> - payload 恰好八字段：`{verification_id, task_id, level, kind, verdict, failures[], regression_of?, duration_ms}`。`verification_id` 与 `gate/status` 回复里的同名字段逐字节相同——数据库主键、事件 payload、RPC 参数用的是**同一个拼法**，没有 `run_id` 这个别名。
> - **`verdict` 有三值，`skipped` 不是绿灯**：`passed` / `failed` / `skipped`。§33 的“广告了某个 level 但没给它配命令”（默认配置里的 L2 就是这样）报 `skipped`，它既不放行也不拦人。把它塌缩成布尔值会让面板画出一条从未存在的绿灯。
> - **未闭合的 run 不发事件**：`gate/result@1` 只在 run 落到终态时发出，`pending` / `running` 只存在于 `gate/list` 的 `runs` 与 `bars` 里。因此「事件流里还没有 L1」不等于「L1 失败了」——读 `bars[].status`，别数事件。
> - **`task_id` 必填**（§17.1 的编排/门禁事件规则），`regression_of` 只在回归 run 上出现并指回原失败事件；一条 L1 失败可以同时给出「这次的结果」和「它欠下的一条回归」，两者靠这个 id 串起来（§33 闭环）。
> - **只有走 `Session::run_gate` 的执行才产事件**：`tools/call` 直连路径绕开门禁账本，`[gate].enabled = false` 时同样一个事件也没有。和归因一样，「没有 `gate/result@1`」不等于「没跑过验证」——宿主可能自己跑了 CI。
> - `level` / `kind` / `verdict` 是闭合字符串集，但**旧消费者遇到不认识的取值应丢帧而不是报错**：`ui/src/state.ts` 的 `gateResultFromEvent` 就是这么做的（对三个枚举各做白名单，形状不认识就返回 `null`），这样新增一档不会把整块面板打挂。
>
> **M6 清账 PR-F 新增的分支提升事件（§34）的消费约束**：
>
> - payload 七字段：`{replay_id, branch, from_event_id, fork_seq, through_seq, branch_events, superseded}`。它与 v0.15 草图的 `from_branch/to_branch/promoted_by/superseded_events/commit_ref` 完全不同，草图已作废。
> - **`branch` 在 payload 里是分支标签（`branch_1` 等），而信封的 `branch` 是 `main`**——这条事件是主干写的，所以信封 `branch=main`、payload `branch=branch_1`。消费者要取分支名请读 payload 里的 `branch`，不要读信封的。
> - **`superseded` 是 `Vec<BranchId>` 而不是事件列表**：它列出被这次提升取代的其他分支，而不是分支内的事件。`branch_events` 只是计数（`u32`），不枚举事件 id。
> - **1010 `REPLAY_READONLY` 是只读分支的写拒的回答**：在分支未提升时 `session/send` 带 `branch` 参数会得 1010，它不是重试信号而是「请先 promote」。SDK 抛错、UI 显示只读提示。
> - **`session/export` 现在按分支过滤**：PR-F 之前导出走 `read_all()`，包含主干与分支混合的事件；现在走句柄绑定的 `visible_events()`（先 `Session::for_branch(branch, fork_seq, readonly)` 绑定分支、再无参过滤），所以同一会话在不同分支上导出结果不同。消费者如果之前依赖「导出包含所有事件」的行为，需注意这一变化。

`assistant/attempt@1` 在重试 / 不可重试失败 / 取消三种时机发出；`compaction/apply@1` 只在历史超窗口预算时发出，默认 `window_tokens = 128_000` 下 mock 场景不会触发，因此消费者的金标准测试不必断言它们。

**信封字段的当前填充情况（M6 PR-3 后）**：

- `event_id`：经后端 `append` 落库的事件必为 `Some`；用 `EventBuilder` 直接构造的纯内存事件（测试 fixture、投影修复）为 `None`，序列化时该键缺席。自带后端必须自己铸造（或用 `EventDraft.event_id` 接受调用方指定的 id），否则 `parent_event_id` / `checkpoint/set` 的 `at_event_id` 无法工作。
- `parent_event_id`：agent loop 的一个 turn 内每个事件都按 §17.1（架构文档）的**父节点规则表**填父；重试是 `request/header@1` 下的兄弟。表外 kind（宿主自行 append 的事件）需自己传 `EventDraft.parent`，否则不填。
- `task_id` / `intent_version`：两个真值来源——`Session::set_attribution(task, intent)` 的粘着归因槽（后端 append 时自动补齐，`EventDraft` 显式值优先），以及 `harness-orchestration` 的四个写入方（create/revise intent、transit/assign task）。不使用编排层的宿主只会看到 `None`。
- `branch`：写入与读回双向可用（`EventDraft.branch`）。**M6 PR-F 起有运行时分支生产者**：`replay/start` 创建分支（写 `branch_1`…）、`replay/promote` 写主干的 `session/branch_promoted@1`。`derive_history` / `session/export` 现在按句柄绑定的分支过滤（`Session::for_branch(...).visible_events()`），因此重放分支的导出不再混入主干事件；主干默认句柄只见主干 + 已提升分支，未提升的分支对主干不可见。消费者可以按 branch 过滤事件了。
- 解析 API：`Session::resolve_event(EventId) -> Result<Option<u64>>`（拿回 `seq`）；trait 级同名方法在各后端可用。

**编码**：真源是 SQLite（`events` 表，主键 `(session_id, seq)`，WAL，另有 `WHERE event_id IS NOT NULL` 的 `(session_id, event_id)` 唯一部分索引）。JSONL 降级为导出 / 导入编解码：每行 `[u32 be len][u32 be crc32][json][0x0A]`，半写 / CRC 不符 → 截断到最后一个完整帧后再入库（§15）。消费方 UI 若要展示，读 `Session::read_all()` / `Session::subscribe()`，或 `harness_persist::{import_jsonl_file, decode_repair}`。**M6 PR-C 起**：导入走 §17.4 的 payload 重放链，`import_jsonl_file` 的回报多出两个计数器——`migrated`（被逐级 lift 的旧帧数）与 `sealed`（被丢弃的导出 trailer seed 数）；且错误语义变了：`CoreError::Frame(_)` 仍指「尾巴断了」（截断 + 计 `dropped_bytes`），而**其他错误现在意为「帧完好但版本不可读」→ 直接报错**，不再当流结束静默导入前缀（否则一个完好文件会被导入成 0 条仍返回 `Ok`）。

---

## 6. RPC 方法清单（§24）——里程碑映射

M3 起 `harness-server` 落地 L2 通道（JSON-RPC 2.0 over WebSocket），下表标 **已实现（M3）** 的方法可直接对接；其余组仍按计划里程碑预留。错误码复用 `harness_core::error::codes`（含 `UNAUTHORIZED` / `SCOPE_DENIED` / `APPROVAL_REQUIRED=1004` 等）。

> **M5 接入认证（§24.3、§16）**：新增 HTTP `POST /auth/token`（body `{subject, scope?}` → `{access_token, token_type:"Bearer", expires_in}`）由 server 自签发 JWT；`[auth].enforce=true` 时 `/ws` 与 `harness-mcp` 均要求携带 Bearer（握手 `auth` 帧或 `Authorization` 头），**连接租户 scope 仅从验签后的 claim 派生**（`scope`→`sub`→`default_scope`），不再采信客户端自报。`enforce=false` 保持 M3 的 `--token` 共享令牌 / `--insecure` 单租路径不变。kind / 错误码集合只增不改（M5 未新增协议 kind，仅拓展传输与认证层）。

> **M6 PR-1 租户写隔离（§16、§27）**：`session/start` 按**连接租户**创建会话（scoped-create），响应体的 `scope` 就是真实归属（以前恒为 `local/default`）；`session/get|send|cancel|export|list` 与 `event/subscribe` 的闸门升级为层级可见感知。`[auth]` 新增一个键：
>
> | 键 | 类型 | 默认 | 语义 |
> |---|---|---|---|
> | `scope_tree` | `bool` | `false` | `true` 时父 scope 连接可读/写/订阅子 scope 的会话与事件（§27 段边界祖先判定）；`false` 保持 M3/M5 的严格相等语义 |
>
> 迁移提醒：M3 的 legacy 握手 `auth` 帧 `params.scope`（客户端自报租户）**已标 deprecated、M7 移除**：现在仍可用（命中会打一条 `WARN`），但它已不再是“自选分区”的手段而是真实建会话的租户，请改用 `[auth].enforce=true` + 签名 JWT。本 PR 未新增协议 kind / 错误码（跨租户仍回 `SCOPE_DENIED` 1003），持久化 schema 无需迁移。

> **M6 PR-3 协议兑现（§17.1、§22.1、§24）**：新增三个已注册方法 `checkpoint/set` / `checkpoint/clear` / `checkpoint/release`（已注册数 **12 → 15**），并首次使 **`CHECKPOINT_WAITING` 1011 可达**。语义要点：`checkpoint/set(session_id, at_event_id[, actor])` 的锚点**必须已是本会话已落库的事件**（`resolve_event` 解析不到 → `-32602`，不另造码），因为挂起发生在“写完该事件、写下一个事件之前”；挂起期间 turn 仍持有会话槽，所以 `session/send` 先回 **1011** 而不是 1007——正确反应是调 `checkpoint/release`，不是重试；`release` 的 `next` ∈ `continue`/`advance`/`insert`（可带 `text`）/`stop`，无人应答时按 `[session].checkpoint_timeout` 到期转 `turn/end@1(interrupted, error.code=1011)`（**不会自动放行**）；`event/subscribe` 会推 `checkpoint/hit@1`，其 `transition` 是状态真值（hit / released / cleared）。本轮**未新增 kind / 未新增错误码**，但引入了一个**破坏性 Rust API 变更**（`SessionPersistence::append` 签名），见表下。

> **M6 清账 PR-D §32 归因（§24.1、§32）**：新增两个已注册方法（**15 → 17**）与首次可达的 **1012 `ATTRIBUTION_MISS`**。`attribution/lookup(session_id, file, line)` 回 `{session_id, file, line, chain:[…]}`，`chain` 按「当前 → 原始」排序（行号漂移沿 `supersedes` 回溯，所以第一项就是现在拥有这行的块）；`attribution/history(session_id[, task_id|event_id][, limit])` 回 `{session_id, count, changes:[…]}`，`limit` 缺省 50 / 上限 500。块形如 `{change_id, file, old_range:{start,end}, new_range:{start,end}, event_id, event_seq, task_id, intent_version, supersedes}`——**id 一律是裸 uuid 字符串**（回复走 `Serialize` 而不是 `Display`，故与 `file/change@1` 通知里的同名字段逐字节相同，两端可直接 join；入参侧 `FromStr` 两种写法都收），`event_seq` 是为「从差异跳到时间线」现算的，省一次 `resolve_event` 往返。**查不到分两种**：lookup 回 1012（不能当空数组重试），history 回 `count: 0`；跳租户回 1003。新增 `[attribution]` 配置段（`enabled` / `checkpoint_every_n_records = 500` / `max_blocks_per_file = 4096` / `lookup_budget_ms = 5`，五层照旧可层叠），`SCHEMA_VERSION` **8 → 10**（V9 `change_blocks` + 三个索引，V10 `attribution_checkpoint`），旧库原地升级。

> **M6 清账 PR-E §33 门禁（§24.1、§33）**：新增三个已注册方法（**17 → 20**）与首次可达的 **1009 `TASK_GATE_UNMET`**。`gate/run(session_id, task_id, level[, kinds][, requires])` **同步执行**该 level 配置的全部命令，回 `{session_id, task_id, level, verdict, passed, duration_ms, runs:[…], regressions, bars, blocked}`（`verdict` ∈ `passed`/`failed`/`skipped`——**`skipped` 既不是绿灯也不是失败**：广告了 L2 却没配命令就是它）；`gate/status(session_id, verification_id)` 回单条 `VerificationRun`（字段叫 `verification_id` 而不是 `id`，一个 uuid 一条报文只一种拼法）；`gate/list(session_id[, task_id][, level][, limit])` 回 `{session_id, count, runs, advertised, enabled, bars, blocked}`——面板要画的不是历史行而是 `bars` / `blocked`。**三个方法都必须带 `session_id`**（wire 上的 task/verification id 不携带会话身份）。level 只能取本部署 `advertises` 的值（默认广告 l0/l1/l2，**l3 不在内**）；`kinds` 是数组且空数组被拒（-32602）。**依赖边不落盘**：`requires` 只是把 §33 的 `TaskDependency` 重新登记到本会话的账本（`task/*` 未开工前唯一的 wire 入口），重启后未再登记的边不再拦人；**DAG 拦截只影响 `task/state/set` 进 `running` 的那一步**，本轮没有 `task/*`，所以拦截点在 `harness-orchestration` 库层。新增 `[gate]` 配置段（七键：`enabled` / `levels` / `per_level_commands` / `timeout_secs = 900` / `parallelism = 1` / `dependency_enforcement` / `failure_generates_regression`，五层照旧可层叠），`SCHEMA_VERSION` **10 → 11**（V11 `verification_runs` + 两个索引），旧库原地升级。事件侧新增 `gate/result@1`（kind **25 → 26**），八字段：`verification_id` / `task_id` / `level` / `kind` / `verdict` / `failures[]` / `regression_of` / `duration_ms`（**不带 `command` 也不带 `session_id`**：前者是 operator 可编辑的环境事实，后者是 §17.1 信封字段）；走 `tools/call` 直连路径的调用不产生门禁事件。

> **M6 清账 PR-F §34 重放（§24.1、§34、§15.3）**：新增四个已注册方法（**20 → 24**）与首次可达的 **1010 `REPLAY_READONLY`**。`replay/start(session_id, from_event_id, new_instruction[, model])` 在指定事件处 fork 一条 `branch_N` 并以新指令续跑到完成，回 `{session_id, replay_id, branch, from_seq, status, diff, ...}`——**分支不是第二个会话**：它复用同一个会话日志、只把事件的 `branch` 列写成 `branch_N`，所以 `event/subscribe` / `session/get` 无需重放感知，一条没人提升的分支对主干不可见；`replay/status(session_id, replay_id)` 回单条记录 + `writable` / `trunk_sees_branch`（面板可在发送前就把输入置灰并说明原因）；`replay/diff(session_id, {branch | replay_id})` 给 §34 的双轨迹对照（分叉起点后逐位对齐、差异下标与 token 增减，同一会话同一 diff 稳定）；`replay/promote(session_id, replay_id)` 在主干 append `session/branch_promoted@1`——这是让分支进入主干派生历史、也是唯一解除 1010 的动作，分支自身的行永不改写，重复 promote 回 -32602。**四个方法都必须带 `session_id`**（wire 上的 replay/branch id 不携带会话身份）。新增 `[replay]` 四字段配置（`snapshot_keep_per_branch = 20` / `snapshot_every_n_events = 200` / `max_branch_events = 1000` / `readonly_by_default = true`，五层照旧可层叠），`SCHEMA_VERSION` **11 → 12**（V12 `replays` 表 + 两个索引 `(session_id, created_at)` / `(session_id, branch)`），旧库原地升级。事件侧新增 `session/branch_promoted@1`（kind **26 → 27**），七字段：`replay_id` / `branch` / `from_event_id` / `fork_seq` / `through_seq` / `branch_events` / `superseded`（v0.15 草图的 `from_branch/to_branch/promoted_by/superseded_events/commit_ref` 全部作废，理由见 §5 的 PR-F 消费约束）。**未提升的分支默认只读**：`readonly_by_default = true` 时向分支 `session/send` 回 **1010**（唯一措辞出口 `Session::ensure_writable`），它不是重试信号而是「先 promote」。`derive_history` / `session/export` 现按句柄绑定的分支过滤（`Session::for_branch(...).visible_events()`），同一会话不同分支的导出结果不同。

| 组 | 方法 | M3 | 计划里程碑 |
|---|---|---|---|
| Session | `session/start` `session/get` `session/list` `session/send` `session/cancel` `session/export` | **已实现** | — |
| Event | `event/subscribe` | **已实现** | — |
| Tool | `tools/list` `tools/call` | **已实现** | — |
| Approval | `approval/respond` | **已实现**（策略引擎 + pending resolve） | M4（§13 更完整规则 UI） |
| Admin | `health/ping` `config/get`（脱敏） | **已实现** | — |
| Update | `update/check` `update/apply` `update/rollback` `update/status` | **已实现（M7 A5）**，且 SDK 已包装：`updateCheck/Apply/Rollback/Status` | — （§11 OTA 本体；`check` 走 §27 rollout 闸门按 scope 拒，`apply`/`rollback` 在 `[update].enabled=false` 时拒绝，`status` 纯读；实际方法名为 check/apply/rollback/status，非早期设计的 status/trigger/rollback） |
| Intent | `intent/create` `intent/get` `intent/list` `intent/update` | **已实现（M6 清账 PR-G）**，且 **SDK 已包装**：`intentCreate(sessionId, statement, {source?})` / `intentGet(sessionId, intentId)` / `intentList(sessionId)` / `intentUpdate(sessionId, intentId, statement, intentVersion, {source?})` | — （读投影来自 `harness-orchestration` 的 `Orchestrator`，durable 仍是 `intent/version@1` 事件） |
| Task | `task/list` `task/get` `task/state/set` | **已实现（M6 清账 PR-G）**，且 **SDK 已包装**：`taskList(sessionId, {limit?})` / `taskGet(sessionId, taskId)` / `taskStateSet(sessionId, taskId, to, {reason?, actor?})` | — （§24.1 无 `task/create`：task 诞生于 loop / 子 agent 而非面板） |
| Attribution | `attribution/lookup` `attribution/history` | **已实现（M6 清账 PR-D）**，且 **SDK 已包装**：`attributionLookup(sessionId, file, line)` / `attributionHistory(sessionId, {taskId?, eventId?, limit?})` | — （§32 以 `harness-core` 模块形态落地，**不新建 crate**） |
| Gate | `gate/run` `gate/status` `gate/list` | **已实现（M6 清账 PR-E）**，且 **SDK 已包装**：`gateRun(sessionId, taskId, level, {kinds?, requires?})` / `gateStatus(sessionId, verificationId)` / `gateList(sessionId, {taskId?, level?, limit?})` | — （§33 以 `harness-core` 模块 + `harness-tools` 执行器落地，**不新建 crate**） |
| Replay | `replay/start` `replay/status` `replay/diff` `replay/promote` | **已实现（M6 清账 PR-F）**，且 **SDK 已包装**：`replayStart(sessionId, fromEventId, newInstruction, {model?})` / `replayStatus(sessionId, replayId)` / `replayDiff(sessionId, {branch?, replayId?})` / `replayPromote(sessionId, replayId)` | — （§34 以 `harness-core` 模块 + `harness-persist` 快照落地，**不新建 crate**；分支仅覆盖重放场景） |
| Checkpoint | `checkpoint/set` `checkpoint/clear` `checkpoint/release` | **已实现（M6 PR-3）**，且 **SDK 已包装（M6 PR-A）**：`checkpointSet(sessionId, atEventId, actor?)` / `checkpointClear(id)` / `checkpointRelease(id, next, text?)` | — |

错误码 `1001–1012`（§24.2）已在 `harness_core::error::codes` 全部声明（含 `BUSY=1007`、`APPROVAL_REQUIRED=1004`、`REPLAY_READONLY=1010`）；M3 的 RPC 层直接复用。M6 清账 PR-G 后：**1001–1012 全部有产生点**（已注册数 **24 → 31**）——**1008 `INTENT_VERSION_STALE` 首次可达**（唯一产生点 `intent/update`：客户端带的 `intent_version` 落后 head 时拒静默 fork 意图链，超前 head 则是坏锚回 -32602）；**1010**——§34 向未提升的只读分支写入时由 `Session::ensure_writable`（`session/mod.rs`）抛出，措辞只有一个出口，正确反应是 `replay/promote` 而不是重试。**1009 有两个含义（§24.2）**：`TASK_NOT_FOUND` 与 `TASK_GATE_UNMET` 共用一个码，区分只能读 message；且 **`TASK_GATE_UNMET` 不是失败而是对一个 task 的裁决**——它的前置门禁未过，正确反应是去清那道栏（或把 `dependency_enforcement` 关掉），而不是重试；重试只会拿到同一句话。

---

## 7. SDK 计划签名（§26）

M3 已落地 JSON-RPC 2.0 over WebSocket 的 **Rust 服务端**（`harness-server` 二进制：`harness-server [--host] [--port] [--profile] [--token|--insecure]`），消费者可直接用任意 WebSocket 客户端按 §24 方法对接。**M5 起封装好的 TS SDK 包 `@open-harness/sdk` 已发布**（仓库顶层 `sdk/`，独立 npm 包、不进 cargo workspace）：`HarnessClient` 镜像上表方法（`sessionStart/get/list/send/cancel/export`、`eventSubscribe`、`toolsList/call`、`approvalRespond`、`healthPing`、`configGet`）+ `authenticate(token)` 握手，另提供 `fetchToken(baseUrl, {subject, scope})` 辅手获取 JWT；**M6 PR-A 后 15 个、M6 清账 PR-D 后 17 个、M6 清账 PR-E 后 20 个、M6 清账 PR-F 后 24 个、M6 清账 PR-G 后 31 个包装方法，与服务端已注册数始终一一对齐**（PR-A 新增 `checkpointSet/Clear/Release`，其返回型按 `handlers/checkpoint.rs` 的实际字段收窄：`CheckpointSetResult` / `CheckpointClearResult` / `CheckpointReleaseResult`；`release` 的请求侧 `next` 为 `continue|insert|stop`（`ReleaseNext`），而回复只回显 `advance\|hold`（`ReleaseNextEcho`），两者故意不同型；PR-D 新增 `attributionLookup(sessionId, file, line)` / `attributionHistory(sessionId, {taskId?, eventId?, limit?})` 与 `LineRange` / `FileChangeData` / `AttributionChange` / `AttributionLookupResult` / `AttributionHistoryResult` 及 `rangeIsEmpty()` / `rangeCovers()` 两个值函数（§32 的空标记语义不能让两侧各自猜））；事件帧对齐 §17 的 27 类 kind（由导出的 `EVENT_KINDS` 派生，不再手写字面量）。**M6 清账 PR-E** 新增 `gateRun(sessionId, taskId, level, {kinds?, requires?})` / `gateStatus(sessionId, verificationId)` / `gateList(sessionId, {taskId?, level?, limit?})`，配 12 个导出类型（`GateLevel` / `GateKind` / `GateVerdict` / `VerificationStatus` / `VerificationRun` / `GateBar` / `GateCommandSpec` / `GateFailure` / `GateResultData` / `GateRunResult` / `GateStatusResult` / `GateListResult`）与值函数 `runIsOpen()`——**一个 `pending`/`running` 的 run 不是一个 verdict，它是「未闭合」**，而 §33 的面板必须把它与「过了」分开画。注意 `gateRun` 的 1009 在 SDK 里是错误、而 `gateList` 的 `blocked` 是回复——同一个句子，两种到达方式。**M6 清账 PR-F** 新增 `replayStart(sessionId, fromEventId, newInstruction, {model?})` / `replayStatus(sessionId, replayId)` / `replayDiff(sessionId, {branch?, replayId?})` / `replayPromote(sessionId, replayId)`，配 9 个导出类型（`ReplayStatus` / `ReplayRecord` / `BranchStep` / `BranchDiff` / `ReplayStartResult` / `ReplayStatusResult` / `ReplayDiffResult` / `ReplayPromoteResult` / `BranchPromotedData`）与值函数 `branchIsReadonly(record)`——**分支名读的是 payload 的 `branch` 而非信封的**（PR-F 的提升事件信封 `branch=main`、payload `branch=branch_N`），且 1010 在 SDK 里是错误而非空回复（`replayStatus` 的 `writable: false` 才是「面板该置灰」的信号）。同一 SDK 被 `ui/`（React Web SPA）与 `desktop/`（Tauri v2 壳）共用。`harness-mcp` 另提供 MCP（JSON-RPC over HTTP + SSE）对外接入，最小子集 `initialize` / `tools/list` / `tools/call`，同样受 `[auth]` JWT 租户约束（手写帧实现，风格对齐 `harness-server/src/rpc.rs`；官方 `rmcp` 作为备选未引入）。**注意审批门（§13）**：`tools/call` 走的是与 WebSocket 完全相同的 §23 工具流水线，`[security].approval` 默认 `require_confirm`，而被门控的工具在 MCP 最小子集里没有 `approval/respond` 回通道——调用会挂到 `approval_timeout_secs`（缺省 300s）后按超时→Deny 收口。要让 MCP 客户端直接跑通门控工具，需把 `[security].approval` 设为 `auto_allow`（或等后续把审批通道桥接进 MCP）。§26 完整方法签名参考架构文档；本仓库不重复。**SSE 通知流的 scope 可见性（M6 PR-1）**：`/sse` 订阅按连接租户过滤，且受 `[auth].scope_tree` 控制——缺省只收本租户事件，开启后父租户可收后代租户事件（`EventBus::subscribe_scoped(scope, tree)`）；`tree=false` 时行为与 M5 逐字等价。

---

## 8. 版本策略与兼容矩阵（§35.3）

- 语义化版本：`MAJOR.MINOR.PATCH`，`0.x` 阶段破坏性变更走 minor 递增。
- 事件 payload `kind@n` 独立版本化；升级规则：**同 kind 号内保持向后兼容**，破坏性字段变更走 `kind@(n+1)`，同时至少保留一个 minor 周期的双写窗口。
- 消费者在 `Cargo.toml` 里声明 `harness-core = "^0.3"`；harness 侧 CI 会跑 `cargo check --locked` 保证同 minor 区间内不出现编译破坏。
- `harness-cli` 二进制对外接口（子命令 / flag）视同 API，破坏性变更走 minor。

**`0.1.0 → 0.2.0`（M2）的破坏性变更清单**

| 变更 | M1 形态 | M2 形态 | 迁移动作 |
|---|---|---|---|
| 会话类型 | `SessionLog`（`Mutex<File>` 追加 JSONL） | `Session`（绑定 `Arc<dyn SessionPersistence>`） | `#[deprecated] pub use Session as SessionLog` 过渡别名仍在（M3 保留一个双写窗口，计划 M4 移除） |
| 追加事件 | `fn append(&self, …) -> Result<()>`（同步） | `async fn append(…)`，seq / ts 由后端事务分配 | 调用点加 `.await`；删除自维护的序号计数器 |
| 会话管理 | `SessionManager::new(&dir)` | `SessionManager::new(Arc<dyn SessionPersistence>)` | 先 `SqlitePersistence::open(path).await` 再构造 |
| 存储真源 | `sessions/*.jsonl` 逐文件 | SQLite（WAL）单文件，JSONL 降级为导出 / 导入编解码 | 不要再拼 `*.jsonl` 路径，改用 `SessionManager::export_jsonl` / `harness_persist::import_jsonl_file` |
| 历史派生 | 每次全量重放 | 投影缓存优先（`session_projection` 表 + 水位校验） | 只读 API 不变；自建缓存可以删掉 |
| 并发约束 | 无（单进程单会话假设） | 每会话同时只允许一个 turn | 处理 `CoreError::Busy`（RPC 1007） |

新增 crate（`harness-persist` / `harness-sandbox` / `harness-context`）都是可选依赖，只换其中一个不会牵动其它 crate 的 API。事件 kind 集合只增不改：`@1` 后缀字段在 M2 保持向后兼容，新增 `assistant/attempt@1`、`compaction/apply@1` 两类。

**`0.2.0 → 0.3.0`（M3）的变更清单（均为新增，无破坏性）**

| 变更 | 形态 | 迁移动作 |
|---|---|---|
| 新 crate `harness-security` | 凭据加密存储（`EncryptedFileStore`）+ 审批引擎（`ApprovalEngine`）+ 密钥遮蔽（`secret_mask`） | 可选依赖；不开启审批时默认策略仍可 `AutoAllow` |
| 新 crate `harness-server` | L2 JSON-RPC 2.0 over WebSocket 服务端 | 二进制接入（`harness-server --token <t>`），非库依赖 |
| 事件总线 / 钩子 | `Session` 内部 `broadcast` 抽象为 `EventBus`；新增 `HookRegistry`（§22 拦截点） | 只读 API 兼容；需要拦截的工具 / loop 消费者可注册 `Hook` |
| 新增事件 kind | `approval/request@1`、`approval/decision@1` | 消费者可安全忽略未知 kind；金标准测试若严格等 kind 集合需同步 |
| 配置层叠 | `HarnessConfig::load_layered(profile, cli_overrides)` 走§21 五层（figment） | `load()` 行为不变（仍 defaults + env）；新代码可选用 `load_layered` |

**`0.5.0` 内的 M6 PR-1 变更清单（未 bump 版本，无 wire / schema 破坏）**

| 变更 | M5 形态 | M6 PR-1 形态 | 迁移动作 |
|---|---|---|---|
| 会话归属 | `session/start` 恒建在 `local/default`，`auth.params.scope` 只影响读闸门 | 会话按**连接租户**创建（scoped-create） | 依赖“所有会话都在 default scope”的旧假设要改为按连接 scope 查询 |
| legacy 握手自选租户 | `auth` 帧 `params.scope` 静默生效 | **已标 deprecated**（命中打一条 `WARN`，M7 移除） | 改用 `[auth].enforce=true` + 签名 JWT，租户 scope 只从 claim 派生 |
| 层级可见 | 无（严格相等） | `[auth].scope_tree`（默认 `false` = 与 M3/M5 逐字等价） | 需要父租户可见后代时显式设 `true`，否则行为不变 |
| 嵌入式 API | `SessionManager::{open, get, list}` | 追加 `with_tenancy` + `create_in/open_in/get_in/list_in`（旧方法委派到默认租户） | 服务端宿主下推连接 scope；`get_in` 对跨租户既有会话回 `CoreError::ScopeDenied`（RPC 1003）而非 `None` |
| `SessionPersistence` 实现 | `list_sessions()` 全量 | 新增**带默认实现**的 `list_sessions_visible(scope, tree)` | 外部 impl / mock 无需改动；数据量大可选覆盖以走 SQL 过滤 |
| 持久化 schema | `events.scope` / `session_meta.scope` 已 `TEXT NOT NULL` | 未改动（列、索引、`SCHEMA_VERSION` 与迁移链一致） | 无需迁移；老库 `local/default` 会话仍可读 |

**`0.5.0` 内的 M6 PR-2 变更清单（未 bump 版本，无 wire / schema 破坏）**

| 变更 | M6 PR-1 形态 | M6 PR-2 形态 | 迁移动作 |
|---|---|---|---|
| 非法 scope 的处理 | `ScopeId::new` 不失败，信任边界**未调用 `parse`**（非法路径可静默入库） | `AuthConfig::parsed_default_scope()` 新增；config 默认值 / 已验签 claim / legacy 自报 scope / wasm 插件 guest 传入 / MCP default 均经 `ScopeId::parse` | 原先能混过的非法 tenant（空段、非法字符、超 8 段、含空格）现在会被拒：启动期 `ServerBuilder::build()` 回 `CoreError::Config`，运行期回 `UNAUTHORIZED` 1002；旧库里的非法行仍可读但不能再作为查询租户 |
| JWT claim 回落 | `scope` → `sub` → `default_scope` 一律接受 | 同样顺序，但**候选值非法即拒**，不再回落到 `default_scope` | 用 email / 含 `@` 或 `:` 的 principal 作 `sub` 的部署需显式签发合法 `scope` claim（否则 1002），不要把“回落到默认租户”当作容错 |
| `session/list` 可见性过滤 | `list_sessions_visible` 只靠 trait 默认实现（先全量拉再内存筛） | `SqlitePersistence` 用 `substr`/`length` 覆盖，过滤下推到 SQL；语义与默认实现严格等价（有等价测试） | 无需改接代码。自写 `SessionPersistence` impl 仍可用默认实现；若要下推，注意 SQLite 的 `LIKE` 会折叠 ASCII 大小写、`GLOB` 无转义字符（`*?[]` 会当通配），不要用它们表达段前缀 |
| `ServerState` | 无默认租户字段 | 新增 `pub default_scope: ScopeId`（build 期已校验） | 宿主取 `state.default_scope.clone()` 代替自己再 `format!` 拼串 |
| 废弃别名 | `#[deprecated] SessionLog` 仍在 | 仍在（**本轮有意不移除**：在不 bump 版本的前提下删公共 API 违反 §8） | 现在就改 `Session`；别名确定在 M6 收口 bump 0.6.0 时删除 |

**`0.5.0` 内的 M6 PR-3 变更清单（未 bump 版本；含两个 **有意**的 Rust API 破坏，标 ❗）**

| 变更 | M6 PR-2 形态 | M6 PR-3 形态 | 迁移动作 |
|---|---|---|---|
| **❗ `SessionPersistence::append` 签名（破坏性）** | `append(session, scope, payload, parent: Option<EventId>)` | `append(session, scope, payload, draft: &EventDraft)`，`EventDraft{event_id, parent, branch, task_id, intent}` | **自带 `impl SessionPersistence` 的后端必须改**：第 4 形参改为 `&EventDraft`，并在事务内铸造 `event_id`（`draft.event_id` 优先于自铸） |
| **❗ `Session::append_with_parent` 移除** | 存在（无外部调用者） | 已删 | 改用 `Session::append_draft(payload, &EventDraft::with_parent(id))`；`Session::append(payload)` 行为不变 |
| `SessionEvent.event_id` | 无该字段 | 新增 `Option<EventId>`（`serde(default, skip_serializing_if)`） | 读侧安全：旧数据无此键仍反序列化成功。对事件做严格 JSON 等值断言的宿主需同步 fixture |
| `SessionPersistence` 新增两个**带默认实现**的方法 | — | `resolve_event(session, id) -> Option<seq>`、`checkpoint_store() -> Option<Arc<dyn CheckpointStore>>` | 外部 impl / mock 不改也能编译；前者建议覆盖以走 `event_id` 索引，后者返 `None` 即用进程内注册表 |
| 持久化 schema | 5 步迁移，`SCHEMA_VERSION = 5` | 7 步（V2 加 `event_id`/`intent_id`/`intent_version` + `(session_id, event_id)` 唯一部分索引；V3 建 `checkpoints`） | **只加列 / 建表，无破坏性 DDL**：旧库自动升级并可读回（存量 `event_id` 按 uuid v5 回填，幂等）；新列一律 nullable，旧写入路径不受影响。但**新库对旧二进制不保证**（旧版不填这些列） |
| JSONL 导出 / 导入 | 导入丢 `branch` / `intent_version`，重编号后父节点错位 | 原样保留 `event_id / parent_event_id / branch / task_id / intent_version` | 自带导入实现的宿主对齐 `EventDraft::from_event`；注意部分导出留下的洞会造成**悬空 parent**，harness 不静默改写它 |
| 1011 语义 | 常量存在但不可达 | 挂起期间 `session/send` 回 1011 | 见 §6 的 PR-3 注：把 1011 当“需要 release”处理，不要当 1007 重试 |
| 版本结算 | — | 本轮未 bump，所以 `append` 的破坏性变更与 `#[deprecated] SessionLog` 的移除**一并在 0.6.0（M6 收口）结算** | 依赖自带后端的消费者请与 harness 同 minor 锁定，或等 0.6.0 再升级 |

**`0.5.0 → 0.6.0`（M6 清账 PR-A…PR-G 收口，一次 bump）的变更清单**

> M6 七个 PR（PR-A checkpoint 消费面 / PR-B 可观测 / PR-C 事件与迁移链 / PR-D 归因 / PR-E 门禁 / PR-F 重放快照 / PR-G intent·task RPC）全程保持 `0.5.0` 不 tag，到 PR-G **一次结算 bump 到 `0.6.0`**：`workspace.package.version` + 13 个 crate pin + `Cargo.lock` + `sdk`/`ui`/`desktop` 的 `package.json` + `desktop/src-tauri/Cargo.toml` 同步。事件 `kind` 22 → **27**、`SCHEMA_VERSION` 5 → **12**（V4–V7 属 PR-B/C 之间的既有迁移，V8 §18 审计、V9/V10 §32 归因、V11 §33 门禁、V12 §34 重放）、§24.1 已注册方法 12 → **31**、错误码 1008–1012 全 `[code]`、SDK 包装方法 12 → **31**。

| 变更 | 0.5.0 形态 | 0.6.0 形态 | 迁移动作 |
|---|---|---|---|
| **❗ `#[deprecated] SessionLog` 别名移除** | `pub use Session as SessionLog` 仍在（双写窗口） | 已删（`lib.rs` 无该 `pub use`，grep 零残留） | 所有消费者直接用 `Session`；这是 PR-3 预告、随 0.6.0 bump 正式生效的破坏性移除 |
| **❗ PR-3 的 API 破坏正式生效** | `SessionPersistence::append(_, _, _, &EventDraft)`、`Session::append_with_parent` 已删但版本未 bump | 与 0.6.0 同批锁定 | 自带 `impl SessionPersistence` 的后端必须与 harness 同步到 0.6.0；`Session::append(payload)` 行为不变 |
| 新增公共 API（非破坏，只增） | — | RPC：`checkpoint/*`（PR-A）、`attribution/*`（PR-D）、`gate/*`（PR-E）、`replay/*`（PR-F）、`intent/*` + `task/*`（PR-G）；SDK 同名包装；新 crate `harness-telemetry`（PR-B）；新 kind `system/message@1`/`session/end-seed@1`/`file/change@1`/`gate/result@1`/`session/branch_promoted@1` | 按 §5/§6/§7 逐组对接即可；`update/*` 三方法仍 `-32601`（M7） |
| `desktop/src-tauri` | 无提交 `Cargo.lock`，不入任何门 | 已提交 `Cargo.lock`；裁定其仍不入 fmt/clippy/msrv/test/deny 主门（原生 webkit2gtk 依赖 + workspace `exclude`） | desktop 自身构建现可 `--locked` 复现；接入 CI 需自带 webkit 系统库，本仓不提供该 job |
| wire / schema 兼容 | — | 事件 payload `@1` 拼法不变、`SCHEMA_VERSION` 单调；新库对旧二进制不保证（旧版不填新列） | 旧库存量行由迁移回填，升级后可读回；降版本不保证 |

**`0.5.0` 内的 M6 清账 PR-D 变更清单（未 bump 版本；含两个 **有意**的 Rust API 破坏，标 ❗）**

| 变更 | M6 PR-C 形态 | M6 清账 PR-D 形态 | 迁移动作 |
|---|---|---|---|
| **❗ `InvokeOutcome` / `ToolRecord` 新增字段（破坏性）** | 无 `changes` 字段 | `harness_core::loop_engine::InvokeOutcome`（`:88`，新字段 `:98`）与 `harness_tools::pipeline::ToolRecord`（`:87`，新字段 `:100`）各多一个 `pub changes: Vec<ChangeHunk>` | 用**结构体字面量**构造它们的宿主（自写 `ToolInvoker` impl、自拼流水线记录）需补 `changes: Vec::new()`；空向量的语义是「本次调用没主张改过哪几行」而不是「没改」 |
| `SessionPersistence` 新增**带默认实现**的方法 | — | `attribution_store() -> Option<Arc<dyn AttributionStore>>`（`persist.rs:250`，默认返 `None`） | 外部 impl / mock 不改也能编译；返 `None` 即用进程内活索引（不落盘、重启不重建） |
| 事件 kind 集合 | 24 类 | 25 类（+ `file/change@1`） | 严格等 kind 集合的金标准测试需同步；未知 kind 仍可安全忽略 |
| RPC 方法 | 15 个已注册 | 17 个（+ `attribution/lookup` / `attribution/history`） | 无需改接代码；两方法只读、不进审计写入集 |
| 错误码 | 1012 仅声明 | 1012 可达（读侧单一措辞出口） | 把 1012 当「这行没人拥有」的**答案**处理，不要当存储失败重试 |
| 持久化 schema | 8 步（V8 = 审计表） | **10 步**：V9 `change_blocks`（主键 `change_id`，非范围；另 `idx_change_file` / `idx_change_event` / `idx_change_task` 与 `deleted` 标记）、V10 `attribution_checkpoint` | 无破坏性 DDL，旧库自动升级；旧二进制读新库仍可读既有表（`migrate` 只跳过已应用步骤，不拒绝更高版本号） |
| 配置 | 无 `[attribution]` 段 | 新增四键（见 §6 的 PR-D 注），缺段即取默认（`#[serde(default)]`） | 想关掉归因：`attribution.enabled = false`（或 `HARNESS_ATTRIBUTION__ENABLED=false`）；关掉后 lookup 一律 1012 而不是猜 |
| 会话打开路径 | `open_in` 只做租户闸门 | 重开已存在会话时额外做一次 §15.2 步 3 的归因重建（只读水位之后的事件） | 无需改接代码；重建失败只 `WARN`，不会使会话打不开，读侧退化为直查 `change_blocks` |

**`0.5.0` 内的 M6 清账 PR-E 变更清单（未 bump 版本；含一个 **有意**的枚举臂破坏，标 ❗）**

| 变更 | M6 清账 PR-D 形态 | M6 清账 PR-E 形态 | 迁移动作 |
|---|---|---|---|
| **❗ `EventPayload` 新增变体（穷举 match 破坏）** | 25 个臂 | 26 个臂（+ `GateResult(GateResultPayload)`） | 对 `EventPayload` 做**无 `_` 分支**穷举 match 的宿主需补臂；未知 kind 仍可安全忽略（`serde` 侧） |
| **❗ `CoreError` 新增两个变体** | 无门禁变体 | `TaskGateUnmet(String)`（`error.rs:136`，服务端映到 1009）、`Gate(String)`（`:146`，门禁自身的存储/执行失败） | 穷举 match `CoreError` 的宿主需补两臂；**不要把 `TaskGateUnmet` 归到通用 `Error` 分支**，它是需要对一个 task 作出的反应而不是重试 |
| `Session` / `SessionManager` 新增方法（均向后兼容） | 无门禁入口 | `Session::run_gate` / `gate_status` / `gate_history` / `gates()` / `with_gate_config`（`session/mod.rs:355-561`）、`SessionManager::with_gate` / `gate()`（`manager.rs:118,124`） | 无需改接代码；不用 `with_gate` 时会话取 `GateConfig::default()`（即 L0/L1 已接上本仓 CI 入口） |
| `SessionPersistence` 新增**带默认实现**的方法 | `attribution_store()` | 再加 `gate_store() -> Option<Arc<dyn GateStore>>`（`persist.rs:258`，默认 `None`） | 外部 impl / mock 不改也能编译；返 `None` 即用进程内账本（不落盘、重启不重建裁决） |
| 事件 kind 集合 | 25 类 | 26 类（+ `gate/result@1`） | 严格等 kind 集合的金标准测试需同步；SDK 侧 `EVENT_KINDS` 已含 |
| RPC 方法 | 17 个已注册 | **20 个**（+ `gate/run` / `gate/status` / `gate/list`） | 无需改接代码；**`gate/run` 与 `checkpoint/*` 同列进 §18 审计写入集**（新 kind `gate/run`），严格审计金标准需同步 |
| 错误码 | 1009 仅声明 | 1009 可达（读侧与写侧共用一个措辞出口） | 把 1009 当「前置门禁未过」的**裁决**处理：去清栏或关 `dependency_enforcement`，重试只会拿到同一句话 |
| 持久化 schema | 10 步 | **11 步**：V11 `verification_runs`（主键 `verification_id`，另 `idx_verification_task` / `idx_verification_trace`） | 无破坏性 DDL，旧库自动升级；旧二进制读新库仍可读既有表 |
| 配置 | 无 `[gate]` 段 | 新增七键（见 §6 的 PR-E 注），缺段即取默认（`#[serde(default)]`） | 不想跑门禁：`gate.enabled = false`（或 `HARNESS_GATE__ENABLED=false`）——此时 `gate/run` 拒绝、栏位失效不拦截；只想记录不想拦下游：`gate.dependency_enforcement = false` |
| 新增 crate 依赖面 | — | `harness-tools` 导出 `ShellGateRunner` / `MissingGateRunner`（`gate.rs`），`harness-orchestration` 导出 `require_can_start` / `Orchestrator::{require_gate, gate_bars, gate_blocker, run_gate, spawn_regression}` | 自带执行器的宿主传 `ServerBuilder::gate_runner(Arc<dyn GateRunner>)` 即可接管（e2e 就是这么把真 `cargo` 换成 `StubGateRunner::scripted` 的） |

**`0.5.0` 内的 M6 清账 PR-F 变更清单（未 bump 版本；含两个 **有意**的 Rust API 破坏，标 ❗）**

| 变更 | M6 清账 PR-E 形态 | M6 清账 PR-F 形态 | 迁移动作 |
|---|---|---|---|
| **❗ `EventPayload` 新增变体（穷举 match 破坏）** | 26 个臂 | 27 个臂（+ `BranchPromoted(BranchPromotedPayload)`） | 对 `EventPayload` 做**无 `_` 分支**穷举 match 的宿主需补臂；未知 kind 仍可安全忽略（`serde` 侧） |
| **❗ `CoreError` 新增两个变体** | 无重放变体 | `Replay(String)`（`error.rs:152`，重放引擎自身的存储/执行失败）、`ReplayReadonly(String)`（`:159`，服务端映到 **1010**） | 穷举 match `CoreError` 的宿主需补两臂；**不要把 `ReplayReadonly` 归到通用 `Error` 或当 1007 重试**，它要求先 `replay/promote` |
| `Session` 新增分支方法（均向后兼容） | 无分支入口 | `Session::for_branch(branch, fork_seq, readonly)`（返回一个绑定分支的新句柄）、`visible_events()`（按句柄绑定分支过滤的读回，无参）、`promoted_branches()`、`branch_events()`、`ensure_writable()`（**1010 的唯一措辞出口**） | 无需改接代码；`derive_history` / `session/export` / 快照内部均改走 `visible_events()` |
| `SessionPersistence` 新增**带默认实现**的方法 | `gate_store()` | 再加 `replay_store() -> Option<Arc<dyn ReplayStore>>`、`snapshot_store() -> Option<Arc<dyn SnapshotStore>>`（`persist.rs:265,272`，默认 `None`） | 外部 impl / mock 不改也能编译；返 `None` 即用进程内账本（不落盘、重启不重建分支/快照） |
| 事件 kind 集合 | 26 类 | 27 类（+ `session/branch_promoted@1`） | 严格等 kind 集合的金标准测试需同步；SDK `EVENT_KINDS` 已含 |
| RPC 方法 | 20 个已注册 | **24 个**（+ `replay/start` / `replay/status` / `replay/diff` / `replay/promote`） | 无需改接代码；`replay/start` 与 `replay/promote` 是动作进 §18 审计写入集，`status` / `diff` 是读 |
| 错误码 | 1010 仅声明 | 1010 可达（`Session::ensure_writable` 单一措辞出口） | 把 1010 当「分支只读，先 promote」的**答案**处理，不是重试信号 |
| 持久化 schema | 11 步 | **12 步**：V12 `replays`（主键 `replay_id`，另 `idx_replays_session` / `idx_replays_branch`）；§15.1 预留的 `replay_snapshots` 表**本轮真正写入** | 无破坏性 DDL，旧库自动升级；`replay_snapshots` 之前只建表不写，现在快照落盘（消费者若之前假设该表恒空需知会） |
| 配置 | 无 `[replay]` 段 | 新增四键（`snapshot_keep_per_branch = 20` / `snapshot_every_n_events = 200` / `max_branch_events = 1000` / `readonly_by_default = true`，见 §6 的 PR-F 注），缺段即取默认（`#[serde(default)]`） | 想改快照节奏：调 `snapshot_every_n_events` / `snapshot_keep_per_branch`（后者为 `0` 则每次都从日志现算）；想让分支直接可写：`replay.readonly_by_default = false`（慎用，会绕开 promote 语义） |
| SDK | 20 个包装方法 | **24 个**（+ `replayStart/Status/Diff/Promote` + 9 类型 + `branchIsReadonly()`），与服务端已注册数 **24 : 24** 对齐 | 无需改接代码 |

---

## 9. 当前已知未收口项（供消费者预留）

> **现状提示**：本节标题原为「当前 M5」，正文多数行的「仍 / 未实现 / 无 wire 导出」措辞属 M5/M6 快照。**`update/*`、`skill/*`、`audit/*` 已于 M7 落地，L1 默认工具面已含 `verify.run`**——当前真值以 §11 为准，本节仅留历史缺口脉络。

| 项 | 状态 | 影响 |
|---|---|---|
| 投影性能 | 缓存路径达标（release 下 1 万事件 warm derive ≈ 13–21 ms，§20 门 100 ms）；**冷启动全量重放 ≈ 218 ms** 仍高于 §20 | 进程首次 `derive_history` 会走冷路径；消费者若想避开，自己保持 `session_projection` 不被 invalidate（或等 M8 的快照机制） |
| `derive_history` 分支选择 | **M6 清账 PR-F 已落地**：`Session::for_branch(...).visible_events()` 按句柄绑定的分支过滤（主干句柄含已提升分支） | `branch` 现在有运行时生产者（`replay/start`）；消费者可按 branch 过滤，但未提升的分支对主干不可见，要读另一个名字空间需显式 `for_branch` |
| 事件 `parent_event_id` | **M6 PR-3 已填真值**：loop 按 §17.1 规则表为每个 turn 事件写父，信封新增 `event_id`（后端铸造） | 轨迹 DAG 视图现在可直接消费 `parent_event_id` + `event_id`；仍只提供同会话内的父（跨会话子 agent 指向父会话事件仍 `[spec]`；§34 的重放分支走同会话的 `branch` 列切分，不是跨会话父） |
| Scope 树（§16） | **M6 PR-1 + PR-2 已落地（版本仍 0.5.0）**：§27 API 落为 `ScopeId` 真实方法（含 `can_access(target, tree)` / `assert_access`）+ `[auth].scope_tree` 开关；scoped-create 使 manager 租户感知（`with_tenancy` / `create_in` / `open_in` / `get_in` / `list_in`），子 agent 会话继承父租户，MCP SSE 同步可见性规则；PR-2 后五个信任边界均经 `ScopeId::parse` 校验，且 SQLite 侧 `list_sessions_visible` 已下推 | 仍待后续 M6 PR：`intent/*` / `task/*` RPC 与 `task_id`/`intent_version` 列落盘、`SessionId` 带 scope 前缀的 wire 形态（现为运行时双校验）、scope 树的持久化索引；legacy 握手 `auth.params.scope` 已标 deprecated（M7 移除） |
| 实现状态对账 | 架构稿 §36 是**唯一以代码为准**的清单（已更新至 v0.23 + M6 PR-A / PR-B / PR-C / 清账 PR-D / 清账 PR-E / 清账 PR-F 复核）：§24 已注册 **24/34** 个 RPC（PR-D 新增两个只读、PR-E 新增 `gate/run` 与两个只读、PR-F 新增 `replay/{start,status,diff,promote}`）；1001–1007、**1009–1012** 可达，仅 **1008** 仍不可达（随 PR-G）；§34 重放 + §15.3 快照已交付 | 对接前先看 §36，不要按架构稿的“✅ 已完成”估工作量（它指设计定稿）。M6 清账进度：**PR-A 已交付**（SDK/UI/CLI 的 checkpoint 消费面 + 账本修正，1011 在三个消费方均可触发与解除），**PR-B 已交付**（§18 三层：`harness-telemetry` crate + `harness-persist::AuditLog` 链式哈希；workspace 12 → **13 crates**，审计仍**无 wire 导出**——§24.1 无 `audit/*`，读链只有宿主内调用），**PR-C 已交付**（§17.2 的 `system/message@1` / `session/end-seed@1` 与 §17.4 的 payload 重放链：kind 22 → **24**，导出流末尾多一帧 trailer seed（破坏性的消费假设，见 §5），旧版 JSONL 现在能读），**PR-D 已交付**（§32 归因：`file/change@1`（kind 24 → **25**）+ `change_blocks`/`attribution_checkpoint`（V9/V10）+ `attribution/{lookup,history}` + 1012 + SDK/UI 跳转），**PR-E 已交付**（§33 门禁：`gate/result@1`（kind 25 → **26**）+ `verification_runs`（V11，`SCHEMA_VERSION` 10 → 11）+ `gate/{run,status,list}` + **1009** + SDK/UI 任务面板门禁状态条；门禁命令复用工具流水线的 sandbox，不新造执行路径；`[gate]` 默认命令与本仓 CI 头两步逐字节相同），**PR-F 已交付**（§34 重放 + §15.3 快照：`session/branch_promoted@1`（kind 26 → **27**）+ `replays`（V12，`SCHEMA_VERSION` **11 → 12**）且 `replay_snapshots` 表首次真正写入 + `replay/{start,status,diff,promote}`（RPC **20 → 24**）+ **1010 首次可达**（唯一措辞出口 `Session::ensure_writable`）+ `Session::for_branch`/`visible_events` 使 `derive_history`/`export` 按分支过滤 + SDK 4 方法（**24 : 24**）+ UI 分支对照视图；重放走 `harness-core` 模块，不新建 crate），**PR-G** `intent/*` `task/*` + 1008 + `0.6.0` 收口；`update/*` 属 M7，本轮不补 |
| 工具审批（§13） | **M3 已使能**：流水线 `PipelineStage::Approval` 接通 `ApprovalEngine`，支持 `AutoAllow` / `RequireConfirm` / `Deny` + 超时 | 更细粒度的 per-rule 审批集（glob 模式 + 分工具 timeout）UI 留后续 |
| 压缩策略 | 只有 `BasicCompaction`（无 LLM、确定性折叠早期消息） | 需要语义摘要的消费者自带 `impl Compaction`；`ToolResultPrune` / `ImageOffload` 仅占枚举位 |
| TS SDK（§26） | **M5 已发布**：`@open-harness/sdk`（顶层 `sdk/`，`HarnessClient` + `fetchToken`）；**M6 PR-A** 补 `checkpointSet` / `checkpointClear` / `checkpointRelease`，**M6 清账 PR-D** 补 `attributionLookup` / `attributionHistory`，**M6 清账 PR-E** 补 `gateRun` / `gateStatus` / `gateList`（配 `runIsOpen()` 与 12 个 gate 类型），**M6 清账 PR-F** 补 `replayStart` / `replayStatus` / `replayDiff` / `replayPromote`（配 `branchIsReadonly()` 与 9 个 replay 类型），包装方法与服务端已注册方法 **24 : 24** 对齐 | 浏览器 / Node / Tauri 均可直接依赖；`ui/` + `desktop/` 即用它。注意 `ReleaseNext`（请求三态）与 `ReleaseNextEcho`（回复只回显 `advance|hold`）故意不同型；`attribution/lookup` 的 1012 在 SDK 里是 `ATTRIBUTION_MISS` 错误而不是空数组；`gateRun` 的 1009 是错误而 `gateList` 的 `blocked` 是回复（同一个句子、两种到达方式） |
| `replay_snapshots` 表 | **M6 清账 PR-F 已写入**：§15.3 快照落盘（`SnapshotStore::save/load_at/load_latest/gc_before/keep_last`），每 `snapshot_every_n_events` + 每个 `turn/end` 存一份，LRU 保 `snapshot_keep_per_branch` | 消费者可读快照校验重放一致性（checksum 不符的行读时删除， torn row 不重现）；`snapshot_keep_per_branch = 0` 时退回每次都从日志现算（不落快照） |
| 归因覆盖范围（§32） | **M6 清账 PR-D 已落地**：`file/change@1` 的唯一生产者是 §23 `post_process` 阶段的 diff（`similar`），因此只有走 agent loop 的写入会被归因 | `tools/call` 直连调用、`[attribution].enabled = false` 的会话、落在 `DiffLimits` 预算之外的文件（单文件 1 MiB / 总量 32 MiB / 4096 文件 / 目录黑名单）都不会有块——预算只让答案更浅，不让它错答 |
| Profile 层叠 / figment（§21） | **M3 已接入**：defaults → profile TOML → user TOML → env → CLI 五层 | 更复杂的 profile include / schema 校验可继续演进 |
| 插件宿主（§5.3、§30） | **M4 已落地**：`harness-plugin` 静态注册宏 + 能力声明/校验；wasmtime 组件宿主 behind `wasm` feature（默认 `static`） | 子进程 / `separate` 插件宿主（事件 `host` 枚举已预留）留后续；§11 `core_version_range` 仅解析不强制 |
| 多 agent 编排（§14） | **M4 已落地**（库层 + CLI）：子 agent fork/spawn（仅 in-process）、团队 + Intent/Task、workflow DAG、goal 状态机 | `subagent` 的 `separate` 进程宿主留后续；`harness-server` 的 `intent/*` / `task/*` RPC 按 §31.3 归 M6 |

---

## 10. 参考位置

- 架构文档：[`harness-rust-architecture.md`](./harness-rust-architecture.md) v0.23
  - §3 crate 布局 · §13 安全 · §14 数据结构 · §16 租户/Scope · §17 事件 · §21 配置 · §22 Agent Loop · §24 RPC · §26 SDK · §35 代码库边界
- 源码入口：
  - 事件模型 [`crates/harness-core/src/event/mod.rs`](../crates/harness-core/src/event/mod.rs)
  - 会话（投影 + BUSY 闸 + 广播）[`crates/harness-core/src/session/mod.rs`](../crates/harness-core/src/session/mod.rs)
  - Agent Loop [`crates/harness-core/src/loop_engine.rs`](../crates/harness-core/src/loop_engine.rs)
  - LLM 契约 [`crates/harness-core/src/llm.rs`](../crates/harness-core/src/llm.rs)
  - 持久化契约 [`crates/harness-core/src/persist.rs`](../crates/harness-core/src/persist.rs) → SQLite 实现 [`crates/harness-persist/src/sqlite.rs`](../crates/harness-persist/src/sqlite.rs)、JSONL 编解码 [`crates/harness-persist/src/jsonl.rs`](../crates/harness-persist/src/jsonl.rs)
  - 上下文契约（estimator / budget / compaction）[`crates/harness-core/src/context.rs`](../crates/harness-core/src/context.rs) → 实现 [`crates/harness-context/src/compaction.rs`](../crates/harness-context/src/compaction.rs)、[`crates/harness-context/src/spill.rs`](../crates/harness-context/src/spill.rs)
  - 沙箱契约 [`crates/harness-sandbox/src/lib.rs`](../crates/harness-sandbox/src/lib.rs) → [`local.rs`](../crates/harness-sandbox/src/local.rs) / [`bwrap.rs`](../crates/harness-sandbox/src/bwrap.rs)
  - 工具流水线 [`crates/harness-tools/src/pipeline.rs`](../crates/harness-tools/src/pipeline.rs)、工具桥 [`crates/harness-tools/src/invoker.rs`](../crates/harness-tools/src/invoker.rs)
  - 归因（§32）契约与内存索引 [`crates/harness-core/src/attribution.rs`](../crates/harness-core/src/attribution.rs)（`AttributionIndex` / `AttributionRecorder` / `AttributionStore` trait）→ SQLite 落盘 [`crates/harness-persist/src/attribution.rs`](../crates/harness-persist/src/attribution.rs)、差异采集 [`crates/harness-tools/src/diff.rs`](../crates/harness-tools/src/diff.rs)、RPC [`crates/harness-server/src/handlers/attribution.rs`](../crates/harness-server/src/handlers/attribution.rs)
  - 事件总线 [`crates/harness-core/src/event_bus.rs`](../crates/harness-core/src/event_bus.rs)、钩子 [`crates/harness-core/src/hooks.rs`](../crates/harness-core/src/hooks.rs)
  - 安全（凭据 / 审批 / 遮蔽）[`crates/harness-security/src/credentials.rs`](../crates/harness-security/src/credentials.rs)、[`approval.rs`](../crates/harness-security/src/approval.rs)、[`mask.rs`](../crates/harness-security/src/mask.rs)
  - L2 服务（§24）[`crates/harness-server/src/lib.rs`](../crates/harness-server/src/lib.rs) → 路由 [`ws.rs`](../crates/harness-server/src/ws.rs)、编解码 [`rpc.rs`](../crates/harness-server/src/rpc.rs)、认证 [`auth.rs`](../crates/harness-server/src/auth.rs)（`sign_token` / `verify_jwt` / `scope_from_claims`）、签发 [`POST /auth/token` 挂在 `lib.rs` router](../crates/harness-server/src/lib.rs)、方法 [`handlers/`](../crates/harness-server/src/handlers/)
  - MCP 对外接入（§26、HTTP/SSE）[`crates/harness-mcp/src/lib.rs`](../crates/harness-mcp/src/lib.rs) → JSON-RPC 帧 [`protocol.rs`](../crates/harness-mcp/src/protocol.rs)、SSE 通知流 [`sse.rs`](../crates/harness-mcp/src/sse.rs)、二进制 [`main.rs`](../crates/harness-mcp/src/main.rs)
  - TS SDK（§26）[`sdk/src/client.ts`](../sdk/src/client.ts)（`HarnessClient`）、[`sdk/src/auth.ts`](../sdk/src/auth.ts)（`fetchToken`）、类型 [`sdk/src/types.ts`](../sdk/src/types.ts)
  - Web UI（React SPA）[`ui/src/App.tsx`](../ui/src/App.tsx) → 状态 [`ui/src/state.ts`](../ui/src/state.ts)、SDK 接触点 [`ui/src/useHarness.ts`](../ui/src/useHarness.ts)、面板 [`ui/src/components.tsx`](../ui/src/components.tsx)
  - 桌面壳（Tauri v2，独立工程 / workspace exclude）[`desktop/src-tauri/tauri.conf.json`](../desktop/src-tauri/tauri.conf.json)、[`desktop/README.md`](../desktop/README.md)
  - 插件宿主（§5.3、§30）[`crates/harness-plugin/src/lib.rs`](../crates/harness-plugin/src/lib.rs) → 能力校验 [`capability.rs`](../crates/harness-plugin/src/capability.rs)、静态后端 [`static_plugin.rs`](../crates/harness-plugin/src/static_plugin.rs)、组件宿主 [`wasm.rs`](../crates/harness-plugin/src/wasm.rs)（`wasm` feature）、WIT [`wit/harness-plugin.wit`](../crates/harness-plugin/wit/harness-plugin.wit)
  - 多 agent 编排（§14）[`crates/harness-orchestration/src/lib.rs`](../crates/harness-orchestration/src/lib.rs) → 子 agent [`subagent.rs`](../crates/harness-orchestration/src/subagent.rs)、团队 [`team.rs`](../crates/harness-orchestration/src/team.rs)、Intent/Task [`store.rs`](../crates/harness-orchestration/src/store.rs)、workflow DAG [`workflow.rs`](../crates/harness-orchestration/src/workflow.rs)、goal [`goal.rs`](../crates/harness-orchestration/src/goal.rs)
- 端到端示例：[`crates/harness-cli/tests/e2e.rs`](../crates/harness-cli/tests/e2e.rs) 的 `golden_mock_chat_emits_expected_event_sequence`（SQLite 落盘 + 重新打开读回）与 `cli_exported_file_imports_back_event_for_event`（导出帧再导入）；§20 投影延迟基准在 [`crates/harness-persist/tests/projection.rs`](../crates/harness-persist/tests/projection.rs)；M3 L2 端到端（认证 / session 生命周期 / 审批 / 跨 scope 拒付 / 100 并发订阅无丢事件）在 [`crates/harness-server/tests/e2e.rs`](../crates/harness-server/tests/e2e.rs)

---

## 11. M7 增量（0.6.0 → 0.7.0，当前权威状态）

> 本节是截至 `0.7.0` 的**当前真值**，逐条取自代码（非规划稿）。凡前文 M5/M6 各表中标「仍…」「未实现」「`-32601`」「无 `audit/*`」等**现状措辞**，以本节为准；历史 PR 快照本身不改。

**协议面计数（现值 vs 前文）**

| 维度 | M6 收口（前文） | M7 / 0.7.0 现值 | 权威来源 |
|---|---|---|---|
| crate 版本 | 0.6.0 | **0.7.0** | `Cargo.toml` `workspace.package.version` |
| §24 已注册 RPC | 31 | **42** | `harness-server/src/handlers/mod.rs` 的 `dispatch` 表 |
| §17 事件 kind | 27 | **38** | `harness_core::event::EventPayload::KINDS` |
| `SCHEMA_VERSION` | 12 | **14** | `harness_persist::schema::MIGRATIONS.len()`（+V13 `update_manifests`、+V14 `skills`） |
| §24.2 错误码 | 1001–1012 | **1001–1015** | `harness_core::error::codes`（+1013 `UPDATE_UNAVAILABLE`、+1014 `SKILL_NOT_FOUND`、+1015 `SKILL_DENIED`） |
| SDK 包装方法 | 31（PR-G） | **42** | `sdk/src/client.ts`（`@open-harness/sdk` `0.7.0`） |

**M7 新增 RPC 组（此前文档标未实现/归后续，现均 `[code]`）**

- **`update/*`（§11 OTA，A5）**：`update/check`（经 §27 rollout 闸门、可按 scope 拒）· `update/apply` · `update/rollback`（`[update].enabled=false` 时拒绝）· `update/status`（纯读）。**取代 §6 表「update/* 未实现、回 `-32601`」那行**；实际方法是 `check/apply/rollback/status` 四个，不是早期设计的 `status/trigger/rollback`。
- **`skill/*`（§11 技能子系统，B4）**：`skill/list` · `skill/get` · `skill/toggle`（翻 `enabled`，会持久化 plugin 来源技能）· `skill/install` · `skill/uninstall`。scope 过滤读；不 append 会话事件；本组自带错误码 1014/1015。
- **`audit/*`（§18 审计链上 wire，C1）**：`audit/list` · `audit/verify`——把 §18 的链式哈希审计账本**经 wire 读回**。**此前文档多处写「审计无 wire 导出、§24.1 无 `audit/*`」，M7 起该断言作废。** 两个都是 scope 可达读（越权 1003），本身 audit-silent、不 append 事件（审计通道与事件日志分开）。

**新增事件 kind（27 → 38，共 +11）**：`workflow/unit-output@1`、`plugin/loaded@1`、`plugin/unloaded@1`、`skill/loaded@1`、`skill/unloaded@1`、`skill/invoked@1`、`skill/toggle@1`、`update/check@1`、`update/apply@1`、`update/abort@1`、`update/rollback@1`。SDK `EVENT_KINDS`（`sdk/src/types.ts`）已同步为 38 项。

**L1 默认工具面（对 embedder 直接受影响）**：`harness_tools::registry_for(&cfg)`（未显式关闭时）现含 **`fs.read` / `fs.write` / `fs.list` / `fs.grep` / `verify.run`** 五个；`bash` 仍默认关。`verify.run`（§8.3 自我验证）已从 opt-in **转正为默认面工具**（config 默认 `enabled=true`，但保持 `dangerous=true` + `needs_sandbox=true`，裸调用收窄到 L0=格式）。**命令 argv 来自操作员 `[gate]` 配置而非模型输入，模型只能选 level**——故它是「有界敞口」，非任意命令注入面；`HARNESS_ENABLE_VERIFY=0` / config 可一键关。自带后端 / 流水线若对默认工具集数量有严格断言需同步。

**不变量**：M7 全程守 §8 语义化（0.6.0 → 0.7.0 一次 minor bump 结算），事件 kind 只增不改、`SCHEMA_VERSION` 单调、旧库原地升级可读回。

---

## 变更历史

| 日期 | harness 版本 | 变更 |
|---|---|---|
| 初稿 | 0.1.0（M1） | 首版；L1 嵌入式集成完整覆盖，L2/L3 契约表预留 |
| M2 | 0.2.0 | 存储切到 SQLite 真源、会话 API 转 async；§4 示例重写，§5 补 `assistant/attempt@1` / `compaction/apply@1`，§6 标注能力已在库 / CLI 可用，§8 增加破坏性变更清单，§9 移除已落地条目（`derive_history` 线性限制、token 未计量、压缩未实现、`session/export` 未做） |
| M2 收口 | 0.2.0 | MSRV 校正（依赖树实测）+ CI `msrv` job；新增 §20 投影延迟基准，冷启动全量重放的超标值写进 §9 |
| 依赖升级 | 0.2.0 | `sqlx` 0.8 → 0.9（`libsqlite3-sys` 0.30 → 0.40），清掉 RUSTSEC-2026-0459 并把 `[advisories]` 纳入 CI；MSRV 随之 → 1.94 |
| 许可正文 | 0.2.0 | 补上 `LICENSE-APACHE` / `LICENSE-MIT`（之前只有 `license = "MIT OR Apache-2.0"` 声明，无正文），§2 写明双许可与无 CLA |
| M3 | 0.3.0 | 新增 `harness-security`（凭据加密 / 审批引擎 / 密钥遮蔽）与 `harness-server`（§24 JSON-RPC 2.0 over WebSocket，L2 就绪）；`EventBus` + `HookRegistry` 抽取；工具流水线 `approval` 阶段接通；figment 五层配置层叠（`load_layered`）+ CLI `--profile/--set`；事件新增 `approval/request@1` / `approval/decision@1`；§1/§2/§6/§7/§8/§9/§10 同步至 M3 |
| M4 | 0.4.0 | 新增 `harness-plugin`（§5.3 静态注册宏 + 能力声明/校验，§30 wasmtime 组件宿主 behind `wasm` feature + WIT + 资源上限）与 `harness-orchestration`（§14 子 agent fork/spawn、团队 + Intent/Task、workflow DAG、goal 状态机）；core 新增 ids（Plugin/Workflow/Goal/Checkpoint/Actor）+ 八类编排事件 + `[plugins]/[orchestration]/[intent]` 配置段；CLI 新增 `plugin/agent/team/workflow/goal` 子命令；事件总数 14 → 22；§1/§2/§5/§9/§10 同步至 M4 |
| M5 | 0.5.0 | **接入认证 + 前端形态**：core 新增 `[auth]` 段（`AuthConfig` / `JwtAlg`{Hmac/Ed25519/Rs256}，密钥只存 env 变量名）；`harness-server` 迁 JWT（`POST /auth/token` 自签发 + 握手验签，租户 scope 仅从验签后 claim 派生，`session/list` 按 scope 过滤），`enforce=false` 保留 `--token`/`--insecure` 单租路径；新 crate `harness-mcp`（HTTP/SSE MCP server，手写 JSON-RPC 子集 `initialize`/`tools/list`/`tools/call`，同受 `[auth]` 约束）；发布 `@open-harness/sdk`（顶层 `sdk/`，`HarnessClient` + `fetchToken`）；`ui/` React SPA（Vite，消费 SDK）；`desktop/` Tauri v2 壳（独立 cargo 工程，根 workspace `exclude`）；未新增协议 kind / 错误码（仅拓展认证与传输层）；§1/§6/§7/§9/§10 同步至 M5 |
| M6 PR-1 | 0.5.0（未 bump） | **租户写隔离**：§27 scope 树落为 `ScopeId` 真实 API（`parse`/`segments`/`tenant`/`product`/`leaf`/`depth`/`child`/`parent`/`is_ancestor_of`/`is_descendant_of`/`can_access` + `assert_access`，`Scope = ScopeId` 别名）与 `ScopeError` / `CoreError::ScopeDenied`；`[auth].scope_tree`（默认 `false`）；**scoped-create**：`session/start` 按连接租户建会话，`SessionManager::with_tenancy` + `create_in/open_in/get_in/list_in`（磁盘 `session_meta.scope` 为权威，修复幂等 `ensure_session` 下的绕过），`SessionPersistence::list_sessions_visible` 默认实现；`EventBus::subscribe_scoped(scope, tree)` + MCP SSE 接入；`harness-orchestration` 子会话继承父租户；legacy 握手 `auth.params.scope` 标 deprecated（M7 移除）；**无协议变更**（kind / 错误码 / wire 形式 / 持久化 schema 均未动）、版本未 bump；§4/§6/§7/§9/§10 同步 |
| M6 PR-2 | 0.5.0（未 bump） | **租户边界校验 + 可见性下推**：`AuthConfig::parsed_default_scope()` 新增，`ScopeId::parse` 首次接上五个信任边界（config `default_scope`，含 `harness-server` build 期校验 / 已验签 claim / legacy 自报 scope / wasm 插件 guest 传入（`CapabilityGrant::allows_scope` 本就是精确集合匹配，故此层是纵深防御；manifest 自己声明的 scope 仍未校验）/ MCP default），非法值由静默接受改为拒绝（启动期 `CoreError::Config`，运行期 `UNAUTHORIZED` 1002）；`scope_from_claims` 改返 `Result`；`ServerState` 新增 `pub default_scope`；`SqlitePersistence::list_sessions_visible` 用 `substr`/`length` 覆盖默认内存过滤（不用 `LIKE`/`GLOB`，避开大小写折叠与通配扩权）；新增 `harness-persist/tests/tenancy.rs`（含 SQL 与默认实现等价测试）与 `harness-server` e2e 非法 scope 用例；**无协议变更**（kind / 错误码集合 / wire 形式 / 持久化 schema 均未动）、版本未 bump、`#[deprecated] SessionLog` 有意保留至 0.6.0；§8/§9 同步，架构稿新增 §36 实现状态对账（v0.22） |
| M6 PR-3 | 0.5.0（未 bump） | **协议兑现：事件身份 + DAG 真值 + `checkpoint_wait`**：信封新增 `event_id`（后端铸造）并由 loop 按 §17.1 规则表填 `parent_event_id`；`EventDraft` 取代 append 的 `parent` 形参（**破坏性**），`Session::append_with_parent` 移除；`branch` 读回修复；`Session` 归因槽 + orchestration 使 `task_id` / `intent_version` 有真值；JSONL 导入保留身份；迁移 V2/V3（`SCHEMA_VERSION` 5 → 7）+ `POST_MIGRATIONS` 回填；新 `harness-core::checkpoint` 与 `checkpoint/{set,clear,release}` 三个 RPC（12 → 15）；`agent/pre-checkpoint` 首次真实触发；**1011 首次可达**。本轮未新增 kind / 错误码，但含两处 Rust API 破坏（与 `SessionLog` 移除一并在 0.6.0 结算）；§5/§6/§8/§9/§10 同步，架构稿 v0.23 |
| M6 PR-A | 0.5.0（未 bump） | **checkpoint 消费方最后一公里 + 账实修正**：SDK 新增 `checkpointSet` / `checkpointClear` / `checkpointRelease` 与 `CheckpointStatus` / `ReleaseNext` / `ReleaseNextEcho` 类型，`ApiErrorCode` 落为全表枚举（含 **1011**）；`ui/` 新增 `checkpoint` 状态切片——`session/send` 的 1011 与 `checkpoint/hit@1` 通知共同驱动挂起面板（继续 / 插入指令 / 停止），事件时间线新增 transition 徽标；CLI 新增 `checkpoint {arm,list,clear,release}` 子命令与挂起面板打印（以**事件日志为权威**判定“哪个会话停在哪个门”，故 `--next insert --text` 跳进程时降级为不带文本的推进）；账本修正：§36.2 的 CI 行 / `lib.rs` 行号 / 新增 §21 层叠行 / 表头基线，§36.3 第 3/4 项的失效因果，§36.4 新增可重跑复核命令，本档 §6/§7/§9 同步；**无服务端协议变更**（RPC 仍 15 个、kind 仍 22 个、schema 仍 7），仅消费面与文档；版本未 bump |
| M6 PR-B | 0.5.0（未 bump） | **§18 可观测性三层**：新增第 13 个 crate `harness-telemetry`（`TelemetryPipeline::from_config` + `[telemetry]` 七字段（见架构稿 §29）；**默认 exporter 为 `none`**，只有 `otlp_endpoint` 存在才起 OTLP HTTP）；span 词表 `rpc → turn → step → tool` + `llm.request` / `compaction` / `approval` / `subagent.spawn` 与 12 个集中定义的 instrument 名；12 个指标均有真生产者（`record_event` 折叠 + 三个宿主）并被测试覆盖；core 侧只靠 `observability::UsageSink` trait 导出 token 数（`harness-core` 仍**零 OTel 依赖**）；审计落 `harness-persist`（迁移 **V8** `audit` 表 + `audit_no_update` / `audit_no_delete` 触发器 + 按 scope 分链的 SHA-256 链式哈希 + `verify_chain`），三个前门（server / MCP / CLI）均写；**无新增 RPC 方法（仍 15）与事件 kind（仍 22）**，`SCHEMA_VERSION` 7 → **8**（旧库原地升级、链从 genesis 重建）；审计**仍无 wire 导出**（§24.1 无 `audit/*`），消费者读链只能走宿主内调用；版本未 bump |
| M6 PR-C | 0.5.0（未 bump） | **§17.2 两类事件 + §17.4 payload 重放链**：新增 `system/message@1`（`{message_id, content, reason}`，`reason` = `tool_result / prompt_segment / policy`）与 `session/end-seed@1`（`{seed_ref}`，`SeedRef = {last_seq, reason: exported / closed, context_hash?}`），kind **22 → 24**；两个新 kind 均有真生产者（压缩提示 / step 预算截断 / 崩溃恢复；`Session::close` 与 `session/export`）。**消费方可观察的三处行为变化**：（一）派生历史可能出现 `Role::System` 轮；（二）`session/export` 的 JSONL 末尾多一帧 `reason=exported` 的 seed（只封文件、不关会话），导入会丢弃它并计 `ImportReport.sealed`；（三）导入改走新的 `harness-core::event::migrate` 链（`@0 → @1` 为真实可读路径，`@1 → @2` 声明而未发布），`ImportReport` 新增 `migrated` / `sealed`，且「帧完好但版本不可读」由静默截断改为硬错误。SDK 侧 `EventKind` 改为由导出的 `EVENT_KINDS`（24 项 `as const`）派生。**无新增 RPC 方法（仍 15）**、错误码集合不变、`SCHEMA_VERSION` 仍 **8**（本轮只动 payload 层，不动 DDL）、版本未 bump；§5/§9 与架构稿 §17.2/§17.4/§36 同步 |
| M6 清账 PR-D | 0.5.0（未 bump） | **§32 归因索引**：新模块 `harness-core::attribution`（`ChangeBlock` / `LineRange` / `ChangeId` / `AttributionIndex` 的行级倒排 + `supersedes` 漂移链 + `AttributionStore` trait，**不建 `harness-attribution` crate**）；新事件 `file/change@1`（kind **24 → 25**）且只有一个生产者——§23 `post_process` 阶段用 `similar`（新依赖）算差异，所有写入都从 `ToolRecord.changes` / `InvokeOutcome.changes` 上报（**两处 ❗ Rust API 破坏**：两个 pub 结构体多了一个字段）；落盘迁移 **V9** `change_blocks` + **V10** `attribution_checkpoint`（`SCHEMA_VERSION` **8 → 10**）与 `impl AttributionStore for SqliteAttributionStore`；`attribution/{lookup,history}` 两个 RPC（已注册 **15 → 17**）+ **1012 首次可达**（措辞只有一个出口，lookup 报错而 history 回 `count: 0`）+ 跳租户 1003；§15.2 步 3 真接上：`SessionManager::open_in` 重开已存在会话时从水位之后重建索引（失败只 `WARN`）；新增 `[attribution]` 四字段配置；SDK `attributionLookup/History` + 类型与 `rangeIsEmpty/rangeCovers`（包装方法 **17 : 17**），UI 工具结果面板加「这行是谁改的」跳转与 1012 展示；§20 两项预算（lookup < 5 ms / 冷重建 < 3 s，10⁵ 块）进 CI `perf` job；§19 两条契约（归因跳转 / 索引重建）已交付；§5/§6/§7/§8/§9/§10 与架构稿 §7/§17.3/§19/§20/§24/§29/§32/§36 同步 |
| M6 清账 PR-E | 0.5.0（未 bump） | **§33 门禁运行器**：新模块 `harness-core::gate`（`GateLevel` / `GateKind` / `VerificationStatus` / `TestFailure` / `CommandSpec` / `PlannedRun` / `TaskDependency` / `VerificationRun` / `GateOutcome` / `trait GateRunner` / `trait GateStore` / `GateLedger` / `GateRecorder` / `run_batch` / `GateReport`，**不建 `harness-gate` crate**）；执行器 `harness-tools::ShellGateRunner` **复用工具流水线的同一个 `Arc<dyn Sandbox>`**（不新造执行路径），默认两条命令与 `.github/workflows/ci.yml` 头两步逐字节相同——§33「门禁 = CI 微化」的字面兑现；新事件 `gate/result@1`（kind **25 → 26**，八字段，不带 `command` / `session_id`，**只有一个生产者：`Session::run_gate`**）；落盘迁移 **V11** `verification_runs`（`SCHEMA_VERSION` **10 → 11**）+ 两个索引 + `impl GateStore for SqliteGateStore`；`gate/{run,status,list}` 三个 RPC（已注册 **17 → 20**）+ **1009 首次可达**（措辞只有一个出口：`GateLedger::require_can_start`，写侧与读侧引同一句；**1009 是对一个 task 的裁决而不是失败**）+ 跳租户 1003；编排 DAG 阻塞在 `harness-orchestration` 的 `set_state(→running)`，失败按 `failure_generates_regression` 喂回一条 `regression_of` 指向原事件的回归 run；新增 `[gate]` 七字段配置；SDK `gateRun/Status/List` + 12 个类型 + `runIsOpen()`（包装方法 **20 : 20**），UI 新增 `gate` 切片与任务面板门禁状态条（五态不塌缩、`blocked` 直引 core 整句）+ 时间线 gate-badge；§20 两项预算（`gate_l0_under_100ms` / `gate_l1_startup_under_5s`）进 CI `perf` job；§19 契约 `gate_dependency_contract` 已交付；**两处 ❗ Rust API 破坏**（`EventPayload` 第 26 臂、`CoreError` 两新变体），而 `SessionPersistence::gate_store()` 带默认实现所以旧实现不用改；**仍 `[spec]` 的一条**：§33 的「L2 失败升级 §13 审批」无产生点；§5/§6/§7/§8/§9 与架构稿 §17.3/§19/§20/§24/§26/§29/§33/§36 同步 |
| M6 清账 PR-F | 0.5.0（未 bump） | **§34 重放 + §15.3 快照**：新模块 `harness-core::replay`（`ReplayId` / `ReplayStatus` / `ReplayRecord` / `BranchDiff` / `SnapshotState` / `trait SnapshotStore`（`save/load_at/load_latest/gc_before/keep_last`）/ `trait ReplayStore` / `ReplayEngine::{replay,diff,status,promote}`，**不建 `harness-replay` crate**）；新事件 `session/branch_promoted@1`（kind **26 → 27**，七字段，v0.15 草图五字段全作废，**只有一个生产者：`ReplayEngine::promote`**）；§15.1 预留的 `replay_snapshots` 表**本轮真正写入**（checksum 不符的行读时删除，torn row 不重现）+ V12 `replays`（`SCHEMA_VERSION` **11 → 12**）+ `impl SnapshotStore/ReplayStore for Sqlite*`；`replay/{start,status,diff,promote}` 四个 RPC（已注册 **20 → 24**）+ **1010 首次可达**（唯一措辞出口 `Session::ensure_writable`）+ 跳租户 1003；`Session::for_branch(branch, fork_seq, readonly)` / `visible_events()` / `promoted_branches()` / `branch_events()` 使 `derive_history` / `session/export` 按句柄绑定分支过滤（修了一个真 bug：`session/export` 旧走 `read_all()` 混主干与分支，现走 `visible_events()`）；新增 `[replay]` 四字段配置；SDK `replayStart/Status/Diff/Promote` + 9 个类型 + `branchIsReadonly()`（包装方法 **24 : 24**），UI 新分支对照视图（双轨迹 + promote）；§19 六条契约全部 `[code]`（补上最后两条：分支对照 / 快照一致性）、§20 重放与快照三项 benchmark 转 `[code]`（replay start 20.65 ms 首事件 / 50.41 ms 整次、diff 283.89 ms、snapshot_save 26.05 ms）；**两处 ❗ Rust API 破坏**（`EventPayload` 第 27 臂、`CoreError` 两新变体 `Replay`/`ReplayReadonly`），而 `SessionPersistence::replay_store()`/`snapshot_store()` 带默认实现所以旧实现不用改；§5/§6/§7/§8/§9 与架构稿 §15.2/§15.3/§17.3/§19/§20/§24/§26/§29/§31/§34/§36 同步 |
| M7 | 0.7.0 | **OTA 自更新 + 技能子系统 + 审计上 wire + `verify.run` 转正**：新增三组 RPC——`update/*`（A5：`check`/`apply`/`rollback`/`status`，§11）、`skill/*`（B4：`list`/`get`/`toggle`/`install`/`uninstall`，§11）、`audit/*`（C1：`list`/`verify`，把 §18 审计账本首次经 wire 读回，推翻前文「无 `audit/*`」断言）；已注册 RPC **31 → 42**；错误码 **1001–1012 → 1001–1015**（+1013 `UPDATE_UNAVAILABLE`、+1014 `SKILL_NOT_FOUND`、+1015 `SKILL_DENIED`）；事件 kind **27 → 38**（+`workflow/unit-output@1`、`plugin/loaded·unloaded@1`、`skill/loaded·unloaded·invoked·toggle@1`、`update/check·apply·abort·rollback@1`）；`SCHEMA_VERSION` **12 → 14**（V13 `update_manifests`、V14 `skills`，旧库原地升级）；L1 默认工具面新增 `fs.grep` 且 `verify.run` 由 opt-in 转正为默认面（仍 `dangerous`+`sandbox`、裸调用收窄 L0、argv 来自操作员 `[gate]`）；SDK `@open-harness/sdk` `0.7.0` 包装方法 **→ 42**（`update*`/`skill*`/`audit*`）、`EVENT_KINDS` 38 项；M8 认知层（planner 默认 off、`verify.run` 自我验证）见 `docs/cognitive-layer-findings.md` 与 `docs/harness-减法路线图与现状困境.md`；§1/§4/§6/§9/§11 同步 |
