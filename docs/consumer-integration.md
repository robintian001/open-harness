# 外部消费者集成指南（Harness M2）

> 面向对象：任何以独立代码库形态依赖 `open-harness` 的产品工程（架构文档 §31 举了一个消费者示例；本文保持产品中立，措辞遵循 §35.2）。
>
> 对应 harness 版本：`0.2.0`（milestone **M2**）。协议设计基线：架构文档 v0.17。

---

## 1. 依赖形态（§35.4 三层次）

| 层次 | 通道 | 当前状态（M2） |
|---|---|---|
| L1 · 嵌入式库 | 消费者 `Cargo.toml` 直接依赖本仓库 crate，同进程调用 | **已就绪** |
| L2 · 本地服务 | `harness-server` 起 axum + JSON-RPC 2.0 over WebSocket，SDK 走 §24 方法 | 计划 M3 |
| L3 · 运行时宿主 | Bundle / Profile / OTA（§10.1、§11） | 计划 M4+ |

M2 期间 L1 仍是唯一可用形态（多会话并发 / 持久化 / 流式 / 工具 / 计量均已就绪）；M2 起会话真源是 SQLite（WAL），JSONL 仅作导出格式（§7）。L2 / L3 的对外契约本文 §5 / §6 已提前列出，消费者可据此预埋适配层，但**不要**在生产代码里假设其可用。

**选型对齐**（与架构文档 §26 一致）：tokio 1.x · sqlx 0.9（仅 SQLite，default-features off） · reqwest 0.12（rustls） · thiserror 2.x · async-trait 0.1 · tracing 0.1 · figment 0.10（保留依赖但未接入） · rustls（不用 openssl）。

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
harness-core    = { version = "0.2", default-features = false }
harness-llm     = { version = "0.2", features = ["openai"] }
harness-tools   = { version = "0.2" }
harness-persist = { version = "0.2" }
harness-sandbox = { version = "0.2" }
harness-context = { version = "0.2" }
```

或按 crate 引用：

```toml
[dependencies]
harness-core    = "0.2"
harness-llm     = { version = "0.2", default-features = false }
harness-tools   = "0.2"
harness-persist = "0.2"
harness-sandbox = "0.2"
harness-context = "0.2"
```

实现 crate（`harness-tools` / `harness-persist` / `harness-sandbox` / `harness-context`）只依赖 `harness-core`，彼此之间没有依赖；`harness-core` 也不会反向依赖任何实现 crate。因此消费者可以只换持久化后端、只换沙箱后端，或自带 `SessionPersistence` / `Sandbox` / `Compaction` 实现。

**Feature 语义**

| crate | feature | 默认 | 说明 |
|---|---|---|---|
| `harness-llm` | `openai` | on | 打开则拉入 `reqwest`；关掉只保留 `MockAdapter`，适合纯离线测试 |
| `harness-context` | `tiktoken` | off | 打开则提供 `TiktokenEstimator`（真实 BPE 计数）；默认用字符比例估算 |

**约定**

- 版本号区间用语义化（`^0.2` 隐含 `>=0.2.0, <0.3.0`）；`0.x` 阶段的破坏性变更走 minor 号（M2 的 `SessionLog → Session`、`append` 变 async 即走此规则，见 §8）。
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
| `HarnessConfig::load()` | defaults + `HARNESS_*` env 覆盖（§21 完整 profile 层叠留 M3） |
| `SessionManager::{new, open, list, get, cancel, recover, export_jsonl}` | 会话生命周期；进程内缓存 `Arc<Session>` |
| `Session::{open, append, read_all, derive_history, subscribe, try_begin_turn, record_usage}` | 追加（seq/ts 由后端事务分配）+ 投影派生 + 事件广播 + BUSY 闸 |
| `SessionPersistence`（trait） | 自带后端的桥接口；`SqlitePersistence` / `InMemoryPersistence` 已提供 |
| `AgentLoop::{new, run_turn, start_turn, with_estimator, with_context, with_compaction, with_retry, with_system_prompt, with_max_steps}` | 三层状态机 + §12 预算 + §7-2 重试/取消 |
| `TurnOutcome::{events, status, steps, final_text, usage}` | 一轮的结果 |
| `LlmAdapter::chat_stream(ChatRequest) -> ChunkStream` | 事件流式协议；`ChatChunk::Usage` 会被累加进 `usage` |
| `ToolInvoker::{tool_specs, has_tool, invoke}` | 消费者自定义工具后端的桥接口 |
| `harness_tools::RegistryInvoker::from_config(cfg, registry, sandbox)` | 现成桥实现；默认 registry 含 `fs.read` / `fs.write` / `fs.list` |
| `harness_sandbox::build(&SandboxConfig, workspace)` | `auto` 探测 bwrap，不可用则回退 local |
| `harness_context::ContextWiring::for_config(cfg)` | 一次性构造 estimator / spill / compaction 三件套 |

**扩展工具**：实现 `harness_tools::Tool` trait（`schema() -> ToolSchema` + `async run(ctx, args)`），用 `ToolRegistry::register(Arc<dyn Tool>)` 注入即可。`ctx.workspace_root` 与 `ctx.sandbox` 由流水线注入；`dangerous = true` 的工具必须走 `ctx.sandbox`，缺沙箱时直接失败而不是裸跑。

**自定义 LLM 后端**：`impl harness_core::llm::LlmAdapter for MyAdapter`，无需 fork `harness-llm`。

**自定义持久化 / 压缩**：`impl SessionPersistence`（后端）或 `impl Compaction`（折叠策略），两者都由 core 定义，实现 crate 只是默认值。

---

## 5. 事件信封与消费方轨迹映射

M2 落定的事件 schema（§17.1 信封 + §17.2 会话事件 + §17.3 压缩事件）：

```rust
pub struct SessionEvent {
    pub seq: u64,
    pub ts: i64,
    pub session_id: SessionId,
    pub scope: ScopeId,
    pub parent_event_id: Option<EventId>,   // `append_with_parent` 可写；loop 目前不写
    pub branch: BranchId,                    // 恒为 BranchId::main()
    pub task_id: Option<TaskId>,             // 子 agent 编排（M4）前恒 None
    pub intent_version: Option<IntentVersionRef>, // Intent 系统（M6）前恒 None
    #[serde(flatten)]
    pub payload: EventPayload,
}
```

**已支持的 payload kind**（12 类）：

```
turn/start@1        turn/end@1
step/start@1        step/end@1
user/message@1      assistant/message@1
assistant/attempt@1 tool/call@1
tool/result@1       request/header@1
request/context@1   compaction/apply@1
```

`assistant/attempt@1` 在重试 / 不可重试失败 / 取消三种时机发出；`compaction/apply@1` 只在历史超窗口预算时发出，默认 `window_tokens = 128_000` 下 mock 场景不会触发，因此消费者的金标准测试不必断言它们。

**尚未填充的字段**（消费者代码可安全读取，只是恒 `None` / 恒 `main`）：`parent_event_id / task_id / intent_version`。`parent_event_id` 的写入能力已在 `Session::append_with_parent` 就绪，只是 loop 还不需要 DAG；`task_id / intent_version` 分别在 §31.3-① / §31.3-⑤ 里程碑填充。

**编码**：真源是 SQLite（`events` 表，主键 `(session_id, seq)`，WAL）。JSONL 降级为导出 / 导入编解码：每行 `[u32 be len][u32 be crc32][json][0x0A]`，半写 / CRC 不符 → 截断到最后一个完整帧后再入库（§15）。消费方 UI 若要展示，读 `Session::read_all()` / `Session::subscribe()`，或 `harness_persist::{import_jsonl_file, decode_repair}`。

---

## 6. RPC 方法清单（§24）——里程碑映射

M2 期间仍**无 JSON-RPC 服务**（L2 未落地）；下表供消费者预算前端 / 服务侧适配层。注意“未实现”仅指 RPC 通道——列中的能力已在库 / CLI 层可用（如 `session/list`、`session/cancel`、`session/export`、`event/subscribe` 对应 `Session::subscribe`、`tools/list`）。

| 组 | 方法 | M2 | 计划里程碑 |
|---|---|---|---|
| Session | `session/start` `session/get` `session/list` `session/send` `session/cancel` `session/export` | 未实现 | M3 |
| Event | `event/subscribe` | 未实现 | M3 |
| Tool | `tools/list` `tools/call` | 未实现 | M3 |
| Approval | `approval/respond` | 未实现 | M4（§13 完整版） |
| Update | `update/status` `update/trigger` `update/rollback` | 未实现 | M5（§11 OTA） |
| Admin | `health/ping` `config/get` | 未实现 | M3 |
| Intent | `intent/create` `intent/get` `intent/list` `intent/update` | 类型已在 §14 定义；RPC 未实现 | M6（§31.3-⑤） |
| Task | `task/list` `task/get` `task/state/set` | 类型已在 §14 定义；RPC 未实现 | M6 |
| Attribution | `attribution/lookup` `attribution/history` | 未实现 | M7（§32） |
| Gate | `gate/run` `gate/status` `gate/list` | 未实现 | M7（§33） |
| Replay | `replay/start` `replay/status` `replay/diff` `replay/promote` | 未实现 | M8（§34） |
| Checkpoint | `checkpoint/set` `checkpoint/clear` `checkpoint/release` | 未实现 | M6 |

错误码 `1001–1012`（§24.2）已在 `harness_core::error::codes` 全部声明（含 M2 用上的 `BUSY=1007`、`REPLAY_READONLY=1010`）；M3 起 RPC 层直接复用。

---

## 7. SDK 计划签名（§26）

TS SDK（`@open-harness/sdk`）与 RPC 同步发布，规划 M3。**M2 仍无 SDK 可用**。消费者若需要 TypeScript 侧对接，暂时只能通过自有 HTTP 网关 + `session export` 导出的 JSONL 帧。§26 完整方法清单参考架构文档；本仓库不重复。

---

## 8. 版本策略与兼容矩阵（§35.3）

- 语义化版本：`MAJOR.MINOR.PATCH`，`0.x` 阶段破坏性变更走 minor 递增。
- 事件 payload `kind@n` 独立版本化；升级规则：**同 kind 号内保持向后兼容**，破坏性字段变更走 `kind@(n+1)`，同时至少保留一个 minor 周期的双写窗口。
- 消费者在 `Cargo.toml` 里声明 `harness-core = "^0.2"`；harness 侧 CI 会跑 `cargo check --locked` 保证同 minor 区间内不出现编译破坏。
- `harness-cli` 二进制对外接口（子命令 / flag）视同 API，破坏性变更走 minor。

**`0.1.0 → 0.2.0`（M2）的破坏性变更清单**

| 变更 | M1 形态 | M2 形态 | 迁移动作 |
|---|---|---|---|
| 会话类型 | `SessionLog`（`Mutex<File>` 追加 JSONL） | `Session`（绑定 `Arc<dyn SessionPersistence>`） | `#[deprecated] pub use Session as SessionLog` 过渡别名仍在，M3 移除 |
| 追加事件 | `fn append(&self, …) -> Result<()>`（同步） | `async fn append(…)`，seq / ts 由后端事务分配 | 调用点加 `.await`；删除自维护的序号计数器 |
| 会话管理 | `SessionManager::new(&dir)` | `SessionManager::new(Arc<dyn SessionPersistence>)` | 先 `SqlitePersistence::open(path).await` 再构造 |
| 存储真源 | `sessions/*.jsonl` 逐文件 | SQLite（WAL）单文件，JSONL 降级为导出 / 导入编解码 | 不要再拼 `*.jsonl` 路径，改用 `SessionManager::export_jsonl` / `harness_persist::import_jsonl_file` |
| 历史派生 | 每次全量重放 | 投影缓存优先（`session_projection` 表 + 水位校验） | 只读 API 不变；自建缓存可以删掉 |
| 并发约束 | 无（单进程单会话假设） | 每会话同时只允许一个 turn | 处理 `CoreError::Busy`（RPC 1007） |

新增 crate（`harness-persist` / `harness-sandbox` / `harness-context`）都是可选依赖，只换其中一个不会牵动其它 crate 的 API。事件 kind 集合只增不改：`@1` 后缀字段在 M2 保持向后兼容，新增 `assistant/attempt@1`、`compaction/apply@1` 两类。

---

## 9. 当前 M2 已知未收口项（供消费者预留）

| 项 | 状态 | 影响 |
|---|---|---|
| 投影性能 | 缓存路径达标（release 下 1 万事件 warm derive ≈ 13–21 ms，§20 门 100 ms）；**冷启动全量重放 ≈ 218 ms** 仍高于 §20 | 进程首次 `derive_history` 会走冷路径；消费者若想避开，自己保持 `session_projection` 不被 invalidate（或等 M8 的快照机制） |
| `derive_history` 分支选择 | 仅线性主分支，`branch` 恒 `main` | 多分支重放（§34）落地前，消费者不要按 branch 过滤事件 |
| 事件 `parent_event_id` | 写入通道已在 `Session::append_with_parent` 就绪，loop 仍不写 | 轨迹 DAG 视图在 §31.3-① 落地后才有意义 |
| Scope 树（§16） | M2 恒 `local/default`，仅作为列存进 `events` / `session_meta` | 多租户鉴权走消费者自己那一层 |
| 工具审批（§13） | 流水线保留 `PipelineStage::Approval` 位但不使能 | 危险工具目前靠默认关闭 + 沙箱兜底，消费者不要把它当审批 |
| 压缩策略 | 只有 `BasicCompaction`（无 LLM、确定性折叠早期消息） | 需要语义摘要的消费者自带 `impl Compaction`；`ToolResultPrune` / `ImageOffload` 仅占枚举位 |
| JSON-RPC 服务（§24） | 未落地（M3） | 能力已在库 / CLI 层可用，但没有跨进程通道 |
| `replay_snapshots` 表 | 仅建表（§15.1 预留） | M2 不写入，消费者不要依赖其内容 |
| Profile 层叠 / figment（§21） | 未接入 | 配置仍是 defaults + `HARNESS_*` env 覆盖，无 TOML 层叠 |

---

## 10. 参考位置

- 架构文档：[`harness-rust-architecture.md`](./harness-rust-architecture.md) v0.17
  - §3 crate 布局 · §14 数据结构 · §17 事件 · §22 Agent Loop · §24 RPC · §26 SDK · §29 配置 · §35 代码库边界
- 源码入口：
  - 事件模型 [`crates/harness-core/src/event/mod.rs`](../crates/harness-core/src/event/mod.rs)
  - 会话（投影 + BUSY 闸 + 广播）[`crates/harness-core/src/session/mod.rs`](../crates/harness-core/src/session/mod.rs)
  - Agent Loop [`crates/harness-core/src/loop_engine.rs`](../crates/harness-core/src/loop_engine.rs)
  - LLM 契约 [`crates/harness-core/src/llm.rs`](../crates/harness-core/src/llm.rs)
  - 持久化契约 [`crates/harness-core/src/persist.rs`](../crates/harness-core/src/persist.rs) → SQLite 实现 [`crates/harness-persist/src/sqlite.rs`](../crates/harness-persist/src/sqlite.rs)、JSONL 编解码 [`crates/harness-persist/src/jsonl.rs`](../crates/harness-persist/src/jsonl.rs)
  - 上下文契约（estimator / budget / compaction）[`crates/harness-core/src/context.rs`](../crates/harness-core/src/context.rs) → 实现 [`crates/harness-context/src/compaction.rs`](../crates/harness-context/src/compaction.rs)、[`crates/harness-context/src/spill.rs`](../crates/harness-context/src/spill.rs)
  - 沙箱契约 [`crates/harness-sandbox/src/lib.rs`](../crates/harness-sandbox/src/lib.rs) → [`local.rs`](../crates/harness-sandbox/src/local.rs) / [`bwrap.rs`](../crates/harness-sandbox/src/bwrap.rs)
  - 工具流水线 [`crates/harness-tools/src/pipeline.rs`](../crates/harness-tools/src/pipeline.rs)、工具桥 [`crates/harness-tools/src/invoker.rs`](../crates/harness-tools/src/invoker.rs)
- 端到端示例：[`crates/harness-cli/tests/e2e.rs`](../crates/harness-cli/tests/e2e.rs) 的 `golden_mock_chat_emits_expected_event_sequence`（SQLite 落盘 + 重新打开读回）与 `cli_exported_file_imports_back_event_for_event`（导出帧再导入）；§20 投影延迟基准在 [`crates/harness-persist/tests/projection.rs`](../crates/harness-persist/tests/projection.rs)

---

## 变更历史

| 日期 | harness 版本 | 变更 |
|---|---|---|
| 初稿 | 0.1.0（M1） | 首版；L1 嵌入式集成完整覆盖，L2/L3 契约表预留 |
| M2 | 0.2.0 | 存储切到 SQLite 真源、会话 API 转 async；§4 示例重写，§5 补 `assistant/attempt@1` / `compaction/apply@1`，§6 标注能力已在库 / CLI 可用，§8 增加破坏性变更清单，§9 移除已落地条目（`derive_history` 线性限制、token 未计量、压缩未实现、`session/export` 未做） |
| M2 收口 | 0.2.0 | MSRV 校正（依赖树实测）+ CI `msrv` job；新增 §20 投影延迟基准，冷启动全量重放的超标值写进 §9 |
| 依赖升级 | 0.2.0 | `sqlx` 0.8 → 0.9（`libsqlite3-sys` 0.30 → 0.40），清掉 RUSTSEC-2026-0459 并把 `[advisories]` 纳入 CI；MSRV 随之 → 1.94 |
| 许可正文 | 0.2.0 | 补上 `LICENSE-APACHE` / `LICENSE-MIT`（之前只有 `license = "MIT OR Apache-2.0"` 声明，无正文），§2 写明双许可与无 CLA |
