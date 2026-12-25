# 外部消费者集成指南（Harness M5）

> 面向对象：任何以独立代码库形态依赖 `open-harness` 的产品工程（架构文档 §31 举了一个消费者示例；本文保持产品中立，措辞遵循 §35.2）。
>
> 对应 harness 版本：`0.5.0`（milestone **M5**）。协议设计基线：架构文档 v0.20。

---

## 1. 依赖形态（§35.4 三层次）

| 层次 | 通道 | 当前状态（M5） |
|---|---|---|
| L1 · 嵌入式库 | 消费者 `Cargo.toml` 直接依赖本仓库 crate，同进程调用 | **已就绪**（M4 起含 `harness-plugin` 插件宿主 + `harness-orchestration` 多 agent 编排） |
| L2 · 本地服务 | `harness-server` 起 axum + JSON-RPC 2.0 over WebSocket，SDK 走 §24 方法 | **已就绪 + M5 接入认证**（`[auth]` JWT 签发/验签、claim 派生租户 scope；新增 `harness-mcp` HTTP/SSE MCP server、`@open-harness/sdk` TS 包、React Web UI + Tauri 桌面壳） |
| L3 · 运行时宿主 | Bundle / Profile / OTA（§10.1、§11） | 部分（M4 已落 §5.3 静态插件宿主 + §30 wasmtime 组件宿主 behind `wasm` feature + §14 编排；Bundle 打包 / OTA 仍计划后续） |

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
```

L2 通道由 `harness-server`（`harness-core` / `harness-llm` / `harness-tools` / `harness-persist` / `harness-sandbox` / `harness-context` / `harness-security` 之上的薄层）提供，消费者通过 `harness-server` 二进制（`--host/--port/--profile/--token`，无 token 时需显式 `--insecure`）以进程外方式接入，无需把它当库依赖。

实现 crate（`harness-tools` / `harness-persist` / `harness-sandbox` / `harness-context`）只依赖 `harness-core`，彼此之间没有依赖；`harness-core` 也不会反向依赖任何实现 crate。因此消费者可以只换持久化后端、只换沙箱后端，或自带 `SessionPersistence` / `Sandbox` / `Compaction` 实现。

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

**已支持的 payload kind**（22 类，M4 新增末四行八类编排事件）：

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
```

`assistant/attempt@1` 在重试 / 不可重试失败 / 取消三种时机发出；`compaction/apply@1` 只在历史超窗口预算时发出，默认 `window_tokens = 128_000` 下 mock 场景不会触发，因此消费者的金标准测试不必断言它们。

**尚未填充的字段**（消费者代码可安全读取，只是恒 `None` / 恒 `main`）：`parent_event_id / task_id / intent_version`。`parent_event_id` 的写入能力已在 `Session::append_with_parent` 就绪，只是 loop 还不需要 DAG；会话信封上的 `task_id / intent_version` 列分别在 §31.3-① / §31.3-⑤ 里程碑填充。M4 的 `harness-orchestration` 已在 **事件 payload**（`task/state@1` / `intent/version@1`）层面携带 `TaskId` / `IntentId`，但不回写会话信封的 `task_id` 列——那属于 §31.3 的 server RPC（M6）。

**编码**：真源是 SQLite（`events` 表，主键 `(session_id, seq)`，WAL）。JSONL 降级为导出 / 导入编解码：每行 `[u32 be len][u32 be crc32][json][0x0A]`，半写 / CRC 不符 → 截断到最后一个完整帧后再入库（§15）。消费方 UI 若要展示，读 `Session::read_all()` / `Session::subscribe()`，或 `harness_persist::{import_jsonl_file, decode_repair}`。

---

## 6. RPC 方法清单（§24）——里程碑映射

M3 起 `harness-server` 落地 L2 通道（JSON-RPC 2.0 over WebSocket），下表标 **已实现（M3）** 的方法可直接对接；其余组仍按计划里程碑预留。错误码复用 `harness_core::error::codes`（含 `UNAUTHORIZED` / `SCOPE_DENIED` / `APPROVAL_REQUIRED=1004` 等）。

> **M5 接入认证（§24.3、§16）**：新增 HTTP `POST /auth/token`（body `{subject, scope?}` → `{access_token, token_type:"Bearer", expires_in}`）由 server 自签发 JWT；`[auth].enforce=true` 时 `/ws` 与 `harness-mcp` 均要求携带 Bearer（握手 `auth` 帧或 `Authorization` 头），**连接租户 scope 仅从验签后的 claim 派生**（`scope`→`sub`→`default_scope`），不再采信客户端自报。`enforce=false` 保持 M3 的 `--token` 共享令牌 / `--insecure` 单租路径不变。kind / 错误码集合只增不改（M5 未新增协议 kind，仅拓展传输与认证层）。

| 组 | 方法 | M3 | 计划里程碑 |
|---|---|---|---|
| Session | `session/start` `session/get` `session/list` `session/send` `session/cancel` `session/export` | **已实现** | — |
| Event | `event/subscribe` | **已实现** | — |
| Tool | `tools/list` `tools/call` | **已实现** | — |
| Approval | `approval/respond` | **已实现**（策略引擎 + pending resolve） | M4（§13 更完整规则 UI） |
| Admin | `health/ping` `config/get`（脱敏） | **已实现** | — |
| Update | `update/status` `update/trigger` `update/rollback` | 未实现 | M5（§11 OTA） |
| Intent | `intent/create` `intent/get` `intent/list` `intent/update` | 类型已在 §14 定义；RPC 未实现 | M6（§31.3-⑤） |
| Task | `task/list` `task/get` `task/state/set` | 类型已在 §14 定义；RPC 未实现 | M6 |
| Attribution | `attribution/lookup` `attribution/history` | 未实现 | M7（§32） |
| Gate | `gate/run` `gate/status` `gate/list` | 未实现 | M7（§33） |
| Replay | `replay/start` `replay/status` `replay/diff` `replay/promote` | 未实现 | M8（§34） |
| Checkpoint | `checkpoint/set` `checkpoint/clear` `checkpoint/release` | 未实现 | M6 |

错误码 `1001–1012`（§24.2）已在 `harness_core::error::codes` 全部声明（含 `BUSY=1007`、`APPROVAL_REQUIRED=1004`、`REPLAY_READONLY=1010`）；M3 的 RPC 层直接复用。

---

## 7. SDK 计划签名（§26）

M3 已落地 JSON-RPC 2.0 over WebSocket 的 **Rust 服务端**（`harness-server` 二进制：`harness-server [--host] [--port] [--profile] [--token|--insecure]`），消费者可直接用任意 WebSocket 客户端按 §24 方法对接。**M5 起封装好的 TS SDK 包 `@open-harness/sdk` 已发布**（仓库顶层 `sdk/`，独立 npm 包、不进 cargo workspace）：`HarnessClient` 镜像上表方法（`sessionStart/get/list/send/cancel/export`、`eventSubscribe`、`toolsList/call`、`approvalRespond`、`healthPing`、`configGet`）+ `authenticate(token)` 握手，另提供 `fetchToken(baseUrl, {subject, scope})` 辅手获取 JWT；事件帧对齐 §17 的 22 类 kind。同一 SDK 被 `ui/`（React Web SPA）与 `desktop/`（Tauri v2 壳）共用。`harness-mcp` 另提供 MCP（JSON-RPC over HTTP + SSE）对外接入，最小子集 `initialize` / `tools/list` / `tools/call`，同样受 `[auth]` JWT 租户约束（手写帧实现，风格对齐 `harness-server/src/rpc.rs`；官方 `rmcp` 作为备选未引入）。**注意审批门（§13）**：`tools/call` 走的是与 WebSocket 完全相同的 §23 工具流水线，`[security].approval` 默认 `require_confirm`，而被门控的工具在 MCP 最小子集里没有 `approval/respond` 回通道——调用会挂到 `approval_timeout_secs`（缺省 300s）后按超时→Deny 收口。要让 MCP 客户端直接跑通门控工具，需把 `[security].approval` 设为 `auto_allow`（或等后续把审批通道桥接进 MCP）。§26 完整方法签名参考架构文档；本仓库不重复。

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

---

## 9. 当前 M5 已知未收口项（供消费者预留）

| 项 | 状态 | 影响 |
|---|---|---|
| 投影性能 | 缓存路径达标（release 下 1 万事件 warm derive ≈ 13–21 ms，§20 门 100 ms）；**冷启动全量重放 ≈ 218 ms** 仍高于 §20 | 进程首次 `derive_history` 会走冷路径；消费者若想避开，自己保持 `session_projection` 不被 invalidate（或等 M8 的快照机制） |
| `derive_history` 分支选择 | 仅线性主分支，`branch` 恒 `main` | 多分支重放（§34）落地前，消费者不要按 branch 过滤事件 |
| 事件 `parent_event_id` | 写入通道已在 `Session::append_with_parent` 就绪，loop 仍不写 | 轨迹 DAG 视图在 §31.3-① 落地后才有意义 |
| Scope 树（§16） | **M5 起步**：连接租户 scope 改由验签后的 JWT claim 派生（不再采信客户端自报）；`session/list` 按 scope 过滤，`session/get/send/...` 沿用 `require_scope` 读隔离；manager 打开的会话仍恒为默认 scope | 完整 scope 树 + scoped-create（manager 感知租户）+ 多级鉴权（§16）在 M6 落地；M5 不改变“manager 非 scope 感知”导致的写隔离边界 |
| 工具审批（§13） | **M3 已使能**：流水线 `PipelineStage::Approval` 接通 `ApprovalEngine`，支持 `AutoAllow` / `RequireConfirm` / `Deny` + 超时 | 更细粒度的 per-rule 审批集（glob 模式 + 分工具 timeout）UI 留后续 |
| 压缩策略 | 只有 `BasicCompaction`（无 LLM、确定性折叠早期消息） | 需要语义摘要的消费者自带 `impl Compaction`；`ToolResultPrune` / `ImageOffload` 仅占枚举位 |
| TS SDK（§26） | **M5 已发布**：`@open-harness/sdk`（顶层 `sdk/`，`HarnessClient` + `fetchToken`） | 浏览器 / Node / Tauri 均可直接依赖；`ui/` + `desktop/` 即用它 |
| `replay_snapshots` 表 | 仅建表（§15.1 预留） | M3 不写入，消费者不要依赖其内容 |
| Profile 层叠 / figment（§21） | **M3 已接入**：defaults → profile TOML → user TOML → env → CLI 五层 | 更复杂的 profile include / schema 校验可继续演进 |
| 插件宿主（§5.3、§30） | **M4 已落地**：`harness-plugin` 静态注册宏 + 能力声明/校验；wasmtime 组件宿主 behind `wasm` feature（默认 `static`） | 子进程 / `separate` 插件宿主（事件 `host` 枚举已预留）留后续；§11 `core_version_range` 仅解析不强制 |
| 多 agent 编排（§14） | **M4 已落地**（库层 + CLI）：子 agent fork/spawn（仅 in-process）、团队 + Intent/Task、workflow DAG、goal 状态机 | `subagent` 的 `separate` 进程宿主留后续；`harness-server` 的 `intent/*` / `task/*` RPC 按 §31.3 归 M6 |

---

## 10. 参考位置

- 架构文档：[`harness-rust-architecture.md`](./harness-rust-architecture.md) v0.20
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
