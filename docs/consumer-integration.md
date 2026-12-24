# 外部消费者集成指南（Harness M1）

> 面向对象：任何以独立代码库形态依赖 `open-harness` 的产品工程（架构文档 §31 举了一个消费者示例；本文保持产品中立，措辞遵循 §35.2）。
>
> 对应 harness 版本：`0.1.0`（milestone **M1**）。协议设计基线：架构文档 v0.17。

---

## 1. 依赖形态（§35.4 三层次）

| 层次 | 通道 | M1 状态 |
|---|---|---|
| L1 · 嵌入式库 | 消费者 `Cargo.toml` 直接依赖本仓库 crate，同进程调用 | **已就绪** |
| L2 · 本地服务 | `harness-server` 起 axum + JSON-RPC 2.0 over WebSocket，SDK 走 §24 方法 | 计划 M3 |
| L3 · 运行时宿主 | Bundle / Profile / OTA（§10.1、§11） | 计划 M4+ |

M1 期间 L1 是唯一可用形态；L2 / L3 的对外契约本文 §5 / §6 已提前列出，消费者可据此预埋适配层，但**不要**在生产代码里假设其可用。

---

## 2. Cargo.toml 依赖块

在消费者 workspace 根：

```toml
[workspace.dependencies]
harness-core  = { version = "0.1", default-features = false }
harness-llm   = { version = "0.1", features = ["openai"] }
harness-tools = { version = "0.1" }
```

或按 crate 引用：

```toml
[dependencies]
harness-core  = "0.1"
harness-llm   = { version = "0.1", default-features = false }
harness-tools = "0.1"
```

**Feature 语义**

| crate | feature | 默认 | 说明 |
|---|---|---|---|
| `harness-llm` | `openai` | on | 打开则拉入 `reqwest`；关掉只保留 `MockAdapter`，适合纯离线测试 |

**约定**

- 版本号区间用语义化（`^0.1` 隐含 `>=0.1.0, <0.2.0`）；`0.x` 阶段的破坏性变更会走 minor 号（`0.1 → 0.2`）。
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

## 4. 嵌入式集成（L1）——M1 最小可用示例

M1 已提供完整"问一句答一句 + 一个工具"的闭环。核心接口：

```rust
use std::sync::Arc;

use harness_core::config::HarnessConfig;
use harness_core::ids::SessionId;
use harness_core::llm::LlmAdapter;
use harness_core::loop_engine::AgentLoop;
use harness_core::session::manager::SessionManager;
use harness_llm::build_adapter;
use harness_tools::{default_registry, RegistryInvoker};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cfg = HarnessConfig::load();
    let mgr = SessionManager::new(&cfg.session.dir);
    let log = mgr.open(SessionId::new())?;

    // 1) LLM 通道：mock / openai 二选一（openai 从 cfg.llm.api_key_env 取 key）
    let adapter: Arc<dyn LlmAdapter> = build_adapter(&cfg.llm)?;

    // 2) 工具通道：把 harness-tools 的 RegistryInvoker 桥给 loop
    let invoker = Arc::new(RegistryInvoker::new(
        Arc::new(default_registry()),
        cfg.workspace.clone(),
    ));

    // 3) 跑一个 turn，事件全量落 JSONL
    let engine = AgentLoop::new(adapter, invoker, &cfg.llm);
    let out = engine.run_turn(&log, "读 README.md 内容").await?;
    println!("{:?} steps, final = {}", out.steps, out.final_text);
    Ok(())
}
```

**关键 API 面**（`harness-core` 根 re-export）：

| 类型 / 函数 | 作用 |
|---|---|
| `HarnessConfig::load()` | defaults + `HARNESS_*` env 覆盖（§21 完整 profile 留 M2+） |
| `SessionManager::{open, list, get}` | 会话生命周期；单进程内缓存 `Arc<SessionLog>` |
| `SessionLog::{open, append, repair, read_all, derive_history}` | 追加 + 半写截断恢复 + 派生聊天历史 |
| `AgentLoop::{new, with_system_prompt, with_max_steps, run_turn}` | 三层状态机最小子集 |
| `LlmAdapter::chat_stream(ChatRequest) -> ChunkStream` | 事件流式协议 |
| `ToolInvoker::{tool_specs, has_tool, invoke}` | 消费者自定义工具后端的桥接口 |
| `harness_tools::RegistryInvoker::new(Arc<ToolRegistry>, workspace_root)` | 现成的桥实现；默认 registry 含 `fs.read` |

**扩展工具**：实现 `harness_tools::Tool` trait（`schema() -> ToolSchema` + `async run(ctx, args)`），用 `ToolRegistry::register(Arc<dyn Tool>)` 注入即可。`ctx.workspace_root` 由消费者侧决定；M1 内置 `fs.read` 依赖它做前缀校验。

**自定义 LLM 后端**：`impl harness_core::llm::LlmAdapter for MyAdapter`，无需 fork `harness-llm`。

---

## 5. 事件信封与消费方轨迹映射

M1 已落定的事件 schema（§17.1 信封 + §17.2 会话事件 v0 最小子集）：

```rust
pub struct SessionEvent {
    pub seq: u64,
    pub ts: i64,
    pub session_id: SessionId,
    pub scope: ScopeId,
    pub parent_event_id: Option<EventId>,   // 已含字段，M1 期间恒为 None
    pub branch: BranchId,                    // M1 恒为 BranchId::main()
    pub task_id: Option<TaskId>,             // M1 期间恒为 None
    pub intent_version: Option<IntentVersionRef>, // M1 期间恒为 None
    #[serde(flatten)]
    pub payload: EventPayload,
}
```

**M1 已支持的 payload kind**（11 类）：

```
turn/start@1        turn/end@1
step/start@1        step/end@1
user/message@1      assistant/message@1
assistant/attempt@1
tool/call@1         tool/result@1
request/header@1    request/context@1
```

**M1 不产生但保留字段**（消费者代码可安全读取，只是恒 `None` / 恒 `main`）：`parent_event_id / task_id / intent_version`。这些字段分别在 §31.3-① / §31.3-⑤ 里程碑填充。

**编码**：JSONL 每行 `[u32 be len][u32 be crc32][json][0x0A]`。半写 / CRC 不符 → 截断到最后一个完整帧（§15）。消费方 UI 若要展示，读 `harness_core::decode_line` 或直接 `SessionLog::read_all()`。

---

## 6. RPC 方法清单（§24）——里程碑映射

M1 期间**无 JSON-RPC 服务**（L2 未落地）；下表供消费者预算前端 / 服务侧适配层。

| 组 | 方法 | M1 | 计划里程碑 |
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

错误码 `1001–1012`（§24.2）常量已在 `harness_core::error::codes` 声明 M1 子集；M3 起 RPC 层直接复用。

---

## 7. SDK 计划签名（§26）

TS SDK（`@open-harness/sdk`）与 RPC 同步发布，规划 M3。**M1 无 SDK 可用**。消费者若需要 TypeScript 侧对接，暂时只能通过自有 HTTP 网关 + JSONL 导出。§26 完整方法清单参考架构文档；本仓库不重复。

---

## 8. 版本策略与兼容矩阵（§35.3）

- 语义化版本：`MAJOR.MINOR.PATCH`，`0.x` 阶段破坏性变更走 minor 递增。
- 事件 payload `kind@n` 独立版本化；升级规则：**同 kind 号内保持向后兼容**，破坏性字段变更走 `kind@(n+1)`，同时至少保留一个 minor 周期的双写窗口。
- 消费者在 `Cargo.toml` 里声明 `harness-core = "^0.1"`；harness 侧 CI 会跑 `cargo check --locked` 保证同 minor 区间内不出现编译破坏。
- `harness-cli` 二进制对外接口（子命令 / flag）视同 API，破坏性变更走 minor。

---

## 9. 当前 M1 已知未收口项（供消费者预留）

| 项 | 状态 | 影响 |
|---|---|---|
| `derive_history` 分支选择 | 仅线性主分支 | 多分支重放（§34）落地前，消费者不要按 branch 过滤事件 |
| 上下文压缩（§12） | 未实现 | 长会话 `request/context@1` 的 `messages` 会持续增长；消费者侧预算需按未压缩估算 |
| 事件 `parent_event_id` | 恒 `None` | 轨迹 DAG 视图在 §31.3-① 落地后才有意义 |
| Scope 树（§16） | M1 恒 `local/default` | 多租户鉴权走消费者自己那一层 |
| `session/export` | 未做 | 直接读磁盘上的 `*.jsonl`；文件路径由 `SessionManager::path_for(sid)` 给出 |

---

## 10. 参考位置

- 架构文档：[`harness-rust-architecture.md`](./harness-rust-architecture.md) v0.17
  - §3 crate 布局 · §14 数据结构 · §17 事件 · §22 Agent Loop · §24 RPC · §26 SDK · §29 配置 · §35 代码库边界
- 源码入口：
  - 事件模型 [`crates/harness-core/src/event/mod.rs`](../crates/harness-core/src/event/mod.rs)
  - 会话日志 [`crates/harness-core/src/session/mod.rs`](../crates/harness-core/src/session/mod.rs)
  - Agent Loop [`crates/harness-core/src/loop_engine.rs`](../crates/harness-core/src/loop_engine.rs)
  - LLM 契约 [`crates/harness-core/src/llm.rs`](../crates/harness-core/src/llm.rs)
  - 工具桥 [`crates/harness-tools/src/invoker.rs`](../crates/harness-tools/src/invoker.rs)
- 端到端示例：[`crates/harness-cli/tests/e2e.rs`](../crates/harness-cli/tests/e2e.rs) 的 `golden_mock_chat_emits_expected_event_sequence`

---

## 变更历史

| 日期 | harness 版本 | 变更 |
|---|---|---|
| 初稿 | 0.1.0（M1） | 首版；L1 嵌入式集成完整覆盖，L2/L3 契约表预留 |
