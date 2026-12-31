# Rust Agent Harness 架构设计

> 版本：v0.25（设计稿，产品中立 + 代码库边界 + 实现状态对账版）
> 变更：v0.5 依据一轮架构评审补齐 5 个系统缺口（上下文管理、凭据/审批/认证、多 Agent 编排、会话恢复、多租户隔离）
> 与 7 项薄弱点（事件清单、schema 演进、可观测性、测试策略、性能目标、配置/密钥细节、插件能力边界）；
> v0.6 将事件模型细化到信封与 payload 字段级定义（17.1–17.3）；
> v0.7 细化 Agent Loop 状态机（22）、工具执行流水线（23）、RPC 协议方法清单（24）；
> v0.8 给出 harness-update 状态机的 Rust 形态（25）、SDK 薄层方法签名（26）、多租户 scope 树数据结构（27）；
> v0.9 细化工具 schema 与注册表（28）、配置 schema（29）、插件 WIT 接口（30）；
> v0.10 新增「与 ADE 的对照」（31）：用户裁定 ADE 底层采用本 harness，给出能力映射与待补差距清单；
> v0.11 完成差距①：事件信封新增 `parent_event_id` + `branch`（DAG 语义，17.1）；
> v0.12 完成差距②：新增 §32 归因索引组件（`harness-attribution` crate，ChangeBlock + lookup）；
> v0.13 完成差距③：新增 §33 门禁运行器（`harness-gate` crate，L0–L3 + 依赖裁决 + 回归喂回）；
> v0.14 完成差距④：新增 §34 分支重放引擎（`harness-replay` crate）——ADE 差距清单四项全部完成。
> v0.15 完成差距⑤（协议面收口）：§14 加 Intent / Task / Checkpoint 数据结构，§17.1 信封加 `intent_version` + `task_id`，§17.3 加 6 类事件（`file/change@1 / gate/result@1 / checkpoint/hit@1 / session/branch_promoted@1 / intent/version@1 / task/state@1`），§22 加 `checkpoint_wait` 挂起点，§24 加 6 组 RPC + 错误码 1008–1012，§26 SDK 同步扩方法——ADE 前端可经协议完整对接 §32/§33/§34 三个 crate。
> v0.16 完成差距⑥（运行时细节收口）：§15 分三节固化刷盘水位 / 重放快照 / 归因检查点契约（含 `SnapshotStore` trait 与启动恢复顺序），§19 加 6 条契约测试（归因跳转 / 门禁裁决 / 分支对照 / 检查点挂起 / 快照一致性 / 索引重建），§20 加 8 项性能目标（归因 lookup 5 ms · 重建 3 s · 重放 start 2 s · 双轨迹对照 500 ms · checkpoint 挂起 5 ms · 快照写入 200 ms 等），§29 新增 `AttributionConfig / GateConfig / ReplayConfig / IntentConfig` 四段配置与 `SessionConfig` 扩展字段。
> v0.17 代码库边界收口：新增 §35 定义 **harness 独立代码库 · ADE 及其他产品以外部依赖接入**（双通道：`Cargo.toml` 嵌入式 + JSON-RPC/SDK）；将 v0.15/v0.16 里产品绑定措辞（“对齐 ADE §X.Y”、“差距②/③/④ 的实现”）从 §14/§22.1/§32/§33/§34/§29 中剥离，harness 正文转为产品中立抽象；§31 重命名为「外部消费者案例：ADE」，§10.4 M8 追加代码库分离验收。
> v0.19 **实现进度注记（不改协议）**：§7 里程碑 M1（v0.1.0）/ M2（v0.2.0）/ M3（v0.3.0）/ M4（v0.4.0）已交付。M4 落地 `harness-plugin`（§5.3 静态注册宏 + 能力声明/校验；§30 wasmtime 组件宿主 behind `wasm` feature，含 WIT 接口、能力门控 imports、epoch/内存资源上限）与 `harness-orchestration`（§14 子 agent fork/spawn仅 in-process、agent 团队 + Intent/Task、workflow DAG、goal 状态机）；harness-core 新增 ids（Plugin/Workflow/Goal/Checkpoint/Actor）+ 八类编排事件（subagent/team/workflow/task/intent/checkpoint/goal，§17.3）+ `[plugins]/[orchestration]/[intent]` 配置段（§29）。事件新增 `subagent/spawn@1` `subagent/result@1` `team/assign@1` `workflow/phase@1` `task/state@1` `intent/version@1` `checkpoint/hit@1` `goal/state@1`（kind 14→22）。协议 kind 与错误码集合只增不改，向后兼容。上一版 v0.18：M3 落地 `harness-security`（凭据加密存储 + 审批策略引擎 + 密钥遮蔽，§13）、`harness-server`（§24 JSON-RPC 2.0 over WebSocket，L2 接入形态就绪）、`EventBus` + `HookRegistry`（§5.1/§22）、工具流水线 `approval` 阶段接通（§23 第 4 阶段）、figment 五层配置层叠（§21）；事件新增 `approval/request@1` / `approval/decision@1`（§17.3）。
> v0.20 **实现进度注记（不改协议）**：§7 里程碑 **M5（v0.5.0）已交付**——仅拓展接入认证与传输层，**协议 kind / 错误码集合不变**。落地：harness-core 新增 `[auth]` 配置段（`AuthConfig` / `JwtAlg`{Hmac/Ed25519/Rs256}，密钥只存 env 变量名，§21/§13）；`harness-server` 迁 JWT——`POST /auth/token` 自签发 + 握手验签（`sign_token` / `verify_jwt` / `scope_from_claims`，§24），**连接租户 scope 仅从验签后 claim 派生**（`scope`→`sub`→`default_scope`）而非采信客户端自报（§16 租户识别起步），`session/list` 按 scope 过滤，`enforce=false` 保留 `--token`/`--insecure` 单租路径；新 crate `harness-mcp`（§26 HTTP/SSE MCP server，手写 JSON-RPC 子集 `initialize`/`tools/list`/`tools/call`，同受 `[auth]` 约束）；发布 `@open-harness/sdk`（顶层 `sdk/`，`HarnessClient` + `fetchToken`，§26）；`ui/` React Web SPA（Vite，消费 SDK）与 `desktop/` Tauri v2 壳（独立 cargo 工程、根 workspace `exclude`，隔离原生重依赖）。完整 scope 树 + scoped-create + 多级鉴权仍归 M6。
> v0.21 **实现进度注记（不改协议）**：§7 里程碑 **M6 PR-1 已落地（版本仍 0.5.0，未 bump）**——§27 的 scope 树从设计稿变成真实 API：`ScopeId` 获得 `parse`/`segments`/`tenant`/`product`/`leaf`/`depth`/`child`/`parent`/`is_ancestor_of`/`is_descendant_of`/`can_access(target, tree)` 与自由函数 `assert_access(owner, target, tree)`，`Scope` 作为 `ScopeId` 别名（不引入并行类型），新增 `ScopeError{Invalid,Denied}` 与 `CoreError::ScopeDenied`（**wire 仍复用 §24.2 `SCOPE_DENIED` 1003，无新 kind / 新错误码，序列化形式不变**）；`[auth].scope_tree`（缺省 `false`＝M3/M5 严格相等语义）开关层级可见；**scoped-create** 落地——`session/start` 按连接租户建会话，`SessionManager::{with_tenancy, create_in, open_in, get_in, list_in}` 让磁盘 `session_meta.scope` 成为权威（消除幂等 `ensure_session` 下的“句柄 scope 与磁盘 scope 不一致”绕过），`SessionPersistence::list_sessions_visible` 带默认实现（后端可用 `WHERE` 覆盖），`EventBus::subscribe_scoped(scope, tree)` 支持层级订阅（MCP SSE 同步接入），`harness-orchestration` 子会话继承父租户（fork 跨租户默认拒绝）。§16 的**写隔离**自此闭环。**仍未做**：`intent/*` / `task/*` RPC 与 `task_id`/`intent_version` 列落盘、scope 树的持久化索引/SQL 优化、`SessionId` 带 scope 前缀的 wire 形态（现以运行时双校验实现）、M3 legacy 握手 `auth.params.scope`（已标 deprecated，M7 移除）。
> v0.22 **实现状态对账（不改协议）**：新增 **§36 实现状态对账**，逐条标注 §3/§17.2/§17.3/§18/§19/§24.1/§24.2/§29/§31.3/§32–§34/§35 的 `[code]`（已实现@0.5.0）与 `[spec]`（仅设计定稿）两态，并据此修正 v0.10–v0.16 里易误读的“✅ 已完成”措辞——那些标记指的是**本稿章节定稿**，不是代码落地（例：§31.3 ②③④ 所述 `harness-attribution` / `harness-gate` / `harness-replay` 三 crate 至今仍不存在）。同时落地 **M6 PR-2**（版本仍 0.5.0，未 bump）：§27 的 `ScopeId::parse` 首次接上信任边界——`AuthConfig::parsed_default_scope()`（config 入口）+ `harness-server` build 期校验 + 已验签 claim / M3 legacy 自报 scope / `harness-plugin` guest 传入 scope / `harness-mcp` default scope 全部走 parse（非法 → `UNAUTHORIZED` 1002 或 `Config` 错误，不再静默接受）；`SqlitePersistence::list_sessions_visible` 用 `substr`/`length` 覆盖默认内存过滤（不用 `LIKE`：ASCII 大小写折叠会让 `org` 命中 `Org/Team-A`；不用 `GLOB`：无转义字符，legacy 行里的 `*` 会扩权），并由等价测试锁死“SQL 路径 == §27 规则”。§16 的**租户识别**至此闭环。
> v0.23 **实现进度注记（不改协议 kind / 不新增错误码）**：§7 里程碑 **M6 PR-3 已落地（版本仍 0.5.0，未 bump）**——把 §17.1 的四个信封字段从死通道变成有生产者且可读回，并首次实现 §22.1 挂起点。**事件身份**：`SessionEvent` 新增 `event_id: Option<EventId>`（紧随 `seq`，`skip_serializing_if`），由后端在 append 事务内铸造随机 uuid（与 `seq`/`ts` 同为后端权威），故纯内存构造的事件无 id——`§14.3 at_event_id` / `§15.3 ReplaySnapshot.event_id` / `§17.1 parent_event_id` 三个锚点自此可指向真实事件；新增 `SessionPersistence::resolve_event(id) -> Option<seq>`（trait 默认全量线性查，SQLite 覆盖为索引单查）与 `Session::resolve_event`。**写入通道**：`EventDraft{event_id, parent, branch, task_id, intent}` 取代 append 的 `parent` 形参（**破坏性签名变更**），`Session::append` 退化为 `append_draft(&EventDraft::default())` 的薄壳，删除 `Session::append_with_parent`；jsonl 导入按源日志原样保留 `event_id/parent/branch/task_id/intent_version`（顺带修掉导入丢 branch / 丢 intent 的既有缺陷）。**DAG 真值**：`TurnRecorder` 持 `TurnAnchors`，按 §17.1 规则表给每个事件填父节点，重试是 `request/header@1` 下的兄弟而非链；只在同会话内建父。**归因真值**：`Session` 增粘着归因槽（`set_attribution`），`harness-orchestration` 的 `create_intent`/`revise_intent`/`transit_task`/`assign` 成为 `task_id`/`intent_version` 的真实生产者，`create_intent` 不再吞掉写日志错误。**落盘**：迁移 V2（`events.event_id/intent_id/intent_version` + `(session_id,event_id)` 唯一部分索引）/ V3（`checkpoints` 表），`SCHEMA_VERSION` 5→7，并新增 `POST_MIGRATIONS` 机制在 DDL 提交后用 Rust 回填存量行（uuid v5 派生，幂等）；`branch` 读回修复（旧库非 main 分支不再被读成 main，但**仍无任何运行时分支生产者**）。**挂起点**：新 `harness-core::checkpoint`（`Checkpoint`/`CheckpointStatus`/`CheckpointStore`/`InMemoryCheckpointStore`/`ReleaseDirective`/`CheckpointWatch`）+ `SessionPersistence::checkpoint_store()`；loop 命中锚点后**原地挂起**（持 turn 槽与 cancel token），`agent/pre-checkpoint` 首次真实触发（可改写 next、Reject 降级为 stop），`session/checkpoint_timeout` 到期走保守分支（`hit@1(cleared)` + `turn/end@1(interrupted, 1011)`），§15.2 步 5 的检查点重挂在 `ServerBuilder::build` 期预热。**协议**：`checkpoint/{set,clear,release}` 注册，§24.1 已注册方法 12→15；`session/send` 的 waiting 判定优先于 busy，**1011 `CHECKPOINT_WAITING` 首次可达**（e2e 锁死）。新增 `CoreError::{CheckpointWaiting,CheckpointNotFound,EventNotFound}`，映射到既有 1011 / -32602，无新码。**仍未做**：§32 归因 / §33 门禁 / §34 重放（→ PR-4/PR-5），1008/1009/1010/1012 仍不可达，§26 SDK 客户端方法未扩（`sdk/src/types.ts` 只补 `event_id?` 与收窄 `intent_version`），非 `main` 分支无生产者，`update/*@1` 与 `file/change@1`/`gate/result@1`/`session/branch_promoted@1` 四类 kind 本轮不加。
> v0.9 细化工具 schema 与注册表（28）、配置 schema（29）、插件 WIT 接口（30）。
> v0.24 **M6 清账收口 · 版本 bump 0.6.0（不改协议 kind / 不新增错误码）**：§7 里程碑 **M6 至此完成**（PR-A…PR-G 七个 commit，全程 0.5.0 不 tag，PR-G 一次结算 0.6.0）。本轮（PR-G）落地 `intent/{create,get,list,update}` + `task/{list,get,state/set}` 七方法（§24.1 已注册 **24 → 31**，`harness-server` 首次依赖 `harness-orchestration`，读投影挂在逐会话惰性建的 `Orchestrator` 上，durable 仍是事件流）；**1008 `INTENT_VERSION_STALE` 首次可达**（唯一产生点 `intent/update` 的乐观并发 stale 检查，落后基回 1008、超前基回 -32602）；**API 结算**——删 `#[deprecated] pub use Session as SessionLog` 别名，令 PR-3 的 `EventDraft` 破坏性签名与 `append_with_parent` 移除随 0.6.0 正式生效（consumer §8 从「0.5.0 内待结算」转「0.6.0 已结算」）。§24.1 仅剩 `update/*` 三方法保持 -32601，**归 M7 本体**；§10.4 平台化验收归 M8。`kind` 仍 **27**（PR-G 不新增 kind，`intent/version@1` / `task/state@1` 早有，本轮只补 RPC 读面）、`SCHEMA_VERSION` 仍 **12**。SDK 同步扩七方法（`intentCreate/Get/List/Update` + `taskList/Get/StateSet` + 9 类型，SDK 31 = 服务端注册 31）。CI：给 `desktop/src-tauri` 补 `Cargo.lock` 并裁定其**仍不入主门**（原生 webkit2gtk 依赖，见 §36.2）；`perf` job 的 §20 七项基准（归因 2 / 门禁 2 / 重放 3）随 PR-D/E/F 已入并复核。
> 参考：DeepSeek Harness 的架构（会话事件溯源、一切皆插件、能力 Seam、Profile/组合包分层），
> 出处：知识库 → deepseek-harness-原理与架构.md（基于 DSH v0.3.0-rc.4 文档与源码整理）
> 假设：目标是一个 **Agent 应用运行时/编排框架**（类似 DSH），跑在单机或单进程内，
> 面向模型适配、工具执行、会话持久化、插件扩展、CLI/Web/桌面前端，用 Rust 实现。

## 1. 为什么用 Rust：优势清单

| 维度 | 优势 | 对 Harness 的意义 |
|---|---|---|
| **性能** | 零开销抽象、无 GC 停顿、异步并发 | Agent 循环是 IO+CPU 混合负载：流式响应、并行工具调用、子任务扇出、大日志投影，Rust 全程可控 |
| **内存安全 + 并发安全** | 编译期消除数据竞争、悬垂指针 | 长生命周期守护进程、多会话并发、事件日志与工具执行共享状态时不易翻车 |
| **单一静态二进制** | 无运行时依赖，`cargo build --release` 一个文件 | 桌面/CLI/服务器一键分发，用户不用装 Node/Python 运行时 |
| **进程与系统控制** | `nix`/`cap-std`/`seccomp`/`landlock`/job object，子进程、PTY、信号处理原生顺手 | 工具执行、沙箱边界、进程生命周期管理是 harness 的命门，Rust 是少数"系统级能力 + 内存安全"兼得的语言 |
| **可靠的状态持久化** | `serde` 强类型序列化、原子写、SQLite 生态成熟 | 事件溯源日志（append-only + derive）落盘、崩溃恢复、升级迁移都容易做对 |
| **安全** | 内存漏洞面小，边界代码可信度高 | Harness 要执行不可信代码/工具，沙箱与插件宿主属于安全敏感区 |
| **跨平台** | Windows / Linux / macOS 一等公民 | DSH 这类桌面+CLI 形态三平台都要发 |
| **嵌入能力** | 可内嵌 `wasmtime`（插件）、`rquickjs`/`boa`（脚本化工具） | 补上动态扩展性，兼得性能与安全 |

**诚实的取舍（要一并知道）**：

- 开发速度慢于 TS/Python：借用检查器 + 泛型 trait 的初期建模成本高。
- **插件生态不如 JS**：DSH 选 Cordis/TypeScript 正是因为 npm 生态和动态语言让"一切皆插件"极便宜。Rust 做动态插件要引入 wasmtime 或脚本引擎，复杂度明显上升。
- 编译时间长、迭代反馈慢。
- 热替换（HMR）比 Node 难做。
- 结论：**核心运行时代价高但可控，动态扩展用 wasm 插件 + 脚本引擎补**——这是 Rust 版 harness 最现实的形态。

## 2. 总体架构

```mermaid
flowchart TB
    subgraph Frontends["前端形态（同核不同壳）"]
        CLI["CLI / Headless<br/>clap + 一次性运行"]
        Web["Web UI<br/>axum + WebSocket 流"]
        Desktop["桌面端<br/>Tauri 壳 + Web UI"]
        SDK["SDK / MCP Server<br/>协议层外露"]
    end

    subgraph Core["harness-core（核心运行时）"]
        API["Core API / RPC<br/>统一入口"]
        Loop["Agent Loop 驱动器<br/>turn/step 状态机"]
        Session["Session 管理器<br/>事件溯源 append-only 日志"]
        LLM["LLM 适配层<br/>Adapter trait + 注册表"]
        Tools["工具注册表与执行流水线<br/>pre-execute → execute → post-execute"]
        Sandbox["沙箱 / 执行宿主<br/>Sandbox trait + 后端"]
        Bus["事件总线<br/>broadcast + 钩子"]
        Persist["持久化<br/>SQLite / JSONL 后端"]
        Plugins["插件系统<br/>wasmtime 宿主 + 静态注册"]
        Context["上下文与 Token 管理<br/>计量 / 压缩 / 溢出"]
        Security["安全域<br/>凭据 / 审批 / 认证"]
        Orchestration["多 Agent 编排<br/>子 agent / 团队 / workflow"]
        Format["事件 schema 与迁移<br/>版本化 + 迁移链"]
        Telemetry["可观测性<br/>OTel span / 指标 / 审计"]
    end

    Frontends --> API
    API --> Loop
    API --> Session
    Loop --> LLM
    Loop --> Tools
    Loop --> Bus
    Loop --> Context
    Tools --> Sandbox
    Session --> Persist
    Orchestration --> Session
    Security --> Tools
    Security --> API
    Plugins --> Bus
    Plugins --> Tools
    Format --> Session
    Telemetry --> Bus
    LLM --> Providers["DeepSeek / OpenAI / Anthropic / Ollama / 本地"]
```

**分层原则**（沿用 DSH 的可替换能力思路，翻译成 Rust 形态）：

- **Seam = trait**：`LlmAdapter`、`ToolBackend`、`Sandbox`、`SessionPersistence` 都是 trait，注册表按名取实现；换一个 Provider 就改变整个产品行为。
- **核心无特权内核**：Agent loop、工具、持久化本身也是可注册组件，配置决定组装。
- **事件驱动 + 副作用可逆**：所有注册（事件监听、工具注册、钩子）通过一个 `Context` 句柄完成，卸载时按逆序清理（对标 Cordis 的 `ctx.effect`）。

## 3. Crate 划分（工作区）

```text
harness-workspace/
├── crates/
│   ├── harness-core/       # 事件模型、Session 日志、Agent Loop、trait 定义（LlmAdapter/Tool/Sandbox/…）
│   ├── harness-llm/        # LLM 适配器：DeepSeek / OpenAI / Anthropic / Ollama；流式词汇表
│   ├── harness-tools/      # 工具注册表 + 执行流水线 + 内置工具（bash/fs/web/…）
│   ├── harness-sandbox/    # Sandbox trait + 后端：本地受限进程 / bwrap / 远程 exec host
│   ├── harness-persist/    # SessionPersistence 实现：SQLite（主）+ JSONL（调试/导出）
│   ├── harness-plugin/     # 插件宿主：wasmtime 沙箱运行 wasm 插件 + 静态链接插件注册
│   ├── harness-context/    # token 计量、上下文窗口、可插拔压缩策略、溢出通道
│   ├── harness-security/   # 凭据加密存储 + 注入 seam + 遮蔽；审批策略；对外认证（三模块）
│   ├── harness-orchestration/ # 子 agent（fork/spawn）、agent 团队、workflow 编排、goal 系统
│   ├── harness-format/     # 事件 schema 版本化 + 迁移链（v0→vN）
│   ├── harness-telemetry/  # OTel span / 指标 / 审计日志
│   ├── harness-attribution/ # 归因索引：(file,line)→change→event→task 倒排表，支撑 diff 归因跳转（32）
│   ├── harness-gate/       # 门禁运行器：L0–L3 验证 + 依赖裁决 + 回归喂回（33）
│   ├── harness-replay/     # 分支重放引擎：快照 + 分支事件重放 + 提升（34）
│   ├── harness-api/        # 内部 Core API + 对外的 JSON-RPC / WebSocket 协议（可复用给 MCP）
│   ├── harness-web/        # axum 服务：静态资源 + RPC + 流式事件转发
│   └── harness-cli/        # clap CLI；--profile 选组合
└── apps/
    ├── dsh-desktop/        # Tauri 壳，复用 harness-web
    └── dsh-sdk/            # 语言 SDK（Python/TS）通过协议连 harness-server
```

> **对账（v0.22）**：上表是 v0.9 的目标布局，**不是当前工作区**。实际 `crates/` 有 12 个：`harness-core`、`harness-llm`、`harness-tools`、`harness-persist`、`harness-sandbox`、`harness-context`、`harness-security`、`harness-server`、`harness-mcp`、`harness-plugin`、`harness-orchestration`、`harness-cli`。未建的 crate：`harness-format`（schema 迁移链，现仅 §17.4 的 `@n` 约定 + `schema.rs` 版本列）、`harness-telemetry`、`harness-attribution`、`harness-gate`、`harness-replay`、`harness-api`（协议层并入 `harness-server`）、`harness-web`（前端改为仓库根 `ui/`，独立 npm 工程）。`apps/` 目录不存在，对应物是仓库根 `sdk/` / `ui/` / `desktop/`（`desktop/src-tauri` 为独立 cargo 工程并被根 workspace `exclude`）。逐条证据见 §36。

## 4. 核心数据流：一个 Turn 怎么流转

```text
turn/start
  领取输入 → 组装 system prompt 段 + 工具 schema（JSON Schema，serde 生成）
  → 钩子: agent/pre-step（接纳/改写/拒绝）
step/start
  从 Session 日志派生并冻结模型历史（derive，不单独存）
  → LlmAdapter::request() 流式返回
  → 钩子: assistant/stream（start/chunk*/end）
  工具调用 → 钩子: tools/pre-execute → 执行（经 Sandbox）→ 钩子: tools/post-execute
  → tool/result 写入日志
step/end
  （欠下更多请求或有新输入 → 下一个 step）
turn/end
```

- **step** = 一次模型请求 + 它调用的工具；**turn** = 零到多个 step。
- **Session 是唯一真源**：append-only `SessionEvent` 列表，模型历史永远是派生视图，回放 = 从同一组事件重新投影（DSH 的核心设计，Rust 版照搬）。
- 失败/重试/取消记成 `attempt` 事件，不虚构模型历史。
- **预算与审批在流程里**：每次模型请求前检查 token 预算（见 12），必要时先压缩；工具执行前过审批策略（见 13）。

## 5. 关键设计点

### 5.1 事件溯源 + 并发模型

- 事件类型用 `enum` + 每个变体的强类型 payload；插件扩展事件类型用 wasm 插件注册自定义事件（见 5.3 与 17）。
- 并发：`tokio`，**每个 Session 一个 task**；日志追加走单一 writer，避免写锁竞争。
- **两条事件通道要分开**（避免"广播丢事件"污染"日志不丢事件"）：
  - **持久通道 = 会话日志**：append-only、单一 writer，永不丢——这是唯一真源，回放依赖它；
  - **实时钩子通道 = EventBus**（`tokio::sync::broadcast`）：给插件/前端/观测用的尽力而为投递，慢消费者丢旧消息是**可接受的**（钩子掉了不影响真源）；有界通道 + 丢弃计数，不用背压卡死核心。

### 5.2 沙箱（安全边界，Rust 的核心卖点）

- `Sandbox` trait 统一抽象，`ToolBackend` 只面对它：
  - Linux：`bubblewrap`（bwrap，DSH 同款）或 seccomp + landlock；
  - Windows：job object + 受限 token + ACL（参考 DSH 的 `dsh-sandbox-windows-acl`）；
  - macOS：seatbelt；
  - 远程：SSH/容器 exec host（本地与远程共享同一执行世界，文件系统/进程一起搬）。
- 文件系统访问：`cap-std` 能力式句柄，杜绝路径穿越类问题。

### 5.3 插件系统（Rust 版的"一切皆插件"）

两级方案，按插件作者的信任度选择：

1. **静态注册（Rust trait 对象）**：插件是编译进主程序的 crate，通过注册宏挂入。性能最好、类型最安全，适合官方/核心插件。
2. **wasmtime 动态插件**：插件编译成 `.wasm`，运行在 wasmtime 沙箱里，通过 WIT 接口声明"注册工具/订阅事件/提供适配器"。安全（无任意内存访问），但需要定协议与 ABI。
3. （可选）**内嵌脚本引擎**（`rquickjs`/`boa`）承载轻量工具脚本，给非 Rust 作者一个低成本入口。

**插件能力边界（安全关键，v0.5 补）**：插件包 manifest 显式声明能力（可用工具、可访问的 sandbox 资源、可订阅事件、可读凭据 scope）；注册时校验声明与实现一致，运行时 wasmtime 按声明配置资源上限（CPU 时间、内存、网络可达性）。插件默认**最小权限**——不声明就拿不到。这是"插件生态"不成安全后门的前提。

### 5.4 持久化与会话

- 默认 `SQLite`（`sqlx`/`rusqlite`）：事件表 `(session_id, seq, ts, kind, payload_json)`，主键 `(session_id, seq)`，单调递增。
- 投影缓存：模型历史派生开销大时，维护一个物化视图增量更新（对标 DSH 的 session-projection）。
- 备份/导出：JSONL 导出（可回放、可审计）。

### 5.5 前端形态：同核不同壳

- 一个 `harness-server`（axum）承载 Web 静态资源 + JSON-RPC + 流式事件；Web UI、Tauri 桌面、CLI 都连它——与 DSH "同一个 dsh 命令的不同 profile" 同理。
- Profile = 配置组合（哪套工具、哪套模型、哪个沙箱后端、哪些插件），`--profile web|desktop|headless|sdk` 选壳。

## 6. 关键选型表

| 需求 | 选型 | 备注 |
|---|---|---|
| 异步运行时 | tokio | 事实标准 |
| 序列化 | serde / serde_json | 事件 payload、工具 schema |
| JSON Schema 生成 | schemars | 从 Rust 类型生成工具参数 schema，进提示词组装 |
| 配置 | figment 或 serde + toml | 层叠配置（对标 cordis.patch.yml） |
| CLI | clap | |
| 日志/钩子 | tracing + tracing-subscriber | 钩子事件可接 otel |
| 遥测 | opentelemetry + opentelemetry-otlp | turn/step/tool span、指标、审计 |
| Web | axum + tokio-tungstenite | RPC + 流 |
| 桌面 | Tauri | 壳，核心仍是 harness-server |
| SQLite | sqlx（async） | 事件日志主存储，WAL 模式 |
| 沙箱 | bwrap / cap-std / windows job object / ssh | 后端可替换 |
| 插件 | wasmtime + WIT | 动态；静态用注册宏 |
| 脚本引擎（可选） | rquickjs / boa | 轻量工具脚本 |
| 进程/信号 | nix / windows-sys / sysinfo | 平台相关层 |
| token 计量 | tiktoken-rs 或自研估算 | LlmAdapter usage + 估算兜底 |
| 凭据加密 | keyring（OS 钥匙串）+ ring（ChaCha20-Poly1305） | 明文不落盘，主密钥在钥匙串 |
| 签名/认证 | ed25519-dalek（包签名）；自管 token 或 JWT（接入认证） | 更新签名 + SDK/Web 鉴权 |
| 测试 | proptest / rstest / testcontainers | 回放、属性、沙箱逃逸测试 |

## 7. 里程碑路线图

1. **M1 垂直切片**（✅ 已完成 · v0.1.0）：`harness-core`（Session 日志 + 最小 Agent Loop + 事件清单 v0）+ 一个 LLM 适配器 + 一个工具 + JSONL 持久化 + CLI。跑通"问一句答一句、能调用一个工具"。
2. **M2 并发与真实工具**（✅ 已完成 · v0.2.0）：tokio 多会话、流式响应、bash/fs 工具、SQLite 持久化（WAL）、失败/重试/取消事件、**token 计量 + 基础压缩**。
3. **M3 可替换能力 + 安全基础**（✅ 已完成 · v0.3.0）：LlmAdapter/Sandbox/Persistence 多实现；事件总线（`EventBus`）+ 钩子（`HookRegistry`）；工具流水线（`approval` 阶段接通）；**凭据存储与注入（`EncryptedFileStore`）、审批策略（`ApprovalEngine`）、密钥遮蔽（`secret_mask`）**；figment 五层配置层叠（§21）；`harness-server` 落地 §24 JSON-RPC 2.0 over WebSocket（L2 接入形态就绪）。
4. **M4 插件系统 + 编排**（✅ 已完成 · v0.4.0）：wasmtime 插件宿主 + WIT + 能力声明/校验；静态注册宏；**子 agent（fork/spawn）+ agent 团队** + Intent/Task + workflow DAG + goal 系统。
5. **M5 前端形态 + 接入认证**（✅ 已完成 · v0.5.0）：axum server + Web UI + Tauri 桌面 + SDK/MCP  协议外露；**接入认证与租户识别起步**（JWT `[auth]` 签发/验签、claim 派生 scope、`harness-mcp` HTTP/SSE、`@open-harness/sdk`、React Web UI + Tauri v2 壳）。
6. **M6 平台化 + 打磨**（✅ 已完成 · v0.6.0）：**多租户隔离**、**事件 schema 迁移链**、**OTel 指标/审计**、**回放与契约测试门**；**Profile 层叠配置**。逐件状态（M6 清账 PR-A / PR-B / PR-C / PR-D / PR-E / PR-F / PR-G 标注）：tenancy `[code]`（PR-1/2）、Profile 层叠 `[code]`（§21 五层已落，见 §36.2）、**事件 schema 迁移链 `[code]`**（PR-C 已交付：DDL 链之外，`harness-core/src/event/migrate.rs` 给出 payload 的 `@0 → @1 → @2` 纯函数重放并接上导入路径；`harness-format` crate 仍按 2026-12 裁定不建，见 §17.4 对账注）、§17.2 13 类会话事件 `[code]`（PR-C 补齐 `system/message@1` / `session/end-seed@1`）、**OTel 指标/审计 `[code]`**（PR-B 已交付：`harness-telemetry` 第 13 个 crate + `harness-persist::AuditLog` 链式哈希，见 §18 对账注；`harness.update.*` 与审计的 wire 导出仍 `[spec]`）、**§32 归因索引 `[code]`**（PR-D 已交付：`harness-core/src/attribution.rs` 的行级倒排 + `supersedes` 漂移链、`file/change@1` 与其唯一生产者 §23 `post_process` diff、`change_blocks` / `attribution_checkpoint`（迁移 V9/V10）、`attribution/{lookup,history}` + 1012、§15.2 步 3 的重开重建；见 §32 与 §36.2 的 PR-D 对账注）、**门禁 `[code]`（PR-E）**、**重放与快照 `[code]`（PR-F）**与 **intent/task RPC 读面 + 1008 + `SessionLog` 结算（PR-G）**均已交付——§19 后 5 条契约测试全 `[code]`、§24.1 注册 **31** 个方法、SDK 同步 **31**。**注意边界**：`update/*@1` 与 `update/*` RPC 属 M7 本体、平台化验收属 M8，**不在 M6 内**——本行历史上把它们误算作 M6 欠项。
7. **M7 更新与发布（OTA）+ Skills 双落 + 审计 wire**：**OTA 线**——签名 manifest、核心自更新、插件热替换、灰度回滚、离线通道、`update/*` RPC（见 11、25）；**Skills 线**——Skill 一等公民数据模型、文件系统发现器、AgentLoop 注入与 SkillTool、`skill/*` RPC + install 通道（见 11）；**审计 wire**——`audit/*` 读面导出链式哈希视图（见 18）；**会话恢复协议配合重启**（见 15）。逐件状态（M7 A1–A5 / B1–B4 / C1 标注，详见 §36.2）：A1 信任原语 `[code]`、A2 插件热替换 `[code]`、A3 fetch/apply + 会话恢复 + CLI `[code]`、A4 灰度/回滚/离线 `[code]`、A5 `update/*` RPC + SDK + instrument `[code]`；B1 数据模型 + V14 + 四 kind `[code]`、B2 文件系统发现器 `[code]`、B3 注入 + SkillTool `[code]`、B4 `skill/*` RPC + SDK + CLI `[code]`；C1 `audit/*` wire RPC + SDK `[code]`（经 core `AuditReader` trait、server 不命名 SQLite，守 §18 红线；§24.1 已注册 **42**、SDK **42**、kind 仍 **37**、`SCHEMA_VERSION` 仍 **14**）；C2 Web UI Skills 面板 `[code]`（右栏 Inspector 第 9 标签 `SkillsPanel` + `SkillsState` 切片 + 五方法接线，纯消费既有 `skill/*`，不新增 RPC/SDK/kind/schema）。**注意边界**：**0.7.0 bump + tag（M7 完成）属 C3**——本行历史上把 `update/*@1` 误算作 M6 欠项。
8. **M8 性能达标与收尾**：按 20 的性能目标验收、安全测试门（沙箱逃逸/插件滥用）、平台化验收（10.4）。

> **对账（2026-12-31 · 减法裁决，见 `docs/harness-减法路线图与现状困境.md`）**：M8 三项按「无真实使用方推动的『加』一律 deferred、被证据或自身改动激活的『还债』优先」重排——
> - **性能达标（§20）→ deferred**：无外部规模/真实负载前不单独冲基准；
> - **平台化验收（§10.4 换 profile 接入 + 代码库分离）→ deferred**：零外部消费者，无回收路径；
> - **安全测试门 → 部分提前（被 `verify.run` 转正激活）**：`verify.run` 已上默认面（`dangerous + needs_sandbox`），故「危险工具/沙箱逃逸」子项提前；经核实其敞口**有界**（模型只选 `level`、argv 来自操作员 `[gate]`、走 §5.2 沙箱、可 `HARNESS_ENABLE_VERIFY=0` 一键关），CLI 无审批路径记为**接受决定**（升级触发条件见策略文档 §5）；
> - **认知层冻结**：`planner_enabled` 维持默认 false（仅长程开放探查手动开）、`tool_result_prune`/compaction 维持 opt-in——本仓「认知层四证伪定律」已四次同证其隔离收益被自适应 agent 抵消，**不再追加新认知开关**；已兑现的结构性护栏 `final_step_synthesis`（默认 true）与 `verify.run`（默认面 + 裸调用 L0）收口不再动。

## 8. 风险与对策

| 风险 | 对策 |
|---|---|
| 插件生态弱于 JS | wasm 插件 + WIT 规范化；脚本引擎兜底；核心能力全走 trait，避免插件需求反噬核心 |
| 开发速度慢 | 先垂直切片打通闭环，再横向铺能力；核心 trait 一次建模到位，减少返工 |
| 事件模型扩展难（enum 难加变体） | 事件用 `enum` 内核 + 插件自定义事件走"外部 payload + 类型标记"，不改核心 |
| 沙箱跨平台差异大 | 平台实现隔离在 `harness-sandbox` 后端，测试矩阵三平台各跑一遍 |
| 模型 API 变动频繁 | LlmAdapter 薄层 + 适配器独立 crate，API 变动只改对应适配器 |
| 上下文爆掉（长会话） | token 预算 + 可插拔压缩 + 溢出通道（见 12），压缩结果也记事件 |
| 凭据泄漏 | 加密存储 + 主密钥在钥匙串 + 显示/日志遮蔽 + 最小 scope 读取（见 13） |
| 插件越权/逃逸 | manifest 能力声明 + 注册校验 + wasmtime 资源上限 + 逃逸测试（见 5.3、19） |
| 跨租户串数据 | scope 树隔离 + 编译期 newtype + 运行时双重校验 + 契约测试（见 16） |
| 崩溃丢事件/半写 | SQLite WAL + 事件校验 + 重放/截断恢复协议（见 15） |
| 事件 schema 破坏性变更 | 版本化 + 迁移链 + 旧日志兼容测试（见 17） |

## 9. 与 DSH 的对照（为什么照搬这些设计）

| DSH 设计 | Rust 版对应 |
|---|---|
| Cordis 插件框架（Fiber/副作用可逆） | 插件宿主 + Context 句柄 + 逆序清理 |
| 事件溯源会话日志（唯一真源） | `harness-core` 的 Session 日志，原样保留 |
| 能力 Seam（Definition/Provider/Consumer） | trait + 注册表 |
| Profile / Bundle 分层 | Profile 配置组合；插件包 = 配置 + wasm/静态代码 |
| 三个事件域（会话/agent/能力） | 事件总线分区：session-events / agent-events / capability-events |
| 品牌化 ID（编译期防串用） | newtype（`SessionId`/`ToolCallId`），Rust 天然支持 |

## 10. 平台化演进：为其他产品提供底层支持

> 结论：可以，而且这是本设计的目标之一——"同核不同壳"（CLI/Web/桌面/SDK 共用 `harness-core`）本来就是为底层支持预留的形态。
> 现成参照：DSH 的 Python SDK 运行时 wheel 打包同一个 dsh CLI（换 `sdk` profile），即"一个 harness 底层支撑多个产品"的已落地案例
> （出处：知识库 → deepseek-harness-原理与架构.md →「架构分层 / 应用形态」）。

### 10.1 三个层次的接入

| 层次 | 形态 | 其他产品怎么用 |
|---|---|---|
| **嵌入式库** | 其他 Rust 产品直接依赖 `harness-core` / `harness-tools` | 把 agent 循环、会话日志、工具流水线当模块嵌入自己的程序 |
| **本地服务** | `harness-server`（axum + JSON-RPC/WebSocket）独立运行 | 任何语言的产品通过 SDK/协议连上来：发消息、订阅事件流、调工具 |
| **运行时宿主** | Profile/Bundle 组合 | 其他产品只是**另一个 profile**：换一套工具、模型、沙箱、插件，内核不变 |

第三层最彻底——其他产品 = 本 harness 的一个配置组合。

### 10.2 平台化必须守住的 5 个条件

1. **协议与 schema 版本化**：事件模型、RPC 协议、工具 schema 一旦被外部依赖就进入 semver 承诺；事件类型靠"核心 enum + 插件自定义事件（外部 payload + 类型标记）"扩展，不改核心也能加新类型。
2. **SDK 必须是薄层**：Python/TS SDK 只做协议编解码与事件转发，业务逻辑全在服务端，核心升级不破坏下游。
3. **沙箱可替换 = 执行环境可搬**：`Sandbox` trait 后端指向远程 SSH/容器 exec host 后，文件系统、进程、工具一起搬过去——其他产品可挂入自己的执行环境（产品差异化的关键口子）。
4. **插件 wasm 化**：第三方产品以 wasm 插件形态接入（注册工具、订阅事件、提供适配器），不要求对方是 Rust 项目。
5. **品牌化 ID + 服务隔离**：`SessionId`/`ToolCallId` newtype 防串用；服务隔离让不同产品看到不同能力集（对标 DSH 的 `ctx.scope`）。

### 10.3 稳定性治理（底层化的代价）

- 底层化 = 承诺 API 稳定：插件声明兼容范围（对标 DSH 的 `engines.dsh` 比对），升级需迁移通道。
- "底层"与"好用"的张力：trait 化能力边界越厚，深度定制越费劲；刻意让"默认路径简单、深度路径靠插件"，不要把一切堆进核心。
- 核心 crate 按 semver 发布，协议版本号随事件 schema 演进；破坏性变更进专门的迁移窗口。

### 10.4 里程碑补充

- **M5 扩展**：axum server + Web UI + Tauri 桌面 + SDK/MCP 协议外露（薄层 SDK）。
- **M8 增加平台化验收**：用一个假想产品（仅配置文件 + 一个 wasm 插件）跑通"换 profile 接入"，验证 10.2 的 5 个条件闭环（与 §7 M8 对齐）。
- **M8 追加代码库分离验收（v0.17）**：首个外部产品（如 ADE）与 harness 分属独立仓库，验证 §35 的依赖矩阵与禁止形态——若仅凭 `Cargo.toml` + SDK 无法跑通产品侧，视为平台化回归。

## 11. OTA 更新机制（远程升级）

> 结论：可以，而且 wasm 插件架构让 OTA 比传统桌面软件更顺——插件是数据（wasm + 配置）而非链接进二进制的代码，可热替换、可回滚。

### 11.1 三个更新层面

| 层面 | 机制 | 特点 |
|---|---|---|
| 核心二进制 | 下载新二进制 → 校验签名 → 原子替换 → 优雅重启 | 需要重启；平台差异大 |
| wasm 插件 | 版本化插件包 → 校验 → 热换 active 版本（无需重启） | 秒级生效、可回滚，OTA 的主要战场 |
| 配置 / Bundle | 版本化 bundle + 校验和 → 换 profile | 与插件同通道，可灰度 |

### 11.2 核心二进制自更新（平台差异）

- **Linux/macOS**：下载到临时目录 → 校验签名 → 原子 rename / 符号链接切换 → 优雅重启（systemd / supervisor）。
- **Windows**：运行中的 exe 无法直接覆盖——"swap + relaunch"：下载到临时文件，拉起更新器等主进程退出后改名替换再启动；或版本化目录 + 启动器选择最新版。
- **桌面端（Tauri）**：内置 updater 负责签名下载与重启。
- **服务器**：单二进制 + 蓝绿 / 滚动重启；`harness-server` 尽量无状态化，对更新友好。

### 11.3 插件 OTA（热替换，无需重启）

1. 插件注册表持有多版本：`(plugin_id, version, wasm_hash, config)`。
2. 更新通道拉取新版本 → 校验签名与哈希 → 原子切换 active 版本 → 重新执行注册（工具/事件订阅）→ 旧版本保留 N 份。
3. 回滚 = 切回上一版本，秒级完成。
4. 事件总线广播 `update/*` 事件（available / downloaded / applied / rollback），产品可感知升级状态。

### 11.4 安全与可靠性要求（OTA 的及格线）

- **签名**：二进制与插件包用 ed25519 签名，安装前校验，防供应链攻击。
- **版本兼容**：插件声明兼容的核心版本范围（对标 DSH `engines.dsh`），不兼容拒绝安装。
- **灰度与回滚**：按比例 / 金丝雀发布，健康检查失败自动回滚；保留 N-1 版本。
- **原子性**：先装临时、验证、再切换；运行态永不处于半更新状态。
- **更新源**：签名 manifest 端点或制品仓库（企业可自建，支持离线 / 隔离环境）。

### 11.5 架构落点

- 新增 `harness-update` crate：更新服务（核心 + 插件 + bundle 的 manifest 拉取、校验、暂存、激活、回滚）。
- 插件宿主注册表扩展为版本化包管理；`Sandbox` 若指向远程 exec host，更新可下发到远端。
- 更新走事件总线，配合 10.2 的稳定性治理（semver + 兼容范围）构成完整发布链。

### 11.6 更新状态机（harness-update）

```mermaid
stateDiagram-v2
    [*] --> idle
    idle --> checking: 周期检查 / 手动触发
    checking --> idle: 无可用更新
    checking --> downloading: 发现新版本
    downloading --> verifying: 下载完成
    downloading --> failed: 下载失败 / 超时
    verifying --> staged: 校验通过（签名 / 哈希 / 兼容范围）
    verifying --> failed: 校验失败（拒绝安装）
    staged --> activating: 激活窗口（核心重启 / 插件热替换）
    staged --> idle: 暂存超时 / 放弃
    activating --> active: 激活成功
    activating --> rollback: 激活失败
    active --> idle: 稳定运行，清理暂存
    active --> rollback: 健康检查失败 / 灰度回滚
    rollback --> active: 回滚到旧版本成功
    rollback --> failed: 回滚失败
    failed --> idle: 重试 / 人工恢复
```

| 状态 | 语义 | 进入条件 | 对外事件 |
|---|---|---|---|
| `idle` | 空闲，无更新任务 | 启动 / 上一轮完成 | — |
| `checking` | 拉取签名 manifest，比对版本 | 周期或手动触发 | `update/available`（发现新版本时） |
| `downloading` | 下载新二进制 / 插件包到临时目录 | 发现可更新 | `update/downloading` |
| `verifying` | 校验 ed25519 签名、哈希、兼容范围 | 下载完成 | `update/verified` |
| `staged` | 暂存就绪，等待激活窗口（非重启型插件可立即激活） | 校验通过 | `update/staged` |
| `activating` | 切换 active 版本；核心=原子替换+重启，插件=重跑注册 | 激活窗口到达 | `update/activating` |
| `active` | 新版本生效，进入观察期 | 激活成功 | `update/applied` |
| `rollback` | 切回 N-1 版本（秒级，插件无需重启） | 激活失败 / 健康检查失败 / 手动 | `update/rollback` |
| `failed` | 终态失败，保留现场可重试 | 校验 / 下载 / 回滚失败 | `update/failed` |

要点：

- **校验失败即拒绝安装**（`verifying → failed`），运行态从不接触未验证内容。
- **插件热替换可在 `staged` 直接激活**，核心二进制必须等重启窗口——两者在状态机里是同一结构，只是 `staged → activating` 的等待时长不同。
- **回滚是第一条腿**：`active` 有观察期，健康检查或灰度指标不达标自动 `rollback`；回滚本身失败则 `failed` 留现场。
- 每个状态转换同时发 `update/*` 事件（11.3），产品与监控可全程感知。

### 11.7 状态机补充细节（v0.5）

- **重试语义**：`failed → idle` 的"重试"默认自动——指数退避 + 重试上限；超限后停在 `failed` 等人工介入，防止坏更新无限重试打爆网络。
- **观察期标准**：`active` 的观察期以健康检查为准（进程存活 + 活跃会话可恢复 + 关键指标达标），灰度指标不达标自动回滚；观察期长度与指标集由配置定义。
- **与会话恢复衔接**：`activating` 前先对活跃会话做 checkpoint（见 15）；重启后从日志恢复，未完成的 step 标 `attempt/cancelled`，不虚构模型历史。

## 12. 上下文与 Token 管理（v0.5 必补）

> 缺口的理由：没有上下文管理的 agent harness 长会话必爆窗口，是平台化的生死线。DSH 标配 `dsh-token-meter`、`dsh-compaction-*`、`dsh-spill`。

- **token 计量**：`LlmAdapter` 返回真实 usage；无 usage 的模型用估算兜底（tiktoken-rs 或自研）。计量结果进指标（见 18）与预算决策。
- **上下文窗口预算**：每次请求前检查——预留模型输出 + 工具结果的余量，超预算先触发压缩，再不行才溢出。
- **可插拔压缩策略**（`Compaction` trait，对标 DSH compaction-basic / tool-result-pruner / image-offload）：
  - 基础压缩：把早期历史折叠为摘要（摘要本身记事件）；
  - 工具结果裁剪：大输出截断/折叠，保留引用；
  - 图片降载/丢弃：按预算降分辨率或移除。
- **溢出通道（spill）**：超窗内容导出到外部存储（文件/知识库），日志仍是真源，回放时从外部取回或按引用重建。
- **压缩是派生视图上的操作**：压缩结果以 `compaction/apply` 事件追加，模型历史仍可从同一组事件回放——不破坏"唯一真源"。

> **planner 设计注（4/23 补，含今日 compaction A/B 负结果）**：为定位整仓 review 那次 in≈70 万 token 的爆点是否为「compaction 没生效」，做了一次同 prompt、同 HEAD 的受控 A/B（唯一变量＝`context.window_tokens`）：A 默认 128K → `Completed steps=14`、`compactions=0`、in≈64.4 万；B 压到 8000 逼触发 → `Completed steps=16`、`compactions=1`、in≈**109.8 万**（不降反升）。**两条硬结论**：①即使阈值低到几乎每步都 over，loop 里「每回合只折一次」的 latch（`compacted` 标志）也让它折完首次就不再管，历史随后照样涨回去——「让现有 compaction 触发」≠「让历史保持紧凑」；②那唯一一次折叠没省下 token，因为成本大头是**旧的大块工具结果被逐步回灌**（一次 `fs.read` 就 30 KB×N），而非早期对话。**据此修正**：治「无界探查」应从源头减少探查（先规划要读哪几处），而非事后压缩——**planner 优先于 tool_result_prune**。故落地 `LlmConfig.planner_enabled`（见 §29 首步强制规划注，默认关）作为 agent 认知层第一块砖，复刻末步收口的低风险纪律（结构强制、临态注入、0 新 kind/RPC/DDL）。`tool_result_prune` 策略（`CompactionPolicy` 现仅 `Off|Basic`，从未实现）列为平行待办，排在 planner 之后按需启动；完整方案与证伪门见 `docs/agent-planner-plan.md`。
>
> **Phase 3 实测回扣（同日）**：上述推断得到真实模型 A/B 支持——同 prompt、同 HEAD、默认 window、`max_steps_per_turn=16`，唯一变量 `--set llm.planner_enabled`，planner ON 使 total token **588,512 → 326,686（−44.5%）**、steps **16（撞满）→ 10（提前自收）**、报告质量不低于基线且更结构化（B 日志首步 `finish=Stop tool_calls=0 text=## 执行计划` 证实强制 tool-less 计划步确实触发）。即「从源头减少探查」确为比「事后压缩」更有效的 Levers，方向成立；`planner_enabled` 默认仍关，是否转正需显式决策（影响全现网默认）。

## 13. 凭据、审批与认证（v0.5 必补）

> 缺口的理由：只有"签名/沙箱"没有凭据与审批，安全缺两条腿；平台化对外服务时接入认证是硬前提。DSH 标配 `dsh-credentials`、`dsh-user-approval`、`dsh-authorization`、`secret-mask`。

- **凭据存储与注入**：主密钥在 OS 钥匙串（keyring），凭据用 ChaCha20-Poly1305 加密落盘，**明文不落盘**；LlmAdapter 与工具通过 `ctx.credentials` 按 scope 读取，插件不直读明文。
- **密钥遮蔽**：显示层与日志/事件统一 `secret-mask`，凭据只露尾部；审计日志同样打码。
- **审批策略**：危险工具（bash 写、删除、网络、凭据读取、远程执行）先触发 `approval/request` → 策略裁决（自动放行 / 需用户确认 / 拒绝）→ `approval/decision` 事件；带超时语义，超时按策略默认值处理（默认拒绝）。
- **接入认证**：SDK/Web 连 `harness-server` 需认证（自管 token 或 JWT）；**租户识别进认证 claim**，服务端无状态校验，配合 16 的多租户隔离。

## 14. 多 Agent / 子 Agent 编排（v0.5 必补）

> 缺口的理由：文档只有单 Agent loop；对"底层支持"定位，多 agent 协作是高频需求。DSH 标配 `dsh-subagent`、`dsh-agent-team`、`dsh-workflow`、`dsh-goal`。

- **子 agent**：`spawn`（独立会话）/ `fork`（继承父会话上下文）两种，进程内与独立进程两种宿主（对标 DSH fork-in-process / spawn-in-process）；子 agent 结果回传 `subagent/result` 事件。
- **agent 团队**：`ctx.agents` 注册表 + 角色分配 + 任务分发（inbox / 委派），团队层有自己的 scope（见 16）。
- **workflow 编排**：DAG 阶段编排引擎（phase / pipeline / barrier），可脚本化描述（对标 DSH workflow）。
- **goal 系统**：长目标驱动，goal 状态机（active / blocked / done）跨轮次持续，会话恢复后 goal 仍在（见 15）。
- 编排事件走 agent-events 域：`subagent/spawn`、`subagent/result`、`team/assign`、`workflow/phase`、`intent/version`、`task/state`、`checkpoint/hit`（后三类见 17.3，v0.15 新增）。

### 14.1 Intent（意图，v0.15 新增 · v0.17 产品中立化）

> 意图（Intent）是 agent 编排层的通用抽象：把自然语言目标结构化为 `goal / acceptance / constraints / context_refs`，由 `harness-orchestration` 管理；每次修改 = 新版本，旧版本不可变冻结；约束可由审批拒绝/回归失败自动沉淀。外部消费者用法见 §31。

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Intent {
    pub id: IntentId,                       // newtype
    pub version: IntentVersion,             // u32，每次修改 +1
    pub goal: String,
    pub acceptance: Vec<String>,            // 验收标准
    pub constraints: Vec<Constraint>,       // 硬/软约束，来源可追溯
    pub context_refs: Vec<ContentRef>,      // 固定注入区引用（见 12；产品侧用法见 §31）
    pub parent_id: Option<IntentId>,        // 派生关系
    pub status: IntentStatus,               // active | superseded | dropped
    pub superseded_by: Option<IntentId>,
    pub scope: Scope,                       // 归属租户/产品（见 16、27）
    pub created_by: ActorId,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Constraint {
    pub text: String,
    pub source: ConstraintSource,           // user | approval_reject { approval_id } | regression_fail { event_id }
}
```

### 14.2 Task（任务，v0.15 新增 · v0.17 产品中立化）

> 任务（Task）是 agent 编排的最小可分派单元；**Task 是 §22 turn 与 §33 gate 的绑定单元**——一个 task 对应 1..n 个 turn（`SessionId` 复用 §17.1），依赖边携带门禁等级（§33 `TaskDependency`）。外部消费者用法见 §31。

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Task {
    pub id: TaskId,                                      // newtype
    pub intent_id: IntentId,
    pub intent_version: IntentVersion,                   // 冻结当时版本
    pub parent_id: Option<TaskId>,
    pub title: String,
    pub deps: Vec<TaskDependency>,                       // 见 33
    pub status: TaskStatus,                              // pending | running | blocked | waiting_approval | done | dropped
    pub gate_results: HashMap<GateLevel, GateVerdict>,   // 见 33
    pub result: Option<TaskResult>,
    pub session_id: SessionId,                           // 关联的会话（1:1 或由 workflow 1:N）
    pub scope: Scope,
    pub started_at: Option<i64>,
    pub finished_at: Option<i64>,
}
```

### 14.3 Checkpoint（检查点，v0.15 新增 · v0.17 产品中立化）

> 检查点（Checkpoint）是轨迹上由人预设的挂起点，agent 命中时 Loop 进入 §22.1 `checkpoint_wait`，等待放行 / 插入指令 / 终止。外部消费者用法见 §31。

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Checkpoint {
    pub id: CheckpointId,
    pub session_id: SessionId,
    pub at_event_id: EventId,                // 锚定事件（见 17.1）
    pub created_by: ActorId,
    pub status: CheckpointStatus,            // armed | hit | released | cleared
}
```

> **对账（v0.23）**：本节的 `Checkpoints` 表已落——`harness-core/src/checkpoint.rs` 的类型逐字对齐上述五个字段（无多余字段），`harness-persist/src/schema.rs` 的 V3 建表 `checkpoints(id PRIMARY KEY, session_id, at_event_id, created_by, status, created_at)` + `idx_checkpoints_session`，`SqliteCheckpointStore` 实现 `CheckpointStore`（`arm` / `get` / `set_checkpoint_status` / `list_armed` / `clear`），并由 `SessionPersistence::checkpoint_store()` 暴露给 `harness-server`（默认复用事件日志同一 pool，故不存在“事件已落但检查点丢”的双库分叉）。无 `checkpoint/get` / `checkpoint/list` RPC（§24.1 只定三方法），读回目前靠 `checkpoint/hit@1` 事件流。

## 15. 会话恢复与崩溃一致性（v0.5 必补）

> 缺口的理由：有 append-only 日志但没有 checkpoint/恢复协议；OTA 重启期间进行中的 turn 无人接管。DSH 标配 `dsh-session-auto-resume`、`dsh-session-checkpoint-policy`。

- **checkpoint 与刷盘**：SQLite WAL 模式保证事件追加的崩溃一致性；checkpoint 标记（如每 N 条或每 turn 一次）记录"已安全刷盘"水位。
- **崩溃恢复协议**：启动时从日志重放，检测半写/未完成事件（事件带长度前缀 + 校验和），截断到最后一个完整事件；回放 = 从同一组事件重新投影，无需额外状态。
- **进行中 turn 的恢复**：`turn/start` 已记而未 `turn/end` → 标 `interrupted`，恢复后按策略自动重派或等用户（对标 DSH auto-resume）。
- **OTA 重启保护**：`activating` 前先 checkpoint；重启后从日志恢复活跃会话；未完成 step 记 `assistant/attempt`（cancelled），不虚构历史。

### 15.1 checkpoint 分层（v0.16）

三种 checkpoint 语义不同、共库分表：

| 类型 | 语义 | 触发 | 落盘表 | 关联 |
|---|---|---|---|---|
| **刷盘水位** | 已安全刷盘的最大 `seq`，崩溃时截断到最后一个完整事件 | 每 N 条 / 每 `turn/end` | `session_meta.last_flush_seq` | 本节 · §17.1 长度前缀+校验和 |
| **重放快照** | 从 `seq=X` 起的状态物化（消息历史 / 工具结果引用 / token 计数 / 上下文哈希），供 §34 分支重放起点 | 每 `turn/end` + 每 N 事件（默认 200，见 §29 `replay.snapshot_every_n_events`）—— **`[code]`（M6 清账 PR-F）**：写侧只有 §34 的重放引擎一个生产者（`ReplayEngine::record_progress`），`replay.snapshot_keep_per_branch = 0` 即整条路径关闭 | `replay_snapshots(session_id, branch, seq, event_id, state_blob, checksum, created_at)` | §34 · §29 `ReplayConfig` |
| **归因索引检查点** | 索引重放起点（`file/change@1` 序列水位），避免冷启动全量重建 | 每 M 次 `record_change`（默认 500，见 §29 `attribution.checkpoint_every_n_records`） | `attribution_checkpoint(session_id, last_event_id, rebuilt_at)` | §32 · §29 `AttributionConfig` |

### 15.2 崩溃恢复顺序（v0.16）

启动时按下列顺序执行，任一步失败进入 `interrupted` 并拒绝新 turn（`BUSY` 1007）：

1. **事件日志截断**：按 §17.1 长度前缀 + 校验和检测半写，从后向前截到最后一个完整事件；截断位置写入 `session_meta.last_flush_seq`。
2. **重放快照验证**：加载 `(session_id, branch=main)` 最新一条快照，比对 `state_blob.context_hash`（§17.2 `request/context`）与截断后事件重放的哈希；不一致 → 丢弃快照并回退全量重放。**`[code]`（M6 清账 PR-F）**：快照不再是零命中——`harness-persist/src/replay.rs` 的 `SqliteSnapshotStore` 是 `replay_snapshots` 的写者，写侧在 `save` 前就拒绝 checksum 不符的状态（`:113`），读侧每次重算 `checksum(state_blob)` 并调 `SnapshotState::verifies()` 复核 `context_hash`，两者任一不符即当行作废、按全量折叠回答（丢弃路径测试 `a_torn_row_is_deleted_on_read_and_a_second_reader_sees_nothing`，一致性本身由 `harness-server/tests/e2e.rs::snapshot_consistency_contract` 从第二个进程断）。注意**校验对象是 `(session_id, branch)` 二元**：主干与分支同表按 `branch` 列隔离（§15.3），一个分支的快照永远不参与主干的恢复。
3. **归因索引重建**：加载 `attribution_checkpoint` 水位 → 重放 `file/change@1` 事件到 `last_flush_seq` → 恢复内存 `AttributionIndex`；索引与事件不一致 → 全量重建（更新 `rebuilt_at`）。
4. **进行中 turn 恢复**：有 `turn/start` 未 `turn/end` → 标 `interrupted`，按 §15 auto-resume 策略重派或等用户。
5. **检查点重挂**：从 §14.3 `Checkpoints` 表加载 `status=armed` 项，重新挂到 Loop 的 `agent/pre-checkpoint` hook（见 §22.1）。**`[code]`（v0.23）**：`harness-server` 的 `warm_pending_checkpoints` 在 build 期 `list_armed(None)` 入 `ServerState` 的 per-session `CheckpointWatch`；`at_event_id` 解析不到的（其事件已被步 1 截断）置 `cleared` 并 `tracing::warn!`，不重新挂一个永不命中的闸门。步 2 / 步 3 仍 `[spec]`（§15.3 快照与 §32 索引未开工）。
6. **OTA 场景**：若 §11.6 状态机停在 `activating / active(观察期)`，按 §11.7 判定是否触发 `update/rollback`。

### 15.3 SnapshotStore 契约（v0.16）

> §34 重放引擎的 `snapshots: SnapshotStore` 在此定义；实现由 `harness-persist` 提供（SQLite），`harness-replay` 只依赖 trait。

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplaySnapshot {
    pub session_id: SessionId,
    pub branch: BranchId,
    pub seq: u64,                       // 快照水位：本 seq 之前（含）的事件已全部物化
    pub event_id: EventId,              // 与 seq 二元定位，防重放分叉
    pub state: DerivedState,            // 消息历史 + 工具结果引用 + token 计数 + 上下文哈希
    pub created_at: i64,
    pub checksum: Sha256Digest,         // 与 §17.1 信封校验一致，防半写
}

pub trait SnapshotStore: Send + Sync {
    fn save(&mut self, snap: ReplaySnapshot) -> impl Future<Output = Result<(), SnapshotError>>;
    fn load_latest(&self, session: &SessionId, branch: &BranchId) -> impl Future<Output = Result<Option<ReplaySnapshot>, SnapshotError>>;
    fn load_at(&self, session: &SessionId, branch: &BranchId, seq: u64) -> impl Future<Output = Result<Option<ReplaySnapshot>, SnapshotError>>;
    fn gc_before(&mut self, session: &SessionId, branch: &BranchId, seq: u64) -> impl Future<Output = Result<u32, SnapshotError>>;
}
```

保留策略：每分支最多 N 份（默认 20，见 §29 `replay.snapshot_keep_per_branch`），LRU 淘汰；主分支与重放分支共用同一表，按 `branch` 字段隔离；GC 在 `session/branch_promoted@1` 与 `replay/promote` 完成后触发。

> **对账（v0.22）**：本节曾为 `[spec]`——`SnapshotStore` / `ReplaySnapshot` / `DerivedState` 类型在工作区 0 命中，`replay_snapshots` 表已建但不写。**M6 清账 PR-F 起此账已清**（下表与下方 PR-F 对账注为准）。
>
> **对账（M6 清账 PR-F）——本节契约落地，三处相对上方草图的刻意偏离**：
>
> **（一）类型名**：契约类型是 `harness-core/src/replay.rs` 的 `SnapshotState`，不是草图的 `DerivedState`——`DerivedState` 在 §17.2 已另有所指（一次 `request/header` 的派生上下文），复用同名会让 §15.2 步 2 的比对对象含糊。`ReplaySnapshot` 六字段与草图逐字相同（`session_id / branch / seq / event_id / state / created_at / checksum`）。
>
> **（二）`checksum` 不是 sha256**：草图写 `Sha256Digest`，实现复用 §17.1 信封的哈希——`crc32fast::hash(state_blob)` 的 4 字节大端（`replay.rs:139`）。理由是这份校验的唯一契约是**检测半写**（一次 `save` 崩在中间），而 §17.1 事件帧的 `[len][crc32][json][\n]` 做的正是同一件事，复用同一个函数就不引入第二种哈希 crate；**防篡改不属于这里**——那是 §18 审计通道的职责，它对行链 sha256 是刻意的。把快照当防篡改证据读会读出一个只有 32 位强度的承诺，所以文档在此写明边界：快照是**缓存**，事件日志才是事实（`harness-persist/src/replay.rs` 模块注第一条）。
>
> **（三）trait 形状收窄**：`SnapshotStore` 实际是 `save / load_at / load_latest / gc_before / keep_last` 五个 `async_trait` 方法（`replay.rs:148`），比草图多一个 `keep_last`——§15.3 的「每分支最多 N 份、LRU 淘汰」若只靠调用方先 `gc_before` 再 `save`，淘汰点就得知道表里有什么（多一次读且非原子）；`keep_last` 让它成为存储层的一条语句，且**按 `(session_id, branch)` 分别计**（测试 `retention_is_per_branch_so_a_noisy_branch_cannot_eat_the_trunk`：一条狂写分支不能吃掉主干的配额）。同样有意**没有 `update`**：快照是对过去某次折叠的事实，可改就让 §15.2 步 2 的「丢弃并回退全量」不可达。
>
> **GC 触发点**：§15.3 上注写的「`session/branch_promoted@1` 与 `replay/promote` 完成后触发」本轮只落了后半——`ReplayEngine::promote` 在提升事务里丢弃该分支的中间快照、保留最新一条（提升后分支读起来就是主干，中间快照不再是回答的代价）。**落点**：`harness-core/src/replay.rs:71`（`SnapshotState`）、`:139`（`checksum`）、`:148`（`SnapshotStore`）、`harness-persist/src/replay.rs`（`SqliteSnapshotStore` + `SqliteReplayStore`）、`schema.rs` 的 **V12 `replays`** 表（`SCHEMA_VERSION` 11 → **12**：快照表 V1 就有，需要新迁的是 §34 记录本身——一个进程外仍要能被 `replay/status|diff|promote` 指到的 what-if）。可重跑命令见 §36.4 的 PR-F 段。

## 16. 多租户与数据隔离（v0.5 必补）

> 缺口的理由："服务隔离"只有一句话，多个产品共用一个 harness 实例时数据/凭据/审计必须按租户隔离，否则企业级平台化落不了地。DSH 用 `ctx.scope` 做服务隔离。

- **租户边界 = scope 树**：`tenant → product → session`，所有 ID（SessionId、ToolCallId、凭据 scope）带 scope 前缀；不同租户看到不同服务实例（对标 DSH 服务隔离）。
  _实现落点（v0.21 / M6 PR-1）_：段路径树落为 `ScopeId` 的真实 API（§27）；`SessionId` 仍为 `ses_<uuid>` 形态（不改 wire），租户归属由持久化列 `session_meta.scope` / `events.scope` + 运行时校验保证——“ID 带 scope 前缀”现阶段以双重校验实现，而非编码进 id。
- **隔离面**：会话数据、凭据（见 13）、工具权限、配置视图、审计日志全部按 scope 划分。
  _实现落点（v0.21）_：会话读写已闭环——`session/start` 按连接租户创建（scoped-create），`session/get|send|cancel|export` 走 `SessionManager::get_in`，`session/list` 走 `list_in` → `SessionPersistence::list_sessions_visible`（带默认实现，后端可用 `WHERE` 覆盖）；持久化 schema 无需迁移（scope 列自 M2 就在，`SCHEMA_VERSION` 不动）。凭据/审计分区维持 M3/M5 现状，本 PR 未改。
- **双重校验**：编译期 newtype（品牌化 ID 防串用）+ 运行时每次存取校验 scope 归属；跨租户访问默认拒绝。
  _实现落点（v0.21）_：闸门下沉到 core——`open_in`/`get_in` 先过可见性判定（**含已缓存句柄**），安全不再全压在调用方；`harness-server::require_scope(session, want, tree)` 保留为第二道防线。对不可达租户的**已存在**会话回答 `SCOPE_DENIED`（1003）而非 `SESSION_NOT_FOUND`，避免用错误 scope 重开会话时绕过闸门（`ensure_session` 是幂等的，磁盘 scope 才是权威）。
- **广播分区**：EventBus 按 scope 过滤订阅者，跨租户事件不串（含 update/*、approval/*）。
  _实现落点（v0.21）_：`EventBus::subscribe_filtered(scope)` 保持精确相等（等价 `tree=false`），新增 `subscribe_scoped(scope, tree)` 放行祖先→后代；MCP SSE 按 `[auth].scope_tree` 选档。
- **验收**：契约测试覆盖"跨租户访问被拒"路径（见 19）。
  _实现落点（v0.21）_：`harness-core` 单测覆盖 `ScopeId` 段边界祖先判定与 `SessionManager` 租户行为；`harness-server/tests/e2e.rs` 有 `cross_scope_request_is_denied` / `scoped_create_puts_session_in_connection_tenant` / `scope_tree_parent_reads_child_session` / `scope_tree_disabled_by_default`；`harness-mcp` 有 `sse_tree_mode_forwards_descendant_events`；`harness-orchestration` 有 `subagent_inherits_parent_scope` / `fork_refuses_foreign_parent_unless_tree_is_open`。

## 17. 事件模型清单与 schema 演进（v0.5 补，v0.6 字段级细化）

> 缺口的理由：只说"enum + 强类型 payload"，没给事件清单与演进机制——这是实现与契约测试的基础。DSH 有 13 种核心事件变体与 v0→v4 迁移链。

### 17.1 事件信封（SessionEvent 公共字段）

所有事件共用一个信封，payload 按 kind 判别（判别联合）：

| 字段 | 类型 | 说明 |
|---|---|---|
| `seq` | `u64` | 单调递增序号，与 `session_id` 构成主键 `(session_id, seq)` |
| `event_id` | `Option<EventId>` | 自身身份（v0.23）：后端在 append 事务内铸造随机 uuid，与 `seq`/`ts` 同为后端权威。**经 store 写入的事件必为 `Some`；纯内存构造（测试 fixture、投影修复）为 `None`**——它是 `parent_event_id` / §14.3 `at_event_id` / §15.3 `event_id` 三个锚点的指向对象。线上序列化是**裸 uuid**（newtype `serde(transparent)`），`ses_`/`ev_` 类前缀只在 `Display` 形式里 |
| `ts` | `i64`（毫秒 UTC） | 事件写入时间 |
| `kind` | `&str` | 类型 + 版本号，如 `turn/start@1` |
| `payload` | 判别联合 | 按 kind 判别的强类型 payload（见 17.2 / 17.3） |
| `session_id` | `SessionId`（newtype） | 归属会话 |
| `scope` | `ScopeId`（newtype） | 租户/产品 scope（见 16），写入时校验归属 |
| `parent_event_id` | `Option<EventId>` | DAG 父节点：并行/重试/分支时指向父事件（v0.11；外部消费者轨迹映射见 §31） |
| `branch` | `BranchId` | 分支标识：主分支 `main`；分支重放产生 `branch_1`…（v0.11） |
| `task_id` | `Option<TaskId>` | 归属任务（见 14.2）；编排/门禁/重放事件必填（v0.15） |
| `intent_version` | `Option<(IntentId, IntentVersion)>` | 关联意图版本（见 14.1），供归因跳转直读，缺省时经 §32 join（v0.15） |

信封校验：长度前缀 + 校验和（配合 15 的崩溃恢复与半写截断）。**DAG 语义**：`seq` 仍全局单调（线性写序），`parent_event_id` 表达图结构——并行子事件共享同一父节点、重试指向原事件、分支重放从父节点起分裂（外部消费者轨迹映射例见 §31）。

**父节点规则表（v0.23 · 唯一权威，与 `harness-core/src/loop_engine.rs` 模块头逐字对齐）**：`TurnRecorder` 持 `TurnAnchors` 记录本轮已落库事件的 `event_id`，每个事件按本表取父；表外 kind（如编排侧自行 append 的事件）回落为“上一个事件”。

| 事件 | parent |
|---|---|
| `user/message@1` | —（turn 根） |
| `turn/start@1` | 本轮 `user/message@1` |
| `step/start@1` | 上一步 `step/end@1`，首步为 `turn/start@1` |
| `request/context@1` / `request/header@1` | 本步 `step/start@1` |
| `assistant/attempt@1`（同步内全部尝试） | 本步 `request/header@1` |
| `assistant/message@1` | 本步 `step/start@1` |
| `tool/call@1` | 本步 `assistant/message@1` |
| `tool/result@1` | 对应的 `tool/call@1` |
| `step/end@1` | 本步 `step/start@1` |
| `compaction/apply@1` | `turn/start@1` |
| `checkpoint/hit@1` | 触发挂起的锚点事件 |
| `turn/end@1` | `turn/start@1` |

两条裁定：（1）**重试是兄弟不是链**——同一 `request/header@1` 下的多次尝试共享父节点，按本表“并行子事件共享同一父节点”实现；链式会把重试降级成串行历史。（2）**仅同会话内建父**——事件按 session 分片存储，跨会话的 id 无法解析（§34 子 agent 指向父会话事件未开工）。写入侧统一走 `EventDraft`（`harness-core/src/persist.rs`）：`Session::append_draft(payload, &EventDraft{event_id, parent, branch, task_id, intent})`，`task_id`/`intent` 缺省从 `Session` 的归因槽补齐（draft 显式值优先）。

### 17.2 会话事件 payload（字段级定义）

| 事件 | 字段 |
|---|---|
| `turn/start@1` | `turn_id: TurnId`、`agent_id: AgentId`、`cause: enum(user_input / followup / subagent / scheduled / goal)`、`input: Option<MessageId>` |
| `turn/end@1` | `turn_id`、`status: enum(completed / stopped / error / interrupted)`、`steps: u32`、`error: Option<ErrorInfo>` |
| `step/start@1` | `turn_id`、`step_id: StepId`、`model: ModelId` |
| `step/end@1` | `step_id`、`tool_calls: u32`、`status: enum(completed / cancelled / error)` |
| `user/message@1` | `message_id: MessageId`、`content: Content`（文本/多模态）、`attachments: Vec<AttachmentRef>` |
| `system/message@1` | `message_id`、`content: Content`、`reason: enum(tool_result / prompt_segment / policy)` —— **`[code]`（M6 PR-C）** |
| `assistant/message@1` | `message_id`、`content: Content`、`finish_reason: enum(stop / tool_calls / length / content_filter)` |
| `assistant/attempt@1` | `message_id`、`attempt_no: u32`、`status: enum(error / retry / cancelled)`、`partial: Option<Content>`、`error: Option<ErrorInfo>` |
| `tool/call@1` | `tool_call_id: ToolCallId`、`step_id`、`tool_name: &str`、`arguments: JsonValue` |
| `tool/result@1` | `tool_call_id`、`status: enum(ok / error / cancelled)`、`output: Content`、`truncated: bool`、`duration_ms: u32` |
| `request/header@1` | `step_id`、`model: ModelId`、`provider: &str`、`max_tokens: u32`、`budget_before: u32`（请求前预算） |
| `request/context@1` | `step_id`、`context_hash: &str`（派生历史哈希，可复现）、`messages: Vec<MessageRef>`、`tokens: u32` |
| `session/end-seed@1` | `seed_ref: SeedRef` —— **`[code]`（M6 PR-C）** |

字段约定：ID 一律 newtype（品牌化防串用，见 9）；`Content` 统一文本/多模态结构；错误统一 `ErrorInfo { code, message, retryable }`；被压缩/裁剪的内容带 `truncated` 或引用标记（见 12）。

> **对账（v0.22）**：上表 13 类中 **11 类 `[code]`**，两个未实现：`system/message@1`、`session/end-seed@1` 在 `harness-core/src/event/payload.rs` 的 kind 清单（共 22 个）中不存在，系统消息当前以 `assistant/*` + 工具结果路径表达，seed 引用未进事件。**该注已被 M6 清账 PR-C 取代，见下。**
>
> **对账（M6 清账 PR-C）**：上注过时——**本节 13 类全部 `[code]`**，两个缺口已补，且各有真生产者与可直接 `cargo test` 的具名用例。字段形状**以本节表格为准**：`SystemMessagePayload { message_id, content, reason }`（`payload.rs:198`；`reason` 三值在 `payload.rs:167`，wire 拼写由 `SystemMessageReason::as_str()` 给出）、`EndSeedPayload { seed_ref }`（`payload.rs:543`），`SeedRef { last_seq, reason, context_hash }`（`payload.rs:530`；`reason` = `exported / closed`，`payload.rs:507`）。清账计划稿里把两者写成扁平的 `text / level / source` 与 `reason / last_seq`，实施时裁定收纳进 `SeedRef`：seed 要**指名历史停在哪**并给出可校验的指纹，否则每个读者各自重算 `context_hash`，§15.3 的快照校验与 §19「缓存 == 冷重放」就无从对齐。`level` / `source` 两字段被裁掉——本设计里读系统消息的是下一个请求与重放器，不是日志聚合器，级别信息已在 `reason` 里。
>
> **（一）`system/message@1` 的三个生产点**（不是测试专用 kind）：`loop_engine.rs:1476` reason `prompt_segment`——压缩折叠时把「你的上下文被缩短了」那句话同时写进日志，`harness-context/tests/compaction.rs::a_fold_also_leaves_a_system_message_where_it_shortened_the_context` 断它紧随 `compaction/apply@1` 且下一个请求真的带上它；`loop_engine.rs:1002` reason `policy`——每轮 step 上限截断，测试 `loop_engine.rs::a_turn_cut_off_by_the_step_budget_says_so_on_the_system_channel`；`harness-persist/src/sqlite.rs:566` reason `policy`——§15.2 步 1 关掉悬空 turn 时留一句可解释的说明，测试 `harness-persist/src/lib.rs::recover_closes_a_dangling_turn_and_marks_the_session_interrupted`。派生语义：该 kind 折成 `Role::System` 轮（`session/mod.rs:598`），测试 `session/mod.rs::a_system_message_folds_into_the_history_as_a_system_turn`。
>
> **（二）`session/end-seed@1` 的两个出口刻意不同**：`Session::close`（`session/mod.rs:272`，幂等）把 `reason=closed` 的 seed **写进 durable 日志**，它从此是派生历史的终止边界——`derive_history` 见水位之后的 tail 含 seed 即改走全量重放（`session/mod.rs:431`、`fold_into_history:528`、`is_end_seed:540`），投影缓存的 watermark 也停在 seed 处（`:465-470`），因此 close 之后仍可追加、可读回，但不会被折进已缓存的历史（`session/mod.rs::closing_a_session_stops_the_history_but_not_the_log`）。`session/export` 走 `export_jsonl_sealed`（`session/mod.rs:382`，入口 `manager.rs:220`），只把 `reason=exported` 的 seed **追加到导出流尾部**——导出绝不能关闭活会话（`harness-server/tests/e2e.rs::session_export_round_trips_to_durable_events` 断末尾 seed 的 `last_seq == kinds.len()-1`、`context_hash` 与前缀派生一致，且 `!session.is_closed()`）。导入侧规则相反且成对：`exported` 的 seed 丢弃并计入 `ImportReport.sealed`，`closed` 的保留并继续充当边界（`harness-persist/tests/migration.rs::an_import_keeps_a_closed_seed_and_drops_the_export_seal`）。
>
> **（三）kind 清单 22 → 24**：`EventPayload::KINDS`（`payload.rs:633`）现在有 24 项，且由 `migrate.rs::the_kind_table_and_the_payload_union_agree` 锁死「表 == 变体集合、无重复」。跨语言同步见 §36.4 的 PR-C 段：`sdk/src/types.ts` 的 `EVENT_KINDS` 改为同序 24 项 `as const` 数组（`EventKind` 由它派生），UI 直接渲染 `e.kind` 故无需改动。

### 17.3 编排与治理事件 payload（字段级定义）

| 事件 | 字段 |
|---|---|
| `compaction/apply@1` | `compaction_id`、`strategy: enum(basic / tool_result_prune / image_offload)`、`range: (seq, seq)`、`summary_ref: ContentRef`、`saved_tokens: u32` |
| `approval/request@1` | `approval_id`、`tool_call_id`、`requestor: AgentId`、`reason`、`policy: enum(auto_allow / require_confirm / deny)`、`deadline: i64` |
| `approval/decision@1` | `approval_id`、`verdict: enum(allow / deny / timeout)`、`actor: enum(user / policy / system)` |
| `subagent/spawn@1` | `subagent_id: AgentId`、`parent_id: AgentId`、`mode: enum(fork / spawn)`、`host: enum(in_process / separate)`、`task_ref: ContentRef` |
| `subagent/result@1` | `subagent_id`、`status: enum(completed / failed / cancelled)`、`result_ref: ContentRef` |
| `workflow/phase@1` | `workflow_id`、`phase: &str`、`status: enum(start / end)` |
| `workflow/unit-output@1` | `workflow_id`、`phase: String`、`unit: String`、`text: String`（M8-B 落盘 relay：把 in-memory `{phase}/{unit}` 产出图的可持久副本，仅 `text` 非空时写；prompt 侧截断不影响此全文） |
| `update/*@1` | 见 11.6 状态机；统一 `update_id`、`state`、`component: enum(core / plugin / bundle)`、`version` |
| `file/change@1` | `change_id: ChangeId`、`file: ChangeFile`（工作区相对路径，`serde(transparent)` 拼成字符串）、`old_range/new_range: LineRange`（`start == end + 1` 是**空标记**：纯插入 / 纯删除）、`task_id: Option<TaskId>`、`intent_version: Option<IntentVersion>`、`supersedes: Option<ChangeId>` —— **`[code]`（M6 清账 PR-D）**；v0.15 表内写的 `diff: ContentRef` 与 `branch: BranchId` 两字段**实施时裁掉**，理由见下方 PR-D 对账注 |
| `gate/result@1` | `verification_id: VerificationId`、`task_id`、`level: GateLevel`、`kind: GateKind`、`verdict: enum(passed / failed / skipped)`、`failures: Vec<TestFailure>`、`regression_of: Option<EventId>`、`duration_ms: u32`（见 33，v0.15；取代原 `gate.passed / gate.failed` 双事件）—— **`[code]`（M6 清账 PR-E）**，八字段与本表逐字一致；为何表里没有 `command` / `session_id` 见下方 PR-E 对账注 |
| `checkpoint/hit@1` | `checkpoint_id`、`at_event_id: EventId`、`transition: enum(hit / released / cleared)`、`actor: ActorId`、`next: Option<enum(continue / insert / stop)>`（见 14.3，v0.15） |
| `session/branch_promoted@1` | `replay_id: ReplayId`、`branch: BranchId`、`from_event_id: EventId`、`fork_seq: u64`、`through_seq: u64`、`branch_events: u32`、`superseded: Vec<BranchId>`（见 34，v0.15）—— **`[code]`（M6 清账 PR-F）**；v0.15 表内写的 `from_branch/to_branch/promoted_by/superseded_events/commit_ref` 五字段**实施时全被替代**，理由见下方 PR-F 对账注 |
| `intent/version@1` | `intent_id: IntentId`、`version: IntentVersion`、`supersedes: IntentVersion`、`delta: IntentDelta`、`source: enum(user_edit / approval_reject / regression_feedback)`（见 14.1，v0.15） |
| `task/state@1` | `task_id: TaskId`、`from: TaskStatus`、`to: TaskStatus`、`reason: Option<String>`、`actor: ActorId`（见 14.2，v0.15） |

> **对账（v0.22）**：本节 kind 的实现状态分裂——**表内 13 行中 9 行 `[code]`**（`compaction/apply@1`、`approval/request@1`、`approval/decision@1`、`subagent/spawn@1`、`subagent/result@1`、`workflow/phase@1`、`checkpoint/hit@1`、`intent/version@1`、`task/state@1`），另有 **2 个 kind 存在于代码但本表缺行**（`team/assign@1`、`goal/state@1`，仅在 §14 列出）——共 11 类 payload 可写入；**`update/*@1`、`file/change@1`、`gate/result@1`、`session/branch_promoted@1` 为 `[spec]`**（无 payload 变体、无生产者，分别依 §11/§32/§33/§34，均未开工）。尤其注意：v0.15 声称的“6 类新事件”里只有 3 类（`checkpoint/hit@1` / `intent/version@1` / `task/state@1`）真正落了码。
>
> **对账补充（v0.23 · M6 PR-3）**：本轮**未新增任何 kind**，但 `checkpoint/hit@1` 从“变体存在、仅测试与编排侧手写”变成有**运行时生产者**：loop 命中 armed 锚点、放行、超时、取消四类迁移均写该事件（`transition` = `hit` / `released` / `cleared`），故它是 §22.1 挂起语义的事件侧真值。`intent/version@1` / `task/state@1` 的生产者不变（编排层），但其信封字段自此与事件同步为真值（见 §17.1 / §36.2）。
>
> **对账（M6 清账 PR-D）——`file/change@1` 落了码，kind 清单 24 → 25**：
>
> **（一）形状与本节表格的两处偏离**（都是刻意的，不是漏写）。**`diff: ContentRef` 被裁掉**：§32 要的是「这行是谁改的」而不是「改了什么」，差异本体要落 `ContentRef` 就得先有一个跨会话的内容寻址存储（§14 的 `ContentRef` 至今无写侧），而块的 `(file, old_range, new_range)` 加上指向 `tool/result@1` 的 `event_id` 已足以让人把差异读回来——差异在事件流里，索引只负责指过去。**`branch: BranchId` 不进 payload**：分支是 §17.1 信封字段（每个事件都有，且只有后端知道），把它复制进 payload 就等于允许两者不一致；`ChangeBlock::from_event`（`attribution.rs:162`）因此**只从信封读 branch**，落盘表里的 `branch` 列也是从 `events` 表反查出来的，绝不由调用方声明（§34 的重放分支要靠这一点把索引按分支切开）。
>
> **（二）生产者只有一条，且在 §23 第 6 阶段**：`harness-tools/src/diff.rs` 的 `Watch`（`plan:268` 在执行前拍快照、`finish:300` 在 `post_process` 后对比）用 `similar` 算出 `Vec<ChangeHunk>` → 随 `InvokeOutcome.changes` 交给 `harness-core/loop_engine.rs:464` 的 `record_changes` → `Session::plan_changes`（`session/mod.rs:253` → `AttributionRecorder::plan_changes:606`，在这里 mint `ChangeId`、串 `supersedes` 链、按 `[attribution]` 的 `max_blocks_per_file` 预算丢弃无效 hunk）→ append `file/change@1` → `Session::record_file_change`（`session/mod.rs:259`）把落盘事件增量喂回内存索引。**没有第二条写入路径**：`tools/call` 直连工具调用不经 loop，本轮不给它归因（无 `TurnRecorder` 就没有会话级的 task/intent 槽），§36.2 的对应行如实记这一点。把差异向上交给 loop 靠的是两个已有 pub 结构体各多一个字段（`loop_engine.rs:98` `InvokeOutcome.changes`、`pipeline.rs:100` `ToolRecord.changes`）——这对外部用结构体字面量构造它们的宿主（自写 `ToolInvoker` impl）是**破坏性变更**，但与 PR-3 的 `append` 签名、`SessionLog` 移除同一批处理：本轮仍在 `0.5.0`，结算在 0.6.0（§36.2 的「待结算」行），已写进 consumer 档 §8 的 PR-D 清单。
>
> **（三）`team/assign@1` / `goal/state@1` 两行仍缺表**：它们在代码里存在（§14 列出），本节表格仍未补行——本轮不补，因为补行要同时定字段清单，而这两个 payload 的字段是编排层的历史产物而非设计稿定稿，属 ②档改账，随 PR-G 一次性结算。
>
> **（四）可重跑证据**：见 §36.4 的 PR-D 段（kind 计数、表名/主键、四层测试文件与 release 基准）。
>
> **对账（M6 清账 PR-E）——`gate/result@1` 落了码，kind 清单 25 → 26**：
>
> **（一）payload 与本表逐字相同，这是刻意的例外而不是巧合**：§33 的验证结果要被 §34 的重放与 §36 的账本同时读，字段清单一旦漂离表格，重放出来的分支就会和实时面板讲两种话。两处**没写进 payload 的东西同样有理由**：**不带 `command`**——命令是 `verification_runs` 行与 trace span 的事实，把一个 operator 可编辑的字符串复制进要被投影折叠的日志，等于让重放结果依赖当时的环境配置；**不带 `session_id`**——它是 §17.1 信封字段，每个事件都有且只有后端知道（同 §17.3 上注把 `branch` 从 `file/change@1` 裁掉的同一条规则）。
>
> **（二）`verdict` 必须能表达第三种**：v0.15 之前本节用 `gate.passed` / `gate.failed` 两个 kind，双事件无法回答「广告了 L2 但没配命令」——`[gate].levels` 含 l2 而 `per_level_commands` 没有 l2 条目时，正确答案是 `skipped`，既不是绿灯也不是失败（单测 `an_advertised_level_without_commands_is_one_honest_skip`，裁决侧 `a_skipped_run_never_clears_a_bar`：一条 skipped 永不清栏，否则门禁会因为「什么都没跑」放行下游）。一个 kind + 三值枚举也让 §36.4 的 kind 计数不必为一次语义细分而涨两次。
>
> **（三）`task_id` 在此必填**（§17.1 的规则：编排与门禁事件必须点名自己的 task），而锚点 `trace_event_id` 由后端三级回退决定：该 task 最新的 `file/change@1` → 该 task 最新的事件 → 会话头事件（`Session::gate_trace_event`，`session/mod.rs:374`）。会话一条事件都没有时报 `EventNotFound`（-32602），**不会**编一个零值锚——锚错了，§34 的分支重放就会把验证挂到别的变更上。e2e 断的正是这次回退（`gate_dependency_contract` 里自造的 task 拥有不了事件，锚落到 `turn/end@1`）。
>
> **（四）生产者只有一条**：`Session::append_gate_result`（`session/mod.rs:505`）只被 `Session::run_gate`（`:413`）调用，每条被执行的命令落一个事件（一批多条），`tools/call` 直连路径不产门禁事件（同 §32 对归因的处理）。落盘行与事件由同一次 `run_gate` 一起写，事件用行的 `verification_id`，所以不存在「有行无事件」的验证——`run_gate_lands_one_event_per_command_and_mirrors_the_rows` 锁这一条，`a_late_write_cannot_rewrite_a_reported_verdict` 锁行侧（已上报的 verdict 不可被后到的写改写）。可重跑命令见 §36.4 的 PR-E 段。
>
> **对账（M6 清账 PR-F）——`session/branch_promoted@1` 落了码，kind 清单 26 → 27**：
>
> **（一）payload 形状与本表全异——草图五字段全部被替代为七字段**。v0.15 写的 `from_branch/to_branch/promoted_by/superseded_events/commit_ref` 没了，理由是 §34 的重放引擎是 **one-replay-one-branch** 模型：一个 `replay_id` 就是一个分支的身份，提升时只有这一个分支变成主干，不存在「从 branch_a 转到 branch_b」的二元关系，所以 `from_branch` / `to_branch` 塌缩成单个 `branch`。`promoted_by: ActorId` 在 §17.1 信封已有（每个事件都有 `actor`），复制进 payload 等于允许可信源不一致。`superseded_events: Vec<EventId>` 改为 `superseded: Vec<BranchId>`——提升时要归档的是旧分支而不是旧事件（分支内的事件日志本身不可变），而且列表可能很长（一个分支可以挂千事件），而 `branch_events: u32` 只是计数而不枚举。`commit_ref: Option<GitRef>` 被删：§35.2 产品中立守则禁止 harness 引入任何特定 SCM 类型，而「提升后是否打 tag」属消费者侧的工作流而不是重放引擎的职责。新增的 `replay_id` / `from_event_id` / `fork_seq` / `through_seq` 是为了让 §34 的 `replay/diff` 和 §15.2 的快照校验可以**只靠事件而不查 `replays` 表就能定位分支窗口**——消费者拿到这条事件就能回答「这个分支从哪来到哪去」。
>
> **（二）生产者只有一条**：`ReplayEngine::promote`（`harness-core/src/replay.rs`）在提升事务里 append 本事件到主干。`branch` 从 `replays` 行来而不是调用方声明（与 §17.3 PR-D 注的 `file/change@1.branch` 同规则）。测试：`harness-core/src/replay.rs` 的 `promotion_is_an_event_and_then_the_branch_reads_as_trunk`、`harness-server/tests/e2e.rs::branch_replay_diff_contract`（从 wire 走完 promote 后读回主干确认事件存在且字段与回复一致）。可重跑命令见 §36.4 的 PR-F 段。

### 17.4 schema 演进机制

- 每个事件变体的 payload 是独立 Rust struct（serde 稳定格式），`kind` 带版本号。
- **迁移链**：`v0 → v1 → …`（对标 DSH session-format-v0-to-v1…v3-to-v4），迁移是**纯函数重放**——旧日志在新版本下按链逐级升级后仍可读。
- 新变体 = 向后兼容追加（不改旧 payload）；破坏性变更进迁移链，**不做就地改写**。
- 契约测试锁定：每个版本的事件 schema 快照（见 19）。

> **对账（v0.22 → M6 清账 PR-C）**：v0.22 时本节只在 §36.2 记为「DDL 链 `[code 一半]`、payload 重放函数为 0」。**现 payload 重放链为 `[code]`**，落在 `crates/harness-core/src/event/migrate.rs`（新文件，含 6 条单测）。**`harness-format` crate 仍不建**（沿用 2026-12 裁定，同 §3 对账注）：本节要的是「链上至少两级可跑」，不是第十四个 crate。
>
> **（一）API 与三个约束** —— `LEGACY_VERSION:38` / `CURRENT_VERSION:40`、`KindVersion:45`（`published` 与 `pending` 分列）、`kind_versions():80` / `kind_version():112`（**由 `EventPayload::KINDS` 派生**，新增变体无法逃避进表）、`detect_version():124`、`migrate_frame():140`（单步）、`migrate_chain():168`（逐级）、`migrate_event():307`（类型面入口）、`decode_frame_line():337`（导入侧解码）。逐字对应上面四条：「纯函数」——无任何 IO/时钟/随机，同一输入必得同一输出（`migrate_chain` 返回实际跑过的步骤清单，调用方因此能断「真的动了」而不是「看起来是新的」）；「逐级」——`to < from` 报 *refusing to go backwards*，`from + 1 != to` 报 *skips a step*，帧版本与步不符也报错；「只增不改语义」——一步只重命名 kind + 补缺失字段，从不 reinterpret、从不删字段；「不做就地改写」——旧帧被读出、lift、append，存储字节不变。未知 kind **拒收而不臆造形状**（*unknown legacy kind*）。
>
> **（二）两级都是真的，但语义不同** —— `@0 → @1` 是**可读性**：M1/M2 时期的导出把 kind 写成无后缀的 `"user/message"`，信封里既没 `branch` 也没 `scope`，这种帧 today 的 deserializer **直接失败**（不是“读得不同”，是读不了），`lift_legacy:181` 给它 §17.1 的信封默认值（branch `main`、scope `default_local`）与 `@1` 拼法。`@1 → @2` 是**声明而未发布**：`user/message` 事后长了 `attachments`、`checkpoint/hit` 长了 `actor`，`lift_one_to_two:227` 能真的产出 `@2` 帧，但 §35.3 禁止在 0.5.0 内重命名已发布 kind（那是 wire break，必须跟版本 bump 与消费者的 kind 过滤同批），所以没有任何生产者写它——Rust 结构体靠 `#[serde(default)]` 接住缺字段。`migrate_event` 额外拒 `to > CURRENT_VERSION`（没变体可装 `@2`），而 `migrate_frame` 不禁——这正是验收口径「链上至少两级可跑」的断法。
>
> **（三）导入侧接入与错误分层** —— `harness-persist/src/jsonl.rs` 的 `next_frame` 先用 `detect_version` 判定再走 `decode_frame_line`，lift 过的帧计入 `ImportReport.migrated`。关键是两类失败含义相反：`CoreError::Frame(_)` = 字节断了或 CRC 不对，走 M1 的截断路径并计 `dropped_bytes`；**其他错误 = 帧完好但本 reader 够不到那个版本**，若同样当「流结束」处理，一个完好的文件会被静默导入空前缀还返回 `Ok`——所以现在是硬错误。`@0` 帧无 `event_id`，由后端铸造；`@1 → @2` 要补的 `actor` 用 `ActorId::legacy_import`（`ids.rs:188`，uuid v5 自 (session, seq)）推导而不是现取随机，否则§19 的重放稳定性不成立。
>
> **（四）测试**（名字可直接 `cargo test`）—— `harness-core` 单测六条：`the_kind_table_and_the_payload_union_agree`（表 == 变体集，双向）、`a_v0_frame_walks_the_chain_and_reads`、`the_pending_bump_is_a_real_step_that_the_reader_refuses`、`the_checkpoint_hit_step_derives_a_stable_actor`（两次 lift 得同一 actor）、`the_chain_refuses_to_skip_jump_or_invent`、`decode_frame_line_reads_both_shapes`。`harness-persist/tests/migration.rs` 三条真文件往返：`a_v0_jsonl_import_lifts_every_frame_and_derives_the_same_history`（手写 3 个 v0 帧→ `import_jsonl_file` → `imported=3 / migrated=3 / sealed=0 / dropped_bytes=0`，且派生历史与原生写入库**逐字节等值**，二次导入 shape 相同 = 幂等）、`an_unknown_v0_kind_is_refused_rather_than_invented`、`an_import_keeps_a_closed_seed_and_drops_the_export_seal`。为了能让测试写出「当前 deserializer 拒收」的形状，`event/frame.rs` 把封帧从反序列化里拆出 `encode_json:33`（`encode_line:23` 降为它的调用者，镜像 `decode_raw_line:67`）。可重跑命令见 §36.4 的 PR-C 段。

## 18. 可观测性（v0.5 补）

> 缺口的理由：只有一句"接 otel"。平台级产品必须有 span/指标/审计三层。DSH 标配 `dsh-session-telemetry-otel`、`dsh-otel`、`dsh-session-log-export`。

- **trace**：`turn → step → tool` 的 span 树；LLM 请求/响应 span（含流式分段）；审批、压缩、子 agent 各一段。OpenTelemetry 导出（opentelemetry-otlp）。
- **指标**：token 计量（输入/输出/预算余量）、工具时延与失败率、事件吞吐、活跃会话数、压缩次数、审批耗时与结果分布、更新状态机停留时长。
- **日志**：结构化 `tracing`，按事件域分级（会话/agent/能力）；**审计日志独立通道**——只追加、防篡改、按 scope 隔离（见 16），导出可回放（对标 DSH session-log-export）。

> **对账（v0.22）**：本节整体为 `[spec]`。工作区只引入 `tracing` / `tracing-subscriber`（结构化日志，CLI/server/mcp 入口初始化），**无任何 `opentelemetry*` 依赖、无 span 树、无指标、无独立审计通道**；`harness-telemetry` crate 未建。已有的只能算“可观测性地基”：事件溯源（§17）+ token 计量列（`session_meta.input_tokens/output_tokens`）。

> **对账（M6 PR-B）**：上注整体过时——本节三层现为 **`[code]`**（除下述三条明确未做）。工作区 12 → **13** 个 crate，新增 `crates/harness-telemetry`（`tracing-opentelemetry` + `opentelemetry_sdk` + `opentelemetry-otlp`，HTTP/protobuf）。依赖方向是刻意的：`harness-core` 只写 `tracing` 宏、不出现任何 OTel 类型，本 crate 站在它之上把 span 翻成 OTel span，宿主（server / mcp / cli）安装 pipeline；没装 pipeline 的进程一分钱不付。
>
> **（一）trace** —— 七个 span 全部有真实生产者：`turn`（`loop_engine.rs:903`）、`step`（`:1036`）、`tool`（`:1214`）、`llm.request`（`:1526`，含流式分段）、`compaction`（`:1008`）、`approval`（`harness-tools/src/pipeline.rs:337`）、`subagent.spawn`（`harness-orchestration/src/subagent.rs:157`）；宿主侧再加每请求一段 `rpc`（`harness-server/src/handlers/mod.rs:96` 的 `.instrument(...)`，MCP 的 `protocol.rs::dispatch` 复用同一 funnel）。span 名与属性键（`session.id` / `scope` / `turn.id` / `step.id` / `task.id` / `intent.version` / `tool.name` / `llm.model`）集中在 `harness-telemetry/src/traces.rs:11-32`，两侧不会拼错。采样是**根采样**（`sample_ratio`），子节点跟随父节点，不会出现半棵树。
>
> **（二）指标** —— 名字集中在 `harness-telemetry/src/metrics.rs:29-40`（11 个 + `harness.tool.call_total` 作 `failure_total` 的分母），调用点不得自造名字。生产者逐条：`harness.token.input` / `output` / `budget_remaining` 由 loop 收尾上报，走 core 侧新增的 trait `harness_core::observability::UsageSink`（`Metrics` 实现它，server `lib.rs:250` 与 cli `main.rs:526,743` 注入 `with_usage_sink`）——`budget_remaining` 取 `Budget::new(&context, estimator.estimate_messages(&history)).remaining()`，是事件日志给不出的那个数；`harness.sessions.active` 是 **gauge**，由 server 的 `spawn_metrics_pump` 采样 `SessionManager::cached()` 的绝对读数（不是 RPC 计数——`session/cancel` 只中断 turn，句柄仍在缓存，计数会说谎）；`harness.events.append_total`、`harness.tool.latency_ms` / `call_total` / `failure_total`、`harness.compaction_total`、`harness.approval.verdict_total`、`harness.checkpoint.waiting` 由 `Metrics::record_event` 折叠 EventBus；`harness.approval.duration_ms` 用的是 `harness-security` 新增的 `PendingApprovals::resolve_timed` / `resolve_any_timed` 实测的等待时长（只有闸门知道请求何时被举起）。
>
> **（三）审计** —— 契约在 `harness-core/src/audit.rs`（`AuditEntry` / `AuditSink` / 9 个 kind 常量 / `MemoryAuditSink` / `NullAuditSink`），防篡改实现（“只追加”）在 `harness-persist/src/audit.rs` 的 `AuditLog`：表 `audit` 是迁移 **V8**（`schema.rs:108`，`SCHEMA_VERSION` 7 → **8**），配两个 `BEFORE UPDATE/DELETE … RAISE(ABORT)` 触发器（`:122,:124`）把“只追加”下推到 schema 层，`hash = sha256(prev_hash || canonical_row)`（`canonical_row` 是 `len:bytes` 逐字段编码，长度前缀消歧），**按 scope 分链**（§16）。读接口：`append` / `verify_chain(scope)` / `verify_all()` / `list(scope, kind, limit)` / `head(scope)`，断链报 `broken_at`。写入点：server `handlers/mod.rs::observe`（`session/start` / `session/cancel` / `session/export` / `tools/call` / `approval/decision` / `checkpoint/{set,clear,release}`，以及跨租户被拒时的 `scope/denied`——被拒才是这个通道存在的理由）；MCP 经同一 `observe`；CLI 在自己的命令里写（`main.rs:418,617,654,1103,1153,1198`，actor = `$USER`）。审计写失败只记 `tracing::error!`，不把已完成的动作变成客户端会盲重试的错误。
>
> **配置**：新增 `[telemetry]`（`enabled` / `otlp_endpoint` / `sample_ratio` / `audit_enabled` / `audit_dir` / `filter` / `metric_flush_secs`），见 §29。**默认 exporter 确实是 `none`**：`enabled = false` 时一个 OTel 对象都不建；`enabled = true` 但无 `otlp_endpoint` 时只在进程内聚合、不外发（此时宿主回落 `Metrics::global()`，否则指标记进无人读的 instruments——§36.2 的判定就是这个）。
>
> **对账更新（M7）**：本段原列的三条 `[spec]` 已结两条——**① `harness.update.*` instrument 转 `[code]`（A5）**：`handlers/update.rs` 四方法录入 `check.count`/`apply.duration_ms`/`rollback.count`/`manifest.invalid`（instrument 名 12 → **16**）；**③ 审计的 wire 导出转 `[code]`（C1）**：`handlers/audit.rs` 注册 `audit/list`/`audit/verify`，经新增 core `AuditReader` trait（`AuditSink` 只有写侧）读回上述 `AuditLog::list`/`verify_chain` 的链式哈希视图，server 不命名 SQLite（守 §18 红线），memory/`audit_enabled=false` 回 `available:false`。**仍 `[spec]` 一条**：② OTLP 只走 HTTP/protobuf，无 gRPC，且没有真正的 collector 在线验收（in-memory exporter 断的是“数据进得去”，不是“后端收得到”）。
>
> **测试（三层各一层，名字可直接 `cargo test`）**：trace + 指标在 `crates/harness-telemetry/tests/pipeline.rs` 的 8 条——`the_turn_tree_keeps_its_parent_links`（父子链）、`the_tree_carries_the_agreed_attributes`（属性）、`sampling_drops_the_whole_tree_rather_than_a_branch`、`metrics_aggregate_under_the_agreed_names`（counter/histogram/**gauge** 的形态各自断言）、`the_remaining_instruments_move_when_their_event_lands`（§36.1 的死通道检查：`compaction_total` / `tool.call_total` / `checkpoint.waiting` 的 **双向** 均走生产路径 `record_event` 被断）、`the_loop_reports_its_token_accounting_through_the_sink`（经 trait 注入才有的 token 数）、`disabled_telemetry_builds_no_exporter`（默认不外联）、`otlp_endpoint_forms_are_normalised_or_refused`；审计链在 `crates/harness-persist/tests/audit.rs` 的 8 条——`chain_is_continuous_and_starts_at_genesis`、`update_and_delete_are_refused_by_the_schema`（绕过 API 直接 `UPDATE`/`DELETE` 被触发器拒）、`editing_a_row_breaks_the_chain`、`deleting_a_row_breaks_the_link_to_the_predecessor`、`chains_are_isolated_per_scope`、`listing_filters_by_scope_and_kind`、`verify_all_walks_every_scope_present`、`the_store_hands_the_chain_out_as_an_audit_sink`；宿主侧在 `harness-server/tests/e2e.rs::a_served_turn_traces_turn_step_and_tool`（一次真请求产出 `rpc → turn → step → tool` 同 trace + `llm.request` 段，并断 token/events/sessions 三个指标）、`::the_audit_chain_records_actions_and_cross_tenant_refusals`（含 1003 → `scope/denied` 与 actor 非空）、`::approval_gate_blocks_until_resolved`（`approval.duration_ms` 有样本）、`harness-mcp/tests/e2e.rs::tools_call_over_mcp_lands_in_the_audit_chain`（第二个前门写进同一条链，actor = bearer subject）、`harness-cli/tests/e2e.rs::cli_actions_land_in_the_audit_chain`（真二进制跑 chat/export/arm/clear，再由后一个进程读回链）、`harness-security` 的 `resolving_reports_how_long_the_request_waited`、`harness-core` 的 `the_turn_hands_its_usage_to_the_injected_sink`。可重跑命令见 §36.4 的 PR-B 段。

## 19. 测试与验证策略（v0.5 补）

> 缺口的理由：事件溯源的最大红利是回放测试；沙箱需要逃逸测试；协议需要契约测试。DSH 的稳定靠的是这套验证。

- **回放测试**：录真实会话日志 → 重放断言派生历史一致（事件溯源红利，金标准）。
- **属性测试**：proptest 打事件序列（乱序/重复/半写/缺结尾），验证日志不变式与恢复协议（见 15）。
- **契约测试**：协议 schema 快照 + 前后端一致（JSON-RPC 方法、事件 payload、工具 schema）；跨租户访问被拒路径（见 16）。
- **沙箱逃逸测试**：恶意工具脚本尝试越界（读越权文件/起进程/连网），三平台矩阵验证被拦（见 5.2）。
- **插件安全测试**：wasm 插件资源滥用（CPU/内存/网络）被 wasmtime 上限拦截（见 5.3）。
- **升级/迁移测试**：旧版本日志在新版本迁移链下可读（见 17.4）。
- **性能门**：CI 内跑基准，防回归（见 20）。
- **归因跳转契约测试**（v0.16）：`attribution/lookup(file, line)` → 变更块链（`supersedes` 遍历）→ `event_id` → `task_id` → `intent_version` 端到端；含行号漂移与跨 scope 拒绝（`ATTRIBUTION_MISS` 1012 / `SCOPE_DENIED` 1003）。
- **门禁依赖裁决测试**（v0.16）：任务 DAG 前置 L1 未 `passed` → 下游 task 不得进 `running`（`TASK_GATE_UNMET` 1009）；L2 失败标风险 → 升级 §13 审批；回归喂回闭环（`regression_of` 指向原始失败事件）跑通。
- **分支重放对照测试**（v0.16）：同一 `from_event_id` + 两个 `new_instruction` 产生两分支 → `replay/diff` 输出稳定；确定性验证（工具输出走 §34 历史事实，网络/时间类不外发）；`replay/promote` 后旧分支只读、引用标记 superseded。**`[code]`（M6 清账 PR-F）**：`harness-server/tests/e2e.rs::branch_replay_diff_contract`（两次重放同起点 + `replay/diff` 返回分歧点 + `replay/promote` 后主干真的有新事件）。
- **检查点挂起测试**（v0.16）：`checkpoint/set` → agent 命中 `at_event_id` → 进 `checkpoint_wait` 发 `checkpoint/hit@1(hit)` → `checkpoint/release(next=insert)` 后继续；`CHECKPOINT_WAITING` 期间 `session/send` 拒绝（1011）。
- **快照一致性测试**（v0.16）：有 `SnapshotStore` 快照 vs 无快照全量重放 → 派生消息历史与 token 计数 bit-identical；`ReplaySnapshot.checksum` 校验防半写。**`[code]`（M6 清账 PR-F）**：`harness-server/tests/e2e.rs::snapshot_consistency_contract`（第二个进程加载快照并断其 checksum 有效、`context_hash` 与折叠结果一致）。
- **归因索引重建测试**（v0.16）：从 `attribution_checkpoint` 水位重放 `file/change@1` → lookup 结果与全量重建一致；索引损坏 → 全量重建路径（§15.2 步 3）。

> **对账（v0.22）**：前 7 条中，**属性测试 / 沙箱逃逸 / 插件资源滥用 / 性能门 `[code]`**（分别对应 `harness-core/tests/frame_proptest.rs`、`harness-sandbox/tests/escape.rs`、`harness-plugin` 的 `wasm` 测试、CI `perf` job），**回放测试仅部分**（`harness-persist/tests/projection.rs` 做“事件→投影”重建，不是真实日志录制回放），**升级/迁移测试 `[spec]`**（无迁移链）。后 6 条 v0.16 新增契约测试（归因跳转 / 门禁裁决 / 分支对照 / 检查点挂起 / 快照一致性 / 索引重建）**全部 `[spec]`**：它们的前置组件（§32/§33/§34/§15.3）尚未实现。已落地的安全侧契约测试补位在 `harness-server/tests/e2e.rs`（跨租户 1003、非法 scope 各边界 1002）与 `harness-persist/tests/tenancy.rs`（§16 可见性）。

> **对账（v0.23 · M6 PR-3）**：上注两处已过时。**（一）后 6 条契约测试从“全部 `[spec]`”改为「1 条 `[code]`，5 条 `[spec]`」**——「检查点挂起测试」已落地：`harness-server/tests/e2e.rs` 的 `checkpoint_suspend_release_makes_1011_reachable`（armed → `hit@1(hit)` → 挂起期间 `session/send` 得 **1011** → `release(next=insert)` → `hit@1(released)` + 插入的 `user/message@1` + turn 正常收尾）、`an_unanswered_checkpoint_times_out_with_1011`、`cancelling_a_parked_turn_over_the_wire_closes_it`、`checkpoint_methods_are_routed_not_method_not_found`、`checkpoint_methods_refuse_foreign_tenants_and_unknown_ids`；loop 侧六路（release+insert / stop / 超时 / cancel / hook Reject / hook Modified / 无 watch 不受影响）在 `harness-core/src/loop_engine.rs` 同名用例。其余 5 条仍 `[spec]`（前置 §32/§33/§34/§15.3 未开工）。**（二）升级/迁移测试从 `[spec]` 转为部分 `[code]`**：`harness-persist` 已有 7 步迁移链 + `POST_MIGRATIONS` 回填 hook，`tests/migration.rs` 四个用例覆盖“PR-3 之前的存量库升级后可读 / 重跑不变 / 回填只碰无身份行 / 身份冲突报错不吞”。§17.4 设想的“旧 kind 事件 → 新 kind 纯函数重放”仍 `[spec]`（本轮只加列/建表，未做 payload 版本升级）。DAG 真值的规则表逐行断言在 `loop_engine.rs::dag_parents_follow_the_rule_table`，信封真值在 `harness-orchestration/tests/team.rs::task_and_intent_land_in_the_envelope`，身份往返在 `harness-persist/tests/dag.rs`。

> **对账（M6 清账 PR-D）**：上注的「5 条仍 `[spec]`」现在少了两条。**归因跳转契约测试 `[code]`**：`harness-server/tests/e2e.rs::attribution_jump_contract`——一次真 `fs.write` 会话在流上留下 `file/change@1`，`attribution/lookup(file, line)` 答出的 `change_id` / `event_id` / `event_seq` 与该事件**逐字段等值**（行号漂移本身在 `harness-core` 单测里逐条锁住：`drift_walks_back_from_the_new_line_to_the_original_owner` / `a_later_change_takes_the_line_and_chains_to_the_first`，e2e 锁的是“跳得动”），`attribution/history(event_id)` 反向命中同一块，未被拥有的行回 **1012**，跨租户回 **1003**（`attribution_group_is_routed_and_refuses_foreign_tenants`），缺参回 -32602。**归因索引重建测试 `[code]`**：`harness-persist/tests/attribution.rs::rebuilding_from_the_watermark_equals_rebuilding_from_the_log`（从 `attribution_checkpoint` 水位重放 == 从事件全量重建）+ `a_deleted_file_answers_1012_without_losing_its_rows`（索引损坏/文件删除路径：行保留、读侧过滤）+ `attribution_rows_answer_a_cold_reader`（第二个服务进程只能靠 `change_blocks` 表回答，证明重建不是“内存碰巧还在”）。**仍 `[spec]` 两条**：分支对照 / 快照一致性（→ PR-F）。
>
> **对账（M6 清账 PR-E）**：上注的「仍 `[spec]` 两条」现只剩一条。**门禁依赖裁决测试 `[code]`**——本节 v0.16 写的三件事各自有断，且分成两层：**（一）「前置 L1 未 `passed` → 下游 task 不得进 `running`（1009）」在 `harness-server/tests/e2e.rs::gate_dependency_contract`**：一条真 WS 会话上 `gate/run l1` 得红 → 登记依赖边 → 下游 `task` 起步被拒，回复的 `blocked.reason` 与 core 的 `GateLedger::blocker()` **逐字相同**（措辞只有一个出口，见 §24.2 的 PR-E 注）；编排侧同一件事在 `harness-orchestration/tests/gate.rs::a_blocked_task_stays_pending_and_hears_one_sentence`（断的是 task 状态**没被推进**、且 `task/state@1` 的 `reason` 就是那句 bar 的话）与 `a_green_bar_opens_the_edge_it_was_hanging_on`（放行路径）。**（二）「L2 失败标风险 → 升级 §13 审批」仍 `[spec]`**：`GateConfig` 没有 v0.16 草图里的 `l3_upgrade_to_approval` 字段，L2 被广告但默认无命令 ⇒ 真实读数是 `skipped`，而 skipped 不清栏（`a_skipped_run_never_clears_a_bar`），所以「失败升级审批」这条链本轮没有产生点，只有 `dependency_enforcement=false` 的「记录不拦截」（`turning_enforcement_off_records_bars_without_intercepting` / `a_recorded_bar_can_be_told_not_to_intercept`）。**（三）「回归喂回闭环（`regression_of` 指向原始失败事件）」`[code]`**：`harness-orchestration/tests/gate.rs::a_red_gate_feeds_a_regression_back_to_the_owner`（红 run 之后 DAG 上多出一个属于上游 task 的回归任务）+ `harness-persist/tests/gate.rs::a_written_run_reads_back_as_the_row_that_landed`（`regression_of` 落盘往返）+ `harness-core` 的 `a_red_run_opens_exactly_one_regression_row_and_a_green_one_opens_none`（幂等：重复裁决不会堆回归行）。**（四）裁决本身的单测**在 `harness-core/src/gate.rs`：`a_gate_bar_blocks_until_the_upstream_level_is_green`、`a_higher_level_does_not_stand_in_for_a_required_lower_one`（下游要 L1 时，上游只有 L0 绿不算——反过来也不借用）、`an_unmet_upper_level_does_not_borrow_a_lower_green`、`the_same_edge_twice_is_one_bar_and_a_replayed_run_is_one_row`、`a_blocked_panel_and_a_1009_quote_the_same_sentence`、`a_missing_run_is_1009_worded_in_one_place`、`an_unblocked_task_and_a_missing_run_are_two_different_answers`。可重跑命令见 §36.4 的 PR-E 段。

> **对账（M6 清账 PR-F）——上注的「只剩一条」现清零**。**分支重放对照测试 `[code]`**：`harness-server/tests/e2e.rs::branch_replay_diff_contract`（两次重放同一起点不同指令 → `replay/diff` 返 `diverged_at` 非空 + `replay/promote` 后主干 `visible_events` 包含分支事件，旧分支被标记 superseded）。**快照一致性测试 `[code]`**：`::snapshot_consistency_contract`（一个进程写入会话 + 存快照 → 新进程加载快照并断 `checksum(state_blob)` 有效、`SnapshotState::verifies()` 通过、`context_hash` 与全量折叠结果相同）。可重跑命令见 §36.4 的 PR-F 段。

## 20. 性能与容量目标（v0.5 补，初版基准）

> 缺口的理由：没有量化目标就没法验收。以下为初版基准，M8 验收用。

| 指标 | 目标 |
|---|---|
| 首 token 时延（本地网络） | < 300 ms |
| 单进程并发活跃会话 | ≥ 50 |
| 事件追加吞吐 | ≥ 10k events/s |
| 1 万事件日志投影（derive） | < 100 ms |
| 每活跃会话常驻内存 | < 50 MB（含上下文缓存） |
| 1 万 token 上下文压缩 | < 200 ms |
| 归因 `lookup(file,line)` 单次（10⁵ ChangeBlock） | < 5 ms（v0.16） |
| 归因索引冷启动重建（10⁵ `file/change@1` 事件） | < 3 s（v0.16） |
| 门禁 L0（语法/格式，本地） | < 100 ms（v0.16） |
| 门禁 L1 启动开销（不含测试本体） | < 5 s（v0.16） |
| 重放 `start` → 首个新事件（含快照加载 + 1000 事件重放） | < 2 s（v0.16）—— **`[code]`（M6 清账 PR-F）**：release 实测 **20.65 ms**（快照加载 + 首事件）/ **50.41 ms**（整次重放完成），测试 `replay_start_under_2s` |
| `replay/diff` 双轨迹对照（各 10⁴ 事件） | < 500 ms（v0.16）—— **`[code]`（M6 清账 PR-F）**：release 实测 **283.89 ms**（10⁴+10⁴ 步），测试 `replay_diff_under_500ms` |
| `checkpoint/hit` 从命中到挂起（含 `agent/pre-checkpoint` hook） | < 5 ms（v0.16） |
| `SnapshotStore::save`（单快照 ≤ 5 MB） | < 200 ms（v0.16）—— **`[code]`（M6 清账 PR-F）**：release 实测 **26.05 ms**（单快照 585,958 B），测试 `snapshot_save_under_200ms` |

> **对账（M6 清账 PR-D）**：上表前 6 行属 M1–M5 旧账（见 §36.4），**归因两行本轮转 `[code]` 且已进 CI `perf` job**：`harness-persist/tests/attribution.rs::attribution_budgets`（release 构建，10⁵ 块）——实测 **lookup ≈ 2.1 µs**（目标 < 5 ms）、**冷重建 ≈ 592 ms**（目标 < 3 s），1000 个随机行号探针全命中。该用例在 debug 构建下自动放宽 20×（否则度量的是 debug 开销而不是预算），所以它是“门”而不仅是“测试”：超预算即红。
>
> **对账（M6 清账 PR-E）**：上表的**门禁两行现 `[code]` 并已进 CI `perf` job**，且两行量的都不是命令本体而是 harness 自己的开销（§33「门禁 = CI 微化」——L0 的真实成本是 `cargo fmt --check`，把它算进预算等于测 rustup）：**`harness-persist/tests/gate.rs::gate_l0_under_100ms`** release 下跑 100 轮真 `run_gate`（`StubGateRunner::passing()`，argv 不执行），实测 **≈ 2.1 ms / 轮，100 行全部落盘**（目标 < 100 ms；同一台机器两次跑分别 2.09 / 2.14 ms）；**`::gate_l1_startup_under_5s`** 先塞 2,000 条红 run（每条带一条 pending 回归 = 4,000 行，红绿混合才真的读到 `failures_json`），再冷开一个 `Session` 调 `rebuild_gates()`，实测 **110–165 ms**（目标 < 5 s；两次跑分别 164.9 / 110.3 ms，差值来自 SQLite 页缓存冷热），并断重建后的账本仍能拦下游（`status_of(task, L1) == Failed`）。两条都用 `budget()` 做 debug 放宽，所以 debug 绿不算通过。命令：`cargo test --release -p harness-persist --test gate -- gate_l0_under_100ms gate_l1_startup_under_5s --nocapture`。**注意 cargo 只接受 `--` 前的单个 TESTNAME**，多个过滤器必须全放 `--` 之后——早先写进 `ci.yml` 的形式会直接 `unexpected argument`，现已改对并加了注释。仍 `[spec]` 四行：重放两项 + 快照 + `checkpoint/hit`（前三项 → PR-F；`checkpoint/hit` < 5 ms 属 §22.1 挂起路径，M6 未列入门）。
>
> **对账（M6 清账 PR-F）——上注的「前三项 → PR-F」现已交付**：重放两项 + 快照三项转 `[code]` 且进 CI `perf` job：`harness-persist/tests/replay.rs::replay_start_under_2s`（release，建会话 + 1000 事件 + 存快照 + 启动重放——实测 **start→首事件 20.65 ms**、**整次 50.41 ms**）、`::replay_diff_under_500ms`（两个分支各 10⁴ 步 + `diff_of` —— 实测 **283.89 ms**）、`::snapshot_save_under_200ms`（585,958 B 单快照 —— 实测 **26.05 ms**）。三项现已进 CI `perf` job（ci.yml 的 `perf` 步骤）。三项均用 `budget()` 做 debug 放宽，所以 debug 绿不算通过。命令：`cargo test --release -p harness-persist --test replay -- --nocapture`。仍 `[spec]` 一行：`checkpoint/hit` < 5 ms（属 §22.1 挂起路径，M6 未列入门）。

## 21. 配置、密钥注入与工具 schema 细节（v0.5 补）

- **配置层叠顺序**：默认值 → profile → 用户 patch → 环境变量 → CLI 覆盖（对标 cordis.patch.yml 的层叠语义）；`figment` 或 serde+toml。
- **密钥注入红线**：凭据只从环境变量 / 钥匙串 / 凭据库取，**配置文件绝不写明文密钥**；注入点统一走 `ctx.credentials`（见 13）。
- **工具 schema**：`schemars` 从 Rust 类型生成 JSON Schema；参数严格校验 + 结果最大尺寸限制（配合 12 的裁剪）。

## 22. Agent Loop 状态机（v0.7 细化）

> 三层嵌套：Session 级（idle / active / interrupted）→ Turn 级（started / steps / stopping / ended）→ Step 级（started / deriving / requesting / streaming / tool_exec / ended）。
> 每个状态转换都发对应会话事件（见 17.2）；钩子挂点与 §4 数据流一致。

```mermaid
stateDiagram-v2
    [*] --> idle
    idle --> turn_started: 领取输入
    turn_started --> step_started: 组装 prompt / 工具 schema
    step_started --> deriving: 冻结派生历史（derive）
    deriving --> requesting: 预算检查通过
    deriving --> compacting: 预算不足（见 12）
    compacting --> deriving: 压缩完成（compaction/apply）
    requesting --> streaming: 适配器响应
    streaming --> evaluating: 流结束
    evaluating --> step_ended: 无工具调用
    evaluating --> tool_exec: 有工具调用
    tool_exec --> approval_wait: 触发审批（见 13）
    approval_wait --> tool_exec: 裁决放行
    approval_wait --> step_ended: 裁决拒绝 / 超时
    tool_exec --> evaluating: 结果回写日志
    step_ended --> turn_ended: 无欠下工作（turn-stopping 判定）
    step_ended --> step_started: 欠下工作 / 新输入
    turn_ended --> idle: 结束清理
    turn_started --> interrupted: cancel / 崩溃
    step_started --> interrupted: cancel
    requesting --> interrupted: cancel / 超时
    streaming --> interrupted: cancel
    tool_exec --> interrupted: cancel
    interrupted --> idle: 恢复（按 15 策略重派或等用户）
```

| 层 | 状态 | 进入条件 | 退出条件 / 事件 |
|---|---|---|---|
| Session | `idle` | 启动 / turn 结束 | 收到输入 → active |
| Session | `active` | 有 turn 在跑 | 全部 turn 结束 → idle |
| Session | `interrupted` | cancel / 崩溃 | 恢复协议 → idle（见 15） |
| Turn | `started` | 领取输入 | 组装完成 → steps |
| Turn | `steps` | 进入 step 循环 | 无欠下工作 → stopping |
| Turn | `stopping` | turn-stopping 判定 | 判定结束 → ended |
| Step | `started` | 进入新 step | 冻结历史 → deriving |
| Step | `deriving` | 派生历史 | 预算通过 → requesting；不足 → compacting |
| Step | `requesting` | 绑定适配器 | 流开始 → streaming |
| Step | `streaming` | 流式响应 | 流结束 → evaluating |
| Step | `tool_exec` | 有工具调用 | 结果回写 → evaluating |
| Step | `ended` | step 收尾 | 判定下一步 / 结束 turn |

钩子挂点（插件可拦截，对标 DSH `agent/*`）：`agent/pre-step`（接纳/改写/拒绝 step）、`agent/request`（绑定适配器/改写请求）、`assistant/stream`（start/chunk/end）、`agent/turn-stopping`（决定是否结束 turn）、`agent/pre-checkpoint`（v0.15：命中检查点前拦截，可改写为继续/插入指令/停止）。取消/超时在任何状态打断 → 记 `assistant/attempt(cancelled)`，不虚构历史。

### 22.1 checkpoint_wait 挂起点（v0.15 新增 · v0.17 产品中立化）

> 面向“断点式门控”类交互（外部消费者典型用法见 §31），Loop 层需能停在任意事件边界；`checkpoint_wait` 与 `interrupted` 独立——前者是设计内打断（人打的断点），后者是崩溃/取消。

- **触发**：Step 层任一状态迁移到事件写日志前，比对 §14.3 中 `armed` 检查点的 `at_event_id`；命中 → 挂起。
- **状态转换**：`streaming / tool_exec / evaluating` → `checkpoint_wait` →（收到 `checkpoint/release`）→ 原路径继续 / 插入新 step / 结束 turn。
- **事件**：命中发 `checkpoint/hit@1(transition=hit)`，放行发 `checkpoint/hit@1(transition=released)`。
- **超时**：默认无超时（等人）；配置项 `session.checkpoint_timeout` 支持到期自动放行或转 `interrupted`。

**实现细化（v0.23 · `[code]`）**：

- **命中判据（唯一自洽读法）**：`TurnRecorder` 在**写下一个事件之前**拿“已落库的最后一个事件”的 `event_id` 去比对 armed 集合；命中 → 先写 `checkpoint/hit@1(hit)`（parent = 锚点事件），再挂起。因此**锚点必须是一个已经存在的事件**：id 是随机 uuid，无法预先指认将来才产生的事件（与调试器在某一行下断点同理），而“在下一个边界才挂起”正是客户端能在锚点落库后、下一个事件写入前完成 arm 的物理前提。
- **挂起 = 持有 turn 槽的原地挂起**，不是收尾重启：`TurnGuard` 仍持有、`CancellationToken` 仍挂着 → 放行后走的仍是原路径（同一个 turn，只有一个 `turn/start@1`）。副作用：此际 `session/send` 本会返回 `BUSY` 1007，所以 server 端**先查 waiting 再查 busy**，否则 1011 不可观测（本节末是 §19 第 7 条契约测试的内容）。
- **挂起点三路**（`tokio::select! { biased; }`）：`release` 通知 / `session.checkpoint_timeout` 到期 / `cancel`。
- **`agent/pre-checkpoint` 在挂起之前触发**：入参 `{checkpoint_id, at_event_id, next}`；`Modified` 可改写 `next`，`Reject` 把挂起降级为 stop。该 hook 自此才有真实触发点（§22 表）。hook 直接给出裁决时**不再阻塞**等人。
- **放行三态**（`checkpoint/release` 的 `next`）：`continue`/`advance` → `hit@1(released, next=advance)` 后原路径继续；`insert` → 同上但先把插入指令落为一条 `user/message@1`（parent = 锚点事件，本轮 `turn/start` 的父节点不因它改写）；`stop` → `hit@1(released, next=hold)` + `turn/end@1(stopped)`。被 `agent/pre-checkpoint` 否决的 stop 记 `transition=cleared` 而非 `released`——根没有人被问过。
- **超时裁定（取保守分支）**：追加 `hit@1(transition=cleared)` + `turn/end@1(interrupted, error.code=1011, retryable=true)`，检查点置 `cleared`。理由：自动放行等于悄悄绕过人工闸门，是策略漏洞；本节原文只给了两个候选，v0.23 在此定下取后者。`cancel` 走同一收尾但 code 为 `TURN_CANCELLED` 3002，与超时区分。
- **持久状态跟事件走**：`harness-server` 在转发 `checkpoint/hit@1` 时把 `transition` 映回 `Checkpoints.status`（hit→hit / released→released / cleared→cleared），避免“日志说放行、表说仍 armed”两套真值分叉（重启后 §15.2 步 5 依赖的正是表）。
- **`[spec]` 仍留下的部分**：§20 的“checkpoint 挂起 5 ms”目标无基准（未进 `perf` 门）；`checkpoint_wait` 在状态机图上仍不是一个独立持久态（实现为 `emit` 前的阻塞点）；跨会话/子 agent 的挂起未定义。

## 23. 工具执行流水线（v0.7 细化）

> 阶段 = 每步有输入/输出/可插拔点/失败语义；事件与 17.2 `tool/call` `tool/result` 对应。

| 阶段 | 输入 | 处理 | 输出 | 失败语义 |
|---|---|---|---|---|
| `dispatch` | 模型 tool_call | 校验 tool_name 存在 | 有效调用 | 未知工具 → result(error) |
| `validate` | 调用 + schema | schemars 参数校验（见 21） | 规范化参数 | 参数非法 → result(error) |
| `capability` | 调用 + 插件/scope 声明 | 能力检查（见 5.3、16） | 允许/拒绝 | 越权 → result(error)，默认拒绝 |
| `approval` | 调用 | 审批策略裁决（见 13） | 放行 / 拒绝 / 超时 | 拒绝/超时 → result(cancelled) |
| `sandbox_prepare` | 调用 | Sandbox 后端准备（argv 包装、资源上限、cap-std 句柄，见 5.2） | 就绪句柄 | 准备失败 → result(error) |
| `execute` | 就绪句柄 | 实际执行，流式输出 | 原始输出 | 可重试（网络/超时）→ attempt；否则 error |
| `post_process` | 原始输出 | 裁剪/截断/内容引用化（见 12） | 规整结果 | — |
| `record` | 规整结果 | 写 `tool/result` + 广播 `tools/result` | 事件落盘 | 落盘失败 → 重试写入 |

并行与顺序：多个 tool_call 并行执行（每调用一个 task，受并发上限约束）；`tool/result` 按完成顺序追加，`seq` 单调，回放稳定。钩子：`tools/pre-execute` / `tools/post-execute` 包住 execute 阶段。

## 24. RPC 协议方法清单（v0.7 细化）

> JSON-RPC 2.0 over WebSocket（`harness-server`）；认证：Authorization token / 首帧认证，租户识别进 claim（见 13、16）；事件 payload 复用 17 的事件 schema。

### 24.1 方法分组

| 组 | 方法 | 说明 |
|---|---|---|
| Session | `session/start` / `session/get` / `session/list` | 建会话 / 查会话 / 列会话（按 scope 过滤） |
| Session | `session/send` | 发消息，异步开始 turn；返回 stream 订阅 |
| Session | `session/cancel` / `session/export` | 取消进行中 turn / 导出 JSONL（见 15、5.4） |
| Event | `event/subscribe` | 订阅事件流；服务端推送 `session/event`、`agent/event`、`update/event`（按 scope 过滤，见 16） |
| Tool | `tools/list` / `tools/call` | 列出工具 + schema / 直连调用（绕过 agent loop，调试与 SDK 用） |
| Approval | `approval/respond` | 用户裁决 `approval/request`（见 13） |
| Update | `update/status` / `update/trigger` / `update/rollback` | 查更新状态机 / 手动触发检查 / 回滚（见 11.6） |
| Admin | `health/ping` / `config/get` | 存活探针 / 当前 profile 配置视图 |
| Intent | `intent/create` / `intent/get` / `intent/list` / `intent/update` | 提交 v1 / 读（含版本链）/ 按 scope 列 / 建新版本（旧版冻结，见 14.1；v0.15）—— **`[code]`（M6 清账 PR-G）** |
| Task | `task/list` / `task/get` / `task/state/set` | 按意图列任务 / 查详情 / 人为干预状态（见 14.2；v0.15）—— **`[code]`（M6 清账 PR-G，无 `task/create`）** |
| Attribution | `attribution/lookup` / `attribution/history` | `attribution/lookup(session_id, file, line)` → 变更块链 / `attribution/history(session_id, task_id\|event_id[, limit])` 反查（见 32；v0.15，**M6 PR-D `[code]`**） |
| Gate | `gate/run` / `gate/status` / `gate/list` | 手动触发门禁 / 查 `VerificationRun` / 按任务列历史（见 33；v0.15） |
| Replay | `replay/start` / `replay/status` / `replay/diff` / `replay/promote` | 分支重放 / 进度 / 双轨迹对照 / 提升主分支（见 34；v0.15）—— **`[code]`（M6 清账 PR-F）** |
| Checkpoint | `checkpoint/set` / `checkpoint/clear` / `checkpoint/release` | 打点 / 撤销 / 命中后放行（continue \| insert \| stop，见 14.3；v0.15） |
| Skill | `skill/list` / `skill/get` / `skill/toggle` / `skill/install` / `skill/uninstall` | 列可见 skill / 查详情 / 开关 enabled / 从插件安装（skill 随 A2 插件热替换下发，无独立下载通道）/ 卸载某插件带来的 skill（见 11；M7 B4）—— **`[code]`（M7 B4）** |
| Audit | `audit/list` / `audit/verify` | 读回 §18 防篡改审计链：列某 scope 的行（newest-first，`kind` 过滤、`limit` 夹 1..=1000）/ 重哈希某 scope 整条链报首个断链行（见 18；M7 C1）—— **`[code]`（M7 C1）** |

> **对账（v0.22）**：`harness-server/src/handlers/mod.rs` 的 `dispatch` 当前只注册 **12 个方法**：`session/{start,get,list,send,cancel,export}`、`event/subscribe`、`tools/{list,call}`、`approval/respond`、`health/ping`、`config/get`（均 `[code]`）。**Update / Intent / Task / Attribution / Gate / Replay / Checkpoint 七组共 22 个方法全部 `[spec]`**，调用会返回 JSON-RPC 标准 `-32601 METHOD_NOT_FOUND`；其中 `update/*` 的前置是 M7 与 `harness-update`（未建），其余六组的前置是 §32/§33/§34。

> **对账（v0.23 · M6 PR-3）**：`dispatch` 现在注册 **15 个方法**——上列 12 个 + `checkpoint/{set,clear,release}`（§24.1 的 Checkpoint 组不再 `[spec]`）。三个方法均先过连接租户（`SessionManager::get_in` + `require_scope`，跳租 → 1003），`set` 额外要求 `at_event_id` 能 `resolve_event` 命中本会话（否则 -32602，不新增码），`release` 的 `next` ∈ `continue|advance|insert|stop`（非法值 -32602）。**其余六组 19 个方法仍返回 -32601**（`update/*` 需 M7，`intent/*` `task/*` `attribution/*` `gate/*` `replay/*` 需 §32/§33/§34：本轮只给了它们依赖的信封真值，没开 RPC 面）。
>
> **对账（M6 清账 PR-D）——注册数 15 → 17**：上注的「其余六组 19 个」现为「五组 17 个」：`attribution/{lookup,history}` 已注册（`handlers/attribution.rs`，路由表见 `handlers/mod.rs`）。两个方法都是**读**，因此与写方法同样先过 `get_in` + `require_scope`（归因说的是“哪个团队碰了哪一行”，正是 §27 要给 1003 的那类读），`session_id` 缺失 / 非法 → -32602，`line` 超出 u32 同样 -32602。**两个返回形的字段名是契约**：`{session_id, file, line, chain:[…]}` 与 `{session_id, count, changes:[…]}`，块体 `{change_id, file, old_range{start,end}, new_range{start,end}, event_id, event_seq, task_id, intent_version, supersedes}`。其中 **`event_seq` 是专为 §19「归因跳转」加的**：时间线按 `seq` 索引，没有它消费者得再跑一次 `event/get`。**id 拼法有意不同于其他组**：`change_id` / `event_id` / `task_id` 走 `Serialize`（裸 uuid）而不是 `Display`（`chg_…`），因为事件侧本来就是裸的，两侧逐字节相同才能直接 join（`FromStr` 仍两种都吃，所以往回传不受影响）。`limit` 默认 50、上限 500（超出被夹而不是报错）。可重跑命令见 §36.4 的 PR-D 段。
>
> **对账（M6 清账 PR-E）——注册数 17 → 20**：`gate/{run,status,list}` 已注册（`handlers/gate.rs`，路由表 `handlers/mod.rs:143-145`），上注的「五组 17 个」现为「四组 14 个」（`update/*` 需 M7，`intent/*` `task/*` `replay/*` 归 PR-F/PR-G）。三个方法都先过 `get_in` + `require_scope`（跳租 → 1003），缺 `session_id` / 非法 id / 未知 level → -32602。**两个刻意的不同形**：**（1）`gate/run` 必带 `session_id`**——本节 v0.7 草图写的是 `gate/run(task_id, level)`，但 task id 在 wire 上不携带会话身份（`TaskId` 是裸 uuid），没有它后端无法定位哪个库；§33 的「一个会话 = 一台构建」不能靠猜。**（2）`gate/status` 的入参叫 `verification_id` 而不是草图的 `run_id`**，回复里的同名字段也不再叫 `id`：一个 uuid 在一条报文里只出现一种拼法（见下方 `stated()`）。**`requires` 是写操作**：`gate/run` 除了跑命令还能重登记 DAG 依赖边（因为 `task/*` 未开工，没有别的入口能把 §33 的 `TaskDependency` 送进编排层），所以它是 `handlers/gate.rs` 里唯一进 §18 审计通道的方法（`kinds::GATE_RUN`，`handlers/mod.rs:189`）；两个读方法只在被租户检查拒了时才写审计（同 PR-D 的 attribution 组）。自环边（`requires` 包含自己）在 handler 层就报 -32602，不下到 core——编排层的环会死在重建里。可重跑命令见 §36.4 的 PR-E 段（`gate_group_is_routed_and_refuses_foreign_tenants`）。
>
> **对账（M6 清账 PR-F）——注册数 20 → 24**：`replay/{start,status,diff,promote}` 已注册（`handlers/replay.rs`，路由表 `handlers/mod.rs`）。四个方法均先过 `get_in` + `require_scope`，缺 `session_id` / 非法 id → -32602。**`replay/start` 是写操作**，进 §18 审计通道（`kinds::REPLAY_START`），其余三个只在被租户拒时才写审计。**两个刻意的不同形**：**（1）`replay/start` 的入参叫 `from_event_id` + `new_instruction`，而不是草图的 `ReplayRequest`**——wire 上没有 `TraceId` 这个概念（它是 §18 span 内部字段），且草图的 `Instruction` 类型在 §14 从未定义；实际字段为 `{session_id, from_event_id, new_instruction: String, model?: String}`。**（2）`replay/promote` 不返空 `Promise<void>`**，而返 `BranchPromotedPayload` 的 JSON（含 `replay_id / branch / from_event_id / fork_seq / through_seq / branch_events / superseded`），因为消费者需要知道提升的具体范围才能更新本地缓存。可重跑命令见 §36.4 的 PR-F 段。
>
> **对账（M6 清账 PR-G）——注册数 24 → 31**：`intent/{create,get,list,update}`（`handlers/intent.rs`）与 `task/{list,get,state_set}`（`handlers/task.rs`）七方法已注册（路由表 `handlers/mod.rs`）。七方法都先经共享的 `target()`（`get_in` + `require_scope`，跨租 → 1003）解析到会话，再从 `ServerState::orchestrator(session)` 取该会话的 `Orchestrator` 读投影——**这是 `harness-server` 首次依赖 `harness-orchestration`**。持久化仍是事件流（`intent/version@1` / `task/state@1`），`Orchestrator` 的 `IntentStore`/`TaskStore` 只是逐会话的进程内投影（`orchestrators: Mutex<HashMap<SessionId, Arc<Orchestrator>>>` 惰性建），所以重启后读面从事件重建而非丢失。**三处刻意契约**：**（1）`intent/update` 是 1008 的唯一产生点**——客户端带的 `intent_version` 落后 head 时回 **1008 `INTENT_VERSION_STALE`**（`CoreError::IntentVersionStale`，乐观并发拒绝静默 fork 意图链），超前 head 则是坏锚（-32602）而非跳进日志。**（2）§24.1 无 `task/create`**——任务诞生于 loop 或子 agent 交接，不来自面板调用，RPC 面只读表并搬动既有任务的状态。**（3）`update/*` 三方法仍返回 -32601**，属 §11/§25 的 M7 本体（`harness-update` crate 未建），本轮不动。可重跑命令见 §36.4 的 PR-G 段（`intent_version_stale_is_1008_and_groups_are_routed` / `intent_task_groups_refuse_foreign_tenants`）。
>
> **对账（M7 A5 + B4）——注册数 31 → 40**：`update/{check,apply,rollback,status}` 四方法（A5，`handlers/update.rs`，见 §11/§25 与本节上方 Update 组与本行）与 `skill/{list,get,toggle,install,uninstall}` 五方法（B4，`handlers/skill.rs`）已注册。`update/*` 把 `[update].enabled=false` 的零外联红线搬到 wire——`check` 把连接的 `ScopeId` 送进 §27 rollout 门控（`check_gated`），`apply`/`rollback` 未开启或后端无 `update_manifests` 队列 → **1013 `UPDATE_UNAVAILABLE`**；无会话可 append，故 RPC 不产 `update/*@1` 事件（事件由 CLI/host 自择会话写入，守 §17.1）。`skill/*` 五方法先过 §27 scope 可见性（`ScopeId::can_access`，与 update 组同属 audit-silent）：**未知 / 跨租不可见的 id → 1014 `SKILL_NOT_FOUND`**，**启用一个 `frontmatter.allowed_tools` 非空、却没有一个名字对应 `state.registry` 已加载工具的 inert skill → 1015 `SKILL_DENIED`**（§11 能力红线：载体的授权面必须真实可执行）；`install` 只接 `plugin_id`（skill 随 A2 插件热替换下发到 `SkillStore`，无独立下载通道），`uninstall` 反向删 registry + store，`toggle` 只改 `enabled` 不动盘。两组码的**唯一 wire 出口都在 handler**——`tools/call` 返回 `InvokeOutcome` 的 JSON，从不映射 JSON-RPC 码，故 1014/1015 不经流水线产生。可重跑命令见 §36.4 的 M7 A5 段与 M7 B4 段。
>
> **对账（M7 C1）——注册数 40 → 42**：`audit/{list,verify}` 两方法已注册（`handlers/audit.rs`，路由表 `handlers/mod.rs`）。它们是 §18 审计链的**读面**——其余所有 handler 都只经 `dispatch` 的漏斗*写*审计行，这两个把一个 scope 的链读回给运维：`list` 按 scope（newest-first、`kind` 过滤、`limit` 夹 1..=1000），`verify` 重哈希整条链报首个断链行。**关键裁定（守 §18 红线：`harness-server` 不命名 SQLite）**：读契约不直连 `harness_persist::AuditLog`，而是新增 core 侧 `AuditReader` trait（`AuditSink` 只有写侧 `record`）+ `SessionPersistence::audit_reader()` 访问器（镜像 `update_store`/`skill_store`，默认 `None`），`AuditLog` 同时 impl 两 trait；SQLite 后端 `audit_reader()` 返 `Some`，memory 后端与 `[telemetry].audit_enabled=false` 时为 `None`，两方法此时回 **`available:false`**（verify 附 `reason`）而非伪造一条链。跨租防护：store 的 `list(scope=None)` 会列出全部 scope（泄漏），故 handler **永不传 None**——`target_scope` 强制解析出一个调用者 `can_access` 的具体 scope（默认调用者自身），命名但不可达 → **1003 `SCOPE_DENIED`**（共享漏斗会把这次拒绝记成 `scope/denied` 行，正是运维要看的），malformed scope 串 → -32602（是坏地址不是裁决）。**两方法都是纯读、audit-silent**（除跨租 1003 外不入 `audit_kind` 表，同 attribution/gate 读侧）；**不新增错误码、不新增 event kind**——audit 是元层，复用既有 1003，`KINDS` 仍 **37**。SDK 同步 `auditList`/`auditVerify` 两方法（40 → 42）。可重跑命令见 §36.4 的 M7 C1 段（`audit_group_lists_and_verifies_over_the_wire` / `audit_group_reports_unavailable_without_a_durable_table`）。

### 24.2 错误码

| 码 | 含义 |
|---|---|
| `-32700` / `-32600` / `-32601` / `-32602` | JSON-RPC 标准：parse / invalid request / method not found / invalid params |
| `1001` | `SESSION_NOT_FOUND` |
| `1002` | `UNAUTHORIZED`（认证失败） |
| `1003` | `SCOPE_DENIED`（跨租户访问，见 16） |
| `1004` | `APPROVAL_REQUIRED`（审批中，SDK 可据此转人工） |
| `1005` | `TOOL_NOT_FOUND` / `TOOL_CAPABILITY_DENIED` |
| `1006` | `BUDGET_EXCEEDED`（上下文预算，见 12） |
| `1007` | `BUSY`（会话已有 turn 在跑） |
| `1008` | `INTENT_NOT_FOUND` / `INTENT_VERSION_STALE`（旧版本被并发更新，见 14.1；v0.15） |
| `1009` | `TASK_NOT_FOUND` / `TASK_GATE_UNMET`（前置门禁未过，见 14.2、33；v0.15） |
| `1010` | `REPLAY_READONLY`（分支未提升禁止写入，见 34；v0.15） |
| `1011` | `CHECKPOINT_WAITING`（会话停在检查点等放行，见 14.3、22.1；v0.15） |
| `1012` | `ATTRIBUTION_MISS`（查无对应变更块，见 32；v0.15） |
| `1013` | `UPDATE_UNAVAILABLE`（自更新关闭 / 后端无更新队列，见 11、25；M7 A5） |
| `1014` | `SKILL_NOT_FOUND`（未知或跨租不可见的 skill，见 11；M7 B4） |
| `1015` | `SKILL_DENIED`（`allowed_tools` 越界：启用一个 inert skill，见 11；M7 B4） |

> **对账（M6 清账 PR-E）——1009 首个产生点**：上表的 1009 自 v0.15 就写着，但直到本轮才有产生点。**措辞只有一个出口**：`GateLedger::blocker()`（`harness-core/src/gate.rs`）是唯一的措辞地点，`block_reason()` 把同一句包成 `CoreError::TaskGateUnmet`；写侧（`GateLedger::require_can_start`，经 `orchestrator.rs:187` 的 `set_state(→ running)` 路径，另有自由函数 `harness-orchestration::require_can_start(session, task)` 给只持会话的调用方）与读侧（`gate/list` 的 `blocked.reason` / `bars[].summary`）**引的是同一句话**，所以下游面板与一次被拒的 `task` 起步不会讲两种话（单测 `a_blocked_panel_and_a_1009_quote_the_same_sentence`，e2e 在 `gate_dependency_contract` 里从 wire 回复断回同一字串）。**1009 不是一个失败**：它是对一个 task 的裁决，所以 SDK 把它当错误抛（`Codes.TaskGateUnmet`），而 UI 的 `runGate` 吞下它并改去重读 `gate/list` 把句子画成门禁条（测试 `turns a 1009 gate run into the bar, not an error banner`）；**-32602 仍是真错误**，两者不得塌缩（`sdk/test/client.test.ts` 断这一条）。**一个码两个含义仍然成立**：`TASK_NOT_FOUND` 与 `TASK_GATE_UNMET` 共用 1009（本节 v0.15 的定义），区分靠的是 `CoreError` 变体与 message（`a_missing_run_is_1009_worded_in_one_place` / `an_unblocked_task_and_a_missing_run_are_two_different_answers`）——草图想把它们拆成两码，本轮不拆，因为 1009 的码位含义已被 §14.2 与消费者文档预占，拆码是 wire break（归 PR-G 的 0.6.0 结算讨论）。1008 / 1010 仍无产生点（→ PR-G / PR-F）。

协议版本化：方法名不带版本，payload 带版本（复用 17 的 `@n` 约定）；schema 快照进契约测试（见 19）。

> **对账（v0.22）**：1001–1007 `[code]`（均已在 `harness-server` 错误映射中使用）；**1008–1012 仅 `harness-core/src/error.rs` 定义了常量，无任何产生点（不可达代码）**，属 `[spec]`——它们依赖的 RPC 组尚未实现。本轮 PR-2 新启用的路径：非法 scope 统一走 1002（claim / legacy 自报 / 插件 guest）而非静默回落，1003 覆盖跨租户读写与订阅。

> **对账（v0.23 · M6 PR-3）**：**1011 `CHECKPOINT_WAITING` 首次可达**，不再只是常量：产生点两处——`session/send` 在占用 turn 槽之前问 `CheckpointWatch::ensure_accepting_input()`（`harness-core`，得 `CoreError::CheckpointWaiting` → `core_err` → 1011，所以 waiting 永远优先于 busy 1007），以及挂起因超时自行收尾时写进 `turn/end@1.error.code`（`loop_engine.rs`）。因此 **1008 / 1009 / 1010 / 1012 仍为 `[spec]`**（只定常量、无产生点）：它们前置的 `intent/*` / `task/*` RPC 组与 §33/§34 本轮未开工。本轮**未新增任何错误码**：新 `CoreError::{CheckpointWaiting,CheckpointNotFound,EventNotFound}` 分别映到 1011 与 JSON-RPC 标准 -32602（见上方 §24.1 对账）。
>
> **对账（M6 清账 PR-D）——1012 `ATTRIBUTION_MISS` 首次可达，上注把它列在 `[spec]` 里自此过时**：产生点全在**读侧**，语义都是「诚实的空」而不是存储失败。**1012 的措辞只有一个出口**：`AttributionRecorder::lookup_or_miss`（`attribution.rs:739`）是唯一把「没人拥有这行」写成错误的地方，它走 `AttributionError::Miss` 的 `From` 分支（`attribution.rs:214-223`）得 message `"no change block covers {file}:{line}"`；`Session::attribution_lookup`（`session/mod.rs:272`）的两轮（活索引、`change_blocks` 重放进一次性索引）都空时**调的就是它**，而不是各自 `format!` 一次——否则两条路径会飘成两种 1012。其余 `AttributionError` 变体映到 `CoreError::Attribution`（**不是** 1012——那是「数据形状不对」，不是「没人拥有这行」）；服务端 `core_err`（`handlers/session.rs:249`）原样带 message 出 1012。**两个方法对「空」的处理刻意相反**：`attribution/lookup` 查不到**必须**报错而不是回空数组，因为空数组在消费者侧无法与「查到了但每块都不覆盖该行」区分，而 §32 的整句话就是「这行是谁改的」；`attribution/history` 查不到就回 `count: 0`，因为它问的是「这批块里有什么」，空本身就是完整答案（`attribution_jump_contract` 与 `attribution_rows_answer_a_cold_reader` 分别锁住这两半）。**1008 / 1009 / 1010 仍为 `[spec]`**（只定常量、无产生点），分别归 PR-G / PR-E / PR-F。可重跑：`grep -rn 'AttributionMiss\|ATTRIBUTION_MISS\|lookup_or_miss' crates --include=*.rs | grep -v tests/` —— 除 `error.rs` 的定义外恰为 `From` 分支、`lookup_or_miss` 本体、`session/mod.rs` 的唯一调用点与 `handlers/session.rs` 的映射。
>
> **对账（M6 清账 PR-F）——1010 `REPLAY_READONLY` 首次可达**：产生点只有一个出口——`Session::ensure_writable()`（`session/mod.rs:624`）在每次 `session/send` 之前检查当前分支是否只读，若 `ReplayConfig.readonly_by_default && branch_status != Promoted` 则得 `CoreError::ReplayReadonly(format!("branch '{}' is read-only until promoted (§34)", branch))`，服务端 `core_err`（`handlers/session.rs`）映到 `codes::REPLAY_READONLY` 1010。**措辞只有一个出口**：`readonly_reason` 走 `core_err(e).message`，因此 1010 回复与 SDK/UI 显示的 `readonly_reason` 逐字相同。测试：`harness-server/tests/e2e.rs::branch_replay_diff_contract`、`harness-core/src/replay.rs::a_readonly_branch_refuses_writes_and_the_trunk_does_not`。**1008 仍为 `[spec]`**（归 PR-G）。
>
> **对账（M7 A5 + B4）——1013 / 1014 / 1015 首次可达**：**1013 `UPDATE_UNAVAILABLE`** 产生点在 `handlers/update.rs::require_enabled`——`apply`/`rollback` 在 `[update].enabled=false` 或 `ServerState.updater` 为 `None`（后端无 `update_manifests` 队列）时回 1013，守 §11 的零外联红线。**1014 `SKILL_NOT_FOUND`** 与 **1015 `SKILL_DENIED`** 的唯一 wire 出口都在 `handlers/skill.rs`（`skill/*` 是这两码的产地，`tools/call` 从不映射它们）：`get`/`toggle` 命中未知或跨租不可见 id、`install` 的插件在 `SkillStore` 里无任何 skill → 1014；`toggle` 启用一个 `frontmatter.allowed_tools` 非空却没有一个名字对应已加载工具（`state.registry.read()` 的 `names()` 无交集）的 **inert skill** → 1015。测试 `harness-server/tests/e2e.rs::skill_group_installs_gets_toggles_and_uninstalls`（从 wire 断 1014 与 1015）、`update_group_holds_the_zero_outbound_red_line`（断 1013）。可重跑见 §36.4 的 M7 A5 / M7 B4 段。

## 25. harness-update 状态机的 Rust 形态（v0.8 细化）

> 把 11.6 的状态图翻译成 Rust 类型：`enum UpdateState` + 事件驱动的 `transition()`。Rust 的枚举穷尽性保证"漏了状态转移分支"编译期就报错——这是用 Rust 做状态机最值钱的一点。

```rust
// harness-update：更新状态机（对应 11.6 的 9 个状态）
#[derive(Debug, Clone, PartialEq)]
pub enum UpdateState {
    Idle,
    Checking { started_at: Instant },
    Downloading { progress: DownloadProgress },
    Verifying { digest: Sha256Digest },
    Staged { version: Version },
    Activating { target: Version, component: UpdateComponent }, // core | plugin | bundle
    Active { version: Version, observed_since: Instant },        // 观察期内可回滚
    RollingBack { from: Version, to: Version },
    Failed { error: UpdateError, attempts: u32 },
}

pub enum UpdateEvent {
    PeriodicCheck,
    ManualTrigger,
    ManifestFetched { latest: Version },
    NoUpdate,
    DownloadFinished { staged_path: PathBuf },
    DownloadFailed { error: DownloadError },
    Verified,
    VerifyFailed { reason: VerifyReason },        // 签名 / 哈希 / 兼容范围
    ActivationWindowReached,
    Activated,
    ActivateFailed { error: ActivateError },
    StagedTimeout,
    HealthCheckFailed { reason: String },
    RollbackFinished,
    RollbackFailed { error: RollbackError },
    RetryScheduled,                               // 指数退避后自动重试（11.7）
}

impl UpdateState {
    /// 非法（状态, 事件）对返回 Err，运行时不改状态并记 `update/failed` 或告警
    pub fn transition(self, event: UpdateEvent) -> Result<UpdateState, TransitionError>;
}
```

转换表（`transition()` 的 match 骨架，未列出的组合 = 非法转换，编译期穷尽性兜底 + 运行时拒绝）：

| 状态 | 事件 | 下一状态 |
|---|---|---|
| `Idle` | PeriodicCheck / ManualTrigger | `Checking` |
| `Checking` | ManifestFetched | `Downloading` |
| `Checking` | NoUpdate | `Idle` |
| `Downloading` | DownloadFinished | `Verifying` |
| `Downloading` | DownloadFailed | `Failed` |
| `Verifying` | Verified | `Staged` |
| `Verifying` | VerifyFailed | `Failed` |
| `Staged` | ActivationWindowReached | `Activating` |
| `Staged` | StagedTimeout | `Idle` |
| `Activating` | Activated | `Active` |
| `Activating` | ActivateFailed | `RollingBack` |
| `Active` | HealthCheckFailed | `RollingBack` |
| `Active` | （观察期结束，健康） | `Idle`（清理暂存） |
| `RollingBack` | RollbackFinished | `Active`（回到旧版本） |
| `RollingBack` | RollbackFailed | `Failed` |
| `Failed` | RetryScheduled（attempts < 上限） | `Idle` |

每次 `transition` 成功的同时发 `update/*` 事件（11.3），失败路径落 `update/failed`。

## 26. SDK 薄层方法签名（v0.8 细化）

> 原则（10.2）：SDK 只做协议编解码 + 事件转发，业务逻辑全在服务端。签名对应 24 的 RPC 方法；事件 DTO 复用 17 的 schema；错误统一 `HarnessError` 对应 24.2 错误码。

```ts
// harness-sdk（Python/TS 薄层）
type ScopeId = string;      // 租户/产品 scope（见 27）
type SessionId = string;
type ApprovalId = string;

interface HarnessClient {
  sessionStart(scope: ScopeId, opts?: SessionStartOptions): Promise<SessionId>;
  sessionSend(sessionId: SessionId, input: MessageInput): Promise<AsyncIterable<SessionEvent>>;
  sessionCancel(sessionId: SessionId): Promise<void>;
  sessionExport(sessionId: SessionId): AsyncIterable<string>;   // JSONL 行，可回放
  toolsList(scope: ScopeId): Promise<ToolSchema[]>;
  toolsCall(scope: ScopeId, name: string, args: unknown): Promise<ToolResult>;
  approvalRespond(approvalId: ApprovalId, verdict: 'allow' | 'deny'): Promise<void>;
  updateStatus(): Promise<UpdateStateDto>;
  updateTrigger(): Promise<void>;
  updateRollback(): Promise<void>;
  subscribe(filter?: { scope?: ScopeId; kinds?: string[] }): () => void;  // 返回退订

  // === v0.15 协议面收口 ===
  // Intent（见 14.1）
  intentCreate(scope: ScopeId, draft: IntentDraft): Promise<IntentId>;
  intentGet(intentId: IntentId, version?: IntentVersion): Promise<IntentDto>;
  intentList(scope: ScopeId, filter?: IntentFilter): Promise<IntentDto[]>;
  intentUpdate(intentId: IntentId, patch: IntentPatch): Promise<IntentVersion>;  // 返回新版本号

  // Task（见 14.2）
  taskList(intentId: IntentId): Promise<TaskDto[]>;
  taskGet(taskId: TaskId): Promise<TaskDto>;
  taskSetState(taskId: TaskId, to: TaskStatus, reason?: string): Promise<void>;

  // Attribution（见 32）
  attributionLookup(scope: ScopeId, file: string, line: number): Promise<ChangeBlockDto[]>;
  attributionHistory(scope: ScopeId, by: { taskId?: TaskId; eventId?: EventId }): Promise<ChangeBlockDto[]>;

  // Gate（见 33）
  gateRun(taskId: TaskId, level: GateLevel, kind?: GateKind): Promise<VerificationId>;
  gateStatus(verificationId: VerificationId): Promise<VerificationRunDto>;
  gateList(taskId: TaskId): Promise<VerificationRunDto[]>;

  // Replay（见 34）
  replayStart(req: ReplayRequestDto): Promise<{ branch: BranchId }>;
  replayStatus(branch: BranchId): Promise<ReplayStateDto>;
  replayDiff(branch: BranchId): Promise<BranchDiffDto>;
  replayPromote(branch: BranchId): Promise<void>;

  // Checkpoint（见 14.3、22.1）—— M6 PR-A 已落 `client.ts`，签名按服务端
  // `handlers/checkpoint.rs` 的实际回复字段收窄（不只回 id）。
  checkpointSet(sessionId: SessionId, atEventId: EventId, actor?: ActorId): Promise<CheckpointSetResult>;   // { checkpoint_id, status: 'armed' }
  checkpointClear(checkpointId: CheckpointId): Promise<CheckpointClearResult>;                                // { checkpoint_id, status: 'cleared' }
  checkpointRelease(checkpointId: CheckpointId, next: 'continue' | 'insert' | 'stop', text?: string): Promise<CheckpointReleaseResult>;
  //   ^ 请求侧 `next` 是三态指令；回复只回显 `advance` | `hold`（§22.1 `ReleaseDirective::as_next`），
  //     所以类型分两个：`ReleaseNext`（入参）与 `ReleaseNextEcho`（回复）。
}

class HarnessError extends Error {
  code: number;          // 24.2 错误码
  retryable: boolean;
  static isApprovalRequired(e: HarnessError): boolean;   // code === 1004 → 转人工审批
}
```

约定：SDK 版本声明兼容的服务端协议范围（对标 DSH `engines.dsh`）；新增方法只追加、不改既有签名（10.3）。

> **对账（M6 PR-A 复核）**：`client.ts` 现在包装 **15** 个方法——原有的 `sessionStart/Get/List/Send/Cancel/Export`、`eventSubscribe`、`toolsList/Call`、`approvalRespond`、`healthPing`、`configGet` 那 **12** 个，加本轮补齐的 `checkpointSet/Clear/Release`，与服务端 `dispatch` 注册的 15 个**一一对齐**（不再须经公开的 `request()` 直发）。类型层同步：`types.ts` 的 `SessionEvent` 加 `event_id?: string`、`intent_version` 从 `unknown` 收窄为 `[string, number]`（对齐 Rust 侧 `(IntentId, IntentVersion)` 的 `serde(transparent)` 元组线上形态）、`CheckpointStatus` / `ReleaseNext` / `ReleaseNextEcho` 与三个 `*Result`、`ApiErrorCode` 常量表补满 §24.2 的 1006 与 1008–1012。**仍为 `[spec]` 且不应提前补**：`intent*` / `task*` / `attribution*` / `gate*` / `replay*` / `update*` 六组签名——它们依赖的 RPC 与 crate 不存在（见 §24.1 / §36），先写 SDK 只会制造不可用的公共 API；随 PR-D / PR-E / PR-F / PR-G 与其服务端同批落地。
>
> **对账（M6 清账 PR-D + PR-E）**：上注的 15 已过时两次，现 `client.ts` 包装 **20 个 RPC 方法 = 服务端注册 20**（+ `attributionLookup/History`、+ `gateRun/gateStatus/gateList`）。**门禁三方法的签名与本节草图不同，四处都是刻意的**：**（1）每个方法都多一个首参 `sessionId`**——同 §24.1 的 PR-E 注，wire 上的 id 不携带会话身份；草图的 `gateRun(taskId, level, kind?)` 无法回答“哪个会话的 task”。**（2）`opts.kinds: GateKind[]` 是数组而不是草图的单个 `kind`**——§33 的一个 level 可以配多条命令（lint + security），过滤只能是集合；空数组被服务端拒（-32602），因为「跑零条命令」与「什么都不跑」在两侧是不同的答案。**（3）`gateList` 返的是 `GateListResult` 而不是 `VerificationRunDto[]`**，因为它要同时带回 `advertised` / `enabled` / `bars` / `blocked`——面板要画的是「哪些 level 存在、哪些拦着人」，不能叫消费者自己从历史行里推。**（4）无 `Promise<VerificationId>` 这样的短回复**：`gateRun` 返 `GateRunResult`（含 `verdict` / `passed` / `runs` / `regressions` / `blocked`），因为 §33 的运行是同步的——id 本身对消费者无用，裁决才是。**类型层同步**：`types.ts` 新增 12 个导出类型（`GateLevel` / `GateKind` / `GateVerdict` / `VerificationStatus` / `VerificationRun` / `GateCommandSpec` / `GateFailure` / `GateBar` / `GateResultData` / `GateRunResult` / `GateStatusResult` / `GateListResult`）与值函数 `runIsOpen`（§33 的「未闭合」不是一个 verdict，它是 `status ∈ {pending, running}` 且无 verdict）；`index.ts` 逐名 re-export。事件侧 kind 清单现为 **26**（`gate/result@1`）。**仍 `[spec]`**：`intent*` / `task*` / `replay*` / `update*` 四组（→ PR-F / PR-G）。测试：`sdk/test/client.test.ts` 的 `gate surface (§33, M6 PR-E)` 三条（帧形与 `runs[0].id === undefined`、1009 vs -32602 分类不塌缩、`blocked.reason` 含同一句话），可重跑命令见 §36.4 的 PR-E 段。
>
> **对账（M6 清账 PR-F）——`replay*` 转 `[code]`，SDK 方法数 20 → 24 = 服务端注册 24**：`client.ts` 新增 `replayStart / replayStatus / replayDiff / replayPromote` 四个方法，与本节草图的签名偏离且全部刻意：**（1）每方法多一个首参 `sessionId`**（同 gate 组的理由，wire 上的 replay/branch id 不携带会话身份）。**（2）`replayStart` 的入参是 `(sessionId, fromEventId, newInstruction, {model?})` 而不是草图的 `ReplayRequestDto`**——草图的 `trace_id` / `branch` 字段在 wire 上不存在（前者是 span 内部、后者由后端分配 `branch_N`），返回 `ReplayStartResult`（`{session_id, replay_id, branch, record, diff}`，一次调用就把记录与双轨迹对照一起带回）。**（3）`replayPromote` 不返 `Promise<void>`** 而返 `ReplayPromoteResult`（`extends ReplayRecord` 再加 `{writable, trunk_events}`——提升后可写、`trunk_events` 即读者 derive 到的主干可见事件数），同 §24.1 的 PR-F 注。**（4）`replayStatus` 返 `ReplayStatusResult`（`extends ReplayRecord{events: string[], snapshots: number[]}` 再加 `{trunk_sees_branch, writable, readonly_reason?}`）**而不是草图的 `ReplayStateDto`，因为它要能被 UI 的 ReplayPanel 直接渲染而不需额外调用。**类型层同步**：`types.ts` 新增 9 个导出类型（`ReplayStatus` / `ReplayRecord` / `BranchStep` / `BranchDiff` / `ReplayStartResult` / `ReplayStatusResult` / `ReplayDiffResult` / `ReplayPromoteResult` / `BranchPromotedData`）与值函数 `branchIsReadonly(record)`（`status !== "promoted"`，§34 的唯一释放是提升）；`index.ts` 逐名 re-export。kind 清单现为 **27**（`session/branch_promoted@1`）。**仍 `[spec]`**：`intent*` / `task*` / `update*` 三组（→ PR-G）。测试：`sdk/test/client.test.ts` 的 `describe("replay (§34)")` 三条（`replayStart omits an unset model and reports the branch it wrote` / `replayStatus answers writability, and a promotion releases it` / `replayDiff names a branch either way, never both`）；可重跑命令见 §36.4 的 PR-F 段。

## 27. 多租户 scope 树的数据结构（v0.8 细化）

> 把 16 的"租户边界 = scope 树"落到类型：`Scope` 是规范化的段路径（`tenant/product/…/session_id`），提供祖先/后代判定与运行时访问校验。

```rust
// harness-core：scope 树（对应 16）。v0.21/M6 PR-1 已实现：树视图就是既有 `ScopeId`，
// 不引入第二个并行类型，故 `pub type Scope = ScopeId;`，序列化仍为 `#[serde(transparent)] String`。
impl ScopeId {
    pub fn parse(s: &str) -> Result<Self, ScopeError>;   // 非空、无空段、无前后导 '/'、段数 <= 8、段字符 [A-Za-z0-9._-]
    pub fn segments(&self) -> impl Iterator<Item = &str>; // split('/')
    pub fn tenant(&self) -> Option<&str>;                 // 首段
    pub fn product(&self) -> Option<&str>;                // 次段（可无）
    pub fn leaf(&self) -> Option<&str>;                   // 末段（单层路径无叶子）
    pub fn depth(&self) -> usize;
    pub fn child(&self, seg: &str) -> Self;               // 追加一段（infallible，校验入口是 parse）
    pub fn parent(&self) -> Option<Self>;
    pub fn is_ancestor_of(&self, other: &Self) -> bool;   // 段边界前缀，非字符串前缀：`acme/api` 不是 `acme/apix` 的祖先
    pub fn is_descendant_of(&self, other: &Self) -> bool; // 反向
    /// owner 能否访问 target：相等恒放行；`tree=true`（= `[auth].scope_tree`）时额外放行祖先。
    pub fn can_access(&self, target: &Self, tree: bool) -> bool;
}

/// 运行时访问校验：自由函数形态（供 harness-attribution 等的 `scope_enforced` 复用）。
/// 与 v0.8 初稿的唯一差异：多了 `tree` 开关——默认 `false` 时只放行相等，祖先需运营显式开启，
/// 因而升级不会静默拓宽可见面。
pub fn assert_access(owner: &ScopeId, target: &ScopeId, tree: bool) -> Result<(), ScopeError> {
    if owner.can_access(target, tree) {
        Ok(())
    } else {
        Err(ScopeError::Denied { owner: owner.clone(), target: target.clone() })
    }
}

/// 校验失败分支（仅 Rust 内部类型；wire 仍用 §24.2 已有的 `SCOPE_DENIED` 1003）。
#[derive(Debug, Error)]
pub enum ScopeError {
    #[error("invalid scope: {0}")]
    Invalid(String),
    #[error("scope denied: {owner} cannot reach {target}")]
    Denied { owner: ScopeId, target: ScopeId },
}
```

使用面：EventBus 订阅过滤（`subscribe_scoped(scope, tree)`，见 16）、会话读写闸门（`SessionManager::{create_in, open_in, get_in, list_in}`）、RPC 入参校验（24 的 `SCOPE_DENIED`）、子 agent 继承父租户（`harness-orchestration`）。`ScopeError::Denied` 在 core 里以 `CoreError::ScopeDenied(String)` 上抛，server 映射回 1003——**无新增错误码 / 无新增事件 kind**。`tree` 的缺省值仍是 `false`：启用层级可见是显式配置（`[auth].scope_tree`），不是默认行为。编译期防串用：`SessionId`/`ToolCallId`/`ScopeId` 是独立 newtype，签名层面不可互换（9）。

## 28. 工具 schema 与注册表（v0.9 细化）

> 工具定义 = schema（进提示词组装）+ 能力声明（进审批/沙箱/凭据决策）+ 实现（trait）。对应 23 流水线的 `dispatch` 阶段入口。

```rust
// harness-tools：工具定义
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolSchema {
    pub name: ToolName,             // newtype，kebab-case，如 "bash.exec"
    pub description: String,        // 进提示词组装
    pub parameters: JsonSchema,     // schemars 生成（见 21）
    pub result_schema: JsonSchema,
    pub max_result_bytes: usize,    // 裁剪上限（见 12）
    pub capabilities: ToolCapabilities,
    pub timeout: Duration,          // execute 阶段超时（见 23）
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCapabilities {
    pub dangerous: bool,                        // true → 触发审批（见 13）
    pub needs_sandbox: bool,                    // 是否经 Sandbox 后端（见 5.2）
    pub needs_credentials: Vec<ScopePattern>,   // 读取哪些凭据 scope（见 13）
    pub network: NetworkPolicy,                 // allowed / localhost / none
    pub resource_limits: ResourceLimits,        // cpu / memory / fs / proc
}

pub trait Tool: Send + Sync {
    fn schema(&self) -> &ToolSchema;
    async fn run(&self, ctx: &ToolContext, args: JsonValue) -> Result<ToolOutput, ToolError>;
}
```

`ToolContext`（执行期注入，不直读明文）：`scope: &Scope`、`credentials: CredentialsHandle`（按 `needs_credentials` 取，见 13）、`sandbox: &Sandbox`、`budget: &TokenBudget`（见 12）。`ToolOutput`：`content: Content` + `truncated: bool`（配合裁剪）。

内置工具首版清单：`bash.exec`（dangerous + sandbox）、`fs.read`/`fs.write`（cap-std 句柄）、`web.fetch`（network: allowed + 审批）、`fs.search`（ripgrep）。每个工具 = `ToolSchema` + `Tool` 实现，注册进 `harness-tools` 注册表（对应 24 的 `tools/list`）。

## 29. 配置 schema（v0.9 细化）

> 配置 = 层叠合并的结果（默认 → profile → 用户 patch → 环境变量 → CLI，见 21）；**密钥不在此结构**（红线：配置不落明文）。

```rust
// harness-core：配置
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HarnessConfig {
    pub profile: ProfileName,          // web | desktop | headless | sdk | <产品自定义>
    pub workspace: PathBuf,
    pub session: SessionConfig,        // 恢复/checkpoint 水位（见 15）
    pub context: ContextConfig,
    pub security: SecurityConfig,
    pub tools: Vec<ToolConfig>,        // 启用哪些工具 + 各自能力覆盖
    pub llm: LlmConfig,                // 适配器选择 + 默认模型
    //   LlmConfig.mock_write: bool（默认 false）——仅当 provider=mock 生效，
    //   把脚本 turn 从 fs.read 换成 fs.write（写到 workspace 根下的 attributed.md，
    //   避开 fs.write 缺父目录会报 1005），让 §32 归因路径产出真实
    //   `file/change@1`（UI/演示用）；默认关闭时行为与历史完全一致。
    //   演示命令需同时放行写工具的审批门，否则 turn 停在 RequireConfirm：
    //   `harness-server --insecure --set llm.provider=mock --set llm.mock_write=true \
    //     --set security.approval=auto_allow`。
    //   LlmConfig.max_steps_per_turn: u32（默认 8，见 4/22）——普通对话每回合的工具
    //   步数上限，超限 turn 以 1006 BUDGET_EXCEEDED 收场。此前是 AgentLoop 里写死的
    //   8，现改为由此配置驱动（`--set llm.max_steps_per_turn=N` 或
    //   HARNESS_LLM__MAX_STEPS_PER_TURN），默认值不变故对现网零影响。编排内子 agent
    //   另用 [orchestration] max_steps_per_subagent_turn（见 7/16）。
    //   末轮强制收口（见 4/22）：AgentLoop 不再把「撞预算＝空手 1006」。到达本回合
    //   允许的最后一步时，引擎改为发起一次「不带任何工具」的 LLM 调用并追加一条
    //   user 指令（FINAL_SYNTHESIS_DIRECTIVE），模型无工具可调，只能基于已看到的
    //   工具结果写出正文，turn 遂以 Completed 收场——把「整仓 review 一路探查、撞
    //   1006 却 0 报告」变成「尽力交出一份报告」。指令只进临时请求 messages，
    //   不进 history/事件，故 0 新 kind / 0 新 RPC / 0 DDL；未撞上限的正常回合不受影响。
    //   LlmConfig.final_step_synthesis: bool（默认 true，见 4/22 补）——上述末轮收口
    //   的开关。默认开＝保持收口行为；`--set llm.final_step_synthesis=false` 回到
    //   历史语义（每步都可调工具、超步即 1006）。代价是关掉后彻底失去「撞预算也
    //   出一份正文」的保障，仅供确要 fail-fast 的下游使用。经 AgentLoop::new 读入，
    //   故 CLI/server/replay/子 agent 全路径共用同一分支，无需各接入点单独配置。
    //   首步强制规划（见 4/23 补）：LlmConfig.planner_enabled: bool（默认 false，
    //   是末轮收口的镜像——收口治「开头一路探查不收尾」，规划治「开头没有章法」）。
    //   开时引擎把回合第一步改为「不带任何工具」并追加 PLANNER_DIRECTIVE，模型只能
    //   先写一份简短计划（打算查哪几处、每处为何、如何算完成），计划以普通
    //   assistant/message@1 落日志、后续步经 derive_history 看见；该计划步不计入
    //   探查预算（撞 max 前退一步），与末步收口对称。与收口同款纪律：指令只进临时
    //   请求 messages，0 新 kind / 0 新 RPC / 0 DDL；经 AgentLoop::new 读入全路径共用。
    //   默认关＝现网零影响；`--set llm.planner_enabled=true` 仅在 dogfooding 验证。
    //   设计依据与今日 compaction A/B 负结果见 §12 的 planner 注与 docs/agent-planner-plan.md。
    pub sandbox: SandboxConfig,        // 后端选择（见 5.2）
    pub plugins: Vec<PluginConfig>,    // 插件包 + 能力声明（见 5.3、30）
    pub update: UpdateConfig,          // 见 11
    // v0.16 新增：协议面收口配套（见 31.3-⑤/⑥）
    pub attribution: AttributionConfig, // 见 32
    pub gate: GateConfig,               // 见 33
    pub replay: ReplayConfig,           // 见 34、15.3
    pub intent: IntentConfig,           // 见 14.1
    pub telemetry: TelemetryConfig,     // 见 18（M6 PR-B 已落 `[code]`）
}

pub struct ContextConfig {
    pub window_tokens: usize,          // 上下文窗口预算（见 12）
    pub compaction: CompactionPolicy,  // none | basic | tool_result_prune | image_offload
    pub spill_dir: PathBuf,            // 溢出通道（见 12）
}

pub struct SecurityConfig {
    pub approval: ApprovalPolicy,      // 危险工具默认策略（见 13）
    pub approval_timeout: Duration,    // 超时默认拒绝
    pub protect_sensitive_paths: bool, // §13 纵深防御（默认 true）：递归 fs.list 隐藏
                                       //   疑似密钥文件（.env*/*.pem/*.key/ssh 私钥/
                                       //   credential 存储）且 fs.read 拒读它们。bare-name
                                       //   启发式，非硬边界；关掉可放行（见 5.2）。
}

pub struct UpdateConfig {
    pub channel: UpdateChannel,        // stable | beta | nightly
    pub manifest_url: Url,             // 签名 manifest（见 11.4）
    pub auto_check_interval: Duration, // 对应 checking（见 11.6）
    pub rollback_keep: u32,            // 保留 N-1 版本（见 11.4）
    pub health_check: HealthCheckSpec, // 观察期指标集（见 11.7）
}

// === v0.16 新增：SessionConfig 扩展字段（与 15.1/22.1 对齐）===
pub struct SessionConfig {
    // ... 原有恢复/checkpoint 水位字段 ...
    pub checkpoint_timeout: Option<Duration>,   // §22.1 checkpoint_wait 挂起超时；None = 无限等放行
    pub snapshot_on_turn_end: bool,             // §15.1 每次 turn/end 存快照
    pub snapshot_every_n_events: u32,           // §15.1 事件密度快照（默认 200）
    pub snapshot_keep_per_branch: u32,          // §15.3 每分支保留份数（默认 20）
}

// §32 归因索引（v0.16 草图；**实施形态见下方 PR-D 块**，四个字段而不是六个，理由见 §29 的 PR-D 对账注）
pub struct AttributionConfig {
    pub enabled: bool,                          // 关闭时不采集 diff，lookup 直接返回 ATTRIBUTION_MISS
    pub persist: bool,                          // §15.1 落 SQLite vs 纯内存
    pub checkpoint_every_n_records: u32,        // 索引检查点密度（默认 500）
    pub rebuild_on_startup: RebuildPolicy,      // never | from_checkpoint | full
    pub max_blocks_per_file: u32,               // 单文件块数上限，超出触发合并/裁剪（防内存爆）
    pub scope_enforced: bool,                   // §27 assert_access 硬校验（默认 true）
}

// §33 门禁运行器
pub struct GateConfig {
    pub levels: HashMap<GateLevel, GateSpec>,   // 每级命令模板 / 超时 / 关联测试入口
    pub dependency_enforcement: bool,           // §33 是否硬阻塞下游；关闭则仅记录不拦截
    pub failure_generates_regression: bool,     // §33 回归喂回开关
    pub l3_upgrade_to_approval: bool,           // L2 失败升级 §13 审批
    pub timeout: HashMap<GateLevel, Duration>,  // 每级最大时长，超时记 failed
    pub sandbox_backend: SandboxRef,            // 门禁命令走 §5.2 哪个后端（默认与工具一致）
    pub approval_policy: ApprovalPolicy,        // 长时/花钱门禁走 §13 审批（覆盖默认）
}

// §34 分支重放
pub struct ReplayConfig {
    pub snapshot_store_backend: SnapshotBackend, // sqlite | file | memory（默认 sqlite）
    pub deterministic_tool_replay: bool,         // §34 工具输出走历史事实（默认 true）
    pub promote_requires_role: Vec<Role>,        // §14.2 + 外部产品角色模型：默认 [Owner, Collaborator]
    pub max_branches_per_session: u32,           // 上限防泄漏（默认 10）
    pub branch_gc_after: Duration,               // 未提升分支保留时长（默认 7d）
    pub instruction_source: InstructionSource,   // §34 ReplayRequest.new_instruction 语义：user_message | intent_patch
}

// §14.1 意图
pub struct IntentConfig {
    pub max_versions_per_intent: u32,           // 版本链上限（默认 100）
    pub auto_sink_constraints_from: Vec<ConstraintSource>, // 哪些来源自动沉淀约束（默认 approval_reject + regression_fail）
    pub fixed_context_ref_limit: usize,         // §12 context_refs 预算上限（防上下文爆炸，典型风险见 §31 R3）
    pub version_stale_rejects: bool,            // §24 1008 INTENT_VERSION_STALE 开关
}

// === M6 清账 PR-D 新增：§32 归因索引（`config.rs::AttributionConfig`，`[code]`）===
pub struct AttributionConfig {
    pub enabled: bool,                     // 默认 true；关时不采集 diff，且每次归因读直接 1012
    pub checkpoint_every_n_records: u32,   // 默认 500：每 N 个已落盘块写一条 `attribution_checkpoint`
    pub max_blocks_per_file: u32,          // 默认 4096：单文件块数上限，最旧且无链引用的先逐出
    pub lookup_budget_ms: u64,             // 默认 5：单跳 `lookup` 的链遍历预算（§20 的门）；0 = 不限
}

// === M6 PR-B 新增：§18 可观测性（`config.rs::TelemetryConfig`，`[code]`）===
pub struct TelemetryConfig {
    pub enabled: bool,                   // 关：只装结构化 `tracing` 层，不建任何 OTel 对象
    pub otlp_endpoint: Option<String>,   // 有值才真的外发（HTTP/protobuf）；默认 None = 不外发
    pub sample_ratio: f64,               // 根采样比，子节点跟随父节点
    pub audit_enabled: bool,             // 防篡改审计链（默认 true；关 = NullAuditSink）
    pub audit_dir: Option<PathBuf>,      // None = 与会话库同址（SQLite 下即同一个 db）
    pub filter: String,                  // EnvFilter 指令（CLI 入口默认降到 warn）
    pub metric_flush_secs: u64,          // 周期导出间隔
}
```

层叠实现：serde 合并（profile 是命名配置组合，patch 是覆盖层）；环境变量与 CLI 覆盖不写回配置文件。`--profile` 选壳，产品自定义 profile = 平台化的接入方式（见 10）。

> **对账（v0.22）**：`harness-core/src/config.rs` 的 `HarnessConfig` 实际字段是 `profile` / `workspace` / `session` / `llm` / `tools[]` / `retry` / `sandbox` / `context` / `security` / `plugins[]` / `orchestration` / `intent` / `auth` / `skills`（M7 B2） / `server`（2026-12-29 P0-2：`ServerConfig { shutdown_grace_secs }` 默认 10，仅控 SIGTERM drain 窗口，监听地址仍走 CLI flag——旧注「无 `[server]` 段」作废）；其中 `[auth]`（M5）与新增的 `auth.scope_tree` / `AuthConfig::parsed_default_scope()`（M6 PR-1/PR-2）为 `[code]`；本节上方 `AttributionConfig / GateConfig / ReplayConfig` **三段未定义**（`[spec]`），因为对应 crate 不存在。`IntentConfig` 已定义，但只有字段与默认值，消费方限于 orchestration 层的版本链/约束沉淀，与 §24 RPC 无关。

> **对账（M6 PR-B）**：上注的字段清单已扩：`HarnessConfig` 现在多一个 `telemetry: TelemetryConfig`（`config.rs:596`，默认值 `:665`），即上方新增的那段——**`[code]`**：七个字段全有消费者（`enabled` / `otlp_endpoint` / `sample_ratio` / `metric_flush_secs` 走 `TelemetryPipeline::from_config`；`audit_enabled` 决定 `AuditSink` 选 `AuditLog` 依旧 `NullAuditSink`；`audit_dir` 解析审计库位置；`filter` 进 `EnvFilter`）。层叠仍走 §21 的五层，所以 `harness-cli --set telemetry.filter=info` 与环境变量 `HARNESS_TELEMETRY__FILTER` 都能覆盖。`AttributionConfig / GateConfig / ReplayConfig` 三段**依旧 `[spec]`**（本轮不接，归 PR-D/E/F；其中 `AttributionConfig` 已由清账 PR-D 接上，见下方注）。

> **对账（M6 清账 PR-D）**：上注的三段现只剩两段——`GateConfig` / `ReplayConfig` 仍 `[spec]`（归 PR-E / PR-F），**`AttributionConfig` 转 `[code]`**（`config.rs:602` 字段位、`:613` 定文、`:625` 默认值、`:724` 入 `HarnessConfig::default()`）。**实施只有四个字段，上方 v0.16 草图里的三个字段没落，且不是漏写**：`persist` —— 落不落盘由会话后端决定（`SqlitePersistence` 写 `change_blocks`，`InMemoryPersistence` 只有活索引），再开一个开关只会出现「sqlite 后端、persist 关掉」这种重启后静默丢归因而 RPC 照答的组合；`rebuild_on_startup: RebuildPolicy` —— §15.2 步 3 的重建不是可选项，冷读者总是从水位重建（无水位行就是全量），把它做成旋钮等于允许把「不准」配置进去；`scope_enforced` —— scope 在 M5/M6 不是配置项而是不变量（§16 / §27 / PR-2 的五个信任边界），一个能关掉租户检查的开关与 1003 直接矛盾。**`lookup_budget_ms` 是新增字段**（计划与 §20 的合同）：它是 `lookup` 链遍历的真实截止时间（`attribution.rs:699`），超预算就截断链并返回已走通的部分而不是报错——宁答得浅、不答得慢。四个字段均有消费者：`enabled` 在 `attribution.rs:590,607,648,782` 四处兼住采集与读路径（关掉时回答 1012 而不是猜），并由 `harness-server/lib.rs:170` 决 `pipeline.with_attribution`、`attribution.rs:678` 消费 `checkpoint_every_n_records`、`attribution.rs:531,562` 消费 `max_blocks_per_file`、`attribution.rs:699` 消费 `lookup_budget_ms`。层叠仍走 §21 五层，所以 `HARNESS_ATTRIBUTION__ENABLED=false` 与 `--set attribution.lookup_budget_ms=20` 都直接生效；旧 TOML 没这一段时按 `#[serde(default)]` 全部取上述默认值（`config.rs:597-601` 注释即此语义）。测试：`harness-core` 的 `attribution.rs` 单测里 `a_disabled_recorder_answers_nothing`（`enabled=false`）、`the_cap_drops_oldest_blocks_and_keeps_the_line_map_honest` / `an_evictable_block_is_kept_while_a_chain_references_it`（`max_blocks_per_file`）、`a_checkpoint_lands_every_n_records`（`checkpoint_every_n_records`）；命令见 §36.4 的 PR-D 段。
>
> **对账（M6 清账 PR-E）——`GateConfig` 转 `[code]`，上注的三段只剩一段**：`ReplayConfig` 仍 `[spec]`（→ PR-F），`GateConfig` 已定文（`config.rs:609` 入 `HarnessConfig`、`:661` 定文、`:680` 默认值、`:718-726` 两个方法）。**本节 v0.16 草图的七个字段变了形，每个新名字都有理由**：**`levels: Vec<GateLevel>` 不是 `HashMap<GateLevel, GateSpec>`**——一个没被广告的 level 与一个「广告了但零命令」的 level 是两个不同的答案（前者 `gate/run` 直接拒，后者诚实回 `skipped`），放进 map 就共享了同一个 `None`，面板无法区分「不属本部署」和「配了但没跑」；`Vec` 的顺序就是阶梯顺序（§33 的 cheapest first）。**命令不再嵌在 level 里而是 `per_level_commands: Vec<GateCommand>{level, kind, command, label, timeout_secs}`**——一个 level 可以多条命令，而声明顺序就是执行顺序（`run_batch` 无论谁先完成都按 plan 序报告，测试 `a_batch_keeps_plan_order_whatever_order_the_runner_finishes_in`），map 给不了这个。**`timeout_secs: u64` 取代 `HashMap<GateLevel, Duration>`**：一个默认值 + `GateCommand.timeout_secs` 的逐命令覆盖（`CommandSpec::from_command`）表达力相同而只有一处默认。**删了三个字段**：`sandbox_backend: SandboxRef` —— `ShellGateRunner` 拿的是工具流水线已经在用的那个 `Arc<dyn Sandbox>`（见 §33 的 PR-E 注），再开一个旋钮等于允许门禁避开 §5.2 的隔离；`approval_policy: ApprovalPolicy` 与 `l3_upgrade_to_approval: bool` —— 审批是 §23 流水线的 `approval` 阶段而不是门禁的配置项，且「L2 失败升级审批」本轮无产生点（§19 的 PR-E 注把它记为 `[spec]`）。**新增两个**：`enabled`（一个还没接上 CI 入口的部署要能拒绝而不是默默 skip，且它是 `advertises()` 的一半：`enabled && levels.contains`）与 `parallelism: u32`（默认 **1**：两条 `cargo` 会争 target-dir 锁，把一个绿门禁变成红——错的原因）。**默认值就是「门禁 = CI 微化」的字面证据**：L0 = `cargo fmt --all --check`（kind `lint`，label `format`）、L1 = `cargo check --workspace --all-targets`（kind `unit`，label `types`），与 `.github/workflows/ci.yml` 头两步逐字节相同；`levels` 广告 l0/l1/l2，**l3 不在内**（人工验收永不自动规划）；L2 广告但无命令；timeout 900 s；两个 `bool` 默认 true。**七个字段全有消费者**：`enabled` → `GateLedger::advertises` / `plan`（`gate.rs:1060,1079`，`GateRecorder` 转发于 `:1240,1244`）与 `manager.rs:209`（关了就不重建）、`levels` → 同上 + handler 的拒绝分支、`per_level_commands` → `commands_for` → `GateLedger::plan`、`timeout_secs` → `CommandSpec::from_command`、`parallelism` → `Session::run_gate` 把它交给 `run_batch`（`session/mod.rs:467` → `gate.rs:1375`）、`dependency_enforcement` → `require_can_start` / `blocker()`（`turning_enforcement_off_records_bars_without_intercepting`）、`failure_generates_regression` → `pending_regression:485`（`a_red_run_opens_exactly_one_regression_row_and_a_green_one_opens_none`）。层叠仍走 §21 五层：`HARNESS_GATE__TIMEOUT_SECS=60` 与 `--set gate.parallelism=2` 都直接生效，旧 TOML 无此段时按 `#[serde(default)]` 取上述默认值。会话侧接入：`SessionManager::with_gate`（`manager.rs:118`）→ `open_in` 对**缓存句柄也适用**（`manager.rs:191`，测试 `cached_handles_are_gated_like_fresh_ones`），所以 `harness-server` 配一次就对整个进程的门禁行为生效。
>
> **对账（M6 清账 PR-F）——`ReplayConfig` 转 `[code]`，上注的三段全部结算**：`config.rs` 新增 `ReplayConfig`（`:626` 定文、入 `HarnessConfig` 字段位）。**v0.16 草图的六个字段实施为四个，删了两个且是刻意的**：`snapshot_store_backend: SnapshotBackend` —— 快照存储后端由会话后端决定（`SqlitePersistence` 给 `SqliteSnapshotStore`，`InMemoryPersistence` 给内存实现），再开一个旋钮就会出现「内存后端 + sqlite 快照」这种重启后快照全丢但 RPC 照答的组合；`promote_requires_role: Vec<Role>` —— §35.2 产品中立守则禁止 harness 引入角色模型（它属于消费者侧的权限系统），提升的权限检查由服务端 `require_scope` 保证（跳租 → 1003）；`branch_gc_after: Duration` —— GC 触发点是 promote 完成后立即执行，而不是等待时长（§15.3 的 LRU 保留已经覆盖了“保留多久”的问题）；`instruction_source: InstructionSource` —— 草图的 `user_message | intent_patch` 枚举在 §14 从未定义，而 §34 的“新指令”就是一个字符串（由调用方提供，harness 不解释其语义）。**四个字段均有消费者**：`snapshot_keep_per_branch` → `ReplayEngine::record_progress` 调 `keep_last`（=0 时整条快照路径关闭，每次 materialize 全量重放）、`snapshot_every_n_events` → 同上（每 N 事件存一次）、`max_branch_events` → `ReplayEngine::replay` 的循环计数（超出即报 `CoreError::Replay("branch exceeded max events")`）、`readonly_by_default` → `Session::ensure_writable`（见 §24.2 的 PR-F 注）。默认值：`snapshot_keep_per_branch=20`、`snapshot_every_n_events=200`、`max_branch_events=1000`、`readonly_by_default=true`。层叠仍走 §21 五层，旧 TOML 无此段时取上述默认值。测试：`harness-core/src/replay.rs` 的 `a_branch_over_the_event_budget_fails_instead_of_truncating`（`max_branch_events`）、`keep_last_is_the_lru_bound_and_nothing_more`（`snapshot_keep_per_branch`）、`a_readonly_branch_refuses_writes_and_the_trunk_does_not`（`readonly_by_default`）；可重跑命令见 §36.4 的 PR-F 段。

> **对账（4/22 补）——agent loop 「不会收口」的根因定位与末步强制收口**：本节记录一次面向真实模型的证伪实验，结论是「普通对话撞预算不出报告」的根因是 **loop 层缺一个强制收口的结构**，而非模型上限、也非预算给得不够。数据链（prompt 均为「review 整仓并给真实报告」，真实 OpenAI 兼容后端）：①裸环 · `max_steps_per_turn=16` → `BUDGET_EXCEEDED(1006)`、**0 报告**、in≈70 万 token（抬预算只把平方级回灌历史推得更贵，不改变模型「一直探查」的策略）；②加 CLI system prompt（工具经济性软引导）· 16 步 → 仍 **1006、0 报告**（证明光靠 prompt 文本不足以约束弱模型的收口行为）；③加末步 tool-less reserve · 16 步 → `Completed`、出真报告，但该回合模型 13 步即自行收手，**reserve 分支未触发**，出报告更多是模型非确定性，不能记作 reserve 的功劳；④加 reserve 并强制 `max_steps_per_turn=5` → `Completed steps=5`、reserve **确实触发**（超步的 `Turn stopped…` SystemMessage 出现 0 次），产出实质且自陈「受步数限制未读全」的报告，in 降到 **7.9 万**。**决定性证据是④**：同一不聪明模型，仅补上末步强制收口，就把「撞预算空手 1006」变成「交出一份像样报告」，且 token 反而数量级下降。**诚实归因**：CLI 的 `CHAT_SYSTEM_PROMPT` 只是软引导（改善 grep/max_bytes 用量），真正的「撞预算也出正文」硬保障来自 core 的 `FINAL_SYNTHESIS_DIRECTIVE`＋`final_step_synthesis`（默认开，见上方注）；③那次 reserve 未触发，故不能拿③证明收口有效。**尚未做（本块只立了第一块砖）**：显式 in-loop 规划（plan/todo）、探查结果的主动结构化摘要（当前 `BasicCompaction` 在长探查中几乎不触发，历史仍近乎全量回灌）、`final_step_synthesis` 推广到编排子 agent 的独立预算语义——均归后续里程碑，见 §7 路线图与记忆「1006 触发时区分预算不足与无界探查再决定修法」。

## 30. 插件 WIT 接口定义（v0.9 细化）

> wasm 插件通过 WIT 声明能力（对应 5.3）：注册工具、订阅事件、读取凭据、发事件、记录日志；宿主按 manifest 声明配资源上限。以下为接口草案，具体 ABI 由 wit-bindgen 生成。

```wit
// harness-plugin：WIT 接口草案（v0.9）
package harness:plugin;

interface registry {
    record tool-schema {
        name: string,
        description: string,
        parameters-json: string,     // JSON Schema 字符串
        dangerous: bool,
        needs-sandbox: bool,
    }

    record event-filter {
        kinds: list<string>,         // 订阅的事件类型，如 "tools/result"
        scope: optional<string>,     // 订阅 scope（见 27），默认最小权限
    }

    resource registration {
        register-tool: func(schema: tool-schema) -> result<u32, string>;
        subscribe: func(filter: event-filter) -> result<u32, string>;
    }
}

interface plugin-host {
    resource host {
        // 宿主能力：默认最小权限，按 manifest 声明放行（见 5.3）
        read-credential: func(scope: string, key: string) -> result<string, string>;
        emit-event: func(kind: string, payload-json: string) -> result<_, string>;
        log: func(level: string, message: string);
    }
}

interface plugin {
    resource plugin {
        constructor: func(host: borrow<plugin-host>, registration: borrow<registry>);
        on-event: func(event-json: string);   // 插件实现的钩子
    }
}
```

要点：能力声明进插件 manifest（可用工具、可读凭据 scope、网络策略），注册时校验声明与实现一致；`read-credential` 未声明即拒绝；插件事件走 17.3 的自定义事件（外部 payload + 类型标记，不改核心）。

## 31. 外部消费者案例：ADE 采用本 harness（v0.10；v0.17 重命名 + 边界强化）

> 决策记录（2026-12-24，使用者裁定）：
> - **底层选型**：ADE（Agent Development Environment）底层运行时采用本 Rust harness，替代 ADE 详细设计假设 A1 的“DSH 插件生态（Node/TS/Cordis）”；
> - **代码库边界**（v0.17 追加）：harness 与 ADE 各占独立代码库，harness 产品中立、不引入 ADE 依赖；ADE 通过 §35 定义的 `Cargo.toml` + SDK 双通道消费 harness。
>
> 本工作区 `docs/` 下的 [ADE设计稿.md](<ADE设计稿.md>) / [ADE详细设计.md](<ADE详细设计.md>) 仅为参考副本，实际开发在 ADE 自己的仓库（非本 harness workspace）。

### 31.1 关系定位

```
ADE（产品壳：意图/执行/追踪/验证/审批/记忆 六面板 Web GUI）
        │ 通过 SDK/RPC 订阅事件、下发意图（见 10.1 本地服务层、26 SDK）
Rust Harness（运行时层：事件溯源 + Agent Loop + 工具/审批/沙箱/上下文）
```

**ADE = 本 harness 的一个产品 profile（10.3 的"运行时宿主"接入）+ 前端六面板**；前端仍是 Web GUI（复用 `harness-web`），后端运行时换成 harness。

### 31.2 能力映射

| ADE 能力 | 本 harness 对应 | 状态 |
|---|---|---|
| TraceEvent 事件溯源轨迹 | §17 事件模型（信封 + seq + 强类型 payload） | 🟡 同构，需补 DAG 字段（31.3-①） |
| Intent 意图版本化 + Task 任务树 | §14 goal 系统 + §22 Agent Loop + workflow 编排 | 🟡 需扩：意图版本化、任务依赖门禁 |
| 审批流（分级 + 拒绝理由回写约束） | §13 approval/request→decision；拒绝理由 → 意图约束 | ✅ 直接对应 |
| 沙箱 + 密钥引用 + 输出脱敏 | §5.2 沙箱 + §13 凭据（ref 引用 + secret-mask） | ✅ 直接对应 |
| 上下文管理（固定注入区 + LRU 回收） | §12 上下文/token 管理 + spill | ✅ 直接对应 |
| 门禁 L0–L3 + 回归闭环 | §23 工具流水线 `post_process` 可挂验证钩子 | 🟡 需实现门禁运行器（31.3-③） |
| 归因索引 (file,line)→event | 事件溯源 + diff 事件；需倒排表 | 🔴 需新增组件（31.3-②） |
| 分支重放 | §17 seq 机制上扩展 branch 标记 | 🟢 **M6 PR-F `[code]`**：§34 重放引擎 + §15.3 快照已落地 | 
| 记忆回写知识库 | llm-wiki / 知识库插件口 | ✅ 有现成插件生态 |
| 六面板 Web UI | `harness-web` 之上开发（ADE = 一个 profile 的壳） | 🟡 ADE 前端按 Web GUI 做 |
| 多租户 / OTA / 审计日志 | §16 / §11 / §18 | ✅ ADE 未设计，harness 白送 |

### 31.3 待补差距清单（落地顺序建议）

> **措辞纠偏（v0.22）**：以下 ①–⑥ 的“✅ 已完成”一律指 **本设计稿对应章节已定稿**（v0.11–v0.16 的文档工作），**不代表代码落地**。实际实现状态以每条目末尾的 `[code]` / `[spec]` 标记与 §36 的对账表为准。之前这种写法导致计划阶段把设计稿当实现读，产生了“差距已闭”的误判，因此本节措辞必须区分三层：定稿 / 类型存在 / 有生产者且可达。

① **TraceEvent 加 DAG 语义**：✅ 章节定稿（v0.11）——§17.1 信封已加 `parent_event_id` + `branch`（对标 ADE 2.3 TraceEvent），`seq` 全局单调 + `parent_event_id` 表达图结构。**实现 `[code]`（v0.23 复核）**：字段 + 列 + 序列化/往返在 `harness-core/src/event/mod.rs`、`harness-persist/src/{schema,sqlite,jsonl}.rs`；M6 PR-3 补上缺失的一半——信封新增 `event_id`（后端在 append 事务内铸造）使父链接可指认，`TurnRecorder` 按 §17.1 规则表为每个 loop 事件填 `parent_event_id`（旧 `append_with_parent` 已删），`task_id` / `intent_version` 由 `Session` 归因槽 + orchestration 写入，JSONL 导入原样保留身份。**仍 `[spec]` 的部分**：`branch` 只有通道、无运行时生产者（非 `main` 要等 §34）；跨会话父节点（子 agent 指向父会话事件）未做——事件按 session 分片，跨片 id 解析不到。所以“并行/重试可表达”成立，“分支重放可用”不成立。
② **归因索引组件**：✅ 章节定稿（v0.12，`[spec]`）——新增 §32：`(file, line) → change_id → event_id → task_id → intent_version` 倒排表，§23 `post_process` 采集 diff 增量维护，行号漂移用变更块链（supersedes）缓解。**代码未开工**：`crates/harness-attribution` 不存在，无 `ChangeBlock` 类型、无 `file/change@1` 事件、无 `attribution_checkpoint` 表；§24 的 `attribution/lookup` / `attribution/history` 未注册。
③ **门禁运行器 + 依赖裁决**：✅ 章节定稿（v0.13，`[spec]`）——新增 §33：L0–L3 门禁挂任务 DAG 边（对齐 ADE 6.2），依赖裁决 + 回归喂回，验证复用同一测试入口（门禁 = CI 微化）。**代码未开工**：`crates/harness-gate` 不存在，无 `VerificationRun` / `GateLevel` 类型、无 `gate/result@1` 事件；§22 的任务 DAG 边门禁判定与 `TASK_GATE_UNMET` 1009 产生点均缺失。
④ **分支重放引擎**：✅ 章节定稿（v0.14）——新增 §34：快照 + 分支事件重放（对齐 ADE 4.4），`branch_1` 只读、可“提升”为主分支（对齐 ADE 风险 R6 合并语义）。**实现 `[code]`（M6 清账 PR-F）**：`harness-core/src/replay.rs`（`ReplayEngine` / `SnapshotState` / `SnapshotStore` trait / `ReplayRunner` trait / `BranchDiff`，**不建 `harness-replay` crate**，2026-12 裁定沿用）；`harness-persist/src/replay.rs`（`SqliteReplayStore` + `SqliteSnapshotStore`）；迁移 **V12** `replays` 表（`SCHEMA_VERSION` **11 → 12**）；`session/branch_promoted@1` 与其唯一生产者；`replay/{start,status,diff,promote}` 四个 RPC 已注册（已注册 **20 → 24**）；**1010 首次可达**（唯一措辞出口 `Session::ensure_writable`）；`[replay]` 四字段配置；SDK `replayStart/Status/Diff/Promote`（包装方法 **24 : 24**）；UI `ReplayPanel` 分支对照视图。详见 §34 / §15.3 / §24.1 / §24.2 / §26 / §29 的 PR-F 对账注及 §36.4 的 PR-F 段。
⑤ **协议面收口**：✅ 章节定稿（v0.15）——§14 新增 Intent / Task / Checkpoint 数据结构；§17.1 信封加 `task_id` + `intent_version`；§17.3 加 6 类事件；§22 加 `checkpoint_wait` 挂起点与 `agent/pre-checkpoint` hook；§24 加 6 组 RPC 方法与错误码 1008–1012；§26 SDK 同步扩方法。**实现 `[code 一半]`（v0.23 复核）**：数据结构与 ids 在编排层已落（M4）；M6 PR-3 使 **Checkpoint 一组三个方法已注册**（`dispatch` 共 15 个）、`checkpoint_wait` 挂起点与 `agent/pre-checkpoint` hook 已入 `loop_engine.rs`、**1011 首次可达**（见 §24.1 / §24.2 对账）。**仍 `[spec]`**：`update/*` `intent/*` `task/*` `attribution/*` `gate/*` `replay/*` 六组共 19 个方法仍 `-32601`，1008 / 1009 / 1010 / 1012 无产生点，§26 SDK 未扩（`client.ts` 仍只包 12 个方法，三个 `checkpoint/*` 须经 `request()` 直发）。因此“ADE 前端可经协议完整对接”仍不成立：前端可用的是 session / event / tools / approval / checkpoint / admin 六组共 **15** 个方法，且归因/门禁/重放三组依赖的 §32/§33/§34 未开工。
⑥ **运行时细节收口**：✅ 章节定稿（v0.16，`[spec]` 为主）——§15 分三节固化 checkpoint 分层（§15.1）· 崩溃恢复顺序（§15.2）· `SnapshotStore` 契约（§15.3）；§32 补归因索引落盘表与恢复路径；§19 加 6 条契约测试；§20 加 8 项量化目标；§29 新增配置段。**实现对照**：§15.2 的崩溃恢复与半写截断 `[code]`（`harness-persist` 的 repair 路径 + `frame_proptest`）；§15.1 checkpoint 分层与 §15.3 `SnapshotStore` `[spec]`；§19 后 6 条契约测试：1 条 `[code]`（检查点挂起，M6 PR-3），5 条 `[spec]`（见 §19 对账注）；§20 的 8 项 v0.16 新增目标（归因 5 ms / 重建 3 s / 重放 2 s / 快照 200 ms …）**无可测对象**，只有 M2 已有的会话/工具基线进 CI `perf`；§29 的 `IntentConfig` `[code]`，`AttributionConfig / GateConfig / ReplayConfig` `[spec]`（见 §29 对账）。**“harness 侧至此对 ADE 完全闭合”修正为：设计侧完全闭合，实现侧仅接入/运行时骨架闭合。**

### 31.4 与 ADE 落地路线的对齐

| ADE 阶段 | 内容 | 本 harness 落点 |
|---|---|---|
| Phase 0 | 结构化事件流（追踪面板可用） | §17 事件模型 + 31.3-①（DAG 字段 ✅ v0.11） |
| Phase 1 | 任务级门禁 + 回归闭环（验证面板可用） | 31.3-③（门禁运行器 ✅ v0.13） |
| Phase 2 | 归因 + 分支重放 | 31.3-②（归因索引 ✅ v0.12）+ ④（重放引擎 ✅ v0.14） |
| Phase 3 | 审批增强 + 记忆回写 | §13 + 知识库插件口（已具备） |

对照 §7 里程碑：31.3 的 ① 进 M1（事件模型 v0 就含 DAG 字段），②③④ 进 M6/M7（平台化打磨）。~~**四项差距全部完成，ADE Phase 0–2 的 harness 侧已就绪（v0.14）。**~~
> **v0.22 更正**：上句原指“设计稿四项差距已写完”，易被误读为实现就绪。事实：**§31.3 的 ①⑤⑥ 部分落码、②③④ 仅设计**，因此 ADE Phase 1（门禁）与 Phase 2（归因/重放）的 harness 侧**尚未就绪**，Phase 0（事件流）就绪但不含 DAG 写入。具体缺口与优先级见 §36.3。

### 31.5 对 ADE 假设的修订

- A1 修订：目标运行环境从"DSH 插件生态"改为**本 Rust harness**（Node/TS 前端壳仍可保留，通过 26 SDK 连 harness-server）；
- A3（事件溯源）不变，harness §17 就是该假设的工程化；
- A5（agent 运行时与框架解耦）不变，harness §5.3 插件 + §3 适配器 seam 天然满足；
- **A6（v0.17 追加）：harness 与 ADE 分属独立代码库**，ADE 通过 §35 的 `Cargo.toml` + SDK 双通道消费；harness 不允许任何反向 ADE 依赖。

---

## 32. 归因索引组件（v0.12 · v0.17 产品中立化）

> 归因索引提供 `(file, line) → change_id → event_id → task_id → intent_version` 倒排表，支撑“点击 diff → 跳轨迹 → 看意图版本”的归因跳转。维护点在 §23 工具流水线 `post_process`。外部消费者用法见 §31。

```rust
// harness-attribution：归因索引
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChangeBlock {
    pub change_id: ChangeId,                     // 一次文件变更（一个 diff hunk 或一次写操作）
    pub file: PathBuf,
    pub old_range: LineRange,                    // 变更前行范围（旧文件视角）
    pub new_range: LineRange,                    // 变更后行范围（新文件视角）
    pub event_id: EventId,                      // 产生该变更的轨迹事件（见 17）
    pub task_id: Option<TaskId>,                // 所属任务（见 14）
    pub intent_version: Option<IntentVersion>,  // 当时意图版本（见 14.1）
    pub supersedes: Option<ChangeId>,           // 基于哪个变更块（行号漂移回溯链）
}

pub struct AttributionIndex {
    blocks: HashMap<PathBuf, Vec<ChangeBlock>>, // file → 按 new_range.start 排序
}

impl AttributionIndex {
    /// §23 post_process 调用：从工具结果 diff 增量登记一个变更块
    pub fn record_change(&mut self, block: ChangeBlock) -> Result<(), AttributionError>;

    /// 归因跳转：给定当前文件行号，返回产生该行的变更块链（当前 → 原始）
    pub fn lookup(&self, file: &Path, line: u32) -> Vec<&ChangeBlock>;
}
```

要点：

- **索引存变更块而非裸行号**——`ChangeBlock` 带 `old_range`/`new_range`，行号漂移（后续插入/删除使旧行号失效）用 `supersedes` 链回溯：新变更记录"基于哪个块"，`lookup` 沿链把当前行号映射到最初产生它的块（git-blame 式分段映射；产品侧风险例见 §31）。
- **维护点**：`harness-tools` 流水线 `post_process`——`fs.write`/`edit` 类工具结果带 diff 时调 `record_change`；文件删除 → 移除该 file 的块并标记。
- **持久化与恢复（v0.16）**：索引落 SQLite 表 `attribution_index(session_id, branch, file, new_range_start, new_range_end, change_id, event_id, task_id, intent_version, supersedes)`，主键 `(session_id, file, new_range_start)`；写路径经 §23 `post_process` → 单 writer 事务；启动按 §15.2 步 3 从 `attribution_checkpoint` 水位重放 `file/change@1` 事件到 `last_flush_seq`；配置见 §29 `AttributionConfig`。多租户查询强制带 `scope` 谓词（§27 `assert_access`）。
- **与事件模型联动**：`ChangeBlock` 是索引侧对象（非会话事件），`event_id` 指向 §17 的 `tool/result`；`file/change@1` 已确定加入 §17.3（v0.15），变更本身以事件形式落盘可回放，供分支重放与归因索引共用同一事实源。
- **查询语义**：`lookup` 返回链上所有块，产品侧归因角标可取链尾（原始来源）；倒排表按 `new_range.start` 排序支持二分定位。
- **契约测试**：归因跳转"点击 diff 行 → 事件 → 意图版本"路径进 19 的契约测试。

> **对账（M6 清账 PR-D）——本节整体转 `[code]`（除下列三处刻意偏离）**：
>
> **（一）位置：`harness-core/src/attribution.rs`，不是 `harness-attribution` crate**——沿用 2026-12 裁定（§36.3 第 3 项）：上面那段 `// harness-attribution` 注释是设计时的归属假设，归因需要的是会话日志与 `EventId → seq` 解析，而这两件都在 `harness-core` 里；拆成独立 crate 会强迫 `harness-core` 反向依赖它才能写 `file/change@1`，破坏 §35.1 的单向依赖。落盘在 `harness-persist/src/attribution.rs`（`impl AttributionStore for SqliteAttributionStore:122`，`SqlitePersistence::attribution_store()`（`sqlite.rs:617`）把它交给会话；参考实现 `InMemoryAttributionStore` 在 core 侧同一 trait 上镜像同样的幂等与排序契约），diff 采集在 `harness-tools/src/diff.rs`（它要看工作区，而 `harness-core` 刻意不看）。
>
> **（二）类型层的三处偏离**（都是实施时做的裁定，不是漏写）。**（1）`record_change(&mut self)` → `&self`**：同一个索引要同时被 loop（写）与 RPC handler（读）持有，`&mut` 签名无法跨 `Arc<Session>` 成立，所以内部是一把 `Mutex`，且 `guard()` 用 `unwrap_or_else(into_inner)`——**归因失败不得把会话日志一起带下**。**（2）`lookup -> Vec<&ChangeBlock>` → `Vec<ChangeBlock>`**：跳锁返回引用在本设计下不成立，且读侧要把它交给 serde。**（3）结构体字段是超集而不是替换**：草图的 `blocks: HashMap<PathBuf, Vec<ChangeBlock>>` 逐字保留（`attribution.rs:235`），另加 `index: HashMap<PathBuf, BTreeMap<u32, ChangeId>>`（行 → 当前所有者）、`by_event`、`by_change`、`order`、`referenced`、`cap`。理由：§20 要的是 **10⁵ 块下 < 5 ms**，扫一个热文件的块表不能是查询路径；但**扫描仍是 fallback 而不是删除**，所以被 `max_blocks_per_file` 逐出或被收窄的 span 不会报出一个错的主。`referenced` 的存在同理：被别的块 `supersedes` 点名的块永不逐出，否则漂移链会在半途中断（单测 `an_evictable_block_is_kept_while_a_chain_references_it` / `a_broken_supersedes_link_stops_the_walk_instead_of_failing` / `a_cycle_in_the_chain_terminates`）。`file: PathBuf` 在索引侧不变；事件侧是 `ChangeFile`（工作区相对、`\` → `/`、剥 `./`，所以一个文件只有一个键与一种 wire 拼法，测试 `file_paths_have_one_wire_spelling`）。
>
> **（三）落盘的两处偏离**：计划里写的是迁移 V4 / V5，**实际是 V9 / V10**（PR-B 已占 V8），`SCHEMA_VERSION` 8 → **10**。表名与主键也不按本节 v0.16 草图的 `attribution_index(session_id, branch, file, new_range_start, …)` 主键 `(session_id, file, new_range_start)`，而是 **`change_blocks` 主键 `change_id`**（`schema.rs:128-141` 注释即此理由）：同一区域被改写两次正是 `supersedes` 链要记的事，用行范围做主键会把前一个所有者从表里顶掉，留下一个重建无法从日志复现的链——**范围改为索引而不是键**：`idx_change_file(session_id, file, new_start)` 正是 `attribution/lookup` 的谓词，另两个 `idx_change_event` / `idx_change_task` 服务 `attribution/history` 的两个 filter。`scope` 从会话反规范化下来（§27 的租户读是 `WHERE` 而不是 join），`branch` 只从 §17.1 信封写入（§34 的重放分支靠它把索引切开，绝不由调用方声明）。**删除是标记 `deleted=1`而不是抹行**：后续块的 `supersedes` 还点着这些行，重建要把它们读回来，只是读侧不再让已删文件继续拥有行（`a_deleted_file_answers_1012_without_losing_its_rows` / 单测 `a_deleted_file_stops_answering`）。`insert_blocks` 按 `change_id` 幂等（`re_recording_a_change_addes_no_second_row`），所以一个部分应用的重试不会造出第二条链。
>
> **（四）启动重建真接上了**：§15.2 步 3 从「只有类型」变成运行路径——`SessionManager::open_in` 对已存在的会话在套完 `[attribution]` 预算后调 `Session::rebuild_attribution()`，它先取 `attribution_checkpoint` 的 `last_seq`、**只读水位之后的事件**（成本按上次 flush 计而不是按会话总长计），再交给 `AttributionRecorder::hydrate`（表行 + 事件尾，重叠由 `record_change` 的幂等吸收）。水位行**只存 event 身份**，`last_seq` 是读时 `resolve_event` 得出的，所以它不可能与日志不一致（`attribution.rs:914` `AttributionCheckpoint`）。失败只 `tracing::warn!`：读侧还有落盘行兼底，归因不得使一个会话打不开。两条重建路径等价的断言是 `rebuilding_from_the_watermark_equals_rebuilding_from_the_log`，重开后索引确实被填回的断言是 `reopening_a_session_restores_its_attribution_index`。
>
> **（五）预算与测试**：`[attribution]` 四字段见 §29 的 PR-D 对账注；§20 的两项（lookup < 5 ms、冷重建 < 3 s）由 `harness-persist/tests/attribution.rs::attribution_budgets` 在 release 下量，已进 CI `perf` job；§19 的两条契约（归因跳转 / 索引重建）见 §19 的 PR-D 对账注；可重跑命令见 §36.4 的 PR-D 段。**本节唯一仍 `[spec]` 的对象是 `ContentRef` 类差异引用**（已随 §17.3 对账注裁定为不做），以及 §31 的 ADE 角标展示（属于消费者产品，不是 harness）。

---

## 33. 门禁运行器（v0.13 · v0.17 产品中立化）

> 门禁运行器提供 L0–L3 分级验证：挂任务 DAG 边、依赖裁决 + 回归喂回闭环；命令复用 CI 同一测试入口（门禁 = CI 微化）。外部消费者用法见 §31。

```rust
// harness-gate：门禁运行器
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum GateLevel { L0, L1, L2, L3 }   // L0 语法/格式(ms) · L1 单测/类型(s) · L2 集成/lint/安全(min) · L3 人工验收

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerificationRun {
    pub id: VerificationId,
    pub task_id: TaskId,
    pub trace_event_id: EventId,        // 触发验证的变更事件（见 17）
    pub level: GateLevel,
    pub kind: GateKind,                 // syntax | unit | integration | lint | security | manual
    pub command: CommandSpec,           // 复用 CI 同一测试入口
    pub status: VerificationStatus,     // pending | running | passed | failed | skipped
    pub failures: Vec<TestFailure>,     // { test, message }
    pub regression_of: Option<EventId>, // 回归任务指向原始失败事件
    pub started_at: Option<Instant>,
    pub finished_at: Option<Instant>,
}

pub trait GateRunner: Send + Sync {
    async fn run(&self, run: &VerificationRun) -> Result<GateOutcome, GateError>;
}

// 依赖裁决：gate 挂任务 DAG 边（前置不过 L1，下游不允许开始）
pub struct TaskDependency {
    pub task_id: TaskId,
    pub gate: GateLevel,                // 前置任务过此门禁，本任务才允许开始
}
```

要点：

- **门禁是前置条件不是事后检查**：`TaskDependency { task_id, gate }` 挂在任务 DAG 边上（§14 workflow 依赖图扩展 `gate` 字段）；依赖裁决器检查前置 `gateResults` 达标才放行下游任务。
- **回归闭环**：门禁失败 → 生成回归任务（`regression_of` 指向原始失败事件）→ 喂回 agent 修复（§14 编排）→ 重跑关联测试；失败/通过结果都写 `VerificationRun`（可回放，进追踪面板）。
- **L3 与审批衔接**：L2 失败不硬阻塞但标风险 → 升级 §13 审批由人放行/打回；打回理由回写意图约束（见 14.1）。
- **复用测试入口**：`CommandSpec` 与 CI 同一命令/脚本，本地跑，门禁 = CI 微化。
- **事件联动**：统一发 `gate/result@1`（§17.3，v0.15；`verdict` 字段区分 passed / failed / skipped，取代原 `gate.passed / gate.failed` 双事件命名），对应 24 的 `event/subscribe` 订阅域，验证面板实时状态条。
- **契约测试**：依赖裁决（前置不过门禁下游不启动）、回归喂回闭环进 19。

> **对账（M6 清账 PR-E）——本节整体转 `[code]`（除下列六处刻意偏离与一处 `[spec]`）**：
>
> **（一）位置：`harness-core/src/gate.rs`，不是 `harness-gate` crate**——沿用 2026-12 裁定（§36.3 第 3 项，PR-D 对归因做的是同一件事）：上面那段 `// harness-gate` 注释是设计时的归属假设。门禁的裁决要读会话事件（`gate/result@1` 落盘、`trace_event_id` 锚点、按 branch 切开），而这些全在 `harness-core`；拆成独立 crate 会强迫 core 反向依赖它才能写事件，破坏 §35.1 的单向依赖。模块内部四件：**`GateLedger`**（`:873`，纯决策：`plan` / `advertises` / `depend` / `blocker` / `status_of` / `require_can_start:1012`）、**`GateRecorder`**（`:1088`，ledger + `GateStore` + 事件发布，`persist` / `record_closed` / `hydrate`）、**`run_batch`**（`:1375`，按 `parallelism` 并发但保留 plan 序）、**`GateReport`**（`:1398`，一个 level 多条命令时的汇总：一个 level 只像它最差的那个 kind 那样绿，`a_level_is_only_as_green_as_its_worst_kind`）。执行器在 `harness-tools/src/gate.rs`：**`ShellGateRunner`**——因为运行命令要看 `Sandbox` 与工作区，而 `harness-core` 刻意不看文件系统（同 §32 把 diff 采集放 `harness-tools/src/diff.rs` 的理由）；`MissingGateRunner` 在没有后端时报错而不是裸跑（`without_a_backend_the_gate_says_so_instead_of_running_bare`）。落盘在 `harness-persist/src/gate.rs`（`impl GateStore for SqliteGateStore`），trait 在 core，参考实现 `InMemoryGateStore`（`:782`）在同一 trait 上镜像同样的幂等契约。
>
> **（二）`VerificationRun` 的字段是草图的超集，两处改类型**（全是刻意的）。**`started_at` / `finished_at` 是 unix 毫秒 `i64` 而不是 `Instant`**——`Instant` 不可序列化，且对下一个读这行的进程毫无意义（它带着自己那台机器的时钟原点），而 §19 的回放稳定性要求一个 run 读出来与它在哪被写无关。**多了 `session_id` / `scope` / `branch`**——§27 的租户过滤与 §34 的分支过滤是 `WHERE` 子句而不是调用方的记忆；一个不带身份的 run 无法被安全地读回来。**多了 `duration_ms` / `exit_code`**——前者是 §20 两项预算的度量对象，后者是「非零退出但没有可识别测试失败」的唯一证据（`a_zero_exit_is_green_and_every_other_answer_is_red_with_a_reason`）。草图的 `trace_event_id: EventId` 逐字保留，但它是**后端算出来的**（三级回退，见 §17.3 的 PR-E 对账注），调用方不能声明。
>
> **（三）依赖边不落盘**——`TaskDependency` 活在 `GateLedger` 的内存表里，`verification_runs` 没有 `depends_on` 列。两个原因：边本质是 **§14 编排 DAG 的属性**而不是某次验证的属性，把它复制进门禁表就会有两个真值源（一个说要求 l1、一个说已清栏）；而重建路径本来就有——`gate/run` 的 `requires` 参数会把边重新登记（§24.1 的 PR-E 注：这是 `task/*` 未开工前唯一的 wire 入口）。代价是重启后未再登记的边不再拦人，所以编排层把已登记的边从 task 存储里重挂（`a_recorder_rebuilds_its_bars_from_the_rows_after_a_restart` 锁的是行→账本这一半）。自环与指向不存在 task 的边都被拒（`harness-orchestration/src/gate.rs::require_gate`）——一条没人拥有的栏会永久拦着，而 1009 会念出一个查不到的 task id。
>
> **（四）迁移是 V11 而不是计划里的 V6**：PR-B 已占 V8、PR-D 占 V9/V10，所以本轮 `SCHEMA_VERSION` **10 → 11**（`MIGRATIONS.len()` 就是它，不是手写常量）。表名 `verification_runs`，**主键 `verification_id` 而不是草图的 `id`**：wire 上也用这名（`handlers/gate.rs::stated()` 把行的 `id` 重命名后才发给消费者），一个 uuid 在一条报文里只出现一种拼法（同 PR-D 把 `change_id` 写成裸 uuid 的同一条规则）。草图列全部保留（含 `command` / `failures_json` / `regression_of` / `started_at` / `finished_at` / `session_id` / `scope`），**两处偏离**：`command` 存的是整个 `CommandSpec` 的 JSON（argv + cwd + timeout，而不是一个 shell 字符串）——`a_command_spec_carries_argv_without_shell_interpolation` 锁的是「绝不把命令交给 sh」；另加 `branch`（§17.1 信封，重放分支永不继承 main 的绿灯）与 `recorded_at`（GC 用）。两个索引：`idx_verification_task(session_id, task_id, level)` 正是 `gate/list` 的谓词，`idx_verification_trace` 服务 §34 将来自事件重放。
>
> **（五）命令不是新的执行路径**：草图的「复用 CI 同一测试入口」本版只有一句是新的：命令本身。`ServerBuilder::build`（`harness-server/src/lib.rs:180-186`）把**流水线已在用的那个 `Arc<dyn Sandbox>` 先 clone 一份**交给 `ShellGateRunner`，然后才把 sandbox 交给 pipeline——所以下面 `[sandbox]` 不允许给 `bash` 的命令，对 `gate/run` 同样不允许。失败解析按 kind 区分（`parse_failures`：单测看 `FAILED`/`failures:` 段、lint 看 `error[E…]`），拿不到具名失败时用有界 `tail` 兜底（`the_tail_is_bounded_so_a_runaway_build_cannot_bloat_the_log`）；后端本身起不来是 `GateError` 而不是 verdict（`a_backend_that_cannot_run_here_is_an_error_not_a_verdict`）——「跑不了」与「跑红了」在 §33 是两个世界。
>
> **（六）仍 `[spec]` 的一条**：上方要点的「L2 失败标风险 → 升级 §13 审批」没有实现（`GateConfig` 无对应字段、无 `approval/request@1` 生产者），见 §19 的 PR-E 对账注。其余四条要点逐条落了码：前置条件（`a_gate_bar_blocks_until_the_upstream_level_is_green`）、回归闭环（`spawn_regression:169` + `regression_title/brief`，`a_red_gate_feeds_a_regression_back_to_the_owner`）、复用入口（§29 的 PR-E 注逐字对齐 ci.yml）、事件联动（`gate/result@1` + 实时面板，§17.3 的 PR-E 注）。草图里的 L3 作为人工验收保留在枚举里但不被广告也不自动规划；它是 `manual` kind 的唯一合法宿主。
>
> **（七）测试与可重跑命令**：本节单测 25 条在 `harness-core/src/gate.rs`（上面逐条引名），执行器 6 条在 `harness-tools/src/gate.rs`，落盘 6 条在 `harness-persist/tests/gate.rs`（含两项 §20 基准），DAG 裁决 6 条在 `harness-orchestration/tests/gate.rs`，会话侧 `run_gate_lands_one_event_per_command_and_mirrors_the_rows`（`session/mod.rs:1481`）与 `cached_handles_are_gated_like_fresh_ones`，wire 契约 2 条在 `harness-server/tests/e2e.rs`（`gate_dependency_contract` = §19 的门禁裁决测试、`gate_group_is_routed_and_refuses_foreign_tenants`）；命令见 §36.4 的 PR-E 段。**CLI 本轮只多一行渲染**：`harness-cli/src/print.rs` 的 `summarize` 对 `gate/result@1` 印出 `level/kind/verdict/failures?/duration/run`（`a_gate_line_tells_red_from_skipped_from_green` 锁住「`skipped` 不得携带失败计数」），**没有 `harness-cli gate` 子命令**——`EventPayload` 的第 26 臂使 `summarize` 的穷举 match 必须补臂（§8 的 ❗ 条目就包含它），而一个 CLI 子命令不在本轮计划内，要跑门禁请走 `gate/run` RPC 或 SDK。

---

## 34. 分支重放引擎（v0.14 · v0.17 产品中立化）

> 分支重放引擎提供“起点快照 + 分支事件重放”，新分支默认只读、可提升为主分支；确定性靠“工具输出记为事实”。外部消费者典型用法（包括确定性保障、提升后合并语义）见 §31 R1/R6 对照。

```rust
// harness-replay：分支重放引擎
pub struct ReplayRequest {
    pub trace_id: TraceId,
    pub from_event_id: EventId,       // 分支起点（父节点，见 17.1 parent_event_id）
    pub new_instruction: Instruction, // 从该点用新指令继续执行
    pub branch: BranchId,             // 生成 branch_1…
}

pub struct ReplayEngine {
    snapshots: SnapshotStore,          // 起点快照（避免全量重放）
}

impl ReplayEngine {
    pub async fn replay(&self, req: ReplayRequest) -> Result<ReplayResult, ReplayError>;
    pub fn promote(&mut self, branch: BranchId) -> Result<(), PromoteError>; // 提升为主分支（对齐 R6）
}

pub struct ReplayResult {
    pub branch: BranchId,
    pub events: Vec<EventId>,          // 新分支事件
    pub diff: BranchDiff,              // 双轨迹对照：逐事件结果/成本对比
    pub readonly: bool,                // 分支默认只读，提升后才可写
}
```

要点：

- **快照 + 事件重放**（event sourcing 标准做法）：起点快照 → 重放到 `from_event_id` → 用新指令继续执行 → 新事件写入 `branch_1`；分支事件复用 §17.1 的 `branch` 字段。
- **确定性**（产品侧典型风险参考 §31 R1）：工具输出**记为事实**——重放时网络/时间类工具默认用历史输出，新调用标注「重放假设」；不做真实外部副作用。
- **提升语义**（产品侧典型风险参考 §31 R6）：`promote` = 新提交——旧分支归档（引用标记 superseded，对齐 git 历史），提升后分支可写；旧轨迹保留可回放。
- **双轨迹对照**：`BranchDiff` 逐事件对比（哪些步骤结果变了、成本差多少）；追踪面板类 UI 的分支重放视图即读此结构（产品侧用法见 §31）。
- **联动**：分支起点用 `parent_event_id`（v0.11）；重放产生的 diff 经 §32 归因索引登记（变更块 `branch` 归属）；契约测试进 19。

> **对账（M6 清账 PR-F）——本节整体转 `[code]`，多处相对草图的刻意偏离**：
>
> **（一）位置：`harness-core/src/replay.rs`，不是 `harness-replay` crate**——沿用 2026-12 裁定（§36.3 第 3 项，PR-D/E 分别对归因和门禁做的是同一件事）：上面那段 `// harness-replay` 注释是设计时的归属假设。重放引擎要读会话事件、调 `SnapshotStore` 、写 `session/branch_promoted@1`，而这些全在 `harness-core`；拆 crate 会强迫 core 反向依赖才能写事件，破坏 §35.1 单向依赖。模块内部主要类型：`ReplayEngine`、`ReplayRecord`、`SnapshotState`、`SnapshotStore` trait（五方法：`save / load_at / load_latest / gc_before / keep_last`）、`ReplayRunner` trait（`run(&self, session, instruction) -> Result<(),CoreError>`）、`BranchDiff`、`ReplayStatus`。
>
> **（二）`ReplayRequest` 和 `ReplayResult` 未实现为独立结构体**：草图给 `ReplayEngine` 两个入口 `replay(req) -> ReplayResult` + `promote(branch)`。实现中 `replay` 是多步的：`replay/start` RPC 先建一个 `ReplayRecord`（落 `replays` 表）然后 `ReplayRunner::run` 异步执行；`replay/status|diff|promote` 分别读行、对比、提升。消费者拿到的回复形与草图的 `ReplayResult` 不同，字段更多（包含 `created_at / finished_at / error / readonly / snapshots` 等）。`promote` 不返 `Result<(), PromoteError>`，而是 `Result<BranchPromotedPayload, CoreError>`，因为调用方需要知道 `through_seq` 和 `branch_events` 以更新本地缓存。
>
> **（三）四条 RPC 已注册（20 → 24）**：`replay/{start,status,diff,promote}`（`handlers/replay.rs`，路由表 `handlers/mod.rs`）。四个方法均先过 `get_in` + `require_scope`（跳租 → 1003），缺 `session_id` / 非法 id → -32602。**`replay/start` 是写操作**（创建 `ReplayRecord` 并进 `replays` 表），因此进 §18 审计通道（`kinds::REPLAY_START`）；三个读方法只在被租户检查拒了时才写审计。`readonly` 由 `ReplayEngine::branch_of` 单点计算（`cfg.readonly_by_default && status != Promoted`）并随响应返回。
>
> **（四）1010 的首个产生点**：`Session::ensure_writable()`（`session/mod.rs:624`）在每次 `send` 之前检查当前分支是否只读。流程：`session/send` 的 `branch` 参数经 `Session::for_branch` 解析分支句柄 → `ensure_writable` → `CoreError::ReplayReadonly(format!(…))` → `core_err` → `codes::REPLAY_READONLY` 1010。**措辞只有一个出口**：`readonly_reason` 走 `core_err(e).message`，因此 1010 回复与 SDK/UI 显示的 `readonly_reason` 逐字相同。测试：`harness-server/tests/e2e.rs::branch_replay_diff_contract`（在分支上 `session/send` → 1010）、`harness-core/src/replay.rs::a_readonly_branch_refuses_writes_and_the_trunk_does_not`。
>
> **（五）derive 按 branch 过滤**：草图的「起点快照 → 重放到 `from_event_id` → 新指令继续」在代码里体现为 `Session::visible_events(branch)` —— 每个分支只看自己的事件加主干事件（主干对分支可见，分支对主干不可见，除非 promoted）。`Session::for_branch(branch_id)` 共享 `turn_lock / bus / store`，分支 turn 仍占会话唯一 turn 槽（一个会话同一时刻只有一个 turn 在跑，不管哪个分支）。
>
> **（六）`session/export` 走 `visible_events()` 而不是 `read_all()`**——这是 PR-F 发现并修复的真 bug：导出必须按分支过滤（重放分支的导出不应该包含主干的 turn 结束事件），否则重放后的派生历史与原始分支不一致。测试：`harness-persist/tests/replay.rs::a_replay_appends_its_branch_events_to_the_same_log_and_stays_off_the_trunk`（分支事件进同一日志但不进主干派生，导出走 `visible_events()` 故不含主干 `turn/end`）、`harness-core/src/replay.rs::a_branch_sees_its_fork_and_its_own_steps_only`。
>
> **（七）落盘：V12 `replays` 表，`SCHEMA_VERSION` 11 → **12**。字段：`replay_id` PK + `session_id / scope / branch / from_event_id / from_seq / new_instruction / model / status / events_json / snapshots_json / error / created_at / finished_at / readonly` + 两个索引（`idx_replay_session / idx_replay_branch`）。`harness-persist/src/replay.rs`：`SqliteReplayStore` + `SqliteSnapshotStore`。可重跑命令见 §36.4 的 PR-F 段。

---

## 35. 代码库边界与依赖关系（v0.17 新增）

> 决策：**harness 独立代码库、独立发布；ADE 及其他产品以外部依赖形式接入**。harness 不引入任何 ADE 相关 crate、类型、常量或字面路径，产品中立是平台化的先决条件（见 §10.2）。

### 35.1 依赖方向

| 方向 | 载体 | 说明 |
|---|---|---|
| 产品 → harness（编译期） | `Cargo.toml`：`harness-core = { version = "^0.5", git / crates.io }` | 仅产品侧 Rust 后端使用；非 Rust 前端（如 ADE Web UI）走 SDK 通道，无 Rust 依赖 |
| 产品 → harness（运行期） | `harness-server` JSON-RPC / WebSocket（见 §24）+ 薄层 SDK（见 §26） | 与所有外部消费者共用同一协议 |
| harness → 产品 | **禁止** | 编译期与运行期均不允许反向依赖 |

### 35.2 产品中立守则

1. **术语**：§1–§34 正文使用产品中立术语；`Intent / Task / Checkpoint / Attribution / Gate / Replay` 均为 agent 运行时通用抽象，非任何产品私有。
2. **引用**：具体产品仅在 §31（消费者案例）与本节出现；其他章节引用需替换为“外部消费者”或删除。
3. **配置**：`harness-cli --profile` 允许产品命名（如 `ade`），profile 内容由消费者提供，harness 不预置产品 profile。
4. **crate**：§3 工作区不含产品专属 crate；若需 Rust 侧胶水（例如 ADE 后端的 `ade-harness-adapter`），属产品仓库，反向依赖 harness。

### 35.3 版本与兼容契约

- **独立 semver**：harness 所有 crate 同版本发布（当前 **workspace 版本 0.5.0**）。注意区分两个版本号：**本文档的 v0.x 是设计稿版本，与 crate 的 semver 无关**（v0.17 ≠ 0.17.0），对账表一律引用 crate 版本。破坏性变更走 §17.4 迁移链（迁移链本身 `[spec]`，见 §36）。
- **消费者声明**：产品侧 `Cargo.toml` + SDK 各自声明兼容的 harness 版本区间（对标 DSH `engines.dsh`，见 11.4、26）。
- **协议 vs 实现**：§24 RPC 方法名不带版本、payload 带 `@n`（见 §24 尾注）；消费者锁定协议版本，不锁定二进制。

### 35.4 交付与集成三层次（对应 §10.1）

| 层次 | 载体 | 产品侧示例 |
|---|---|---|
| 嵌入式库 | crates.io / 私有 registry 上的 `harness-*` crate | 产品后端服务（Rust） |
| 本地服务 | 单静态二进制 `harness-server` + SDK 包（`harness-sdk-py` / `harness-sdk-ts`） | 产品 Web GUI / CLI / 第三方 Python 产品 |
| 运行时宿主 | Profile（`<product>.toml`）+ wasm 插件包（见 §30） | 产品自定义 profile、插件（如自定义门禁命令、知识库回写） |

### 35.5 禁止形态

- 产品与 harness 同工作区（`workspace = { members = [..., "<product>"] }`）；
- 产品侧 `#[path = "../harness/..."] mod` 或 `include!` harness 内部文件；
- harness 源码中出现产品前缀类型、常量、字面量（如 `ade_*`）；
- harness 默认 profile 内置产品专属配置段。

### 35.6 v0.15/v0.16 已落内容的产品中性迁移指引

| 章节 | v0.17 处理 |
|---|---|
| §14.1 / §14.2 / §14.3 / §22.1 | 已剔除“ADE §X.Y …”前缀，改为产品中立定义 + “外部消费者用法见 §31” 的锚点 |
| §32 / §33 / §34 | 已剔除“差距②/③/④的实现（对齐 ADE X.Y）”描述，同上 |
| §29 `IntentConfig / GateConfig / ReplayConfig / AttributionConfig` | 保留（harness 通用能力配置），注释内的“对齐 ADE R3”、“ADE §7.1”改为“防上下文爆炸”、“外部产品角色”等中性描述 |
| §31 | 保留作为消费者案例文档；差距清单 ①–⑥ 视为 harness 对同类需求的能力盘点，不代表 harness 依赖产品 |

### 35.7 实施提示

- **harness workspace 只包含 §3 列出的 crates**（实际清单见 §3 对账注与 §36），`Cargo.toml` 不列产品包；
- 产品仓库 `Cargo.toml` 中 `harness-*` 依赖一律走语义化版本区间（`^x.y`），不用 `path = "../harness"` 开发时局部依赖（CI 不验证）；
- 双方共用事件/RPC schema 时，产品侧从 SDK 包重新导出，不反向注入 harness；
- 产品自定义事件类（§17 外部 payload + 类型标记）需预注册命名空间，避免与 harness 内置 kind 冲突。

---

## 36. 实现状态对账（v0.22 新增）

> 本节是唯一以**仓库实际代码**为准的清单，供实现计划与外部消费者选型使用。上文 §1–§35 是目标协议与设计定稿，“✅”只代表定稿；具体能不能跑、查本节。

### 36.1 三态判定标准

| 标记 | 含义 | 验收方式 |
|---|---|---|
| `[code]` | 类型 + 生产者 + 消费者均存在，有测试覆盖 | `cargo test --workspace` 对应用例 |
| `[code 一半]` | 字段/表/API 存在，但**无运行时写入者或调用者**（死通道） | grep 调用点 = 0 或非测试 |
| `[spec]` | 仅本稿章节定稿，代码中无对应对象 | grep 类型名 / `ls crates/` |

### 36.2 逐项对账（版本基准 0.5.0 · commit 3b895c6 建立 · v0.23 / b499223 复核 · M6 清账 PR-A 再复核 · M6 清账 PR-B 再复核 · M6 清账 PR-C 再复核 · M6 清账 PR-D 再复核 · M6 清账 PR-E 再复核 · M6 清账 PR-F 再复核 · M6 清账 PR-G 再复核并 bump **0.6.0** · M7 双线 A1–B4 / C1–C2 再复核并 C3 结算 bump **0.7.0**（tag `m7-complete`：RPC 42、SDK 42、kind 37、`SCHEMA_VERSION` 14、crates 14）

| 设计稿条目 | 稿内宣称 | 实际 | 标记 | 证据 |
|---|---|---|---|---|
| §3 crate 划分（17 个） | 目标准备 | 13 个（M6 PR-B 新增 `harness-telemetry`）；缺 `harness-format/attribution/gate/replay/api/web`；协议层在 `harness-server`，MCP 在 `harness-mcp`；归因/门禁/重放按 2026-12 裁定落 `harness-core` 模块，不建 crate | `[spec 部分]` | `ls crates/`、`Cargo.toml` members |
| §17.1 信封 DAG 字段 | 可用 | `parent_event_id` 有真实生产者：`TurnRecorder` 按 §17.1 规则表逐项填，导入路径原样保留，`resolve_event` 能把 id 换回 `seq` | `[code]` | `loop_engine.rs:268` `TurnAnchors` / `parent_for:284`；测试 `dag_parents_follow_the_rule_table`、`harness-persist/tests/dag.rs` |
| §17.1 `event_id`（v0.23 新增） | §14.3/§15.3/§17.1 的锚点均靠它 | 后端在 append 事务内铸造随机 uuid；`EventDraft.event_id` 让导入路径保留源身份；存量行由迁移按 uuid v5 回填（幂等） | `[code]` | `event/mod.rs:34`、`persist.rs:39` `EventDraft`、`schema.rs:80` V2 + `backfill_event_ids:213`；测试 `harness-persist/tests/migration.rs` |
| §17.2 13 类会话事件 | 全部 | **13 类全 `[code]`**（M6 PR-C 补齐）：`system/message@1` 有三个真生产点（压缩提示 / step 预算截断 / 崩溃恢复说明），`session/end-seed@1` 有两个语义不同的出口（`close` 写 durable 日志并终止派生历史，`export` 只封导出流不关会话） | `[code]` | `payload.rs:198`（`SystemMessagePayload`）、`:543`（`EndSeedPayload`）、`:530`（`SeedRef`）；生产点 `loop_engine.rs:1002,1476`、`harness-persist/src/sqlite.rs:566`；测试名与可重跑命令见 §17.2 的 PR-C 对账注及 §36.4 的 PR-C 段 |
| §17.3 13 行编排/治理事件 | 全部 | **12 行有 payload**（M6 PR-D 补 `file/change@1`、PR-E 补 `gate/result@1`、PR-F 补 `session/branch_promoted@1`；另 12 个 kind 存在于代码但 §17.3 表内缺行——`team/assign@1` / `goal/state@1` 与 M7 A2 的 `plugin/loaded@1` / `plugin/unloaded@1`、M7 B1 的 `skill/loaded@1` / `skill/unloaded@1` / `skill/invoked@1` / `skill/toggle@1` 和 M7 A3/A4 的 `update/check@1` / `update/apply@1` / `update/abort@1` / `update/rollback@1`（后者 payload/生产者/落盘见 §36.2 的 §25/§11 OTA 行）） | `[code 一半]` | `payload.rs` kind 共 **38**（PR-C +2、PR-D +1、PR-E +1、PR-F +1、M7 A2 +2、M7 B1 +4、M7 A3 +3、M7 A4 +1、M8-B +1 `workflow/unit-output@1`）；`EventPayload::KINDS`；生产者与字段偏离理由见 §17.3 的 PR-D / PR-E / PR-F 对账注；A2 的插件两 kind 见 §30 行、B1 的 skill 四 kind 见 §11 行、A3/A4 的 update 四 kind 见 §25/§11 行；计数命令见 §36.4 |
| §17.3 表格完整性 | — | 代码有 `team/assign@1` / `goal/state@1`，表格缺行（前者只在 §14 列出） | 文档欠记 | `payload.rs:604,618`（serde rename） |
| §17.1 `branch` 读回（v0.23 修） | 写而不读 | `event_from_row` 现在读回 `branch` 列 → 非 main 分支不再被读成 main。**M6 PR-F 起有运行时分支生产者**：`replay/start` 创建分支、`replay/promote` 写 `session/branch_promoted@1` 到主干。`derive_history` / `session/export` 按 `visible_events(branch)` 过滤（PR-F 修复的真 bug：导出不再包含主干的 turn 结束事件） | `[code]` | `sqlite.rs:205`、`session/mod.rs` `visible_events`；测试 `harness-persist/tests/dag.rs`、`harness-server/tests/e2e.rs::branch_replay_diff_contract` |
| §17.1 `intent_version` / `task_id` 落盘（v0.23 修） | 信封字段 | 旧 `V1_EVENTS` 无 `intent_version` 列 → 进 SQLite 即静默丢失；现 V2 加 `intent_id`/`intent_version` 两列，生产者 = `Session` 粘着归因槽 + orchestration 四个写入方（create/revise intent、transit/assign task） | `[code]` | `schema.rs:80`、`session/mod.rs:176` `set_attribution`；测试 `harness-orchestration/tests/team.rs::task_and_intent_land_in_the_envelope` |
| §17.4 schema 迁移链 / `harness-format` | v0→vN 纯函数重放 | **两层均为 `[code]`**：DDL 链现为 `schema.rs` 的 **14 步**（V8 = §18 的 `audit` 表 + 两个只追加触发器；V9/V10 = M6 PR-D 的 `change_blocks` 与 `attribution_checkpoint`；V11 = M6 PR-E 的 `verification_runs`；V12 = M6 PR-F 的 `replays`；V13 = M7 A1 的 `update_manifests`；V14 = M7 B1 的 `skills`，所以 `SCHEMA_VERSION` 10 → **14**）+ `POST_MIGRATIONS`；**payload 链由 M6 PR-C 交付**——`harness-core/src/event/migrate.rs` 给出逐级、纯函数、只增不改的 `@0→@1→@2` 链（`@0→@1` 是真实可读路径，`@1→@2` 声明而未发布），`harness-persist` 导入路径已经走它。**`harness-format` crate 仍不建**（2026-12 裁定沿用） | `[code]`（除 `harness-format` crate 本身） | `migrate.rs:38,40,45,80,112,124,140,168,181,227,307,337`；`jsonl.rs:43` `next_frame` / `ImportReport.migrated:28`；测试 `migrate.rs` 六条 + `harness-persist/tests/migration.rs::a_v0_jsonl_import_lifts_every_frame_and_derives_the_same_history`；详证据 §17.4 的 PR-C 对账注 |
| §17.2/§17.3 kind 清单的跨语言镜像 | §26「三处同步」 | `sdk/src/types.ts` 的 `EventKind` 由 `EVENT_KINDS` 的 **38** 项 `as const` 数组（与 `EventPayload::KINDS` 同序）并 `export` 给消费者，`EventKind` 由它派生；UI 直接渲染 `e.kind`，无需同步表 | `[code]` | 测试 `sdk/test/client.test.ts` 的 `event kind surface (§17.2/§17.3, M6 PR-C + PR-D + PR-E)` → `carries every kind the harness speaks with its own voice`（含 `file/change@1` / `gate/result@1` / `session/branch_promoted@1` / `plugin/loaded@1` / `plugin/unloaded@1` / `skill/loaded@1` / `skill/unloaded@1` / `skill/invoked@1` / `skill/toggle@1` / `update/check@1` / `update/apply@1` / `update/abort@1` / `update/rollback@1` / `workflow/unit-output@1` / 长度 38 / 无重复）；可重跑的 diff 命令见 §36.4 基线段与 PR-D / PR-E / PR-F 段 |
| §18 可观测性（trace/指标/审计） | v0.5 必补 | 三层均已落且各有真生产者与测试：`harness-telemetry`（第 13 个 crate）给出 pipeline + 7 个 span 名/属性词表 + 12 个集中定义的 instrument 名；`harness-persist::AuditLog` 给出 SHA-256 链式哈希 + schema 层只追加触发器 + 按 scope 分链；三个宿主（server/mcp/cli）全部接线。**M7 A5：`harness.update.*` 转 `[code]`**（`handlers/update.rs` 四方法直接录入 `check.count`/`apply.duration_ms`/`rollback.count`/`manifest.invalid` 四条，instrument 名 12 → **16**）。**M7 C1：审计的 wire 导出转 `[code]`**（`handlers/audit.rs` 注册 `audit/list`/`audit/verify`，经新增 core `AuditReader` trait 读回 `harness-persist::AuditLog` 的链式哈希视图——server 不命名 SQLite、只走 trait，守本线 §18 红线；memory/`audit_enabled=false` 回 `available:false`）。**仍 `[spec]` 一项**：OTLP 只走 HTTP/protobuf、无 gRPC、无真 collector 的在线验收（in-memory exporter 断的是“数据进得去”非“后端收得到”） | `[code]`（除上述一项） | `crates/harness-telemetry/src/{lib,metrics,traces}.rs`、`harness-core/src/{audit,observability}.rs`、`harness-persist/src/audit.rs`、`schema.rs:108,122,124`；测试见 §18 的 M6 PR-B 对账注与 §36.4 的 PR-B 段（`pipeline.rs` 7 条 / `audit.rs` 8 条 / server `a_served_turn_traces_turn_step_and_tool` + `the_audit_chain_records_actions_and_cross_tenant_refusals` + `approval_gate_blocks_until_resolved` / mcp `tools_call_over_mcp_lands_in_the_audit_chain` / cli `cli_actions_land_in_the_audit_chain`） |
| §24.1 RPC 方法（实称 39） | 七组已定 | **42 个已注册**（原 24 + `intent/{create,get,list,update}` + `task/{list,get,state/set}` + M7 A5 的 `update/{check,apply,rollback,status}` 四方法 + M7 B4 的 `skill/{list,get,toggle,install,uninstall}` 五方法 + M7 C1 的 `audit/{list,verify}` 两方法，§11/§25/§18 的 M7 本体落地——`[update].enabled=false` 默认零外联，`apply`/`rollback` 关掉前直接回 1013；`skill/*` 先过 §27 scope 可见性，未知/跨租 id → 1014、启用 inert skill → 1015；`audit/*` 是 §18 审计链的读面，跨租 scope → 1003、无持久表 → `available:false`，不新增码/kind） | `[code]`（42 全注册） | `handlers/mod.rs::route`、`handlers/intent.rs`、`handlers/task.rs`、`handlers/update.rs`、`handlers/skill.rs`、`handlers/audit.rs`；测试 `intent_version_stale_is_1008_and_groups_are_routed`、`intent_task_groups_refuse_foreign_tenants`、`update_group_holds_the_zero_outbound_red_line`、`skill_group_installs_gets_toggles_and_uninstalls`、`audit_group_lists_and_verifies_over_the_wire`、`audit_group_reports_unavailable_without_a_durable_table`；计数命令见 §36.4 基线段与 M7 C1 段 |
| §24.2 错误码 1001–1007 | — | 均有产生点 | `[code]` | `codes::` 引用计数≥ 1 |
| §24.2 错误码 1008–1012 | v0.15 | **1011 `[code]`**（`session/send` 的 waiting 优先判定 + 挂起超时写进 `turn/end.error.code`）；**1012 `[code]`（M6 PR-D）**；**1009 `[code]`（M6 PR-E）**；**1010 `[code]`（M6 PR-F）**——唯一措辞出口 `Session::ensure_writable`，服务端 `core_err` 映到 1010；**1008 `[code]`（M6 PR-G）**——唯一产生点 `handlers/intent.rs::update` 的 stale 检查（`CoreError::IntentVersionStale` → `core_err` 映到 1008），超前 base 是坏锚（-32602）不走此码 | 1008 / 1009 / 1010 / 1011 / 1012 全 `[code]` | `session/mod.rs:624`、`attribution.rs:739`、`gate.rs:1012`、`handlers/session.rs`、`handlers/intent.rs`；测试 `intent_version_stale_is_1008_and_groups_are_routed`、`branch_replay_diff_contract`、`a_readonly_branch_refuses_writes_and_the_trunk_does_not`；详理由见 §24.2 的 PR-D / PR-E / PR-F / PR-G 对账注 |
| §15.3 `SnapshotStore`/`ReplaySnapshot` | 契约已定 | **M6 PR-F `[code]`**：`SnapshotState` / `SnapshotStore` trait（五方法）在 `harness-core/src/replay.rs`，`SqliteSnapshotStore` 在 `harness-persist/src/replay.rs`；`replay_snapshots` 表现在有写者（`ReplayEngine::record_progress`）且读侧校验 checksum | `[code]` | `replay.rs`（core + persist）；测试 `a_torn_row_is_deleted_on_read_and_a_second_reader_sees_nothing`、`snapshot_consistency_contract`；详见 §15.3 的 PR-F 对账注 |
| §29 `Attribution/Gate/ReplayConfig` | v0.16 新增 | PR-B `TelemetryConfig` 七字段全有消费者；PR-D `AttributionConfig` 四字段全有消费者；PR-E `GateConfig` 七字段全有消费者；**PR-F `ReplayConfig` 四字段全有消费者**（`snapshot_keep_per_branch` / `snapshot_every_n_events` / `max_branch_events` / `readonly_by_default`，比草图少两个字段且是刻意的） | `TelemetryConfig` / `AttributionConfig` / `GateConfig` / `ReplayConfig` 均 `[code]` | `config.rs`；测试见 §29 的 PR-F 对账注；字段取舍理由见 §29 的 PR-D / PR-E / PR-F 对账注 |
| §21 配置层叠 / Profile | v0.5 补，§7 M6 列项 | **已落五层**：defaults → `profiles/<name>.toml` → 用户 patch（`config.toml`）→ `HARNESS_*` env → CLI `dotted.key=value`，后层覆盖前层，TOML 层对默认值递归 merge；`load_profile` / `load_layered` / `load_from` 为入口，server 与 CLI 都走它 | `[code]` | `config.rs:665-672`（`load_layered` / `load_from` 注释即层叠顺序）、`:659` `load_profile`；测试 `harness-core` 的 config 层叠用例 |
| §26 SDK 扩方法（intent/task/attribution/gate/replay/checkpoint/skill） | v0.15 同步 | **checkpoint 三方法（PR-A）+ attribution 两方法（PR-D）+ gate 三方法（PR-E）+ replay 四方法（PR-F）+ intent 四方法 + task 三方法（PR-G）+ update 四方法（M7 A5）+ skill 五方法（M7 B4）+ audit 两方法（M7 C1）已落，SDK 42 = 服务端注册 42**：`intentCreate/Get/List/Update` + `taskList/Get/StateSet` 与 `updateCheck/Apply/Rollback/Status` 与 `skillList/Get/Toggle/Install/Uninstall`，导出类型含 M7 B4 的 `SkillSource` / `SkillMeta` / `SkillSummary` / `SkillView` / `SkillListResult` 与 M7 C1 的 `AuditRow` / `AuditListResult` / `AuditVerifyResult`。与 §26 草图的签名偏离且刻意（每方法多首参 `sessionId` / `intentUpdate` 第四参是 `intentVersion: number` 而非草图的对象入参 / 无 `taskCreate`）；`intent/update` 的 stale 基回 1008（`Codes.IntentVersionStale`），与 -32602（超前基）不塌缩。`update/*` 四方法（M7 A5）与 `skill/*` 五方法（M7 B4，`Codes.SkillNotFound` 1014 / `Codes.SkillDenied` 1015）已落，`audit/*` 两方法（M7 C1，无新码——跨租复用既有 `Codes.ScopeDenied` 1003）同步 `auditList`/`auditVerify` | checkpoint / attribution / gate / replay / intent / task / update / skill / audit 均 `[code]` | `sdk/src/client.ts`、`sdk/src/types.ts`、`sdk/src/index.ts`；测试 `sdk/test/client.test.ts` 的 `describe("intent/task surface (§14, M6 PR-G)")` 四条 + `describe("update method surface (§11, M7 A5)")` 三条 + `describe("skill method surface (§11 / §24.1, M7 B4)")` 三条（含 1014/1015）+ `describe("audit method surface (§18 / §24.1, M7 C1)")` 两条（含跨租 1003 与 `available:false`）；§36.4 的方法计数命令现为 **42** |
| §22.1 `checkpoint_wait` + `agent/pre-checkpoint` | v0.15 | 命中锚点后**原地挂起**（持 turn 槽），三路 `select!`（release / `session.checkpoint_timeout` / cancel），hook 在挂起前真实触发（`Modified` 改写 next、`Reject` 降级为 stop）；armed 检查点落 `checkpoints` 表并在 build 期重挂（§15.2 步 5） | `[code]` | `loop_engine.rs:493` `park_if_armed`、`checkpoint.rs`；测试 `loop_engine.rs` 六路 + `harness-server/tests/e2e.rs` |
| §22.1 消费方（SDK / UI / CLI） | M6 清账 PR-A | 三个消费面全部接上 1011 与 `checkpoint/hit@1`：UI 由 1011 回复与 hit 通知共同驱动挂起面板（继续 / 插入指令 / 停止）+ 事件时间线的 transition 徽标，1011 不再计为失败；CLI 新增 `checkpoint {arm\|list\|clear\|release}` 子命令，`chat` 预热 watch 并 200 ms 轮询落盘状态（所以另一个进程的 arm / release 都生效），还对着日志上未被 answered 的 gate 直接拒第二个 run（相当于 wire 上的 1011） | `[code]` | 测试 `ui/test/state.test.ts`（checkpoint 切片六条）、`ui/test/useHarness.test.ts`（1011→waiting、release/clear）、`ui/test/components.test.tsx`（面板三按钮 + 徽标）、`crates/harness-cli/tests/e2e.rs::cli_checkpoint_gate_parks_a_run_until_it_is_released`（arm→挂起→拒第二跑→release→同一 turn 收尾）、`::cli_checkpoint_subcommands_arm_list_clear`、`harness-cli/src/print.rs::a_checkpoint_line_tells_parked_from_released_from_dropped`；§36.4 的 UI checkpoint 命中计数由 0 变 >0 |
| §16/§27 租户隔离 | M6 | PR-1：scope 树 API + scoped-create + 层级订阅 + 编排继承；PR-2：五个信任边界走 `parse` + SQL 侧可见性过滤 | `[code]` | `harness-server/tests/e2e.rs`、`harness-persist/tests/tenancy.rs` |
| §32 归因索引（PR-D 新行） | v0.12/v0.16 | 整链落地：类型 + 行级倒排 + `supersedes` 漂移链在 `harness-core/src/attribution.rs`（**不建 `harness-attribution` crate**，2026-12 裁定沿用）；唯一写入通道 = §23 `post_process` 的 diff → `InvokeOutcome.changes` → loop `record_changes` → `file/change@1` → 增量回灌索引；读侧两轮（活索引 → `change_blocks` 重放进一次性索引）令另一个进程的落盘行也能回答；落盘 V9/V10 + `SCHEMA_VERSION` 8 → 10 | `[code]` | 单测 `harness-core` 的 23 条 `attribution::tests::*`；落盘 `harness-persist/tests/attribution.rs` 七条；契约 `harness-server/tests/e2e.rs::attribution_jump_contract`；SDK/UI 各自测试；全量事实与两处相对表格的刻意偏离见 §32 的 PR-D 对账注 |
| §23 `post_process` 真差异采集（PR-D 新行） | 阶段存在 | `harness-tools/src/diff.rs`（新）用 `similar` 在 `execute` 两侧拍快照：声明型工具（`fs.write`）只看它点名的路径，树型工具（`bash`）扫工作区；`DiffLimits` 四重预算（单文件 1 MiB / 总量 32 MiB / 4096 文件 / 目录黑名单）——**缺一个 hunk 只是答案更浅，不是错答** | `[code]` | `pipeline.rs:457` `Watch::plan` / `:489` `finish` / `:248` `with_attribution`；测试 `harness-tools/src/diff.rs` 15 条 + `pipeline.rs` 的 `post_process_hands_up_the_lines_a_write_moved` / `a_shell_that_writes_inside_the_workspace_is_attributed` / `a_pipeline_without_attribution_claims_no_changes` |
| §15.2 步 3 归因索引重建（PR-D 新行） | 启动时从水位重放 | **`[code]`**：`SessionManager::open_in` 对「已存在的会话」在套预算后调 `Session::rebuild_attribution()` → `AttributionRecorder::hydrate`（先读 `change_blocks` 行、再重放 `attribution_checkpoint` 水位之后的事件，所以成本按上次 flush 计而不是按会话总长计）；水位只存 event 身份，`last_seq` 读时 `resolve_event` 得出 ⇒ 水位与日志不可能不一致。失败只 `warn`：读侧还有落盘行兼底，归因不得使会话打不开 | `[code]` | `manager.rs:145-188`（重建在 `:177-184`）、`session/mod.rs:318`、`attribution.rs:764` `watermark_seq` / `:781` `hydrate` / `:914` `AttributionCheckpoint`；测试 `reopening_a_session_restores_its_attribution_index`（步 1 已在 M1–M2、步 2/6 仍 `[spec]` 归 PR-F，步 4/5 已落） |
| §33 门禁运行器（PR-E 新行） | v0.13/v0.16 | 整链落地：类型 + 决策在 `harness-core/src/gate.rs`（`GateLedger` / `GateRecorder` / `run_batch` / `GateReport`，**不建 `harness-gate` crate**，2026-12 裁定沿用）；执行器 `ShellGateRunner` 在 `harness-tools/src/gate.rs`（复用流水线的 `Arc<dyn Sandbox>`，不新造执行路径）；事件 `gate/result@1` 与其唯一生产者 `Session::run_gate`；DAG 裁决 + 回归喂回在 `harness-orchestration/src/gate.rs`；落盘 V11 `verification_runs` + `SCHEMA_VERSION` 10 → 11 | `[code]`（除「L2 失败升级 §13 审批」无产生点） | 单测 `harness-core/src/gate.rs` 25 条；执行器 `harness-tools/src/gate.rs` 6 条；落盘 `harness-persist/tests/gate.rs` 6 条（含两项 §20 基准）；DAG `harness-orchestration/tests/gate.rs` 6 条；契约 `harness-server/tests/e2e.rs::gate_dependency_contract`；全量事实与六处相对草图的刻意偏离见 §33 的 PR-E 对账注 |
| §33 消费方（SDK / UI，PR-E 新行） | §26 / §24.1 | 两面都接上 `gate/result@1` 与 1009：SDK 三方法 + 12 类型 + `runIsOpen`（见 §26 行）；UI 新增 `gate` 切片（`gateResultFromEvent` 对 level/kind/verdict 做白名单，形状不认识就丢）、`GatePanel` 任务门禁状态条（每 level 一个 chip，五态 passed/failed/skipped/open/none 不塌缩，`blocked` 直引 core 整句）与时间线 `gate-badge`；`runGate` 遇 1009 吞掉并重读 `gate/list`（它是裁决不是失败），其他码仍进 error 横幅 | `[code]` | 测试 `ui/test/state.test.ts`（gate 切片五条）、`ui/test/components.test.tsx`（`GatePanel: the §33 task strip` 六条）、`ui/test/useHarness.test.ts`（四条，含 `turns a 1009 gate run into the bar, not an error banner` 与 `keeps -32602 a real error`）；§36.4 的 PR-E 段有 `cd ui && npm run test` 一行 |
| §30 插件 guest 传入 scope | 插件不可越租 | `read_credential` 现在过 `ScopeId::parse`，但注意 `CapabilityGrant::allows_scope` 是**精确集合匹配**（无通配），guest 本来就只能用 manifest 声明过的 scope——此检查是第二层（纵深防御）。**未做**：manifest 自身声明的 `credential_scopes` 仍不经 §27 校验，所以下述边界只在“声明已合法”前提下成立 | `[code 一半]` | `capability.rs:41-43`（`allows_scope` → `credential_scopes.contains(scope)`）、`wasm.rs:109`；补完项：在 `validate()` / manifest 解析处校 `credential_scopes` |
| §27 M3 legacy 自报 scope | 已标 deprecated | 保留 + 告警，PR-2 后非法值拒绝（1002） | `[code]` | `ws.rs:252` |
| `#[deprecated] SessionLog` 别名 | “计划 M4 移除” | **已删除（M6 清账 PR-G）**：`pub use Session as SessionLog` 与 `#[deprecated]` 属性均从 `lib.rs` 移除，全 workspace 引用改完（grep 零残留）；PR-3 的 `EventDraft` 破坏性签名与 `append_with_parent` 移除随 **0.6.0** bump 正式生效 | 已结算 | 移除与 0.6.0 bump 同批（§8 版本纪律）；可重跑命令 `grep -rn 'SessionLog\|append_with_parent' crates --include=*.rs` 必须为空（见 §36.4 PR-G 段） |
| §5.2 沙箱后端 | 本地/bwrap/远程 exec host | `local` + `bwrap`（Linux），无远程 host | `[code 一半]` | `ls crates/harness-sandbox/src` |
| §28 内置工具 | bash/fs/web/… | `bash`、`fs_read`、`fs_write`、`fs_list`、`fs_grep`（2026-12-29 新增有界正则搜索；无 web）。2026-12-30 读面加两道护栏：`fs_list`/`fs_grep` 共用 `builtin::EXCLUDED_DIRS`（`.git/target/node_modules/dist/.harness`，递归 walk 跳过）压制噪声；新增 `[security] protect_sensitive_paths`（默认 true）令 `fs.read` 拒读、`fs.list` 递归隐藏疑似密钥文件（`.env*`/key/cert/ssh/credential，bare-name 启发式非硬边界）。0 新 RPC/事件 kind，42/37 不变 | `[code 一半]` | `ls crates/harness-tools/src/builtin`（含 `fs_grep.rs`）、`builtin/mod.rs::EXCLUDED_DIRS`/`is_sensitive_name`、`config.rs::SecurityConfig.protect_sensitive_paths` |
| §25/§11 OTA 与 `update/*@1` | M7 | **M7 A1 已落信任原语**：新建 `harness-update` crate（第 14 个）给出 `UpdateManifest`（`target/version/channel/hashes/size/ts/expires_at/sig`）+ ed25519 签验（`sign` / `verify_at` / `verify_payload`，签验 round-trip、篡改拒绝、过期拒绝、哈希/尺寸不符 9 条单测）+ `Target{Core,Plugin,Skill}`（Skill 预留）+ `[update]` 配置（默认 `enabled=false` 保持零外联）+ 迁移 V13 `update_manifests`（`SCHEMA_VERSION` 12 → **13**）。**M7 A2 已落插件热替换**（见下 §30 行）。**M7 A3 已落 fetch/apply 状态机 + 会话恢复 + CLI**：`harness-core/src/update.rs`（新）给 `UpdateManifestStore` trait（`insert`/`list_pending`/`list_all`/`set_status`）+ `UpdateManifestRecord`（镜像 V13 表）+ `ManifestStatus{Pending,Applied,Aborted}` + `InMemoryUpdateStore`（terminal-once：已 settle 行不被 re-fetch 复活），`SessionPersistence::update_store()`（默认 `None`）；`harness-persist/src/update.rs`（新）`SqliteUpdateStore`（`ON CONFLICT … WHERE status='pending'` 在 SQL 层守 terminal-once，`list_pending` 按 `created_at ASC` FIFO）；`harness-update` 补 `fetcher.rs`（`Fetcher` trait + `HttpFetcher` reqwest/rustls）、`applier.rs`（`apply_bytes` 原子替换 `.new`→`.old` 备份，unix 0o755）、`updater.rs`（`Updater::check/apply/status/resume_pending` —— check 只 park `pending` 行、apply 消费已验队列，`resume_pending` 是 §15.2 重启续 apply 入口）；三 kind `update/check@1`/`update/apply@1`/`update/abort@1`（§17.2，kind 33 → **36**，SDK `EVENT_KINDS`+三 `Update*Data` 同步、`print.rs` 三 arm）；`harness-cli update check|apply|status`（先落 CLI，`update/*` RPC 归 A5；`[update].enabled=false` 默认零外联）。**M7 A4 已落灰度/回滚/离线通道**：`fetcher.rs::HttpFetcher` 支持 `file://` URL（`local_path` 走 `std::fs::read`，不开 socket）；`updater.rs` 拆出 `fetch_feed`/`fetch_payload`——`fetch_url` 不可达时回落 `[update].offline_dir/<name>` 暂存副本，无 `fetch_url` 时 `offline_dir` 单独成源（A4 离线通道）；`applier.rs::rollback`（三段 rename `live`→`.rollback`→`.old`→`live` 可逆换回，无 `.old` 报 `UpdateError::NoBackup`）+ `Updater::rollback(target)`（取最新 `Applied` core 行的 manifest_id）；`config.rs` 加 `Rollout{mode:RolloutMode{All(default),None,Allowlist},allowlist:Vec<String>}`（§27 段边界前缀匹配）+ `UpdateConfig.rollout` 字段，`Updater::check_gated(current,scope)`+`rollout_hits(scope)` 门控：gated-off scope 仍 fetch+park 但不 surface candidate（CLI 无 scope 走 `check`=All 默认，scoped RPC 归 A5）；第 4 条 update kind `update/rollback@1`（§17.2，kind **36 → 37**，`UpdateRollbackPayload{target,manifest_id,to_version?,backup_path?}`、SDK `EVENT_KINDS`+`UpdateRollbackData` 同步、`print.rs` 第四 arm、CLI `update rollback`）。**M7 A5 已落 `update/*` RPC 组 + SDK + instrument**：`harness-server/src/handlers/update.rs`（新）注册 **4 条** `update/{check,apply,rollback,status}`（路由表 `handlers/mod.rs`，§24.1 已注册 **31 → 35**）——`check` 把连接的 [`ScopeId`] 送进 §27 rollout 门控（`check_gated`）、`apply`/`rollback` 先 `require_enabled` 否则回 **1013**、`status` 纯读队列；`ServerState.updater: Option<Arc<Updater>>`（builder 从 `store.update_store()` 建，无队列则 `None`→1013，建时无外联）；`harness-core::error::codes::UPDATE_UNAVAILABLE = 1013`（`UpdateError` 映射：`Store` 回 `core_err`、签验/格式族入 `harness.update.manifest.invalid` 计数）；SDK `client.ts` 同名 4 方法（31 → **35**，与 route() 一致）+ `Codes.UpdateUnavailable`；`harness-telemetry` 补 4 instrument（`harness.update.check.count` / `.apply.duration_ms` / `.rollback.count` / `.manifest.invalid`，§18 名 12 → **16**）。**RPC 不 append `update/*@1` 事件**（无会话可 append，事件仍由 CLI/host 自择会话写入，守 §17.1）。**仍 `[spec]`**：无 | `[code]` | `crates/harness-update/src/{lib,manifest,error}.rs`、`config.rs::UpdateConfig`、`schema.rs::V13_UPDATE_MANIFESTS`；测试 `manifest::tests::*`（9 条）+ `config::tests::update_*`（3 条）+ `schema::tests::migrate_creates_every_table`（含 `update_manifests`）；M7 A3：`harness-core/src/update.rs` 四条（terminal-once / FIFO pending / list_all / set_status）、`payload.rs::update_kinds_roundtrip`、`harness-persist/tests/update.rs` 四条（SQLite queue round-trip / terminal-once / 缺行 / reopen 存活）、`harness-update/src/applier.rs` 三条 + `updater.rs` 四条 + `tests/e2e.rs` 三条（check→apply 换二进制 / 重启 resume_pending 续 apply / 未签名 manifest 拒落盘）、SDK `client.test.ts` 长度 36；M7 A4：`fetcher.rs` 两条（`file://` 读盘不开 socket / 缺文件报 Fetch）、`applier.rs` rollback 两条（换回 `.old` 备份 / 无备份拒绝 `NoBackup`）、`updater.rs` 两条（`an_offline_dir_drives_the_flow_without_a_feed` 离线通道 / `rollout_gate_withholds_a_candidate_from_an_unlisted_scope` 灰度门控）、`payload.rs::update_kinds_roundtrip` 含 rollback、SDK `client.test.ts` 长度 **37**；M7 A5：`handlers/update.rs` 四方法 + server `tests/e2e.rs::update_group_holds_the_zero_outbound_red_line`（check 回 enabled=false、status 空队列、apply 回 1013）、`harness-telemetry/tests/pipeline.rs::the_update_instruments_move_when_the_flow_runs`（4 instrument 非死通道）、SDK `updateCheck/Apply/Rollback/Status` 三条 new（含 1013）与 SDK 方法数 35 |
| §30 插件热替换（M7 A2 新行） | 在线替换不断服务 | **已落**：`ToolRegistry` 新增 `replace`/`remove`（同名覆盖返旧句柄），共享句柄类型 `SharedRegistry = Arc<std::sync::RwLock<ToolRegistry>>` + `shared_registry()` 构造器（server `ServerState`、CLI、orchestration、e2e 全迁移）；流水线拆出 `run_tool_with_session(tool,…)` 承接 §23 阶段 2–8（`RegistryInvoker` 先取读锁快照 `Arc<dyn Tool>` 再释放，故同步 trait 不跨 await）；`GrantedTool` 持 `revoked: Arc<AtomicBool>`，`PluginHost::uninstall`/`replace` 翻牌使旧句柄返 `ToolError::PluginUnavailable`（`code=plugin_unavailable`）且不进插件代码；`PluginHost` 改 `RwLock<Vec<Registered>>` 内部可变（`register` 从 `&mut self` 改 `&self`）+ `replace` 返 `ReplaceReport{grant,removed,added,version}` + `uninstall` 对未注册 id 返 `PluginError::NotFound`；新增两 kind `plugin/loaded@1`/`plugin/unloaded@1`（§17.2，kind 27 → **29**，SDK `EVENT_KINDS` 同步） | `[code]` | `crates/harness-tools/src/{registry,pipeline,invoker,tool}.rs`、`crates/harness-plugin/src/{lib,plugin_tool,error}.rs`；测试 `harness-plugin/tests/hot_replace.rs`（三条：旧句柄失效 + invoker 共享 registry 换 v2 + 两 kind round-trip）+ `harness-tools` registry/invoker 新增用例；SDK `client.test.ts` 长度 29 |
| §11 Skills 数据模型（M7 B1 新行） | Skill 一等公民 | **已落数据层**：`harness-core/src/skill.rs`（新）给 `Skill{id,name,description,body,frontmatter:SkillMeta,scope,enabled,source}` + `SkillSource{Filesystem(PathBuf),Plugin(PluginId)}` + `SkillMeta`（YAML frontmatter，`name` 必填、其余 serde 默认、未知键容忍，`from_yaml`/`to_yaml` 经 `serde_yaml` 0.9）+ `SkillRegistry`（insert/get/remove/contains/toggle/set_enabled/list/list_visible/enabled_visible/len/is_empty，`BTreeMap` 内部）+ `SharedSkillRegistry = Arc<std::sync::RwLock<SkillRegistry>>`（与 A2 registry 同为同步读锁，供 prompt 组装路径用）；scope 过滤走 §27 `ScopeId::can_access`（默认精确、tree 开时祖先可见后代）；新增四 kind `skill/loaded@1`/`skill/unloaded@1`/`skill/invoked@1`/`skill/toggle@1`（§17.2，kind 29 → **33**，`print.rs` 四 arm，SDK `EVENT_KINDS`+四 `Skill*Data` 接口同步）+ 迁移 V14 `skills` 表（**只存 plugin 来源**的 skill，文件系统来源每次重启重扫故不入库，`SCHEMA_VERSION` 13 → **14**）。**M7 B2 已落文件系统发现器**：`skill/fs.rs`（新）给 `discover`/`default_roots`/`discover_with_config`/`DiscoveryReport`/`LoadError`，扫 `<root>/*/SKILL.md`（**不递归**，对齐 DSH），根优先级升序 user→project→`override_paths`（同名后根覆盖，即项目覆盖用户）；`split_frontmatter` 解析 `---` 围栏，解析失败只记 `LoadError` + `tracing::warn` 不中断（不新增 `skill/load-error` kind，守 §11 的 4-skill-kind 计数）；`HarnessConfig` 新增 `skills: SkillsConfig{enabled,user_dir,project_dir,override_paths}`（默认 `enabled=true` 但空目录等价关闭，`serde(default)` 保持 pre-B2 TOML 可解）。**M7 B3 已落注入与 SkillTool**：`AgentLoop` 新增 `skills: Option<SharedSkillRegistry>` + `with_skills`（`None` 完全不改 pre-B3 行为）；`build_messages` 在 system 段后追加一条 system 消息，只拼 enabled skill 的 `name: description`（正文按需经 `SkillTool` 取，守 §12 预算），`SkillRegistry` 加 `prompt_section`/`enabled`/`enabled_by_name` 与 `SkillMeta::permits_tool`（空 `allowed_tools` 不额外限流、非空为闭集交能力阶段）；`harness-tools/src/skill.rs`（新）给 `SkillTool`（`Tool` 实现，schema.name=skill 名、只返正文、非 dangerous 免沙箱，走 §23 流水线因而 §13 审批天然复用）+ `register_skill_tools`（每 enabled skill 注册一个，撞名跳过不遮蔽内置）；loop 在 `tool/result@1` 后按名匹配 enabled skill 追加 `skill/invoked@1`（`skill_id`/`args_hash`=sha256(args)/`turn_id`/`tool_call_ids`）。归因联动采「载于事件 payload」：`FileChangePayload` 加可选 `skill_id`（additive，靠 `events.payload` JSON 列存，`change_blocks` 表不加列，`SCHEMA_VERSION` 保持 **14**；SDK `FileChangeData` 同步），读侧按 `turn_id` 关联 `skill/invoked@1` 与 `file/change@1`。**M7 B4 已落 `skill/*` RPC + SDK + CLI + install 通道**：`harness-server/src/handlers/skill.rs`（新）注册 **5 条** `skill/{list,get,toggle,install,uninstall}`（§24.1 已注册 **35 → 40**）——builder 启动即把 fs 扫描 + `SkillStore.list_all` 的 plugin skill 播种进 live registry（链上加 `.with_skills`），`install` 运行期从 store 拉取某 plugin 的 skill 播种（幂等、只接 `plugin_id`，依赖 A2 热替换下发）、`uninstall` 反向删 registry+store、`toggle` 只改 enabled（plugin skill 顺带 `store.set_enabled` 持久，fs skill 的开关在其 SKILL.md）；1014 `SKILL_NOT_FOUND` / 1015 `SKILL_DENIED` 只在此产生（见 §24.2 M7 注）；SDK `client.ts` 同名 5 方法（35 → **40**）+ 5 类型；`harness-cli skill list|show|enable|disable|install|uninstall|paths`（走本地 fs+store，非 RPC，与 server 同源）。**RPC 不 append `skill/*@1` 事件**（无会话可 append，事件仍由 host 自择会话写入，守 §17.1）。B1+B2+B3 交付模型/注册表/发现器/事件/落盘/注入/SkillTool | `[code]` | `crates/harness-core/src/skill.rs`、`crates/harness-core/src/skill/fs.rs`、`config.rs::SkillsConfig`、`event/payload.rs`（四 struct/variant/KINDS/kind()）、`harness-persist/src/schema.rs::V14_SKILLS`、`print.rs`；测试 `skill.rs` 九条（frontmatter round-trip/缺 name/非法 YAML/未知键、filesystem与plugin来源、registry CRUD+toggle、scope 精确/tree、enabled_visible、shared handle 读写）+ `skill/fs.rs` 八条（目录发现/缺 frontmatter/非法 YAML/重名项目覆盖/缺根空发现/不递归/default_roots 排序/关闭开关）+ `payload.rs::skill_kinds_roundtrip` + `schema.rs::migrate_creates_every_table`（含 `skills`）+ SDK `client.test.ts` 长度 33；M7 B3：`loop_engine.rs` 三条（`build_messages_injects_enabled_skill_summaries_as_a_system_turn` / `a_skill_tool_call_appends_skill_invoked_under_the_turn` / `a_disabled_skill_call_emits_no_invoked_event`）、`harness-tools/src/skill.rs` 五条、`skill.rs` 三条新（`permits_tool` / `prompt_section` / `enabled_by_name`）、`attribution.rs::a_file_change_carries_its_skill_through_the_event_json`、SDK `FileChangeData.skill_id`（kind 仍 33）；M7 B4：`handlers/skill.rs` 五方法（§24.1 现 **40**）+ server `tests/e2e.rs::skill_group_installs_gets_toggles_and_uninstalls`（build 后向 store 注入 writer+ghost 两 plugin skill → list→install(2)→get(body)→toggle disable→ghost 再启用被 **1015** deny→未知 id **1014**→uninstall(2)→reinstall 1014）、SDK `skillList/Get/Toggle/Install/Uninstall` 三条新测（含 1014/1015，方法数现 **40**）、CLI `skill` 七子命令（kind 仍 **37**，B4 不新增） |
| §11 Skills 面板（UI 消费方，M7 C2 新行） | §26 / §24.1 | 右栏 Inspector 新增第 **9** 个标签 **Skills**（`SkillsPanel`），把 B4 的 `skill/*` 五方法接到界面上——**不新增 RPC / SDK 方法 / event kind / schema**（RPC、SDK 仍 **42**，与 C1 同）。`ui/src/state.ts` 加 `SkillsState{list,active,invoked}` 切片 + 四条 reducer（`skill/set-list`、`skill/set-active`、`skill/toggle`、`skill/clear`）+ `skillInvokedFromEvent`（`skill/invoked@1` 流真相，缺 `skill_id` 则丢不猜，`MAX_SKILL_INVOKED=100` 环形截断，同 gate verdict 侧无需往返）；`useHarness.ts` 接 `listSkills/selectSkill/toggleSkill/installSkills/uninstallSkills` 五方法（技能挂连接 scope 而非会话，故无活动会话也能列表；`toggleSkill` 遇 **1015** 吞掉并 `skill/list` 重读真相，绝不让开关停在服务端说去不了的地方）；`SkillsPanel` 渲染列表 + 来源徽标（filesystem/plugin）+ 启禁开关 + `skill/get` 正文预览 + 按 `plugin_id` 的 install/uninstall + 流驱动的最近调用条。桌面端无代码改动（同一 SPA 打包） | `[code]` | `ui/src/state.ts`、`ui/src/useHarness.ts`、`ui/src/components.tsx::SkillsPanel`、`ui/src/App.tsx`（tab 装配 + styles.css）；测试 `ui/test/state.test.ts`（skills 切片十条：set-list/set-active/toggle 动 list+active/不动他项/clear 丢 active 留 list/流落 invoked/忽略非调用事件/缺 skill_id 丢/截断保最新/logout 重置）、`ui/test/components.test.tsx`（`SkillsPanel` 五条：空态+refresh、列表+来源徽标+开关、路由 toggle/select/install/uninstall、正文+allowed_tools 预览、invoked 条 new-first）、`ui/test/useHarness.test.ts`（四条：无会话可列表、toggle 采用回复 verdict、1015 重读不留卡死开关、install 重读 + uninstall 清正文）；`cd ui && npm run test` 现 **141** 条 | 
| §14 / §17.3 编排能力接入 tool 面（M8-A 新行） | 三件套存在但未接入 agent loop | **四个 Phase 全部落**：Phase 1 新增 `SpawnAgentTool` 与 `register_orchestration_tools*`（`harness-orchestration/src/tools.rs`），`harness-orchestration/Cargo.toml` 把 `harness-tools` 从 dev-dep 提升为 prod-dep，server `ServerBuilder::build()` 在 `Arc<ServerState>` 建成后以 `Weak<ServerState>` 作 `SessionOrchestratorResolver` 避免所有权环；Phase 2 新增 `TaskCreateTool` / `TaskTransitTool`，`ToolContext` 加非破坏性 `session_id: Option<SessionId>` 字段并在 §23 pipeline `run_tool_with_session` 填入，`transit_task` 进入 `Running` 时 §33 gate 自动拦截——`CoreError::TaskGateUnmet` 转为 `ToolError::Other("TASK_GATE_UNMET: …")`（wire 1009）；Phase 3 新增 `SubAgentPhaseRunner: PhaseRunner`（unit 字符串作 prompt，前缀 `[{phase}] {unit}`）+ `WorkflowSpec::edge_gates: HashMap<(String,String), GateLevel>` + `Workflow::run_with_gate_check(session, runner, GateCheck)`，原 `Workflow::run` 保留不变；Phase 4 提供 `examples/weekly-report.toml`（collect→[code-impact ‖ security-scan]→compose）与 `harness-cli workflow run --live`，一次跑通产 6 条父 `workflow/phase@1` + 4 个 child session × 10 事件。**事件不变量：0 新 RPC / 0 新 kind / `SCHEMA_VERSION` 仍 14**，全部复用 `workflow/phase@1` / `subagent/spawn@1` / `subagent/result@1` / `task/state@1` / `tool/call@1` / `tool/result@1` | `[code]` | `crates/harness-orchestration/src/{tools,workflow,lib}.rs`、`crates/harness-tools/src/{tool,pipeline}.rs`、`crates/harness-server/src/lib.rs::ServerOrchestratorResolver`、`crates/harness-cli/src/main.rs::workflow_cmd`；测试 `harness-orchestration/tests/tools.rs` 7 条（registration/advertises、agent.spawn 驱真子 agent、missing task 清洁 error、double reg skip、task create→transit 写 `task/state@1`、unknown task、无会话拒绝）+ `harness-orchestration/tests/workflow.rs` 9 条（linear/barrier/cyclic/goal 保留，新增 `subagent_phase_runner_drives_real_children` / `gate_check_blocks_a_dependent_phase` / `gate_check_allows_the_run_when_predicates_pass` / `workflow_execution_does_not_require_the_spawn_tool`）+ `harness-server/tests/e2e.rs` registry 7 断言（fs.read/write/list/grep + agent.spawn + task.create/transit）+ CLI `--live` 一次跑通后父 6 phase 事件 + 4 个 child 均 `subagent/result=Completed`（fixture：`examples/fixtures/weekly-report-{parent,child-collect}.jsonl`）；体感笔记 `docs/orchestration-m8a-usage.md` |
| §19 后 6 条契约测试 | v0.16 | **6 条已写**（检查点挂起 PR-3、归因跳转 + 索引重建 PR-D、门禁裁决 PR-E、分支对照 + 快照一致性 PR-F） | `[code]` × 6 | 见 §19 的 PR-D / PR-E / PR-F 对账注（逐条测试名）与 §36.4 的 PR-D / PR-E / PR-F 段 |
| §20 8 项 v0.16 性能目标 | v0.16 | **归因与门禁四项转 `[code]`，重放三项转 `[code]`（M6 PR-F）并已进 CI `perf` job**（release 实测：归因 10⁵ 块下 lookup ≈ 2.1 µs / 冷重建 ≈ 592 ms；门禁 L0 ≈ 2.1 ms/轮 / L1 重建 110–165 ms；重放 start→首事件 20.65 ms / diff 283.89 ms / snapshot_save 26.05 ms）；`checkpoint/hit` 一项仍 `[spec]` | 7 项 `[code]`，1 项 `[spec]` | `harness-persist/tests/{attribution,gate,replay}.rs`；实测值与 debug 放宽理由见 §20 的 PR-D / PR-E / PR-F 对账注 |
| `sdk/` `ui/` `desktop/` 的 CI 覆盖 | §10/§26 | **`frontend` job 已覆盖 sdk 与 ui**：sdk 走 `npm ci` + `typecheck` + `build` + `test`，ui 走 `npm ci` + `typecheck` + `test`（顺序要紧，因 `ui` 靠 `sdk/dist` 的 `types` 解析）。**desktop 进出门裁定（M6 PR-G）**：`desktop/src-tauri/Cargo.lock` 已提交（`cargo generate-lockfile`，419 包），故其自身构建可在 `--locked` 下复现；但因 Tauri 链 webkit2gtk 等原生系统库（ubuntu runner 不携带），且根 workspace `exclude` 它，**仍不拉入 fmt/clippy/msrv/test/deny 主门**——锁文件是打包可复现保证，不是进主门的理由 | `[code]`（sdk/ui），desktop 有意不进门 | `.github/workflows/ci.yml`（`frontend` job 及注释）、`ls desktop/src-tauri/Cargo.lock` 已存在 |

### 36.3 因此得到的优先级修正

1. **文档不再领先实现**：本轮（v0.22）已把易误读处标两态。约定：**以后每个里程碑收口必须同步更新 §36**，否则不得声称“已完成”。
2. **tenancy 已收（M6 PR-1 + PR-2）**：不再扩 tenancy 功面，余下三项收益低，挂到后续：scope 前缀的 wire 形态、持久化索引，以及上表新增的 **manifest `credential_scopes` 的 §27 校验**（把插件边界从“第二层”推到“源头”）。
3. **协议兑现优先于新增协议**：上一步是 **M6 PR-3**（v0.23 已落地），把已有但不可用的协议面接活，而非再写新 crate 设计（“兑现”按 §36 逐条收）：
   - ✅ `loop_engine` 写事件时真值填 `parent_event_id` / `branch` / `task_id` / `intent_version`（重试指向原事件、并行子事件共享父节点），消除“DAG 死通道”——额外先补了 `event_id` 本身（无铸造者 ⇒ 三个锚点无法指向真实事件）；
   - ✅ 把 `checkpoint/hit@1` 接上 `checkpoint_wait` 挂起点与 `agent/pre-checkpoint` hook，让 1011 可达；
   - ✅ §18 可观测性三层（**M6 PR-B 已交付**）：新建 `harness-telemetry`（本轮唯一新 crate，按使用者 “完整 §18” 的选择），trace / 指标 / 审计三层均有真生产者与测试；审计表落 `harness-persist`（迁移 V8）而非新 crate（见 §18 与 §36.2 的 PR-B 行）。
   - ✅ §17.2 两类事件 + §17.4 payload 重放链（**M6 清账 PR-C 已交付**）：`system/message@1` / `session/end-seed@1` 补齐（kind 22 → **24**），重放链落 `harness-core/src/event/migrate.rs` 并接上 `harness-persist` 导入路径；**仍不建 `harness-format`**（同一 2026-12 裁定）。`@1 → @2` 只声明不发布，发布时机 = PR-G 的 0.6.0 bump（§35.3）。
   - ✅ §32 归因（**M6 清账 PR-D 已交付**）：`harness-core/src/attribution.rs`（类型 + 行级倒排 + `supersedes` 漂移链）+ `harness-persist` 的 `change_blocks` / `attribution_checkpoint`（迁移 **V9/V10**，`SCHEMA_VERSION` 8 → **10**）+ `file/change@1` 与其唯一生产者（§23 `post_process` 的 `harness-tools/src/diff.rs`）+ `attribution/{lookup,history}` 与 **1012** + §15.2 步 3 的重开重建；**仍然不建 `harness-attribution` crate**（PR-D 沿用同一 2026-12 裁定）。
   - ✅ §33 门禁（**M6 清账 PR-E 已交付**）：`harness-core/src/gate.rs`（`GateLevel` / `GateKind` / `VerificationRun` / `GateLedger` / `GateRecorder` / `run_batch`）+ `harness-persist` 的 `verification_runs`（迁移 **V11**，`SCHEMA_VERSION` 10 → **11**）+ `gate/result@1` 与其唯一生产者 + `harness-tools/src/gate.rs` 的 `ShellGateRunner`（复用流水线 sandbox，不新造执行路径）+ `harness-orchestration` 的 DAG 裁决与回归喂回 + **1009** 首个产生点；**仍然不建 `harness-gate` crate**（PR-E 沿用同一 2026-12 裁定）。
   - ✅ §34 重放 + §15.3 快照（**M6 清账 PR-F 已交付**）：`harness-core/src/replay.rs`（`ReplayEngine` / `SnapshotState` / `SnapshotStore` trait 五方法 / `ReplayRunner` trait / `BranchDiff` / `ReplayStatus`）+ `harness-persist/src/replay.rs`（`SqliteReplayStore` + `SqliteSnapshotStore`，迁移 **V12** `replays` 表，`SCHEMA_VERSION` 11 → **12**）+ `session/branch_promoted@1`（kind **26 → 27**）与其唯一生产者（`ReplayEngine::promote`）+ `replay/{start,status,diff,promote}` 四个 RPC（已注册 **20 → 24**）+ **1010 首次可达**（唯一措辞出口 `Session::ensure_writable`）+ `[replay]` 四字段配置 + SDK `replayStart/Status/Diff/Promote`（包装方法 **24 : 24**）+ UI 分支对照视图（`ReplayPanel` 双轨迹 + diverged 高亮 + promote 按钮 + 1010 只读提示）；**仍然不建 `harness-replay` crate**（PR-F 沿用同一 2026-12 裁定）。
   - 🔶 §26 SDK 方法：原「因第三项未完，本轮仍不扩 SDK」的因果已失效——`checkpoint/{set,clear,release}` 的服务端自 PR-3 起可用，故 **SDK 12 vs 服务端 15 的缺口由 PR-A 补 checkpoint 三方法**，**PR-D 再把 `attribution/{lookup,history}` 两侧同时补齐（SDK 17 = 服务端注册 17）**，**PR-E 再补 `gate/{run,status,list}`（SDK 20 = 服务端注册 20）**；`intent/*` `task/*` `replay/*` 仍受「不得提前造不可用 API」约束，随 **PR-F/PR-G** 逐组对齐（每组与其 RPC、事件 kind、文档同批落地）。
4. **CI 盲区（已部分收口）**：`sdk/` + `ui/` 已由 `frontend` job 覆盖（sdk：`npm ci` + `typecheck` + `build` + `test`；ui：`npm ci` + `typecheck` + `test`）——**v0.23 之前本节称「CI 完全不碰前端」是账实不符，已在 §36.2 更正**。剩余一项：`desktop/src-tauri` 无提交的 `Cargo.lock`（`ls` 可验），先补 lockfile 再决定进不进门（原生依赖重），归 **PR-G**。

### 36.4 复核方法

对账可随时重跑验证：

```bash
ls crates/                                                    # §3
grep -c 'kind' crates/harness-core/src/event/payload.rs       # §17.2/17.3（粗筛，含注释）
sed -n '/pub const KINDS/,/^    \];/p' crates/harness-core/src/event/payload.rs | grep -c '@1",'   # §17.2/17.3 的硬计数：PR-C 起 = 24、PR-D 起 = 25、PR-E 起 = 26、PR-F 起 = 27、M7 A2 起 = 29、M7 B1 起 = 33、M7 A3 起 = 36、M7 A4 起 = 37
# §24.1 已注册数：**只能数 `route()` 里的 dispatch 分支**——PR-B 后本文件多了一个
# `audit_kind()` 的方法表，直接 grep 整个文件会得 25 而不是 17。
sed -n '/^async fn route(/,/^}/p' crates/harness-server/src/handlers/mod.rs | grep -cE '^\s+"[a-z]+/[a-z]+" => '
grep -rn 'codes::' crates --include=*.rs | grep -v error.rs    # §24.2 可达性
grep -rn 'append_with_parent' crates --include=*.rs           # 必须为空：v0.23 已删该 API
grep -n '^  [a-z_-]*:' .github/workflows/ci.yml                # §36.2 CI 覆盖：应含 frontend / perf / msrv / deny
# §26 SDK 包装方法计数（应等于服务端注册数；PR-A 后 15、PR-D 后 17、PR-E 后 20、PR-F 后 24、PR-G 后 31、M7 A5 后 35、M7 B4 后 40、M7 C1 后 42）
grep -oE '^  (session|event|tools|approval|health|config|checkpoint|update|skill|audit|intent|task|attribution|gate|replay)[a-zA-Z]*\(' sdk/src/client.ts | sort -u | wc -l
grep -rn '1011\|CHECKPOINT_WAITING\|checkpoint' ui/src | wc -l  # §36.2 UI 消费方：PR-A 前为 0
grep -n 'fn load_layered\|fn load_from\|fn load_profile' crates/harness-core/src/config.rs   # §21 层叠入口
```

v0.23（M6 PR-3）专用复核命令：

```bash
sed -n '/^async fn route(/,/^}/p' crates/harness-server/src/handlers/mod.rs | grep -cE '^\s+"[a-z]+/[a-z]+" => '   # §24.1（PR-3 时 = 15；命令已按 PR-B 后的文件结构修正，见上）
grep -rn 'draft.event_id.unwrap_or_default()' crates --include=*.rs   # event_id 铸造点 = 2（两后端各一处）
grep -rn 'append_draft\|EventDraft' crates --include=*.rs | wc -l   # 写入通道已接（非死 API）
grep -rn 'AgentPreCheckpoint' crates --include=*.rs     # §22 hook 真触发（不止 hooks.rs）
grep -rn 'CHECKPOINT_WAITING' crates --include=*.rs      # 1011 产生点 + 测试
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-persist --test dag --test migration
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-server checkpoint   # 四个 e2e
git log -1 --format='%s%n%b' | head -3                    # 确认未 bump / 未 tag
```

M6 PR-A（checkpoint 消费面）专用复核命令：

```bash
# §26：三个 checkpoint 入口 = 3，SDK 方法总数 = 服务端注册数 = 15
grep -c 'checkpoint\(Set\|Clear\|Release\)(' sdk/src/client.ts
grep -n 'ReleaseNextEcho\|CheckpointWaiting' sdk/src/types.ts | head -4
# §36.2：UI 真接了 1011 与挂起面板（PR-A 前全为 0）
grep -rn '1011\|CHECKPOINT_WAITING\|checkpoint' ui/src | wc -l
grep -rn 'Codes.CheckpointWaiting\|CheckpointPanel' ui/src | wc -l
# CLI：子命令存在 + chat 里的跨进程轮询与 parked 拒第二跑
grep -n 'enum CheckpointCmd' crates/harness-cli/src/main.rs
grep -n 'from_millis(200)\|parked_checkpoint\|CheckpointWaiting' crates/harness-cli/src/main.rs
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-cli --test e2e checkpoint
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-cli --bin harness-cli
(cd sdk && npm run test) && (cd ui && npm run test)   # sdk 13 / ui 32
```

M6 PR-B（§18 可观测性三层）专用复核命令：

```bash
ls crates | wc -l                                          # §3：12 → 13（harness-telemetry）
grep -c 'harness\.' crates/harness-telemetry/src/metrics.rs # §18：12 个 instrument 名（PR-B 时）+ METER_NAME；M7 A5 起已增至 16（另见 §36.4 的 M7 A5 段）
grep -rn 'opentelemetry' crates/harness-core/src | wc -l    # 必须为 0：依赖方向不变（core 不碰 OTel）
grep -n 'audit_no_update\|audit_no_delete' crates/harness-persist/src/schema.rs   # 只追加在 schema 层
 grep -n 'const V8_AUDIT' crates/harness-persist/src/schema.rs                     # 审计表为迁移 V8
grep -c 'pub const SPAN_' crates/harness-telemetry/src/traces.rs                   # §18 span 词表 = 7
grep -rn 'audit_cli\|state.audit\|\.audit(' crates/harness-{server,mcp,cli}/src --include=*.rs | wc -l   # 三个前门均有写入点
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-telemetry                        # 8 条
cargo test -p harness-persist --test audit                                                     # 8 条
cargo test -p harness-server --test e2e -- a_served_turn_traces_turn_step_and_tool the_audit_chain_records_actions_and_cross_tenant_refusals approval_gate_blocks_until_resolved
cargo test -p harness-mcp --test e2e -- tools_call_over_mcp_lands_in_the_audit_chain
cargo test -p harness-cli --test e2e -- cli_actions_land_in_the_audit_chain
```

M6 清账 PR-C（§17.2 两类事件 + §17.4 payload 重放链）专用复核命令：

```bash
# 事件 kind 清单 22 → 24（与上面基线命令配对）
sed -n '/pub const KINDS/,/^    \];/p' crates/harness-core/src/event/payload.rs | grep -c '@1",'   # = 24
# 跨语言同步：两边必须逐字相同（无循环——左读 Rust 表、右读 sdk 的 as const 数组）
diff <(grep -oE '"[a-z]+/[a-z-]+@1"' crates/harness-core/src/event/payload.rs | sort -u) \
     <(grep -oE '"[a-z]+/[a-z-]+@1"' sdk/src/types.ts | sort -u)
# §17.4：链存在且导入路径真调用它（不是死 API）
grep -n 'pub fn migrate_frame\|pub fn migrate_chain\|pub fn migrate_event\|pub fn decode_frame_line' crates/harness-core/src/event/migrate.rs
grep -n 'migrate::detect_version\|migrate::decode_frame_line' crates/harness-persist/src/jsonl.rs   # 导入走链 = 2
grep -rn 'harness-format' crates/ Cargo.toml | wc -l   # 必须为 0：按 2026-12 裁定不建 crate
# §17.2 语义：seed 的两个出口 + 派生边界
grep -n 'pub async fn close\|pub async fn append_end_seed\|pub async fn export_jsonl_sealed\|pub fn is_end_seed' crates/harness-core/src/session/mod.rs
grep -rn 'EndSeedReason::Exported' crates --include=*.rs | grep -v 'tests\|payload.rs'   # 非测试产点 = 2（session/mod.rs 导出 + jsonl 导入丢弃）

CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-core --lib event::migrate            # 6 条（共 159）
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-core --lib event::payload            # kind 表 == 变体集
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-core --lib session::tests::a_system_message_folds_into_the_history_as_a_system_turn
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-core --lib session::tests::closing_a_session_stops_the_history_but_not_the_log
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-core --lib loop_engine::tests::a_turn_cut_off_by_the_step_budget_says_so_on_the_system_channel
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-context --test compaction -- a_fold_also_leaves
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-persist --test migration            # 7 条：v0 导入三条 + 原四条
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-server --test e2e -- session_export_round_trips
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-cli --test e2e                       # 9 条（含取消与 smoke 的新帧数）
(cd sdk && npm run test)                                                                          # PR-C 时 14 条，现为 18 条（含 event kind surface 与 attribution 四条）
```

M6 清账 PR-D（§32 归因索引）专用复核命令：

```bash
# 落点：归因在 core / persist / tools / server 四个既有 crate 的模块里，没建 `harness-attribution`
ls crates/harness-core/src/attribution.rs crates/harness-persist/src/attribution.rs \
    crates/harness-server/src/handlers/attribution.rs crates/harness-tools/src/diff.rs
ls crates | wc -l                                          # 仍为 13
grep -rn 'harness-attribution' crates/ Cargo.toml | wc -l   # 必须为 0
grep -n 'pub trait AttributionStore' crates/harness-core/src/attribution.rs   # trait 在 core = :928
grep -rn 'impl AttributionStore for' crates --include=*.rs                     # Sqlite :122 / InMemory :1005

# §17.3：kind 24 → 25，三侧同步
grep -n 'ChangeId\|newtype_uuid_id' crates/harness-core/src/ids.rs | grep ChangeId   # :127（`chg` 前缀）
grep -c '"file/change@1"' crates/harness-core/src/event/payload.rs sdk/src/types.ts ui/src/state.ts

# §24.1 / §26：注册数 15 → 17，且 SDK 不再落后于服务端
sed -n '/^async fn route(/,/^}/p' crates/harness-server/src/handlers/mod.rs | grep -cE '^\s+"[a-z]+/[a-z]+" => '   # = 17
grep -oE '^  (session|event|tools|approval|health|config|checkpoint|update|intent|task|attribution|gate|replay)[a-zA-Z]*\(' sdk/src/client.ts | sort -u | wc -l   # = 17

# §32 落盘：迁移是 V9/V10（计划里写的 V4/V5 已被 PR-B 的 V8 占位），且主键是 change_id 不是范围
grep -n 'const V9_ATTRIBUTION\|const V10_ATTRIBUTION_CHECKPOINT' crates/harness-persist/src/schema.rs   # :141 / :168
grep -n 'idx_change_file\|idx_change_event\|idx_change_task' crates/harness-persist/src/schema.rs | head -3
grep -n 'pub const SCHEMA_VERSION' crates/harness-persist/src/schema.rs   # = MIGRATIONS.len() = 10

# §24.2：1012 只有一个措辞出口；§15.2 步 3 不是死 API
grep -rn 'AttributionMiss\|ATTRIBUTION_MISS\|lookup_or_miss' crates --include=*.rs | grep -v tests/
grep -rn 'rebuild_attribution' crates/harness-core/src/session/manager.rs   # 生产调用点 = 1
grep -n 'pub async fn watermark_seq\|pub async fn hydrate\|pub struct AttributionCheckpoint' crates/harness-core/src/attribution.rs   # :764 / :781 / :914

# 四层测试：core 23 / tools 15 + 3 / persist 7 / server 3（加 manager 的12 条里含重开填回）
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-core --lib attribution           # 23 条
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-core --lib session::manager       # 12 条，含 reopening_a_session_restores_its_attribution_index
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-core --lib loop_engine::tests::a_write_lands_a_file_change_event_and_an_index_entry
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-tools --lib diff                   # 15 条
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-tools --lib pipeline              # 含 post_process_hands_up_the_lines_a_write_moved 等三条
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-persist --test attribution        # 7 条
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-server --test e2e attribution     # 3 条：jump / cold reader / routing+1003

# §20：两项预算必须在 release 下量（debug 自动放宽 20×，所以门是 --release）
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test --release -p harness-persist --test attribution attribution_budgets -- --nocapture
grep -n 'attribution_budgets' .github/workflows/ci.yml   # 已进 perf job = :113
# §29：四个字段均有消费者（无死配置）
grep -n 'pub struct AttributionConfig' -A 12 crates/harness-core/src/config.rs | head -14
(cd sdk && npm run test)   # 18 条：attribution surface 四条 + kind 表 25
(cd ui  && npm run test)   # 42 条：state 的 attribution 切片 + components 的跳转与 1012 两条
```

M6 清账 PR-E（§33 门禁运行器）专用复核命令：

```bash
# §17.3：kind 硬计数 = 26，且新 kind 在 Rust / SDK 两侧同名
sed -n '/pub const KINDS/,/^    \];/p' crates/harness-core/src/event/payload.rs | grep -c '@1",'
grep -n 'gate/result@1' crates/harness-core/src/event/payload.rs sdk/src/types.ts   # 两处各 ≥ 1
# §17.4 / 落盘：迁移是 V11 而不是计划里的 V6（PR-B 占 V8、PR-D 占 V9/V10）
grep -n 'V11_VERIFICATION_RUNS\|SCHEMA_VERSION: u32 = MIGRATIONS' crates/harness-persist/src/schema.rs
grep -n 'verification_runs\|idx_verification_' crates/harness-persist/src/schema.rs | head -5
# §24.1：已注册 = 20（只能数 dispatch 分支，理由见基线段注）
sed -n '/^async fn route(/,/^}/p' crates/harness-server/src/handlers/mod.rs | grep -cE '^\s+"[a-z]+/[a-z]+" => '
grep -rn 'codes::TASK_GATE_UNMET\|TaskGateUnmet' crates --include=*.rs | grep -v tests/   # §24.2：1009 只有一个措辞出口
# §29：七个字段均有消费者（无死配置）
grep -n 'pub struct GateConfig' -A 22 crates/harness-core/src/config.rs | head -24
grep -n 'per_level_commands\|timeout_secs\|parallelism\|dependency_enforcement\|failure_generates_regression' crates/harness-core/src/gate.rs crates/harness-server/src/handlers/gate.rs | head -12
# §33「门禁 = CI 微化」：默认两条命令与 workflow 逐字节相同
grep -n 'cargo", "fmt\|cargo", "check"' crates/harness-core/src/config.rs
grep -nE 'cargo (fmt --all --check|check --workspace --all-targets)' .github/workflows/ci.yml

# 六层测试：core 25 / tools 6 / persist 6 / orchestration 6 / server 2 / cli 1（加 session 与 manager 各 1）
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-core --lib gate                  # 25 条
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-core --lib session               # 含 run_gate_lands_one_event_per_command_and_mirrors_the_rows
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-core --lib session::manager      # 含 cached_handles_are_gated_like_fresh_ones
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-tools --lib gate                 # 6 条
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-persist --test gate              # 6 条
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-orchestration --test gate        # 6 条：DAG 阻塞 + 1009 + 回归喂回
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-server --test e2e gate           # 2 条：gate_dependency_contract / 路由与 1003
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-cli --bins              # 2 条：含 a_gate_line_tells_red_from_skipped_from_green（第 26 臂使 CLI 的穷举 match 必须补）

# §20：两项预算必须在 release 下量（debug 自动放宽，所以门是 --release）
# 注意 cargo 只接受 `--` 前的单个 TESTNAME，两个过滤器必须全放 `--` 之后
cargo test --release -p harness-persist --test gate -- gate_l0_under_100ms gate_l1_startup_under_5s --nocapture
grep -n 'gate_l0_under_100ms' .github/workflows/ci.yml   # 已进 perf job

# §33 消费面
grep -c 'gate\(Run\|Status\|List\)(' sdk/src/client.ts   # = 3
grep -oE '^  (session|event|tools|approval|health|config|checkpoint|update|intent|task|attribution|gate|replay)[a-zA-Z]*\(' sdk/src/client.ts | sort -u | wc -l   # = 20
grep -rn 'GatePanel\|gate-strip\|Codes.TaskGateUnmet' ui/src | wc -l   # PR-E 前为 0
(cd sdk && npm run test)   # 21 条：gate surface 三条 + kind 表 26
(cd ui  && npm run test)   # 57 条：state 27 / useHarness 8 / components 22
```

M6 清账 PR-F（§34 重放引擎 + §15.3 快照）专用复核命令：

```bash
# §17.3：kind 硬计数 = 27，新 kind 在 Rust / SDK 两侧同名
sed -n '/pub const KINDS/,/^    \];/p' crates/harness-core/src/event/payload.rs | grep -c '@1",'
grep -n 'session/branch_promoted@1' crates/harness-core/src/event/payload.rs sdk/src/types.ts   # 两处各 ≥ 1
# §17.4 / 落盘：迁移是 V12
 grep -n 'V12_REPLAYS\|SCHEMA_VERSION: u32 = MIGRATIONS' crates/harness-persist/src/schema.rs
grep -n 'replays\|idx_replay_' crates/harness-persist/src/schema.rs | head -5
# §24.1：已注册 = 24
sed -n '/^async fn route(/,/^}/p' crates/harness-server/src/handlers/mod.rs | grep -cE '^\s+"[a-z]+/[a-z]+" => '
# §24.2：1010 只有一个措辞出口
grep -rn 'ReplayReadonly\|REPLAY_READONLY\|ensure_writable' crates --include=*.rs | grep -v tests/
# §29：四个字段均有消费者（无死配置）
grep -n 'pub struct ReplayConfig' -A 16 crates/harness-core/src/config.rs | head -18
# §15.3：SnapshotStore trait 五方法
grep -n 'fn save\|fn load_at\|fn load_latest\|fn gc_before\|fn keep_last' crates/harness-core/src/replay.rs
# 不建 crate 确认
grep -rn 'harness-replay' crates/ Cargo.toml | wc -l   # 必须为 0

# 四层测试：core 17 / persist 9 / server 3 / UI 20
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-core --lib replay              # 17 条（filter `replay`，含 replay::tests 13）
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-persist --test replay          # 9 条（含三项 §20 基准）
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-server --test e2e replay        # 2 条：branch_replay_diff_contract / replay_group_is_routed_and_refuses_foreign_tenants
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-server --test e2e snapshot      # 1 条：snapshot_consistency_contract

# §20：三项预算必须在 release 下量
cargo test --release -p harness-persist --test replay -- --nocapture

# §34 消费面
grep -c 'replay\(Start\|Status\|Diff\|Promote\)(' sdk/src/client.ts   # = 4
grep -oE '^  (session|event|tools|approval|health|config|checkpoint|update|intent|task|attribution|gate|replay)[a-zA-Z]*\(' sdk/src/client.ts | sort -u | wc -l   # = 24
grep -rn 'ReplayPanel\|replay-cols\|Codes.ReplayReadonly' ui/src | wc -l   # PR-F 前为 0
(cd sdk && npm run test)   # 25 条：replay (§34) 三条 + kind 表 27
(cd ui  && npm run test)   # 79 条：state 36 / useHarness 13 / components 30
```

M6 清账 PR-G（`intent/*` + `task/*` 收口 + 0.6.0）专用复核命令：

```bash
# §24.1：已注册 = 31（PR-G 时；只能数 route() 里的 dispatch 分支；正则须容纳 `task/state/set` 的两段斜杠；M7 A5 起 = 35，见下段）
sed -n '/^async fn route(/,/^}/p' crates/harness-server/src/handlers/mod.rs | grep -cE '^\s+"[a-z]+(/[a-z]+)+" => '
# 七路由均在（intent 四 + task 三）
grep -nE '"(intent|task)/' crates/harness-server/src/handlers/mod.rs
# §24.2：1008 只有一个产生点（intent/update 的 stale 检查）
grep -rn 'IntentVersionStale' crates --include=*.rs | grep -v tests/
# server 首次依赖 orchestration
grep -n 'harness-orchestration' crates/harness-server/Cargo.toml
# API 结算：SessionLog / append_with_parent 均零残留（必须为空）
grep -rn 'SessionLog\|append_with_parent' crates --include=*.rs
# 版本 bump：0.6.0（workspace + 各包）
grep -n 'version      = "0.6.0"' Cargo.toml
grep -n '"version": "0.6.0"' sdk/package.json ui/package.json desktop/package.json
ls desktop/src-tauri/Cargo.lock   # 已提交
grep -c 'name = "harness-' Cargo.lock   # 13个 workspace crate
grep -n 'version = "0.6.0"' Cargo.lock | head -1

# 测试：server e2e 两条 + SDK 四条
CARGO_TARGET_DIR=~/.cargo-target-shared cargo test -p harness-server --test e2e intent   # 2 条：intent_version_stale_is_1008_and_groups_are_routed / intent_task_groups_refuse_foreign_tenants
# §26：七个 wrapper 方法均在（intent 4 + task 3）
grep -cE '^  intent(Create|Get|List|Update)\(' sdk/src/client.ts   # = 4
grep -cE '^  task(List|Get|StateSet)\(' sdk/src/client.ts          # = 3
grep -oE '^  (session|event|tools|approval|health|config|checkpoint|update|intent|task|attribution|gate|replay)[a-zA-Z]*\(' sdk/src/client.ts | sort -u | wc -l   # PR-G 时 = 31（M7 A5 起 = 35）
(cd sdk && npm run typecheck && npm run build && npm run test)   # 29 条：intent/task surface 四条 + 前序 25
```

M7 A5（`update/*` RPC 组 + SDK + instrument）专用复核命令：

```bash
# §24.1 / §26：当前注册与 SDK 方法数均 = 35（M6 PR-G 的 31 + M7 A5 的 update 四方法）
sed -n '/^async fn route(/,/^}/p' crates/harness-server/src/handlers/mod.rs | grep -cE '^\s+"[a-z]+(/[a-z]+)+" => '   # = 35
grep -oE '^  (session|event|tools|approval|health|config|checkpoint|update|intent|task|attribution|gate|replay)[a-zA-Z]*\(' sdk/src/client.ts | sort -u | wc -l   # = 35
# §18：instrument 名 = 16（PR-B 的 12 + M7 A5 的 `harness.update.*` 4 条）
grep -oE '"harness\.[a-z_.]+"' crates/harness-telemetry/src/metrics.rs | sort -u | wc -l   # = 16
grep -c 'codes::UPDATE_UNAVAILABLE\|UPDATE_UNAVAILABLE' crates/harness-core/src/error.rs   # 1013 定义
grep -nE '"update/(check|apply|rollback|status)"' crates/harness-server/src/handlers/mod.rs   # 四条均已路由
# 测试：server e2e 红线一条 + telemetry 一条 + SDK update surface 三条
cargo test -p harness-server --test e2e update_group   # update_group_holds_the_zero_outbound_red_line
cargo test -p harness-telemetry -- --nocapture the_update_instruments_move_when_the_flow_runs
(cd sdk && npm run typecheck && npm run build && npm run test)   # 32 条：update method surface 三条 + 前序 29
```

M7 B4（`skill/*` RPC 组 + SDK + CLI + install 通道）专用复核命令：

```bash
# §24.1 / §26：当前注册与 SDK 方法数均 = 40（M7 A5 的 35 + M7 B4 的 skill 五方法）
sed -n '/^async fn route(/,/^}/p' crates/harness-server/src/handlers/mod.rs | grep -cE '^\s+"[a-z]+(/[a-z]+)+" => '   # = 40
grep -oE '^  (session|event|tools|approval|health|config|checkpoint|update|skill|intent|task|attribution|gate|replay)[a-zA-Z]*\(' sdk/src/client.ts | sort -u | wc -l   # = 40
# 五路由均在
grep -nE '"skill/(list|get|toggle|install|uninstall)"' crates/harness-server/src/handlers/mod.rs   # = 5
# §24.2：1014 / 1015 的唯一 wire 出口在 handler（tools/call 从不映射）
grep -rn 'SKILL_NOT_FOUND\|SKILL_DENIED' crates/harness-core/src/error.rs crates/harness-server/src/handlers/skill.rs
grep -c 'SkillNotFound\|SkillDenied' sdk/src/types.ts   # Codes + ApiErrorCode union 同步
# builder 把 fs 扫描 + store 播种进 registry 并 .with_skills
grep -n 'with_skills\|discover_with_config\|skill_store' crates/harness-server/src/lib.rs
# 测试：server e2e 一条（含 1014/1015）+ SDK skill surface 三条
cargo test -p harness-server --test e2e skill_group   # skill_group_installs_gets_toggles_and_uninstalls
(cd sdk && npm run typecheck && npm run build && npm run test)   # 35 条：skill method surface 三条 + 前序 32
```

M7 C1（`audit/*` wire RPC + SDK）专用复核命令：

```bash
# §24.1 / §26：当前注册与 SDK 方法数均 = 42（M7 B4 的 40 + M7 C1 的 audit 两方法）
sed -n '/^async fn route(/,/^}/p' crates/harness-server/src/handlers/mod.rs | grep -cE '^\s+"[a-z]+(/[a-z]+)+" => '   # = 42
grep -oE '^  (session|event|tools|approval|health|config|checkpoint|update|skill|audit|intent|task|attribution|gate|replay)[a-zA-Z]*\(' sdk/src/client.ts | sort -u | wc -l   # = 42
# 两条路由均在（读侧，audit-silent：除跨租 1003 外不入 audit_kind 表）
grep -nE '"audit/(list|verify)"' crates/harness-server/src/handlers/mod.rs   # = 2
# §18：读契约走 core trait，server 不命名 SQLite（AuditSink 写 / AuditReader 读分离）
grep -n 'fn audit_reader' crates/harness-core/src/persist.rs crates/harness-persist/src/sqlite.rs
grep -n 'impl AuditReader for AuditLog\|pub trait AuditReader' crates/harness-persist/src/audit.rs crates/harness-core/src/audit.rs
# 无新错误码、无新 event kind：audit 复用 1003，kind 仍 37
grep -c 'AuditRow\|AuditVerifyReport\|AuditReader' crates/harness-core/src/audit.rs   # 3 个新读类型/trait
cargo test -p harness-server --test e2e audit_group   # 两条：wire 一条 + memory available:false 一条
(cd sdk && npm run typecheck && npm run build && npm run test)   # 37 条：audit method surface 两条 + 前序 35
```

M7 C2（Web UI Skills 面板）专用复核命令：

```bash
# §11 消费面：skills 切片 + 5 方法接线 + Skills tab（右栏第 9 个标签），无新增 RPC/SDK/kind/schema
# RPC/SDK 数不变（仍 42），UI 只是既有 skill/* 方法的消费方
sed -n '/^async fn route(/,/^}/p' crates/harness-server/src/handlers/mod.rs | grep -cE '^\s+"[a-z]+(/[a-z]+)+" => '   # = 42（C2 不注册新路由）
grep -oE '^  (session|event|tools|approval|health|config|checkpoint|update|skill|audit|intent|task|attribution|gate|replay)[a-zA-Z]*\(' sdk/src/client.ts | sort -u | wc -l   # = 42
grep -n 'listSkills\|selectSkill\|toggleSkill\|installSkills\|uninstallSkills' ui/src/useHarness.ts | head -5   # 5 方法接线
grep -n 'SkillsState\|skill/set-list\|skill/toggle\|skillInvokedFromEvent\|MAX_SKILL_INVOKED' ui/src/state.ts   # 切片 + reducer + 流事件
grep -n 'SkillsPanel\|id: "skills"' ui/src/components.tsx ui/src/App.tsx   # 面板 + tab 装配
cd ui && npm run typecheck && npm run test   # 141 条：state 的 skills 切片十条 + components 的 SkillsPanel 五条 + useHarness 的 skill 四条
```

M7 C3（0.6.0 → 0.7.0 版本结算）专用复核命令：

```bash
# 纯版本结算：不改任何计数（RPC 42 / SDK 42 / kind 37 / SCHEMA_VERSION 14 均不变），只把 workspace/package 元数据与 lockfile 推到 0.7.0
grep -nE '^version\s+=' Cargo.toml | head -1   # = "0.7.0"（[workspace.package]）
grep -c 'version = "0.6.0"' Cargo.toml   # = 0（[workspace.dependencies] 的 12 个内部 path pin 已随 bump）
grep -A1 'name = "harness-core"' Cargo.lock | grep version   # = "0.7.0"（lockfile 一致）
grep -n '"version"' sdk/package.json ui/package.json desktop/package.json   # 均 0.7.0
grep -A1 'name = "harness-desktop"' desktop/src-tauri/Cargo.lock | grep version   # = "0.7.0"（独立 lock 单独刷新）
cargo +1.94 check --workspace --all-targets --locked   # 新 lockfile 必须 --locked 通过（十步门禁第 5 步）
```



---

*文档配套：知识库《deepseek-harness-原理与架构.md》为本设计的事实依据；核心结论——Rust 版 harness 用"强类型事件溯源内核 + trait 化能力边界 + wasm 插件"三者组合，是性能/安全/可扩展的最佳平衡；"同核不同壳 + 三层次接入"使其天然可为其他产品提供底层支持，wasm 插件机制让核心与插件都能 OTA 远程升级；v0.5 评审版补齐上下文管理、凭据/审批/认证、多 Agent 编排、会话恢复、多租户隔离五个系统缺口，并固化事件清单、schema 迁移、可观测性、测试策略与性能目标；v0.7–v0.9 细化 Agent Loop 状态机、工具流水线、RPC 协议、更新状态机、SDK 签名、scope 树、工具 schema、配置 schema 与插件 WIT 接口；v0.10 将 ADE 定为首个平台化落地产品（§31），v0.11–v0.14 完成差距①②③④（事件 DAG 字段、归因索引、门禁运行器、分支重放），v0.15 完成差距⑤（协议面收口：Intent/Task/Checkpoint 类型 + 6 类新事件 + 6 组 RPC + SDK 扩方法），v0.16 完成差距⑥（运行时细节收口：§15 checkpoint 分层与 SnapshotStore 契约 · §32 落盘与恢复 · §19 6 条契约测试 · §20 8 项量化目标 · §29 4 段新配置），v0.17 代码库边界收口（§35 独立仓库 + SDK 双通道 + 正文产品中立化），**ADE Phase 0–2 的 harness 侧全部就绪，协议 · 运行时 · 代码库边界三层闭合，可分别启动两侧实现。***

> **v0.22 尾注修正**：上句“v0.11–v0.14 完成差距①②③④”、“ADE Phase 0–2 全部就绪”指**设计稿定稿**，实现层并不成立：②③④ 对应的 `harness-attribution/gate/replay` 三 crate 与 §15.3 `SnapshotStore` 至今 `[spec]`，§24 只注册了 12/34 个方法，1008–1012 不可达。v0.18–v0.21 的实现进度（M1–M4 与 M5 0.5.0、M6 PR-1）已分别记在头部注记；v0.22 落地 M6 PR-2（`ScopeId::parse` 接信任边界 + SQLite 可见性下推）并新增 §36 作为唯一以代码为准的对账清单——**任何“已就绪”结论以 §36 为准，不以本尾注为准。**

> **v0.23 尾注修正**：上句的两处数字已过时——§24.1 已注册 **15/34**，错误码中 **1011 已可达**（1008 / 1009 / 1010 / 1012 仍不可达）。但“②③④ 三 crate 与 §15.3 `SnapshotStore` 仍 `[spec]`”继续成立：M6 PR-3 只做“兑现”（事件身份 + DAG 真值 + `checkpoint_wait`），未开工归因/门禁/重放。结论仍**以 §36 为准**。

> **v0.24 尾注修正（M6 清账收口）**：上句的“15/34、1008–1012 不可达、三 crate 仍 `[spec]`”全部过时——M6 清账 PR-D/E/F/G 已把 §32/§33/§34 以 **core + persist + tools 模块**（非新建 crate，见 §36.2 裁定）落地。现状：§24.1 已注册 **31/34**（仅 `update/*` 三方法仍 -32601，归 M7）；错误码 **1008–1012 全 `[code]`**（1012←PR-D、1009←PR-E、1010←PR-F、1008←PR-G、1011←PR-3）；kind **27**、`SCHEMA_VERSION` **12**、SDK **31**；`#[deprecated] SessionLog` 随 **0.6.0** 移除（PR-3 的 `EventDraft` 破坏性签名一并生效）。结论仍**以 §36 为准**。

> **v0.25 尾注修正（M7 双线收口 · 0.7.0）**：上句的“31/34、仅 `update/*` 三方法仍 -32601、kind 27、`SCHEMA_VERSION` 12、SDK 31”全部推进到 M7 终态——M7 以 A（OTA）/ B（Skills）双线 + C（收口）串行 12 个 PR 落地。现状：§24.1 已注册 **42**（+ A5 `update/{check,apply,rollback,status}` 四、+ B4 `skill/{list,get,toggle,install,uninstall}` 五、+ C1 `audit/{list,verify}` 两），`update/*` 不再 -32601；SDK **42 = 服务端 42**（三处同步不变量）；kind **37**（+ A2 plugin 二、+ A3/A4 update 四、+ B1 skill 四）；`SCHEMA_VERSION` **14**（V13 `update_manifests`、V14 `skills`）；workspace **14 crates**（新增 `harness-update`）；错误码可达 **1007–1015**（1013 `UPDATE_UNAVAILABLE`、1014 `SKILL_NOT_FOUND`、1015 `SKILL_DENIED`）。C1 的 `audit/*` 经新增 core `AuditReader` trait 读回链式哈希视图（server 不命名 SQLite，守 §18 红线），C2 的 Web UI Skills 面板为纯消费面（不增 RPC/SDK/kind/schema）。§36 内 M7 剩余 `[spec]` 已清零；workspace 随 C3 一次 bump **0.7.0**（tag `m7-complete`）。结论仍**以 §36 为准**。
