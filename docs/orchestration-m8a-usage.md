# M8-A 编排能力使用体感

面向 Phase 1–4 落地之后，站在"要拿这套 API 写业务 agent"的开发者视角，记录接入 `agent.spawn` / `task.create` / `task.transit` 和 workflow DAG 的真实体验。所有引用都能在仓库里点进去看到实现或测试。

## 场景回顾

`examples/weekly-report.toml` 定义的三阶段 DAG（`collect → [分析 ‖ 安全] → compose`）在真实模型（`.env.local` 里 `HARNESS_LLM_PROVIDER=openai` + 网关 `DeepSeek-V4-Flash`）下跑 `harness-cli workflow run --live examples/weekly-report.toml`：

- 父 session 6 条 `workflow/phase@1` 事件，三个 phase 的 `Start` / `End` 按拓扑序排列，`analyze` 的两个 unit 通过 `PhaseKind::Barrier` 并发。
- 4 个 child session（每 unit 一个），每个 child 走完 10 条事件：`subagent/spawn@1 → user/message@1 → turn/start@1 → step/start@1 → request/context@1 → request/header@1 → assistant/message@1 → step/end@1 → turn/end@1 → subagent/result@1`，且 `turn/end=Completed`、`subagent/result=Completed`。每个子 agent 都产出了真实的中文正文（见 fixture 的 `assistant/message@1`）。
- 整轮端到端 ≈ 27 s（4 次真实 LLM 往返），一次跑通、无 retry、无 manual patch。
- 完整 JSONL 事件流（真实模型采集）位于 [`examples/fixtures/weekly-report-parent.jsonl`](../examples/fixtures/weekly-report-parent.jsonl) 与 [`examples/fixtures/weekly-report-child-collect.jsonl`](../examples/fixtures/weekly-report-child-collect.jsonl)。

> 注：`orchestration_stack` 已与 `chat` 一样按 `cfg.llm.provider` 分支——`openai` 走 `build_adapter`，`mock` 走 8 段脚本。所以 `--live` 现在既能在无密钥时用 mock 演示，也能在 source 了 `.env.local` 后直连真实后端。

一次跑通、无 retry、无 manual patch。这本身是这套编排链最有力的信号。

## 好用的部分

**1. 事件溯源不变，能力叠加"零成本"**

M8-A 引入了三个新工具 + 一个 `SubAgentPhaseRunner`，但 42 RPC / 37 event kind / `SCHEMA_VERSION`（`MIGRATIONS.len()` 动态）三个不变量一条没改——`workflow/phase@1` / `subagent/spawn@1` / `subagent/result@1` / `task/state@1` / `tool/call@1` 早就存在。这意味着任何已经在做事件回放的 host（`session export` / `replay` / snapshot）不需要跟进。

（后续 M8-B 的 pipeline relay 落盘打破了「0 新 kind」这一条，但只加**一个** `workflow/unit-output@1`，且不动 DDL：`events.kind` 是自由文本列，`SCHEMA_VERSION` 仍是 14、RPC 仍 42；§17.4 迁移表按 `EventPayload::KINDS` 派生，新 kind 自动获得 `pending:None` 的行。旧 host 仍能读该日志——未识别的 kind 不致命。kind 计数 37 → 38。）

写代码时的具体感受：Phase 1 的 `SpawnAgentTool` 从头到尾只有 ~50 行胶水，`#[async_trait] impl Tool for ...` 直接把 `SubAgentCoordinator::spawn` 的结果 `ToolOutput::text` 出来，不用设计 wire format、不用加 handler。

**2. `Tool` trait 是"薄适配器"的最佳抽象**

`SpawnAgentTool` / `TaskCreateTool` / `TaskTransitTool` 每个都只需要实现 `schema()` 和 `run(&ToolContext, serde_json::Value) -> ToolResult` 两个方法，剩下的 schema 校验、审批、sandbox 都由 §23 pipeline 处理。这让"编排层的能力"和"agent loop 的能力"解耦得非常干净——编排里想加一个新工具，只需要在 `tools.rs` 里多写一个 `impl Tool`，`register_orchestration_tools_*` 里 push 一行即可。

**3. `SharedRegistry` + 装配点模式让 server/CLI 各写各的**

Phase 1 里定下的 `register_orchestration_tools(reg, coordinator, cancel)` 让 server 的 `ServerBuilder::build()` 和 CLI 的 `orchestration_stack()` 各自决定何时把工具塞进 registry，不需要 `OrchestrationBackend` trait。这个"注册函数就是装配语言"的做法在 Phase 2 加 resolver 时也没有变形——只多一个 `Option<Arc<dyn SessionOrchestratorResolver>>` 参数。

**4. `Weak<ServerState>` 打破所有权环**

Server 里 tool registry 被 `ServerState` 持有，但 tool 又需要访问 `ServerState.orchestrators`。用 `Weak` + 延迟 upgrade 是教科书式的解，写起来只花了 15 行，运行时行为干净（`state dropped` 直接返回 `OrchestrationError::Other`，见 `ServerOrchestratorResolver::resolve`）。这一点值得抄进其他"host state 需要被 tool 反向访问"的场景。

**5. `SubAgentPhaseRunner::run_unit` 里的 prompt 前缀 `[{phase}] {unit}`**

这个细节在 fixture 的 `user/message@1` 里能看到：`"[collect] git-log-summary"`。一个 phase 内多个 unit 并发时，从事件流一眼可以看出这条 child 属于哪个 phase——比 `unit_id → phase_id` 的 join 表简单多了。子 agent 自己也拿到 phase 上下文，如果将来要做 "你是 analyze 阶段的 security-scan 子任务" 类 prompt，前缀已经在。

## 卡了的地方

**1. `GateCheck` 的 host 责任边界要写文档**

`Workflow::run_with_gate_check` 只接受 `Arc<dyn Fn(from, to, level) -> bool>`，不做 phase→task 映射。这在 CLI 场景够用（Phase 3 集成测试直接闭包 return true / false），但真实业务里 phase→task 是 1:N 甚至 M:N 的，caller 得自己想清楚映射表——`ServerState::orchestrator` 是 per-session 的，没有 phase-level 存储。如果 Phase 5 要往 server 端接这条路径，`WorkflowPhaseTaskBinding` 这种一等公民的 spec 结构大概要提上来。

> M8-B 补充：既然 `edge_gates` 现在能被 `WorkflowSpecFile::to_spec()` 解析出来，就必须避免“解析了却不执行”的静默失效。离线 `workflow run` 走的是无账本的 `run_and_collect`，所以 CLI 现在会在 spec 带 `[[edges]] gate` 时显式打印一行“scheduling-only”提示；而真正持有 §33 账本的宿主改用下文 item 7 新增的 `run_and_collect_with_gate`，即可一次拿到门禁拦截 + 阶段间 relay。

**2. `ToolContext.session_id: Option<SessionId>` 的 None 语义**

Phase 2 加了个 Option 字段：loop 的 tool dispatch 走 `Some(sid)`，`invoke()` 走 `None`。这在 `task.create` / `task.transit` 上表现为"裸 `invoke` 直接 tool error"（见 `tests/tools.rs::task_tools_refuse_without_a_bound_session`）。这个设计对，但一开始没写文档，读代码时要靠 §23 pipeline 的 `invoke_in` 定义才能确认。建议下一次 touch `ToolContext` 时把这个"None 表示无 host 上下文（例如 plugin 直调 / 单测）"写进字段注释。

**3. `WorkflowSpec` 的 TOML 反序列化路径原先只在 CLI 里（已由 M8-B 收进库）**

M8-A 当时：`crates/harness-cli/src/main.rs::workflow_cmd` 里的 `WfFile` / `PhaseFile` 是 CLI 独有的私有 DTO，`harness-orchestration::WorkflowSpec` 本身没有 serde derive，于是：

- server 想接收 workflow spec 提交得再写一份 DTO；
- `edge_gates`（Phase 3 新加的 `HashMap<(String, String), GateLevel>`）CLI 完全没解析（tuple key 在 TOML/JSON 里没法直接表达）。

这条现在补上了，仍是非破坏性（0 新 RPC / 0 新 event kind / SCHEMA_VERSION 不变，`harness-orchestration` 也没新增依赖）：

- **DTO 进库**：新增公开的 `WorkflowSpecFile` / `PhaseDef` / `EdgeDef`（带 `Serialize`/`Deserialize`），`PhaseKind` 顺带加了 serde derive（`rename_all = "lowercase"` + `Default = Pipeline`）。CLI 只负责用 figment 把 TOML 反序列化进 `WorkflowSpecFile`，再交给库里的 `WorkflowSpecFile::to_spec()`。
- **edge_gates 的落盘表示**：内部仍是 `HashMap<(String,String), GateLevel>`，但线上形式把每条带门禁的依赖写成独立的 `[[edges]] { from, to, gate = "l3" }`；`gate` 省略即普通调度依赖。`to_spec()` 会把 `depends_on` 推出的无门禁边与 `[[edges]]` **去重合并**，同名的两条只留一条并挂上门禁（有单测 `spec_file_maps_phases_edges_and_gates_to_spec` 固定该契约）。
- **解析期即校验**：`to_spec()` 在建 spec 时就拒绝引用未知 phase 的边、并跑一次 `waves()` 提前暴露环（`spec_file_rejects_edge_to_unknown_phase` / `spec_file_detects_cycle_before_running`），不再等到跑起来才炸。
- **仍待后续**：真要变成 server-side resource（`workflow/create` / `workflow/run` RPC），DTO 已就位，只差加 RPC route + handler（会动 SCHEMA_VERSION，属 M8 平台化范畴，本轮刻意不吞）。

**4. `SubAgentCoordinator` 深度限制在 CLI --live 上不好演示**

`OrchestrationConfig::max_subagent_depth = 2`，CLI 的 orchestration_stack 用了默认；如果 workflow 有嵌套 phase→subagent→subagent 场景，第二个 subagent 会被拒绝。这不是编排工具本身的问题，但演示脚本要绕开——`weekly-report.toml` 特意用了扁平三阶段。

**5. Echo vs Live 的语义差异是隐性的**

`workflow run`（不带 --live）默认走 `EchoRunner`，跑完 4 个 phase unit 但一个 child session 都不建。用户不加 --live 又指望看到 subagent 事件流会困惑。当前 CLI 输出 `session id:` 且没有 child 列表，勉强能提示；后续可以考虑：如果 spec 有 `[[phases]] kind = "barrier"`，echo 模式在结尾额外打印一行 "hint: rerun with --live to fan out real sub-agents"。

**6. 真实模型下，`SubAgentPhaseRunner` 的 unit 提示词必须可收敛（已跟进修复）**

第一次接真实 `DeepSeek-V4-Flash` 跑 `--live` 直接 `error: subagent … failed:` 且 `final_text` 为空。导出 child session 才看到真因：`turn/end@1` 的 `error.code=1006 / step budget (8) exhausted`——原来的 unit 是 `git-log-summary` 这种标签，模型拿到后开始自主 `fs.list` / `fs.read` 探索仓库，8 步内根本收敛不了（而且默认没开 bash，压根看不到 git log）。这两点随后都做了修复：

- **step 预算可配**：`OrchestrationConfig` 新增 `max_steps_per_subagent_turn`（默认仍为 8，与 `AgentLoop::new` 一致，所以行为不变），CLI 的 `orchestration_stack` 通过 `.with_max_steps(cfg.orchestration.max_steps_per_subagent_turn)` 把它接到编排专用引擎上。因为 server 的 engine 同时服务普通 `session/send`，这里刻意只在 CLI 的编排栈生效、不动 server 共享引擎，避免误伤对话预算。验证：`--set orchestration.max_steps_per_subagent_turn=0 workflow run --live` 会让每个 child 第一步即 `1006`（且因在调 LLM 前就中断，不消耗真实往返）。`weekly-report.toml` 的 unit 也已改写成自洽、可直接作答的指令，默认预算下 4 个 child 全部 `Completed`（≈ 24 s）。
- **失败错误透传**：`subagent.rs` 的 `TurnStatus::Error` 分支不再填空的 `o.final_text`，而是优先取 `o.error`（`turn/end@1` 携带的 `ErrorInfo`）格式化成 `error {code}: {message}[, retryable]`，有残留正文时再附 `(partial output: …)`。因为下游 `tools::render_result` 和 `workflow::SubAgentPhaseRunner::run_unit` 都是 `subagent {id} failed: {output}` 一处格式化，这一改动让两条路径同时受益，无需改签名。验证：上面 `budget=0` 的 CLI 失败输出现在是 `error: config error: subagent agent_… failed: error 1006: step budget (0) exhausted`（此前是空串），并有单测 `subagent.rs::failed_child_turn_surfaces_the_real_error_in_output` 固定该契约。这类"错误在跨 session 边界被吞掉"的坑，靠 mock 永远发现不了，是真实模型跑出来的价值。

**7. 阶段间只传"调度依赖"，不传"上游 unit 的输出"（已由 M8-B pipeline relay 补齐）**

M8-A 当时的现状：compose 子 agent 会老实回答"我没有前面几轮输出的上下文……直接照抄会变成编造"——这对旧行为是对的，因为 `Workflow::run` 的 DAG edge 只决定 phase 先后（拓扑 + barrier 汇合），`SubAgentPhaseRunner` 给每个 unit 的 prompt 只有 `[{phase}] {unit字符串}`，不含上游 child 的实际产出。`PhaseRunner` trait 签名（只给两个字符串、返回 `()`）也拿不到、传不出产出。

这条缺口在随后的 **M8-B pipeline relay** 里按数据流契约补上了：

- **trait 非破坏性扩展**：`PhaseRunner` 保留必需方法 `run_unit`，新增带默认实现的 `run_unit_with_context(phase, unit, &UnitContext) -> Result<String, String>`；默认实现委托回 `run_unit` 并返回空串。于是 CLI 的 `EchoRunner`、测试的 `Recorder` 一行都不用改（遵循仓库既有的"公共 trait 用默认方法注入上下文"决策）。只有 `SubAgentPhaseRunner` 覆写了它：把上游产出读进来、把子 agent 正文回传。
- **只读、按祖先注入**：`UnitContext { upstream: &BTreeMap<String,String> }` 只暴露该 phase **传递祖先**（`WorkflowSpec::ancestors` 沿 edges 反向可达）的 unit 产出，key 为 `"{phase}/{unit}"`。并行的、无依赖的 sibling 一律看不到，分支天然隔离。
- **零新事件**：上游文本被拼进下游子 agent 的 prompt（`# 上游阶段产出` 标题下），于是 child 自己的 `user/message@1` 就成了数据流的权威留痕——不加 event kind、不动 SCHEMA_VERSION。证据见 [`examples/fixtures/weekly-report-child-compose.jsonl`](../examples/fixtures/weekly-report-child-compose.jsonl)（真实 DeepSeek-V4-Flash：compose child 2201 字符的 prompt 里含 `上游阶段产出` 且引用了 collect 的正文）。
- **回传给 caller**：新增 `Workflow::run_and_collect` 返回 `Vec<String>` 完成序 + `BTreeMap<String,String>` 全部 unit 产出，`run` 变为它的薄封装（行为不变）。CLI `workflow run --live` 结尾会打印这段 relayed outputs。
- **门禁 + relay 合体**：`run_with_gate_check`（只要完成序）与 `run_and_collect`（只要 relay）此前各有自己的 wave 循环、只能二选一。抽出单一引擎 `Workflow::run_graph(…, gate_check: Option<GateCheck>)` 后两者都变薄封装（顺带消掉重复的拓扑循环），并新增 `run_and_collect_with_gate` 一次拿到「完成序 + 全部 relay 产出 + 门禁拦截」。单测 `gated_and_relayed_run_composes_both` / `gated_and_relayed_run_blocks_before_downstream_when_gate_fails` 固定：门禁通过时下游照常收到上游 relay，门禁不过时在派发下游 unit 之前就以 `GATE_UNMET` 返回（仍 0 新事件、既有方法签名不变）。
- **提示预算（prompt 有界）**：`build_prompt` 对每条上游产出限长 `MAX_RELAY_CHARS_PER_UNIT`（1200 字符）、整段 `# 上游阶段产出` 限总 `MAX_RELAY_TOTAL_CHARS`（6000），超限条目按 BTreeMap 序丢弃并留「另有 N 个上游产出…被省略」标记；截断按 char 边界（CJK 不劈码点）。关键是**只截下游 prompt、不动 `outputs` 存储**——宿主读回采集图仍见全文（一个并行 barrier 的宽 fan-in 不会把下游子 agent 的 context 撑爆）。单测 `subagent_phase_runner_bounds_upstream_in_child_prompt` 固定：长上游在采集图保留 `TAILCUT`，但子 agent prompt 只剩 `HEAD-…` 且更短。

实测（默认预算，真实模型）：`collect → [分析 ‖ 安全] barrier → compose` 四个 child 全 `Completed`，compose 正文真正综合了 collect 的主题清单与 analyze 的风险点（"依赖升级已完成兼容性验证、安全补丁已覆盖，但…存在回归与多版本并存"），不再出现"我没有上下文"。单测覆盖：`downstream_phase_receives_upstream_outputs` / `relay_only_flows_to_transitive_ancestors_not_parallel_siblings` / `barrier_upstream_units_all_reach_the_dependent_phase` / `subagent_phase_runner_embeds_upstream_in_child_prompt`。

## 结论

- 编排三件套（SubAgent / Orchestrator / Workflow）到 tool 层的粘合走通了，四个 Phase 严格按计划收口，无临时 hack、无 breaking schema 变更。
- 最有价值的一步是 Phase 1 里把 `harness-tools` 从 dev-dep 提升成 prod-dep 并让 `harness-orchestration::tools` 直接实现 `harness_tools::Tool`——这个依赖方向（orchestration → tools → core）从架构上就没错，只是以前没打通。
- Phase 3 的 `SubAgentPhaseRunner` 让 workflow 从"能演示"升级到"能干活"；Phase 4 端到端跑通"代码仓库周报"的场景（真实模型下整条 child turn 走的是 `AgentLoop::run_turn_with`）证明这个 runner 的抽象选得对。
- 真实模型跑出来的三个真问题（子 agent 失败吞错误、step 预算写死、阶段间不传上游产出）已全部修复：错误透传、`max_steps_per_subagent_turn` 配置化、M8-B pipeline relay（`UnitContext` + `run_unit_with_context` + `run_and_collect`），都是非破坏性扩展（0 新 RPC / 0 新 event kind / SCHEMA_VERSION 不变），且都配了单测 + 真实模型端到端复现。
- 下一步自然延伸：把 workflow spec 变成一等公民的 server resource（`workflow/create` / `workflow/run` RPC）、把 relay 的 `outputs` 也落成事件（如 `workflow/unit-output@1`）以便跨进程 replay、补 §33 gate 到 workflow 的默认 phase→task 映射层——但那些超出 M8-A/M8-B 当前范围。
