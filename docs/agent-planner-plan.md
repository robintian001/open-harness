# in-loop planner：agent 认知层第一块砖

> 状态：**Phase 1 已落地 + Phase 3 真实模型 A/B 通过**（`LlmConfig.planner_enabled`，默认关；loop 首步强制 tool-less 出计划 + mock 守卫测试；0 新 event kind / RPC / DDL，`SCHEMA_VERSION` 保持 14）。Phase 3 同 prompt 同 HEAD 背靠背 A/B：planner ON 使 total token **588,512 → 326,686（−44.5%）**、steps **16（撞满）→ 10（提前自收）**、报告质量不低于基线且更结构化（详见下方 Phase 3 结果）。**默认仍保持关闭**，转正需显式决策（影响全现网默认行为）。Phase 2/4 未开工。本文是设计稿快照，实现以 `crates/harness-core` 为准。

## 背景与立论依据（本轮实验已证）
- 末步强制收口（commit 4f935d0/5e53902）已证明：**结构强制**能救弱模型，软引导（system prompt / 给了工具）不能。
- A/B compaction 探针（同 prompt 同 HEAD）证伪了「compaction 是省 token 的快杠杆」：把 `context.window_tokens` 压到 8000，16 步只触发 **1 次**折叠（`compactions=1`，被「每回合只折一次」latch 卡死），且总 token 从 65.7 万**升到** 109.7 万。成本大头是**旧的大块工具结果被逐步回灌**（一次 `fs.read` 就 30 KB×N）。
- 结论：治「无界探查」应从**源头减少探查**（先规划要读哪几处），而非事后压缩。**planner 优先于 tool_result_prune**。

## 核心设计决策
1. **形态 = loop 层结构强制，不是「发工具指望模型自己用」**。依据：`task.create/transit` 工具早已注册进 ToolRegistry，真实模型 A/B 中从未调用。所以 planner 必须由引擎在固定步点强制触发。
2. **第一块砖只走「临态注入」路线**：规划指令与计划内容只进临时请求 `messages`（复刻 `FINAL_SYNTHESIS_DIRECTIVE` 纪律），**不进 history、不落事件** → **0 新 event kind / 0 新 RPC / 0 DDL，SCHEMA_VERSION 保持 14**。持久化/可观测的 plan（新 kind 或桥接 orchestration task）留到 Phase 4 论证后再议。
3. **config 开关，默认关**：新增 `LlmConfig.planner_enabled: bool`（serde default = false）。先只在 dogfooding 开启验证，跑通且证明有益后再议转正默认。与 `final_step_synthesis` 对称。
4. **注入点复用现有 seam**：`build_messages`（loop_engine.rs，已按 skill 摘要方式注入 system turn）与 HookPoint `AgentPreStep`/`AgentRequest`。优先用 `build_messages` 注入，保持「loop 是唯一生产者、可从事件流重放」的不变量。
5. **范围红线**：只碰 `harness-core/loop_engine.rs` + `harness-core/config.rs` + 文档；不碰 server/tools/orchestration 的 wire 面；不主动对照 ADE。

## Phase 1 — 最小「强制第一步出计划」（可测、可回退）✅ 已落地
- `config.rs`：`LlmConfig` 加 `planner_enabled: bool`（默认 false，仿 `default_final_step_synthesis`）+ `Default` 置 false + 三层叠加测试（默认关 / profile 开 / `--set` 覆盖）。
- `loop_engine.rs`：
  - 加常量 `PLANNER_DIRECTIVE`（要求模型在用工具前，先用固定小结构列出「打算查哪几处、每处为了回答什么、预计几步内收口」）。
  - `AgentLoop` 加 `pub planner_enabled: bool` 字段 + `with_planner_enabled()` builder；`new()` 读 `llm_cfg.planner_enabled`。
  - 在 `run_turn_recorded` step 循环：用一个 `plan_pending` 局部 latch（而非 `step_count == 1`，避免豁免步数导致死循环）精确识别计划步——**做法 A**：首个未撞收口的步走 tool-less + `PLANNER_DIRECTIVE`，计划文本以普通 `assistant/message@1` 落日志、后续步经 `derive_history` 自然看见（无需额外 plan_text 变量）；计划步不计入探查预算（撞 max 前 `step_count` 退一步）。
  - 关键不变量：directive 只进请求 messages，绝不 `rec.emit` 新 kind；末步收口逻辑（`final_step`）不受影响、仍在其上工作；`max_steps_per_turn == 1` 时计划步让位于收口步。
- 单测（`harness-core`，mock 适配器 `ObeyingPlanner`）：
  - `the_first_step_is_asked_for_a_plan_when_planner_enabled`：`planner_enabled=true`，断言首步 tool 列表为空且含 directive 关键词、回合未被计划文本提前终止、计划进入第 2 步请求。
  - `disabling_the_planner_leaves_step_one_unchanged`：默认关时首步行为与现状一致（tools 照开、无 directive、无额外步）。
- 配置分层测试：`llm_planner_enabled_defaults_off_and_layers`（默认关 / profile 开 / `--set` 覆盖）。

## Phase 2 — 计划对齐与偏差刹车（仅在 Phase 1 证伪「模型会照计划走」后做）
- 每 K 步（K 做成 `LlmConfig.planner_reconcile_every: u32`，默认 3）在 `build_messages` 注入一句「对照你的计划，还剩哪些未做、是否该停止探查开始综合」。
- 与 `agent/pre-step` hook 协作（不新造拦截点）：允许 hook 观测/改写计划相关上下文，保持 §22 钩子语义。
- 目标可测指标：**从「无界探查」收敛**——同一 review prompt，撞满步数的比例下降、`steps_to_first_final_text` 下降。

## Phase 3 — 真实模型 A/B 证伪（决定是否转正 / 止损）✅ 已通过

> 实测结果（2026-12-30，`.demo-real/ab_planner.sh`，同 prompt「review 整仓并给真实报告」、同 HEAD、默认 window、`max_steps_per_turn=16`，唯一变量 `--set llm.planner_enabled=false/true`，DeepSeek-V4-Flash 网关，背靠背各跑一次）：
>
> | 指标 | A planner OFF（基线） | B planner ON |
> |---|---|---|
> | turn | `Completed steps=16`（撞满预算，靠末步 reserve 兜底出正文） | `Completed steps=10`（提前自收，未撞上限） |
> | usage | `in=573874 out=14638 total=588512` | `in=315012 out=11674 total=326686` |
> | 报告体量 | 22.0 KB / 274 行 | 21.4 KB / 217 行 |
> | 结构度（分级/小节关键词命中） | 15 | 28 |
> | 报告质量（实读正文） | P0–P3 分级、有评分，实质 | P0-1/P0-2/P1 分级，且现场从 `.server-real.log` 取证证实「审计 fail-open」，不低于基线 |
>
> **planner 分支确实触发（铁证，无 reserve 那次的歧义）**：B 日志首步 `request/context@1 messages=1 tokens=16` → `assistant/message@1 finish=Stop tool_calls=0 text=## 执行计划 …` → `step/end@1 tool_calls=0`，即首步被强制 tool-less、模型只能出计划文本；第 2 步起恢复工具并「按第一批独立调用」做定向 read。该分支在 `planner_enabled && max>1` 下**结构性必然执行**（非依赖模型自觉），已由 `ObeyingPlanner` mock 测试另行锁死。
>
> **判定门三条全中**：steps 更少 ✓、token 不升（降 44.5%）✓、报告质量不低于基线 ✓ → 方向成立，进入「评估转正 / Phase 4」。**机理自洽**：先规划让模型直接做定向 read，而非 A 那样 16 步零散探查、历史平方级回灌。**诚实边界**：各仅跑一次，绝对数字随模型非确定性漂移；但方向由机制保证、delta 够大（撞满 vs 自收、in 近乎腰斩），一次对照已是强信号，若要坐实绝对值需补跑多次取中位。

原方案（保留）：
- 复用 `.demo-real/ab_compaction.sh` 风格，新增 `.demo-real/ab_planner.sh`：同 prompt、同 HEAD，唯一变量 = `--set llm.planner_enabled=true/false`，背靠背各跑，净化无关 HARNESS_* env 后再 `source .env.local`。
- 采集：`turn status/steps`、`usage in/out/compactions`、报告正文长度与是否「有结构（分节/优先级）」、是否仍 `fs.read` 30 KB 级倾倒。
- 判定门：
  - **成功**：steps 更少或持平、token 不升、报告质量不低于基线 → 写文档、评估 Phase 4。 **(实测命中)**
  - **失败/证伪**：token 反升或报告变差 → **保留 planner_enabled=false 为默认、如实记负结果、不开 Phase 4**（这正是「先想清楚、早止损」）。
- 次个验证场景：`workflow run --live examples/weekly-report.toml`（既有 dogfooding 靶子），看 planner 是否减少子 agent 的盲目度。

## Phase 4 — （条件触发）让 plan 可见/可持久
- 仅当 Phase 3 成功且产品需要「计划可见」时才做，届时再评估其成本，二选一并记 ADR：
  - **4a 桥接 orchestration**：把 plan 落成 `task.create` 序列（复用既有工具与 RPC，0 新 kind，但依赖模型/引擎主动调 task 工具——已知弱模型不主动用，需引擎代调）。
  - **4b 新增 event kind**（如 `agent/plan@1`）：最干净但**触碰三处同步不变量 + kind 计数 38→39 + SDK 镜像**，成本高，须按 §36 三档判定后单独立项。
- 本 plan **不含 Phase 4 实现**，只登记为后续决策点。

## 工具结果经济性（A/B 副产物，列为平行待办，非本 plan 主线）
- 真凶是过期大 tool dump 逐步回灌。后续做 **`tool_result_prune` 策略**（文档 §12 提过但 `CompactionPolicy` 现仅 `Off|Basic`，从未实现）：把超出 `keep_last` 的大 `tool` 结果折成 `content_ref`、只留指针。这是**新 Compaction 实现 + 可能给 `CompactionPolicy` 加变体**，属独立工作量，排在 planner 之后按需启动。

## 交付物与门禁（每 Phase 收尾必过）
- `cargo fmt --all --check`；`cargo clippy -p harness-core -p harness-cli --all-targets -- -D warnings`；`cargo test --workspace`（跑测试前 `env -u` 净化全部 HARNESS_* / OPENAI_*，并把 `HARNESS_LLM__PLANNER_ENABLED` 纳入 unset 列表，防 config 分层测试假红）。
- 不变量核查：SCHEMA_VERSION==14、event kind==38、RPC==42 全程不变（Phase 1-3）；CI product-neutral 门无命中。
- 文档：§29 `LlmConfig` 补 `planner_enabled` 说明；§12 加 planner 设计注（含 A/B 负结果，如实）；本文件作为仓库可见设计稿。
- 提交纪律：小步 commit，**默认不 push**，push 需显式授权。

## 开工顺序建议
1. Phase 1 已落做法 A（强制首步 tool-less 出计划）+ mock 测试绿 + 门禁绿 → commit。
2. 进 Phase 3 A/B 拿真实模型信号。
3. 依 Phase 3 判定门决定：进 Phase 2 打磨，或止损归档。

## 未决 / 需拍板
- **计划是否计入步数预算**：Phase 1 采「豁免」实现——计划步撞 max 前退一步，`max_steps_per_turn` 无需 +1（与收口步对称：收口末步不计探查、计划首步不计探查）。
- **做法 A vs B**：Phase 1 直接选 A（强制首步 tool-less），符合「结构强制才可靠」的既有教训；B（仅注入 directive、不强制 tool-less）作为若 A 观测到负作用时的轻量回退。
