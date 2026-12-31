# Agent 认知层：三次真实模型证伪、机制分析与战略转向

> 状态记录文档。本文只描述 Harness（open-harness 仓库）自身作为独立产品的 agent loop 认知层，
> 不对照任何其他产品。所有结论以仓库代码与真实模型运行态为准；凡引用「已完成」处均给出可复核证据。
>
> 相关代码：`crates/harness-core/src/loop_engine.rs`、`crates/harness-core/src/config.rs`、
> `crates/harness-orchestration/src/workflow.rs`、`crates/harness-orchestration/src/subagent.rs`、
> `crates/harness-context/src/compaction.rs`。
> 相关靶子：`examples/tech-health.toml`。

## 0. 一句话结论

我们在「让裸 ReAct loop 更聪明」这条线上，连续用真实模型做了三次 A/B（末步强制收口、强制
compaction、in-loop planner），**三次都在边界清楚的短任务上证伪了「净收益为正」的乐观预期**。
本文沉淀这三块证据、compose 空产出的确切机制、本轮据此做的两处地基改动，以及下一步应当「从加能力
转向加触发器」的判断。**没有第四次证伪的把握之前，认知层不再新增全局开关。**

---

## 1. 方法论：为什么用「使用驱动 + 真实模型 A/B」

- **能力驱动 → 使用驱动**：不再凭「听起来更聪明」就实现一个子系统，而是把每个认知层开关丢进
  真实端到端场景，用背靠背 A/B 以 token / 交付物为准判定它到底兑现没有。
- **唯一变量 + 隔离 store**：每次 A/B 只翻一个开关（如 `llm.planner_enabled`），两臂各自
  `--set session.db_path=<隔离库>`，跑完用 `session list` 精确求和 `tokens=in/out`。
- **诚实归因铁律**：真实模型跑一次「成功」不等于改动生效——必须确认目标分支**真的触发**
  （看 reserve 是否进、steps 是否顶到上限、compactions 计数），不能记模型自发收手的功劳。
  证据只认页脚 `compactions=` / usage in/total 与事件流，**不认 stdout 里 grep 关键字命中数**
  （报告正文会出现这些词）。
- **Mock 永远发现不了这类缺陷**：吞子 agent 真错误、空产出被当成功——都只在 `--live` 真实模型下
  暴露。任何判定必须走真实模型。

---

## 2. 三次证伪汇总

| 认知层开关 | 路径 | 结论 | 关键证据 |
|---|---|---|---|
| `final_step_synthesis`（末步强制收口，默认 true） | chat 主循环 | **方向成立**：缺的是 loop 层结构性收口而非模型下限 | 压到 5 步逼 reserve 必触发：Completed、无 1006、交出实质报告且自陈「受步数限制未读全」，token 70 万→8.7 万 |
| 触发/调低 compaction | chat 主循环 | **证伪**：触发已有 BasicCompaction ≠ 省 token | window 从 128K 压到 8000 后 compactions 仍=1，总 token 反从 ~65 万升到 ~110 万；`compacted` 是每回合单折 latch，且真正吃 token 的巨型 tool dump 折叠不到 |
| `planner_enabled`（首步强制 tool-less 出计划，默认 false） | chat 主循环 | **有效（限长程开放探查）** | 同 prompt 同 HEAD、max_steps=16、唯一变量翻 planner：ON 使 total token 588,512→326,686（−44.5%）、steps 16（撞满靠 reserve 兜底）→10（提前自收），报告质量不低于基线 |
| `planner_enabled` | 编排 workflow 子 agent | **证伪/负收益** | 见 §3 |

**规律（三次一致）**：这些「听起来更聪明」的开关，价值**严格条件相关**——只有真正无界/长程探查才
兑现；在预算紧、任务边界清楚的短任务上净收益为负。用**全局布尔钝开关**去开一个「只在特定信号下才
划算」的行为，期望必然是负的。这不是功能没用，是**触发机制缺失**。

---

## 3. planner 在编排路径上的 A/B（本文主要新证据）

- 靶子：`examples/tech-health.toml`，`collect`(pipeline 读 3 个清单文件) → `analyze`(barrier
  并行读 `skill.rs` 约 640 行 + grep `harness-core/src/` 的 unwrap/expect) → `compose`(综合)。
- 预算：`orchestration.max_steps_per_subagent_turn=8`；唯一变量 `llm.planner_enabled` off/on，
  背靠背各跑一次 `workflow run --live`。
- **刻意轻靶子**：曾把 analyze 指向 4133 行 `loop_engine.rs`，因每步全量回灌历史导致 token
  平方级放大（历史教训）；改用中等文件 + 窄搜索范围，目标不是把预算烧满，而是让两臂都在够用
  步数内交出实质报告，再比 planner on 是否省 token。

| | off（基线） | on（planner） | Δ |
|---|---|---|---|
| exit / 子 agent | 0 / 4 全 Completed | 0 / 4 全 Completed | 平 |
| 总 token | 522,076（in 462328 / out 59748） | 602,678（in 543700 / out 58978） | **+80,602（+15.4%）** |
| wall | 224s | 218s | ≈平 |
| 各子 agent events | 10 / 21 / 42 / 87 | 15 / 26 / 47 / 86 | 轻活各 +5（=多出一次 tool-less 规划往返） |
| compose 交付 | 817 字真报告 | **0 字（空）** | on 反而丢了终稿 |

---

## 4. compose 空产出：确切机制（事件层逐帧）

对 on 臂 compose 子会话 `ses_8af0ad98` 做零 token `session export --json` 逐帧还原：

| seq | kind | 内容 |
|---|---|---|
| 4–8 | step 1 | planner 强制 tool-less 规划 → `assistant/message@1` 正文 = 「计划：1. 不读取任何新文件… 3. 完成标准：输出 ≤200 字…」，`finish_reason=stop`，`tool_calls=0` |
| 9–13 | step 2 | 真正该作答的一步 → `assistant/message@1` 正文 = **`{"type":"empty"}`**，`finish_reason=stop`，`tool_calls=0` |
| 14 | turn/end | Completed |
| 15 | subagent/result | `status=completed`，`result_ref=session:ses_8af0ad98` |

机制：模型确实产出了内容（1366 output token），但**全花在了 step 1 的「计划」里**；到 step 2
它自认为已经说完，回了空 message。对 DeepSeek-V4-Flash 这类模型，**被强制先出的那份 tool-less
计划实际上充当了「唯一一次内容输出」**，追问一步它就空。

---

## 5. 关键定性：这是「忠实契约」不是「脆弱契约」——不许造假兜底

初判曾以为「回合产出=最后一条 assistant 消息」这个契约太脆会吞交付物。逐行核实后**推翻该初判**：

- `loop_engine.rs` 的终末步 `final_text = text;`（无 tool-call 的收口步）如实取模型该步正文。
  模型回空 → `final_text` 空 → turn 仍 Completed。这是**忠实**反映「模型这一回合啥也没答」，
  不是 bug。
- `subagent.rs` 的 Completed 分支把 `o.final_text` 连同 `content_ref=session:<id>` 一起带回——
  完整真相（含那段计划）仍在子会话事件流里可审计（本文 §4 正是靠它取证）。
- 若按初判做「把最后一条非空文本（=计划）兜底成 final_text」，等于**把计划冒充成报告**，会
  **主动污染度量**——恰恰是本轮要避免的事。这违背诚实归因原则。

**因此本层不做任何"填空正文"的改动。**

真正存在的、诚实且有价值的缺口是另一个：**「Completed 但正文为空」在上层与「Completed 且交付了
真东西」不可区分**。大 DAG 里 exit=0、phases 全 completed，却没有任何一处明确警告"这个 unit 啥
也没产出"——这才是会悄悄污染度量的地方。修法是**暴露它，不是编造内容**。

---

## 6. 本轮改动（两处，均低风险、0 新 event/RPC/DDL）

### 6.1 编排层：`RunReport.empty_units` 让静默空白可见

`crates/harness-orchestration/src/workflow.rs`：

- 在 fault-tolerant 的 `RunReport`（上一提交 M8-C 引入）上新增 `empty_units: Vec<String>`。
- `run_and_collect_report` 里从 outputs 派生：`!failed_units.contains(k) && v.trim().is_empty()`
  的键进 `empty_units`。即「runner 返回 `Ok` 但正文空/纯空白」的单元。
- 与 `failed_units` 语义**正交**：failed = 返回数据错误（其值是 error 文本）；empty = 成功返回
  却没内容。一个「计划后回空」的合成子 agent 正是后者。
- CLI `workflow run` 在 degraded units 之外单独打印 `empty-output units (completed but
  produced nothing)`（`~ <phase>/<unit>` 行）。

> `RunReport` 是纯内存、面向 CLI 的结构体，加字段不触碰事件 kind / RPC 清单 / DDL，
> SCHEMA_VERSION 保持 14、kind/RPC 计数不动。

### 6.2 loop 层：守卫测试锁死「不臆造成正文」

`crates/harness-core/src/loop_engine.rs` 新增 mock `BlanksAfterPlanning` + 测试
`a_blank_acting_step_after_a_plan_does_not_fabricate_output`：

- 该 mock 在 `[planning step]` 请求上回一段计划，在后续作答步只回 `Done`（空正文、无 tool）。
- 断言：`status == Completed` 且 **`final_text` 为空**（绝不把计划洗成终稿），同时计划本身
  仍以 `assistant/message@1` 留在事件流里（可审计）。
- 作用：把 §5 的定性固化成回归防线——将来若有人想"用兜底填满空终稿"，此测试会失败，逼他先
  说清为何要拿计划冒充答案。

### 6.3 测试

- `crates/harness-orchestration/tests/workflow.rs`：新增 `BlankRunner` +
  `completed_but_blank_unit_is_reported_as_empty_not_failed`，覆盖空串与纯空白两种，验证
  `failed_units` 为空、`empty_units` 命中两者、真产出兄弟不被误报、DAG 仍整体完成。
- 门禁：`cargo fmt --all --check` / `cargo clippy --workspace --all-targets -- -D warnings` /
  `cargo test`（core 269、workflow 26）全绿（净化 `HARNESS_*` env 后跑）。

---

## 7. 对默认值与 roadmap 的直接影响

- **`planner_enabled` 必须保持默认 false**（chat 路径也仅建议在长程开放探查任务临时开）。
  转开的前提有二：① 任务确有探查松弛度可收敛；② §4 的「planner 抢占作答位→合成步空转」机制
  问题已被解决。当前两条都不满足，**不得设全局默认**。
- **`final_step_synthesis` 维持默认 true**：它在 chat 主循环方向成立（结构性收口优于报 1006）。
  代价是每回合少一步探查（N→N-1 探索 + 1 收口）。
- 这三块证据都不支持「再建第四块认知层能力」。

---

## 8. 战略转向：从「加能力」到「加触发器」

以成熟 agent 的实际运行机制为参照，认知层下一步的正确形状是**由运行时信号门控的 opportunistic
行为**，而不是无条件插一道新动作：

1. **规划**：只在「感知到复杂度」时外化计划（多步/多文件/开放目标），简单任务直接做。→ 需要
   先有便宜的**运行时信号**：任务是否开放、在途步数是否逼近预算、是否多文件协同。**先有证据
   再挂动作**，而不是先挂动作再找证据。
2. **上下文经济（真正省 token 的杠杆）**：不是事前规划、也不是历史折叠，而是**工具结果生命周期
   管理**——把过期的巨型 read/grep 输出折成 content-ref、只保留最近原文。§2 已证伪「调已有
   compaction」这条路；`CompactionPolicy` 现仅 `Off | Basic`，`tool_result_prune` 从未实现。
   这是比 planner 更治本的方向（需要新写一个 Compaction 实现并给枚举加变体，非纯接线）。
3. **自我验证**：在我这是「我选择去调的一个工具」，不是一种模式。Harness 已有门禁运行器与测试
   执行路径（`harness-sandbox::Sandbox` / §33 GateRunner），补「自我验证」缺口最省事的办法是
   让 agent 在工具面上**看见并倾向调用**它（提示/默认策略层面），而非造一套新验证框架。
4. **收口**：靠「判断做完了就停」的显式完成判据优于「末步撞墙强出正文」的硬兜底。

---

## 9. 度量纪律（供后续 A/B 复用，避免假证伪/被平方级烧穿）

- **靶子难度要贴合开关前提**：测省 token 类开关，任务必须真有可省的浪费（否则测的是纯开销，
  本轮编排 planner 即栽在这）。
- **预算要贴合**：`max_steps_per_subagent_turn=6` 对读大文件太小→两臂都 1006 无交付物；提到
  8 并用轻靶子才有干净 A/B。
- **轻靶子控平方级**：真实模型每步全量回灌历史，大文件会让 token 平方级暴涨，烧钱又噪声大。
- **成本先报后跑**：动真实模型前先估 token 区间并确认；用隔离 `db_path` 精确归账。
- **取证优先零成本**：定性用 `session export --json` 读子会话事件流即可（本轮 §4 就是），不必
  为复核再烧一次模型。

---

## 10. 未决 / 待办

- **planner 抢占作答位的根因缓解**（若要长期保留 planner 于长程场景）：需区分「plan 文本」与
  「answer 文本」的角色，避免模型把 plan 当唯一输出。属独立设计，未开工。
- **tool-result prune**（§8.2 真杠杆）：是否作为下一块砖，建议由一个真实用例的 token 痛点驱动，
  而非直接开工。
- **empty_units 的消费方**：目前 CLI 打印；UI/SDK 侧尚未接入该信号（本次刻意不扩协议面）。
