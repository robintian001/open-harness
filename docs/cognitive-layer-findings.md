# Agent 认知层：四次真实模型证伪、四证伪定律与战略转向

> 状态记录文档。本文只描述 Harness（open-harness 仓库）自身作为独立产品的 agent loop 认知层，
> 不对照任何其他产品。所有结论以仓库代码与真实模型运行态为准；凡引用「已完成」处均给出可复核证据。
>
> 相关代码：`crates/harness-core/src/loop_engine.rs`、`crates/harness-core/src/config.rs`、
> `crates/harness-orchestration/src/workflow.rs`、`crates/harness-orchestration/src/subagent.rs`、
> `crates/harness-context/src/compaction.rs`。
> 相关靶子：`examples/tech-health.toml`。

## 0. 一句话结论

> **北极星（第一优先级）**：我们折腾 harness 的初衷是**让 agent 更好、更准、更聪明地把事做成**。
> **token 经济只是次要约束，不是目标**——评判一个改动的成败，主看任务成功率 / 事实准确性 /
> 编造率 / 鲁棒性 / 可验证性。下述「四证伪定律」是「**别为了省 token 去做隔离环境下才成立的无用功**」
> 的告诫，**不是「以省 token 为纲」**；一个机制即使不省 token（甚至多花），只要能提升agent 的
> 准确/完整/能力上限，就是值得做的方向。

我们在「让裸 ReAct loop 更聪明」这条线上，连续用真实模型做了四次 A/B（末步强制收口、强制
compaction、in-loop planner、tool-result prune）。**若以「净省 token」为唯一标尺，四次都没拿到净收益**；
但按北极星换回质量标尺重审（见 §8/§10），其中不少是**能力/可靠性增益被错记成了负账**。第四次（prune）
机制真生效（每请求上下文 −40%、不再撞 50K），只是被错放到了「省 token」的考卷上。由此升华出
**四证伪定律**——见 §8。核心是：**harness 能给的是护栏与能力上限的扩展，不是替模型变聪明；
开关的净收益取决于模型轨迹与任务靶子，不由开关本身决定。** 本文沉淀这四块证据、compose 空产出的
确切机制、本轮的地基与 prune 改动，以及「从加能力转向加触发器、且必先有真实用例痛点驱动」的判断。
**以后新增认知层改动：先问「它让 agent 做事更准/更完整/更可验证吗」，再拿真实用例 A/B（以质量
为首要指标、token 为约束）验证；不以省 token 作为立项理由。**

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

## 2. 四次证伪汇总

| 认知层开关 | 路径 | 结论 | 关键证据 |
|---|---|---|---|
| `final_step_synthesis`（末步强制收口，默认 true） | chat 主循环 | **方向成立**：缺的是 loop 层结构性收口而非模型下限 | 压到 5 步逼 reserve 必触发：Completed、无 1006、交出实质报告且自陈「受步数限制未读全」，token 70 万→8.7 万 |
| 触发/调低 compaction | chat 主循环 | **证伪**：触发已有 BasicCompaction ≠ 省 token | window 从 128K 压到 8000 后 compactions 仍=1，总 token 反从 ~65 万升到 ~110 万；`compacted` 是每回合单折 latch，且真正吃 token 的巨型 tool dump 折叠不到 |
| `planner_enabled`（首步强制 tool-less 出计划，默认 false） | chat 主循环 | **有效（限长程开放探查）** | 同 prompt 同 HEAD、max_steps=16、唯一变量翻 planner：ON 使 total token 588,512→326,686（−44.5%）、steps 16（撞满靠 reserve 兜底）→10（提前自收），报告质量不低于基线 |
| `planner_enabled` | 编排 workflow 子 agent | **证伪/负收益** | 见 §3 |
| `context.compaction=tool_result_prune`（旧 tool 块折成摘要 + `refit_each_step` 每回合多折，默认 off） | chat 主循环 | **token 轴未兑现、质量/能力轴为正**：定位「窗口保鲜」非「净省 token」（见 §7.1） | baseline 443K → prune 三轮 400K/457K/811K（同配置两跑差近一倍）；每请求上下文从单调撞 50K 变为有界 6–22K、avg −40%（能力外扩=正），但工具往返 11→21/24（agent 自适应重读），固定开销×更多请求吞掉省的量 |

**规律（四次一致 → 四证伪定律）**：这些「听起来更聪明/更省 token」的开关，价值**严格条件相关**：
一是只有真正无界/长程探查才可能兑现，预算紧、边界清楚的短任务上净收益常为负；二是更关键——**即使
在隔离/反事实环境测出真收益，接进一个会自适应的 agent，收益也会被它的行为（多往返、重读）抵消**。
第四条（prune）证明该定律不限于「短任务」：长任务 + 机制真生效，照样翻不了正。本质是**用全局布尔
钝开关去开一个只在特定信号下才划算的行为**，且**低估了 agent 的适应响应**。这不是功能没用，是
**触发机制缺失 + 隔离假设失真**。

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
- 这四块证据不支持的是「为了省 token 再建认知层开关」，**不是**「不能再建能力」——第四块砖
  （prune）本身即反例：它以「防崩、撑更长工具回合」立项是成立的，只是不该拿省 token 考它。

### 7.1 旧账在新标尺（北极星=质量优先）下的清算

前几轮我错用「净省 token」当 pass/fail，把若干**能力/可靠性增益记成了负账**。换回质量标尺重审：

| 机制 | 旧账（token 轴） | 新账（质量/能力轴） | 处置 |
|---|---|---|---|
| `final_step_synthesis` | 通过 | **通过（更完整交卷）** | 维持默认 true |
| DAG 容错 / `empty_units` | 未计入 | **通过（鲁棒性 + 可验证性，防静默空白交付）** | 保留 |
| `tool_result_prune` | 「证伪：净省未达」 | **重判：能力上限外扩**——每请求上下文 −40%、不再撞 50K，让长/密工具回合不 over-budget 崩 | 保留为 **opt-in 窗口保鲜机制**，默认仍 Basic；净省 token 另立课题 |
| `planner`（chat 长程） | 「证伪/负收益」被埋 | **候选转正**：长程开放探查下报告更结构化、质量不低于基线、且顺带 −44.5% token | **默认仍 false**，但把「长程/开放探查」列为推荐开启场景；先解 §4 抢作答位根因 |
| `planner`（编排短任务） | 证伪 | **仍为负**：预算紧、边界清楚时无松弛可收敛，纯增往返且拖空 compose | 保持 false，不开 |

**净结论**：清账后不是「四个开关都白做」，而是「三个真增益（收口/容错+可见/prune 撑窗口）+ 一个条件性候选（planner 待解根因后长程转正）+ 一个确认为负（编排短任务 planner）」。真正没兑现的只是「省 token」这一个维度，而它本就不该当纲。

### 7.2 §7.1 两条后续动作的实现与真实模型 A/B（本轮新证据）

承 §7.1 里「先解 §4 抢作答位根因」与 §8.3「自我验证前置」两条待办，已各自落地为默认 off 的改动并跑真实模型 A/B（DeepSeek-V4-Flash，背靠背、隔离 store、唯一变量）。

**A（planner 抢作答位根因）** — 靶 `examples/tech-health.toml`，唯一变量 `planner_enabled`：

| | off（基线） | on（planner） |
|---|---|---|
| compose 终稿 | 787 字 | **633 字（不再是旧账 §4 的 0 字空）** |
| empty units | 无 | 无 |
| tokens | 378,480 | 406,662（+7.4%） |

- **诚实边界（关键）**：这一跑 on 臂 compose **本就没走空**，`PLAN_EXECUTION_DIRECTIVE` 二次催**未被触发**（directive 按设计只进 transient request、不进事件，全库 grep 命中 0 即印证）。旧账 §4 的「0 字」很可能是模型非确定性。→ 二次催机制的**确定性证据只来自单元测试**（mock 的 plan→blank 确定命中、至多 1 次、不回填）；真实模型此跑只证明「planner on 端到端无空交付、无回归、token 便宜到可控」，**不能声称当场救回了空稿**。

**B（自我验证前置 `verify.run`）** — 自包含 scratch 单文件工程（`rustfmt --check` 当 L0 门），唯一变量 `verify.run` 注册：

| | off | on |
|---|---|---|
| 工具面 | fs.* | + `verify.run` |
| 实调 verify.run | 0 | **2 次，经 bwrap 真跑 `rustfmt --check`** |
| agent 结论 | 「我并未真正验证，PASS 需 rustfmt 确认」 | 「verify.run l0 => **PASS**；l1/l2 未配置、逻辑未经编译验证」 |
| tokens | 11,928 | 21,802（+~10K） |

- 独立复核：agent 格式化后的 `main.rs` 再跑 `rustfmt --check` 返回 CLEAN（自述与事实相符，非假 PASS）。
- **质量赢面（非 token）**：把「声称完成但未验证」翻成「交付前真跑门禁 + 如实回报 + 正确标注未验证边界」；代价 +~10K token。§8.3 目标兑现。

**实现时暴露并补齐的两个真实缺口**：
1. **开启途径**：`tools` 是 `Vec<ToolConfig>` 且 `verify.run` 名含点，`--set tools.verify.run.enabled` / env 嵌套路径都无法命中数组项（`set_dotted` 只建对象）。→ 抽纯函数 `apply_enable_flag`，在 legacy-env 钩子加 `HARNESS_ENABLE_VERIFY`（镜像 `HARNESS_ENABLE_BASH`）。
2. **repush 可观测**：transient directive 不进任何事件，运行态无法证明二次催是否真触发。→ repush 触发点加 `tracing::info!`（保 replay 逐字节不变，0 载荷版本改动）。

**现状（转正已定并落地）**：承本次 A/B 证据，对两开关做了方向不对称的处置——

- **B `verify.run` 转正为默认面工具**：config 默认 `enabled=true`，`registry_for` 恒注册（仍按操作员 `[gate]` 重绑、可经 config/env 按名关）；裸调用 `DEFAULT_LEVEL` 从 L1 收窄到 **L0（format）**，避免进默认面后无故触发全量 type-check/build；保持 `dangerous + needs_sandbox`，§13 审批与 §5.2 无沙箱拒绝照旧。证据强（真实模型证到 agent 主动调用、真跑门禁、如实回报），代价是默认产品面开始跑 L0 门禁命令。（commit `d6d6a78`）
- **A `planner` 维持默认 false**：本跑二次催未触发、机制确定证据只在单测，真实模型只证到「无回归 +7.4% token」，证据不足以支撑改主 loop 默认；只在文档/推荐层把「长程/开放探查」列为可临时开启场景（与 §7.1 一致）。

单测 core 272 / tools 104 全绿、server registry 7→8，`cargo test --workspace` 全净，clippy --workspace 净，SCHEMA_VERSION 仍 14、0 新 kind/RPC/DDL。

---

## 8. 战略转向：从「加能力」到「加触发器」

> **四证伪定律（本轮收口结论，从属于 §0 北极星）**：给一个会自适应的 agent 加「隔离/反事实环境
> 测出净收益」的认知层开关，其**token 收益**大概率被其行为抵消——**净 token 经济性取决于模型轨迹与
> 任务靶子，不取决于开关本身**。这条定律只否定「以省 token 为纲的立项」，**不否定机制本身的价值**：
> 按北极星，一个机制只要提升 agent 的准确/完整/鲁棒/能力上限，即便不省 token 也算数。
> harness 能提供的是**护栏**（保证收口、保证不崩、保证窗口不破）与**能力上限外扩**，**而非替模型
> 变聪明**（推理上限是模型的活）。推论：今后任何认知层改动，开工前必须同时满足——
> ①有真实用例的**质量/能力**痛点驱动（非「听起来对」、更非「听起来省 token」）；②验收以**质量**
> 为首要指标（成功率/事实准确/编造率/可验证性）、token 仅作约束，用真实模型背靠背 A/B、以 usage
> 为准、多跑压方差；③承认「每请求/隔离指标改善」≠「端到端净省 token」，但也**别把能力增益错记成
> token 负账**。三次证伪靠「短任务」解释，第四次（prune）把定律钉死到「即便机制真生效、agent 也会
> 在 token 轴上反噬」——而这恰说明该拿质量轴重新给它记账。

以成熟 agent 的实际运行机制为参照，认知层下一步的正确形状是**由运行时信号门控的 opportunistic
行为**，而不是无条件插一道新动作：

1. **规划**：只在「感知到复杂度」时外化计划（多步/多文件/开放目标），简单任务直接做。→ 需要
   先有便宜的**运行时信号**：任务是否开放、在途步数是否逼近预算、是否多文件协同。**先有证据
   再挂动作**，而不是先挂动作再找证据。
2. **上下文经济（曾被当作真杠杆，本轮被证伪降级）**：曾判断「工具结果生命周期管理」比 planner 更
   治本。本轮已按此实现 `tool_result_prune`（`harness-context/src/prune.rs` + `CompactionPolicy::ToolResultPrune`
   + `refit_each_step` 每回合多折，0 新 kind/RPC/DDL）。**但 §11 真实模型 A/B 证明：它把每请求上下文
   压了 ~40%，总 token 却因 agent 自适应重读（往返 11→21/24）不降反升。** 故它从「省 token 杠杆」**重
   新定位为「窗口保鲜机制」**（让长工具回合不撞爆 window、避免 over-budget 请求崩）。真正的净省 token
   主体是「固定开销(system+schema) × 请求数」，下一块砖应是 **prompt caching / 收紧往返的完成判据**，
   而非继续调折叠。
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
- **单次不算数、必须多跑压方差**：prune 同配置两跑总 token 457K vs 811K（差近一倍），一次跑
  完全区分不了「机制效应」与「模型行为方差」；净收益结论必须多跑取趋势，否则就是假证伪/假成功。

---

## 10. 未决 / 待办

- **planner 抢占作答位的根因缓解**（长程转正的前置条件）：若要按 §7.1 把 planner 在「长程/开放
  探查」场景转正，需先区分「plan 文本」与「answer 文本」的角色，避免模型把 plan 当唯一输出
  致后续作答步空转。属独立设计，未开工。
- **tool-result prune**（§8.2）：已作为认知层第二块砖落地并跑完真实模型 A/B（见 §11.7）。
  按 §7.1 旧账清算：**以质量/能力轴重判为「窗口保鲜」正增益（撑更长密工具回合不崩），保留为 opt-in**；
  **默认仍保持 Basic**，但不再把它记成「证伪」。若后续要追「净省 token」，靶子应转 prompt caching /
  收紧往返，属新课题（非继续调折叠）。
- **empty_units 的消费方**：目前 CLI 打印；UI/SDK 侧尚未接入该信号（本次刻意不扩协议面）。

---

## 11. Tool-Result Prune（认知层第二块砖）

### 11.1 痛点取证（真实模型，有界 code-review 回合）
以自评审 `6ea83c8..f2cc80f` 的 45.8KB / 898 行 diff 为靶子，单次 `chat --live`（≤12 步）：
- `in=443,150 / out=21,004`，交付是真报告（173 行、含总结表），非空产出。
- **每步上下文 token 单调爬升**：`137→11598→21690→24102→24140→27306→46841→50042`——不是
  模型瞎逛，是**旧 tool 结果每步被全量重发**（那份 45.8KB diff ≈16K token，读入后在后续每一步回灌）。
- 最大三条 tool 结果：`67406 / 40301 / 39207` 字节。`in` 主体即这些巨型转写的重复搬运。

### 11.2 零成本反事实（收益天花板，`prune_ceiling.py`）
按「保留最近 K 条大结果原文、更早且超阈值的折成 stub+ref」重算每步上下文：
- K=2 T=2000 历史可省 51.7%；K=1 T=2000 可省 68.6%（naive 映射）。
- **诚实折扣**：真实 `in` 每步含一份 prune 动不了的固定开销（system prompt + 工具 schema 每次
  全量重发）。单列后**现实收益带 ≈ 30–45%**，仍显著高于 compaction/planner 达到的门槛，值得建。

### 11.3 设计（守住不变量、避正确性陷阱）
- **触发时机换维**：`fit_history` 原先硬门控 `if !Budget::over() return`——这正是 `Basic` 在
  工具密集回合永不触发的病根。已**删该 caller 侧早退门**，把「是否值得折」交回各 Compaction 实现：
  `Basic` 内部仍自检 `over()`（行为等价），`ToolResultPrune` 改按**陈旧 tool 输出尺寸**触发（窗口没满也折）。
- **折叠单位 = 整步块**（`assistant(tool_calls)` + 紧随的连续 `Role::Tool`）——OpenAI 兼容面禁止
  「assistant.tool_calls 无对应 tool 响应」，故绝不单折某条 tool result，call 与 result 成对离场所谓配对不变量不破。
- **保留最近 `keep_last`（默认 2）个步块原文**，只折更早且 `tool_bytes > min_bytes`（默认 8192）的块；
  折成**一段 system 摘要**（逐块 `describe`，受 `SUMMARY_BYTES=4KB` 上限防摘要自身膨胀）。
- **自付检验**：`saved = est(folded) - est(summary)`，`<=0` 则不折（同 `Basic`）。
- **每回合单折 latch（`compacted`）保留**（v1），渐进/每步重折列为未来开关。

### 11.4 不变量（0 新协议面）
复用既有 `compaction/apply@1` 事件与 spill/replay 折叠链；`CompactionStrategy::ToolResultPrune` 事件
变体**本就预定义**（spec-only，从未接），本次仅是把它接进 `apply_to`/`for_context`。因此
**SCHEMA_VERSION 仍 14、EVENT_KINDS 仍 38、注册 RPC 仍 42**（schema.rs / payload.rs / handler 均未动）。

### 11.5 落地改动
- `config.rs`：`CompactionPolicy` 加 `ToolResultPrune`（`parse` 认 `tool_result_prune|prune`）；
  `ContextConfig` 加 `prune_keep_last_steps` / `prune_min_bytes`（均 `serde(default)`，旧 TOML 不破）。
  **默认仍 `Basic`，纯 opt-in。**
- `harness-context/src/prune.rs`：新增 `impl Compaction for ToolResultPrune`（整步块折叠、尺寸触发不看 over）。
- `harness-context/src/lib.rs`：`for_context` 接 `ToolResultPrune` 分支。
- `harness-core/src/loop_engine.rs`：`fit_history` 删 `over()` 早退门。

### 11.6 测试与门禁
- prune 单元测试 6（旧大块折 / 最近块保留 / 小块与无工具历史不动 / 块不足 None / 摘要不省 None / 确定性）；
- harness-context 集成守卫 4（roomy-window 下单折 + 无悬空 tool_call + 摘要入镜 + keep_last=2 原文存活；
  小块不动；**replay 重建一致**；调优 keep_last/min_bytes）；
- config 往返 1（parse/as_str/serde + 默认仍 Basic + 新字段缺省）。
- 门禁：`fmt --check` / `clippy --workspace --all-targets -D warnings` / `test -p harness-context -p harness-core`
  全绿；SCHEMA_VERSION/kind/RPC 不变量核验通过。

### 11.7 真实模型 A/B（已跑，四证伪第四次）
同 prompt、同 12 步预算、各自隔离 db。baseline（Basic，over() 门控故整程不折）保持不变；prune 臂
重编后跨三次（含从单折 latch → 引入 `refit_each_step` 多折 → 去掉摘要里的重读诱导措辞）：

| 臂 | 工具往返 | avg context/请求 | 总 in | sum |
|---|---|---|---|---|
| baseline (Basic) | 11 | ~25.7K（单调撞 50K） | 443,150 | 464,154 |
| 单折 prune | 12 | ~18K | 399,546 | 433,328 |
| 多折 prune #1 | 21 | ~18K（曲线有界） | 456,750 | 514,110 |
| 多折 prune #2 | 24 | ~14.8K（峰 22K never 50K） | 811,318 | 934,776 |

**机制层结论（正）**：`refit_each_step` 确实把每请求上下文曲线压平——从单调爬 50K 变为
有界震荡 6–22K、avg −40%，且集成守卫证明同回合内 ≥2 次折叠无悬空 tool_call。窗口保鲜成立。

**净收益层结论（负）**：总 token 不降反升。根因是反事实隐含的「模型轨迹不变」假设对 agent 不
成立——上下文中被折掉的正是评审要用的 diff/源文件（工作集），agent 便不断重读（往返 11→24）；
而每请求都重发的 system+schema 固定开销（~30–40K/次）× 更多请求，把每请求省的量吞掉。**同配置
两跑 457K vs 811K 证明单次方差极大，一次不算数。**

**判定与默认值**：不转正为默认，**默认保持 `Basic`**；prune 保留为纯 opt-in 的**窗口保鲜**手段（适合
“单次巨读后不再需要、且必须防 over-budget”的长回合）。需强调：本节的「证伪」仅指**净省 token 轴**；
按北极星换回质量轴，prune 的能力上限外扩是正增益（见 §7.1）。“净省 token”的预期需改由 **prompt caching /
收紧往返** 驱动，属另立课题。
