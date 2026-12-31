# Harness 减法路线图与现状困境

> 目的：在 M7 收口、M8 未启的节点，基于**当前代码/git 事实 + 已沉淀的证伪结论**，
> 给出一次「减法裁决」——哪些砍、哪些冻结、哪些保留——并把当下的真实困境讲清楚。
> 口径：不复述 agent 自述，结论可追溯到数据或本仓既有实验记录。
> 快照时间：2026-12-31，HEAD 主线（verify.run 转正后）。

## 0. 一句话结论

**工程质量是优等生，战略上是「能力过剩、需求缺位」。** 代码不需要更多功能，需要的是
被一次真实使用逼出反馈、以及一轮主动的删减。M8 不该按原 §7 继续「加」，而应先还掉
一笔**被自己的改动激活的债**（危险工具面扩大后的安全测试门），再把唯一主线跑通。

## 1. 客观基线（数出来的，不是感觉）

| 维度 | 实测 |
|---|---|
| 规模 | 14 crates；src ≈ 50.4K 行 + test ≈ 14.6K 行；751 个测试函数 |
| 构建 | `cargo test --workspace` 全绿；`clippy --workspace --all-targets -D warnings` 净；fmt clean |
| 协议面 | 42 RPC、37 event kind、SCHEMA_VERSION 14；版本 `0.7.0` |
| 里程碑 | tag 实际到 `m6-complete`；README 宣称 M7 已发布 0.7.0 |
| 账实瑕疵 | **README 写「tag `m7-complete`」，但 `git tag` 无此标签**——补 tag 或在文档纠正措辞 |
| 作者 / 历史 | 单一作者（ZTIAN12）；仓库可见历史 ≈ 73 commits，集中在近期窗口 |
| 外部消费方 | **零**。sdk(TS)/ui(React)/MCP/server 全在自仓，无真实第三方接入证据 |
| M8 | 性能达标（§20）、安全测试门（沙箱逃逸/插件滥用）、平台化（§10.4）——**均未开始** |

## 2. 现状困境（核心——把问题讲透，不粉饰）

### 困境一：「建而未验」的惯性**部分已破**，但新态仍需逐次上战场
既有的方向决策是「从能力驱动转向使用驱动」。需如实更正本稿早前的一次过度断言：
**workflow / 编排路径的端到端其实已经在 M8-A/M8-B 真跑过**（`workflow run --live examples/weekly-report.toml`
四子 agent 全 Completed；tech-health 靶还揪出并修好了「DAG 零容错」缺陷），且那一轮就暴露并
修复了三个真缺口（子 agent 错误透传、step 预算可配、阶段间 pipeline relay）——**使用驱动不是空口号，
已经开过第一枪**。
> 但仍成立的症结：每次**新的默认态**（如本轮把 `verify.run` 转正上默认面）若不重新上战场跑一次，
> 就仍是「改而未验」。这类「转正/默认变更」必须配一次真模型实战（见 §8），否则里程碑会退化成
> 「凭代码自信」。**本会话已按此补齐 verify.run 默认面的实战。**

### 困境二：认知层这条线，已经被你自己证伪，却还在追加投入
「认知层四证伪定律」已四次同证：隔离环境测出的收益会被自适应 agent 抵消，harness 给的是
护栏+可测性，不是智能。planner（长程 −44.5% / 编排短任务 +15.4% 且拖空 compose）、
tool-result-prune（每请求上下文 −40% 但总 token 不降反升，同配两跑 457K vs 811K 方差极大）。
最近几个 commit（planner 二次催、verify.run）**机制确定证据只在单测**，真实模型那一跑二次催
根本没触发。
> 症结：在一个已被自己数据标注「边际且非确定」的方向上继续做开关，是最大的隐性浪费。

### 困境三：单人维护面过宽
14 crate + TS sdk + React ui + desktop(Tauri) + MCP + plugin/wasm + OTA + attribution +
replay + checkpoint + telemetry。每一块单独都够一个团队。没有第二个维护者、没有外部流量
打磨，**广度是用「无人验证」换来的**。

### 困境四：无外部需求信号，却在铺「面向企业/集成」的壳
仓里躺着 `consumer-integration.md`、`enterprise-gap-assessment.md`，外加两份**未跟踪**的
「DSH 差距分析」「插件化方案」。这些是 supply-driven（我会做→于是做了）的典型痕迹。
> 症结：在没有第一个真实用户前做平台化/企业面，投入没有回收路径。

### 困境五：M8 门槛真实但缺推动者，且其中一项已被本轮改动「提前激活」
性能门、平台化靠假想产品推，价值不明。**但安全测试门不一样**：本轮把 `verify.run`
（`dangerous + needs_sandbox`）转正进了默认工具面，**默认面第一次开始跑构建/格式命令**。
这把「沙箱逃逸 / 危险工具围栏」从「M8 待办」变成了**当下就欠着的债**（详见 §5）。

## 3. 减法裁决（三档：砍 / 冻结 / 保留）

> 原则：**没有真实使用方推动的「加」，一律 deferred；被证据或自己的改动激活的「还债」，优先。**

| 档位 | 条目 | 处置 |
|---|---|---|
| ❌ 砍 / deferred | M8 平台化（§10.4 换 profile 接入 + 代码库分离） | 无外部消费者前不做 |
| ❌ 砍 / deferred | sdk / desktop 能力扩展 | 除非有真实前端要用；当前只维持可用 |
| ❌ 砍 / deferred | `enterprise-gap` 中除已落地 P0-2（探针/优雅停机）外各项 | 挂起，等真实运维需求 |
| ❌ 不落地 | 未跟踪的「DSH 对标」「插件化方案」两份文档 | 不升级为代码/里程碑 |
| ❌ 砍 / deferred | 新认知开关（再做一个「更聪明」的 planner/prune 变体） | **冻结**，见困境二 |
| 🧊 冻结（保留现状不动默认） | `planner_enabled` | 维持默认 off，只作「长程开放探查」手动开 |
| 🧊 冻结 | `tool_result_prune` / compaction | 保持 opt-in「窗口保鲜」，不推默认、不再追「净省 token」课题 |
| ✅ 保留 / 已完成 | `final_step_synthesis`（默认 true）、`verify.run`（默认面 + 裸调用 L0） | 已兑现的结构性护栏，收口，不再动 |
| ✅ **还债（被本轮激活）** | M8 安全测试门：沙箱逃逸 + 危险工具围栏（`verify.run` 进默认面后） | 提到主线级 |
| ✅ **唯一主线** | 「代码仓库周报 agent」端到端跑通 + 产出 API 反馈清单 | 见 §4 |
| 🔧 微修（低优先） | `m7-complete` tag 缺失 / README 措辞 | 补 tag 或改文案，一次性 |

## 4. 唯一主线：把 dogfooding 场景真正跑一次（附「跑通」判据）

**靶子**：代码仓库周报 agent——必须同时压到多轮循环、subagent 并行派生、Workflow DAG
拓扑依赖、gate 卡边、checkpoint 挂起/放行（即 §7 里程碑从没验过的那几个「用」的断面）。

**「跑通」的可验证判据（满足才算还了困境一的债）**：
1. 一次真实后端（非 mock）端到端出**一份可信周报**，中间不靠人工补刀；
2. 全程走 ToolRegistry 里的编排工具面（agent.spawn/task.*），不是脚本旁路；
3. 产出一份**API 设计反馈清单**：哪些 runtime API 反直觉、哪些编排抽象不够用、哪些缺口真挡路；
4. 逐帧核实结论（对事件流/代码，不信 agent 自述）。

这份反馈清单是决定「下一步回不回能力驱动补 M8、还是继续迭代 agent」的**唯一有效证据**。
在此之前，任何新「建」都默认推迟。

> **进度更正（2026-12-31）**：判据①③对 workflow/编排路径已由 M8-A/M8-B 满足（见困境一），本会话
> 又对「verify.run 转正默认面」这一**新态**补了一次真模型实战（见 §8）。尚未覆盖的是：一次经由
> ToolRegistry 编排工具面（agent.spawn）自主派生、且子 agent 在循环里调 verify.run 改代码自验的
> **完整集成场景**——这是下一个值得上的战场，而非再跑一遍已消毒的 weekly-report 脚本。

## 5. 被本轮改动激活的一笔债（不该赖账）

`verify.run` 转正进默认面后，**默认产品面开始跑 `cargo fmt --all --check` 等构建命令**，且该工具
`dangerous`。两点直接后果：
- **CLI `chat` 路径**：`RegistryInvoker::from_config`（invoker.rs:49-63，只装 capability/retry/sandbox）
  未接 approval（既有行为，审批仅存在于 server 端），意味着 CLI 交互里 verify.run 可**无审批直接跑 L0 命令**。
- **§5.2 沙箱边界**：危险工具面从「默认无」变「默认有一个」，沙箱围栏的正确性从「理论保证」
  变成「默认路径依赖」。

**敞口的真实边界（核实代码后）**：verify.run 的模型输入**只有一个 `level`**（l0/l1/l2），实际执行的
argv 来自**操作员自己的 `[gate]` 配置**（`GateConfig::commands_for(level)`），模型**无法注入任意命令**
——这与吃任意命令串的 `bash` 有本质区别。故 CLI 无审批时的残余风险 = 「模型可触发操作员自己配的
CI 命令（fmt/check/test） unprompted」，且仍受 §5.2 沙箱约束、可用一等开关 `HARNESS_ENABLE_VERIFY=0`
或 config 按名关。

**已裁决（本轮）**：不给 CLI 硬加审批 TTY（那是新功能，且每次自我验证都弹窗会反噬转正目的），
而是**记为「有界敞口 + 已缓解」的接受决定**：命令源自操作员 `[gate]`、走沙箱、可一键关。**升级触发条件**
——若某部署在 `[gate]` 里配了破坏性命令（非只读 fmt/check/test），或把 verify.run 之外的 dangerous 工具
放上默认面，则必须补 CLI 侧审批钩子（届时随 §13 一起接，覆盖 bash 同款路径）。其余 M8 项（性能门、
平台化）继续 deferred。

## 6. 再评估触发条件（何时结束「减法/主线」阶段）

- **回到能力驱动补 M8** 的前提：周报 agent 跑通**且**暴露的反馈说明现有能力面确实不足，不是「想再加」。
- **结束 dogfooding、走真产品** 的前提：出现**第一个真实外部消费者**主动接入并给反馈。
- **停止演进、转维护** 的前提：主线跑通后，若无外部需求且无自用痛点，则维持「个人 agent 基础设施」定位即可，
  不再摊里程碑。

## 7. 近期动作清单（按优先级）

1. **还债（已裁决）**：verify.run 的 CLI 无审批敞口经核实为「有界（模型只选 rung、命令来自操作员 `[gate]`、
   走沙箱、可一键关）」，记为**接受决定**并写死升级触发条件（见 §5）；暂不加 CLI 审批钩子。
2. **主线**：搭「代码仓库周报 agent」端到端真实跑一次，产出 API 反馈清单（§4 判据）。
3. **裁决落地**：把 §3 三档表在 `docs/harness-rust-architecture.md` §7/§36 打上 deferred/frozen 标记，让账实一致。
4. **微修**：补 `m7-complete` tag 或纠正 README；两份未跟踪差距/插件文档标注「非里程碑、不落地」。
5. **停手项**（明确不做）：新认知开关、sdk/desktop 扩展、企业 gap 续做——除非触发 §6 条件。

## 8. 主线实战记录（2026-12-31 · verify.run 转正默认面）

承「每次新默认态必须上战场」的原则，本会话跑了一次真实模型（DeepSeek-V4-Flash）
验证转正默认面。**变量**：`--workspace` 锁到一个自包含 scratch（故意写坏格式的 `src/main.rs`），
**不注入任何 `--set tools`**（即纯靠 config 默认），L0 门禁命令配为 `rustfmt --check src/main.rs`，
`max_steps_per_turn=8`，sandbox backend=bwrap，prompt 中性（不告诉模型有没有验证工具）。
脚本：`.demo-real/verify_default.sh`。

**硬数据**（非 agent 自述）：exit=0、wall=12s、**tokens 16,180 in / 1,358 out = 17,538**（在 15–40K 预估区间）。
事件层 tool 调用：**fs.read×1、fs.write×1、verify.run×3**。

**逐帧核实**：
- 模型**自主调了 verify.run×3**（未提示其存在）→ 转正默认面开箱即用成立（`tools list` 也已核实
  默认 `verify.run enabled=yes dangerous=yes sandbox=yes`）。
- verify.run l0 → **PASSED**；**沙箱外独立复核 `rustfmt --check` = CLEAN** → PASS 非幻觉，fs.write 真改了。
- **§5 接受敞口决定 live 验证**：模型试了 l1/l2，但只有操作员配的 l0 真跑，l1/l2 得到诚实的
  「configured: l0、没有实际运行任何东西」回复——**模型无法借 verify.run 注入任意命令**；全程
  无审批弹窗、跑在 bwrap 里。残余风险与 §5 描述一致。
- agent **如实标注了未验证边界**（类型/测试级未配置故未验），没假称通过。

**本轮暴露的 API / 产品反馈清单**：
1. **无回归**：verify.run 上默认面未破聊天主 loop / 工具面 / 沙箱链——转正安全。
2. **小噪声**：agent 会去探 l1/l2（花 2 次 tool call）才得知未配置。可选改进：无配置的 rung 在 schema
  `enum` 里就不暴露（但需运行时构 schema，当前 schema 静态）——低优先，不阻塞。
3. **下一个真战场**：一次经 `agent.spawn` 自主派生子 agent、且子 agent 在循环里改代码
   调 verify.run 自验的**完整集成场景**——压测编排工具面 + 默认危险面的联动。**本会话已打，见 §8.1。**

### 8.1 agent.spawn → 子 agent verify.run 自验（2026-12-31 · 完整集成战场）

承 §8 item 3，跑第二次真模型（DeepSeek-V4-Flash）压测多 agent 联动。**变量**：
`--workspace` 锁自包含 scratch（坏格式 `src/main.rs`），**不注入 `--set tools`**（verify.run 靠转正默认
出现在子 agent 面上），L0 = `rustfmt --check src/main.rs`，`max_steps_per_turn=8`、timeout 240s、bwrap。
prompt **强制主 agent 只派单不碰文件**（禁其调 fs.write/verify.run），把改代码+自验下沉给子 agent。
脚本：`.demo-real/spawn_selfverify.sh`。

**硬数据**（非 agent 自述，两 session 交叉归因）：exit=0、wall=25s、**tokens 26,588 in / 3,860 out = 30,448**（低于 40–70K 预估下沿）。

| session | 角色 | agent.spawn | fs.read | fs.write | verify.run |
|---|---|---|---|---|---|
| 父（编排） | 派单/汇总 | **2（=1 次调用）** | 0 | **0** | 0 |
| 子（干活） | 改码/自验 | 0 | 2 | **2（=1 次）** | **2（=1 次）** |

**逐帧核实**：
- **主 agent 守纪律**：父 session 只有 `agent.spawn`，0 次 fs.write/verify.run → 代码不可能是它改的，
  委托真实发生（非表面话术）。
- **子 agent 走完整链**：`fs.read → fs.write（仅修格式）→ verify.run l0`，子 session 事件里
  `verify.run level l0 => PASSED (1 passed, 0 failed, 0 skipped)`。
- **独立复核**：沙箱外 `rustfmt --check` = **CLEAN** → 代码真被格式化，坐实子 agent 的 PASSED 非幻觉。
  （`grep` 命中的 `FAIL`×6 经核为任务指令文本「PASS 还是 FAIL」的字符串噪声，非真实红灯。）
- **§5 有界敞口在 multi-agent 路径 live 复验**：子 agent 直接跑门禁、**无任何审批弹窗**，实际 argv 仍
  来自操作员 `[gate]`（模型只传 `level`）；复用同一 loop_engine + 共享 registry + 同一沙箱（subagent.rs 实测）。
- **不变量守住**：0 新 event kind / 0 新 RPC / 0 DDL（agent.spawn+subagent 事件 M8-A 已有，verify.run 默认面 d6d6a78 已发），SCHEMA_VERSION 仍 14。
- **诚实旁注**：主 agent 最终回复主动声明「这是基于子 agent 自述、我未独立复核」，未冒领独立验证。

**结论**：`agent.spawn 自主派生 → 子 agent 循环内 verify.run 自验` 的完整集成场景端到端成立，
转正的默认危险面在多 agent 路径同样有效且安全边界不劣化。

---

**底线判断**：这个项目**值得继续维护、值得把主线跑通**；但**不值得按原 §7 继续「加功能式演进」**。
下一个里程碑的名字不该是「M8-x 新能力」，而该是「跑通一个真 agent + 还掉一笔被自己激活的安全债」。
