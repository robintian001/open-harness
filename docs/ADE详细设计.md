# ADE（Agent Development Environment）详细设计

> 版本：v1.0 · 日期：2026-12-22 · 状态：draft
> 前置文档：[ADE设计稿.md](<ADE设计稿.md>)（概念篇 v0.1）——本文件在其基础上做**可落地的详细设计**
> 说明：本文含 Mermaid 图（架构/时序/状态机），用 GitHub / Typora / VS Code / Obsidian 打开即可渲染；界面线框图为 ASCII 文本，任何查看器可读
> 修订：v1.1（2026-12-24）——底层运行时裁定为**自研 Rust Harness**（见 harness-rust-architecture.md §31），修订假设 A1、§0.2 不覆盖范围、§1.3 决策表、§9 落地路线与附录对照；产品层设计（六面板交互、追踪/门禁/审批机制）不变，原文保留可追溯

---

## 0. 设计假设与范围

### 0.1 关键假设

| # | 假设 | 依据 |
|---|---|---|
| A1 | ~~目标运行环境为 DeepSeek Harness 插件生态（Node.js/TypeScript、Cordis、Web GUI）~~ → **底层运行时 = 自研 Rust Harness**（事件溯源内核 + 审批/沙箱/上下文，见 harness-rust-architecture.md §31）；前端 Web GUI 保留，经 SDK/RPC 连 harness-server | 使用者 2026-12-24 裁定（v1.1 修订） |
| A2 | 单机 / 单团队规模优先，分布式留接口不先实现 | 避免过度设计 |
| A3 | 事件溯源（Event Sourcing）作为轨迹存储骨架 | 「一切可回放」原则的工程化 |
| A4 | 人机协作默认 **半自动**（human-on-the-loop），全自动是逐步达成的目标而非默认 | 设计原则 1 |
| A5 | agent 运行时与 ADE 框架**解耦**：框架不绑定具体 agent/模型 | 保证可迁移、可替换 |

### 0.2 本文范围

覆盖：总体技术架构、核心数据模型、界面设计（六面板线框）、关键流程时序、状态机、API 草案、权限与安全、性能与规模、落地路线、风险清单。

不覆盖（后续文档）：前端组件级实现、具体模型供应商适配。~~多租户~~ → 多租户已由底层 harness 提供（harness-rust-architecture.md §16），ADE 直接使用、无需自建（v1.1 修订）。

---

## 1. 总体技术架构

### 1.1 分层视图

```
┌────────────────────────────────────────────────────────────┐
│  客户端（Web GUI）                                          │
│  意图面板 │ 执行面板 │ 追踪面板 │ 验证面板 │ 审批面板 │ 记忆面板  │
└──────────────────────┬─────────────────────────────────────┘
                       │ WebSocket / SSE（事件订阅）+ REST
┌──────────────────────▼─────────────────────────────────────┐
│  编排层 Orchestrator                                       │
│  意图解析 → 任务拆解 → 调度 → 依赖/门禁裁决 → 分支重放控制         │
├──────────────────────┬─────────────────────────────────────┤
│  执行层 Runtime       │  验证层 Verification                │
│  agent 运行时         │  门禁运行器（L0-L3）                  │
│  工具执行器/沙箱       │  回归推导器                          │
├──────────────────────┼─────────────────────────────────────┤
│  轨迹服务 Trace       │  记忆服务 Memory                    │
│  事件采集/DAG 存储     │  上下文组装/固定注入区                │
│  重放引擎/归因索引      │  知识库读写/记忆回写                 │
├──────────────────────┴─────────────────────────────────────┤
│  审批服务 Approval（审批流 + 审计）                            │
├────────────────────────────────────────────────────────────┤
│  基础设施：事件总线（pub/sub）│ 存储（事件库/状态库/索引库/知识库）  │
└────────────────────────────────────────────────────────────┘
```

### 1.2 组件职责与数据流（Mermaid）

```mermaid
flowchart LR
    subgraph UI["客户端 Web GUI"]
        U1[意图面板] U2[追踪面板] U3[验证面板] U4[审批面板] U5[记忆面板] U6[审阅器]
    end
    subgraph ORC["编排层"]
        O1[意图解析器] O2[任务调度器] O3[依赖裁决器] O4[重放控制器]
    end
    subgraph RT["执行层"]
        R1[agent 运行时] R2[工具执行器] R3[沙箱]
    end
    subgraph VF["验证层"]
        V1[门禁运行器] V2[回归推导器]
    end
    subgraph TR["轨迹服务"]
        T1[事件采集器] T2[轨迹 DAG 存储] T3[归因索引] T4[重放引擎]
    end
    subgraph ME["记忆服务"]
        M1[上下文组装器] M2[固定注入区] M3[知识库]
    end
    subgraph AP["审批服务"]
        P1[审批流] P2[审计日志]
    end
    EB[事件总线] -.-> UI
    O1 --> O2 --> O3
    O2 --> R1 --> R2 --> R3
    R3 --> T1 --> T2
    T2 --> T4
    R2 --> V1 --> V2
    V2 -->|回归失败| O2
    V1 -->|L3 需要人| P1
    P1 -->|拒绝理由→约束| O1
    O1 --> M1 --> M3
    M3 -->|知识回写| O2
    T3 --> U6
    T4 --> U2
```

### 1.3 关键设计决策

| 决策 | 选择 | 理由 |
|---|---|---|
| 轨迹存储 | **事件溯源**：事件库（append-only）+ 状态投影 | 回放/分支重放天然支持；审计即副产品 |
| 前后端通信 | 事件总线（pub/sub）+ WebSocket 推送；命令走 REST | 追踪面板需要低延迟实时流 |
| agent 运行时 | 插件化适配器（可接任意 agent 框架）；**默认实现 = 自研 Rust Harness**（v1.1 修订） | 假设 A5 |
| 验证运行 | 与 CI 复用同一套测试入口（同一命令/脚本），本地跑 | 门禁=CI 微化 |
| 归因索引 | 倒排：(file, line) → changeId → eventId | 点击 diff 跳轨迹 |

---

## 2. 核心数据模型

### 2.1 Intent（意图）

```json
{
  "id": "int_01J",                    // 意图 id
  "version": 3,                        // 意图版本号（每次修改 +1）
  "goal": "实现搜索功能，支持关键词与过滤",
  "acceptance": [
    "关键词搜索返回相关结果",
    "过滤条件可组合",
    "新增搜索接口单测覆盖 ≥ 80%"
  ],
  "constraints": [
    "不得引入新数据库",
    "沿用现有 error format",
    "审批拒绝记录：不得外发第三方 API（来源：approval_rej_02）"
  ],
  "contextRefs": ["doc:arch", "doc:api-conventions"],
  "parentIntentId": null,
  "status": "active",                  // active | superseded | dropped
  "supersededBy": null,
  "createdBy": "user:zhang3",
  "createdAt": "2026-12-22T09:00:00Z"
}
```

要点：
- **版本不可变**：每条轨迹标注 `intentVersion`，回答「当时要求是什么」以版本为准（见概念稿 7.2）。
- **约束可自动沉淀**：审批拒绝理由、回归失败原因会追加进 `constraints`（来源可追溯）。

### 2.2 Task（任务）

```json
{
  "id": "task_0A",
  "intentId": "int_01J",
  "intentVersion": 3,
  "parentTaskId": null,
  "title": "实现后端搜索 API",
  "type": "code",
  "deps": [
    { "taskId": "task_0B", "gate": "L1" }   // task_0B 过 L1 才允许本任务开始
  ],
  "status": "running",               // pending|running|blocked|waiting_approval|done|dropped
  "gateResults": { "L1": "passed", "L2": "not_run" },
  "result": { "summary": "...", "changedFiles": ["src/search.rs"] },
  "startedAt": "2026-12-22T09:01:00Z",
  "finishedAt": null
}
```

### 2.3 TraceEvent（轨迹事件）——事件溯源的核心记录

```json
{
  "id": "ev_7F3",
  "traceId": "trace_01J",
  "taskId": "task_0A",
  "seq": 128,                          // 全局递增序号
  "parentEventId": "ev_7F2",           // DAG 父节点（并行/重试时分裂）
  "branch": "main",                    // 分支重放产生 "main"/"branch_1"
  "type": "tool_call",                 // thought|tool_call|tool_result|file_change|gate_result|checkpoint
  "input": { "tool": "edit", "args": { "file": "src/search.rs", "delta": "+12 -4" } },
  "output": { "ok": true, "summary": "added search fn" },
  "durationMs": 812,
  "tokens": { "in": 1200, "out": 350 },
  "costUsd": 0.0009,
  "status": "success",                 // success|error|interrupted
  "ts": "2026-12-22T09:02:11Z"
}
```

不变性：事件**只追加**；重放 = 从快照起点按序重放事件（event sourcing 标准做法）。

### 2.4 VerificationRun / GateResult（验证运行）

```json
{
  "id": "ver_5A",
  "taskId": "task_0A",
  "traceEventId": "ev_7F3",            // 由哪次变更触发
  "level": "L2",
  "kind": "integration",
  "command": "npm run test:integration",
  "status": "failed",                  // pending|running|passed|failed|skipped
  "failures": [
    { "test": "search returns filtered results", "message": "expected 2, got 3" }
  ],
  "regressionOf": null,                // 若为回归任务，指向原始事件
  "startedAt": "2026-12-22T09:02:30Z",
  "finishedAt": "2026-12-22T09:03:11Z"
}
```

### 2.5 ApprovalRequest（审批请求）

```json
{
  "id": "apr_02",
  "taskId": "task_0A",
  "traceEventId": "ev_7F3",
  "level": "gated",                    // auto|confirm|gated
  "action": "network.request.external",
  "reason": "agent 需要查询外部 API 以完成过滤功能",
  "scope": { "url": "https://api.example.com", "files": [], "costUsdMax": 0.05 },
  "status": "pending",                 // pending|approved|rejected|expired
  "decidedBy": null,
  "decidedAt": null,
  "rejectionConstraints": []           // 拒绝时由人填写 → 写入意图 constraints
}
```

### 2.6 ContextEntry（上下文条目，记忆面板）

```json
{
  "id": "ctx_11",
  "kind": "fixed",                     // fixed（固定注入区）| retrieved（RAG）| memory（回写）
  "source": { "docId": "doc:arch", "path": "docs/arch.md", "excerpt": "…" },
  "tokenCost": 2300,
  "injectedAt": "2026-12-22T09:00:05Z",
  "status": "active"                   // active|reclaimed（被回收释放 token）
}
```

### 2.7 归因索引（Attribution Index）

```
(file, line) → changeId → traceEventId → taskId → intentId@version
示例：
  src/search.rs:120 → chg_09 → ev_7F3 → task_0A → int_01J@v3
```

存储为倒排表，支撑「点击 diff → 跳轨迹 → 看意图版本」的归因跳转（概念稿 5.2）。

---

## 3. 界面设计（六面板）

### 3.1 全局布局（ASCII 线框）

```
┌──────────────────────────────────────────────────────────────────────────┐
│ 状态栏  [会话 ws-1] [意图 int_01J v3] [上下文 42%] [模式: 半自动 ▾] [成本 $0.31] │
├────────────────┬──────────────────────────────┬─────────────────────────┤
│ 意图面板         │ 执行面板 · 审阅器               │ 追踪面板                 │
│ ┌ 任务树 ────┐  │ ┌─ diff: src/search.rs ──────┐ │ ┌ 时间线(四层) ────────┐ │
│ │int v3      │  │ │ +12 -4  (归因→task_0A)     │ │ │意图 ● task_A 完成    │ │
│ │ ├ task_A ▸ │  │ │ +  pub fn search(...)      │ │ │推理 ▸ 摘要: 加过滤…   │ │
│ │ ├ task_B ● │  │ │ +  …                      │ │ │工具 ⏸ ev_7F3 edit   │ │
│ │ └ task_C ○ │  │ │ -  old code…              │ │ │产物 ▸ diff chg_09    │ │
│ └────────────┘  │ │ [✓接受] [✗拒绝] [接管编辑]   │ │ [⏵重放] [↗归因]        │ │
│ 意图版本 v3      │ └────────────────────────────┘ │ [过滤: 工具|文件|成本]    │ │
│ 发布说明/验收     │                                │ └───────────────────────┘ │
├────────────────┴──────────────────────────────┴─────────────────────────┤
│ 底部栏 [验证: L1 ✅ L2 ⏳] [审批队列: 1 待批] [日志] [命令控制台] [记忆: 固定3/检索7] │
└──────────────────────────────────────────────────────────────────────────┘
```

### 3.2 各面板组件规格

| 面板 | 组件 | 作用 | 关键交互 |
|---|---|---|---|
| 意图面板 | 任务树 | 意图版本 + 任务 DAG 状态 | 展开/折叠；点任务 → 追踪面板定位；改意图 → 生成新版本 |
| 意图面板 | 发布说明 | 当前版本的 goal/验收/约束 | 只读；「编辑」= 建新版本（旧版冻结） |
| 执行面板 | diff 视图 | agent 变更以 patch 呈现 | 默认 diff-first；行级 ✓/✗ 放行 |
| 执行面板 | 归因角标 | 每块 diff 标注来源任务/指令 | 点击 → 追踪面板归因跳转 |
| 执行面板 | 接管编辑 | 人进入写模式 | 切换时触发接管锁（agent 暂停） |
| 追踪面板 | 四层时间线 | 意图/推理/工具/产物 | 层间归因联动；暂停/单步/重放 |
| 追踪面板 | 检查点 | 人打的断点（门控点） | agent 运行到此处自动停，等确认 |
| 验证面板 | 门禁状态条 | L0-L3 实时状态 | 点失败项 → 看完整失败输出 |
| 审批面板 | 审批队列 | 待批请求 + agent 理由 | 批量审批；拒绝必须填理由 |
| 记忆面板 | 上下文清单 | 注入条目 + token 占用 | 固定区手动增删；检索区可回收 |
| 底部栏 | 命令控制台 | 手工命令/接管执行 | 与 agent 共用沙箱与权限 |

### 3.3 追踪面板细节规格

**四层联动**（概念稿 5.2 的工程化）：

```
产物层:  src/search.rs:120 (+12 -4)  ──点击──▶ 归因索引
                                            │
工具层:  ev_7F3  tool=edit  ────────────────┘ (同一事件)
                                            │ parentEventId
推理层:  ev_7F2  thought: "需要新增 search 函数" ─┘
意图层:  task_0A → int_01J@v3
```

**检查点（断点式门控）**：时间线上任意事件可右键「在此设检查点」；agent 执行到该事件边界时暂停，弹「继续 / 插入指令 / 停止」。

**分支重放视图**：主轨迹与重放轨迹上下对照，逐事件 diff（哪些步骤结果变了、成本差多少）；重放分支默认只读，人可将其「提升」为新主分支。

---

## 4. 关键流程（时序图）

### 4.1 主流程：意图 → 执行 → 验证 → 审阅

```mermaid
sequenceDiagram
    participant U as 人
    participant O as 编排层
    participant R as agent 运行时
    participant V as 验证层
    participant T as 轨迹服务
    participant E as 审阅器

    U->>O: 提交意图(v1)
    O->>O: 意图解析 + 任务拆解
    O->>R: 调度任务A（依赖已满足）
    R->>R: 执行（思考→工具调用）
    R->>T: 写轨迹事件（持续）
    R->>V: 变更完成 → 跑 L1 门禁
    V-->>R: L1 ✅
    R-->>O: 任务A 完成
    O->>E: 推送 diff（归因标注）
    U->>E: 行级放行 / 微调
    U->>O: 继续
    O->>R: 调度任务B（依赖 A 已放行）
```

### 4.2 审批流程（门控操作）

```mermaid
sequenceDiagram
    participant R as agent 运行时
    participant A as 审批服务
    participant U as 人
    participant O as 编排层
    participant I as 意图面板

    R->>A: 请求门控权限(action, reason, scope)
    A->>U: 审批请求（附 agent 理由 + 影响范围）
    U-->>A: 批准 / 拒绝(必填理由)
    alt 批准
        A->>R: 放行（记录审计）
    else 拒绝
        A->>O: 拒绝理由 → 转约束
        O->>I: 追加意图 constraints（来源可追溯）
        A-->>R: 终止该操作，要求替代方案
    end
```

### 4.3 回归闭环（失败喂回）

```mermaid
sequenceDiagram
    participant V as 验证层
    participant O as 编排层
    participant R as agent 运行时
    participant T as 轨迹服务

    V->>V: 跑关联测试集（按变更推导）
    V-->>O: 测试失败 (test: search filters)
    O->>O: 生成回归任务（引用失败事件）
    O->>R: 喂回：修复「search filters」
    R->>R: 诊断 + 修改
    R->>T: 写修复轨迹（标注 regressionOf）
    R->>V: 重跑关联测试
    V-->>O: ✅ 通过
```

### 4.4 分支重放

```mermaid
sequenceDiagram
    participant U as 人
    participant O as 编排层
    participant T as 轨迹服务
    participant R as agent 运行时

    U->>O: 在 ev_7F3 修改指令
    O->>T: 请求重放 from=ev_7F3
    T->>T: 生成重放分支 branch_1（快照+事件重放）
    T->>R: 从该点用新指令继续执行
    R-->>T: 新轨迹事件（branch_1）
    T-->>O: 重放完成
    O-->>U: 双轨迹对照视图
    U->>O: 提升 branch_1 为主分支（可选）
```

---

## 5. 状态机

### 5.1 任务状态机

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> running : 依赖门禁通过
    running --> blocked : 依赖未就绪 / 等上游
    blocked --> running : 依赖就绪
    running --> waiting_approval : 触发门控操作
    waiting_approval --> running : 批准
    waiting_approval --> dropped : 拒绝且无替代方案
    running --> done : 门禁通过 + 审阅放行
    running --> dropped : 人为中止 / 意图废弃
    done --> [*]
    dropped --> [*]
```

### 5.2 审批状态机

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> approved : 人批准
    pending --> rejected : 人拒绝（必填理由）
    pending --> expired : 超时未处理
    approved --> [*]
    rejected --> [*]
    expired --> [*]
```

---

## 6. API 草案

### 6.1 命令接口（REST 风格）

| 方法 | 路径 | 说明 | 关键参数 |
|---|---|---|---|
| POST | `/intents` | 提交意图 v1 | goal, acceptance[], constraints[] |
| PATCH | `/intents/:id/version` | 改意图 → 新版本 | 变更字段；旧版本冻结 |
| GET | `/intents/:id` | 读意图（含版本链） | — |
| POST | `/intents/:id/tasks` | 请求拆解任务树 | 返回 task DAG |
| PATCH | `/tasks/:id/state` | 人为干预状态 | 目标状态 + 理由 |
| GET | `/traces/:traceId/events` | 分页读轨迹 | filter(type/task/branch), cursor |
| POST | `/traces/:traceId/replay` | 分支重放 | fromEvent, newInstruction |
| POST | `/verifications` | 手动触发门禁 | taskId, level |
| GET | `/approvals` | 审批队列 | status |
| POST | `/approvals/:id/decide` | 批准/拒绝 | decision, reason(拒绝必填) |
| POST | `/context/fixed` | 加入固定注入区 | docId/path |
| DELETE | `/context/:id` | 回收上下文条目 | — |

### 6.2 事件（客户端订阅）

| 事件 | 触发点 | 负载要点 |
|---|---|---|
| `intent.updated` | 意图版本变更 | intentId, version, diff |
| `task.state_changed` | 任务状态流转 | taskId, from, to, reason |
| `trace.event` | 每个轨迹事件落地 | 完整 TraceEvent |
| `gate.passed / gate.failed` | 门禁结果 | verId, level, failures |
| `approval.requested / decided` | 审批生命周期 | aprId, action, decision |
| `checkpoint.hit` | agent 到达检查点 | eventId, 暂停原因 |
| `memory.written` | 记忆回写完成 | 条目 id, 知识库位置 |

---

## 7. 权限与安全模型

### 7.1 角色

| 角色 | 能力 | 说明 |
|---|---|---|
| owner | 全部 + 改策略 | 项目负责人 |
| collaborator | 意图/审阅/审批/接管 | 团队成员（默认） |
| auditor | 只读（含审计日志） | 合规查看，无写权限 |

### 7.2 操作 × 审批级别矩阵

| 操作 | 级别 | 备注 |
|---|---|---|
| 读文件、检索、跑测试 | auto | 全自动，进审计 |
| 写工作区文件、装依赖、改配置 | confirm | 默认确认；可在会话内「记住本次」 |
| 删数据、外发网络、发布、调用付费 API | gated | 必须人工批准，附理由与影响范围 |

### 7.3 审计

- 审计日志 **append-only**，覆盖：审批决策、权限变更、门禁结果、分支提升、密钥访问。
- 每条审计记录可经归因索引回溯到具体轨迹事件（谁、何时、为什么）。

### 7.4 密钥管理

- 密钥只以**引用**形式进入 agent 上下文（`ref:secret/openai`），不落地明文；沙箱在调用时解析。
- 工具输出中的密钥做脱敏（mask）后再写入轨迹事件。

---

## 8. 性能与规模

| 项 | 估算/方案 |
|---|---|
| 事件量 | 一次典型会话 10³–10⁵ 个 TraceEvent（长任务几百步 × 每步多事件） |
| 事件存储 | append-only（SQLite/LMDB 起步，单机够用；分布式留接口） |
| 时间线读取 | 按 traceId 分片 + 游标分页；四层过滤在读取端做投影 |
| 归因索引 | 倒排表 (file,line)→event；行级粒度，文件改动时增量更新 |
| 重放引擎 | 快照 + 事件重放（event sourcing）：起点快照 + 该分支事件序列 |
| 上下文可视化 | token 计数在注入时统计；固定区常驻、检索区 LRU 回收 |
| 实时推送 | WebSocket 批量（10-50ms 合并一批事件），避免高频逐条刷新 |

---

## 9. 落地路线（细化）

> v1.1 修订：底层已裁定为自研 Rust Harness，各 Phase 从「自建能力」改为「**承接 harness + 补差距**」。
> 已具备、直接复用：事件模型（harness §17）、审批（§13）、沙箱/密钥（§5.2/§13）、上下文管理（§12）、记忆回写（知识库插件口）。
> 待补差距（对齐 harness-rust-architecture.md §31.3）：DAG 事件字段、归因索引、门禁运行器、分支重放引擎。

### Phase 0：结构化事件流（追踪面板可用）

- 工作项：**承接** harness 事件模型（§17），补 TraceEvent DAG 字段（`parent_event_id` + `branch`，§31.3-①）；时间线 UI（四层 + 过滤）。
- 验收：长会话可完整回放；按工具/文件过滤正确；事件含耗时与 token。

### Phase 1：任务级门禁 + 回归闭环（验证面板可用）

- 工作项：**补** 门禁运行器 L0–L3 挂任务 DAG 边（§31.3-③）；依赖裁决器（gate 挂边）；回归推导器 + 喂回。
- 验收：任务不过 L1 不进入下游；失败测试自动生成回归任务并喂回，修复后通过。

### Phase 2：归因 + 分支重放

- 工作项：**补** 归因索引（§31.3-②）；diff 归因跳转；**补** 重放引擎（§31.3-④）+ 双轨迹对照视图。
- 验收：点击任意 diff 行可跳至产生它的轨迹事件与意图版本；分支重放可对比并提升。

### Phase 3：审批增强 + 记忆回写

- 工作项：**承接** harness 审批（§13）与知识库插件口；补 ADE 侧审批矩阵展示与拒绝理由回写 UI；固定注入区 UI；记忆回写管道。
- 验收：拒绝理由自动沉淀为意图约束；任务完成自动提炼经验入知识库。

---

## 10. 风险与开放问题

| # | 风险/问题 | 缓解方向 |
|---|---|---|
| R1 | **重放的确定性**：外部工具（网络/时间）结果不可复现 | 记录工具输出为事实；重放时默认用历史输出，标注「重放假设」 |
| R2 | **成本失控**：长任务 token/费用 | 每任务预算 + 成本面板 + 门控付费 API（7.2） |
| R3 | **上下文爆炸** | 固定注入区上限 + LRU 回收 + 占用可视化 |
| R4 | **多 agent 写冲突** | 接管锁（人机）；agent 间按任务分片 + 写锁 |
| R5 | **轨迹隐私**：工具输出可能含敏感信息 | 密钥脱敏（7.4）+ 审计只读角色 |
| R6 | 开放问题：分支提升后的**合并语义**（旧分支引用是否失效） | 与 git 历史对齐：分支提升 = 新提交，旧分支归档 |

---

## 附录：与概念稿/DSH/Rust Harness 的对照

| 概念稿章节 | 详细设计落点 |
|---|---|
| 概念稿 §2 六面板 | 本文 §1.1 架构、§3 界面 |
| 概念稿 §5 追踪（DAG/四层/分支重放） | 本文 §2.3 TraceEvent、§3.3、§4.4 |
| 概念稿 §6 门禁 + CI | 本文 §2.4、§6.1 verifications、§9 Phase 1 |
| 概念稿 §7 意图 | 本文 §2.1 Intent、§2.2 Task |
| 概念稿 §8 审批 | 本文 §2.5、§5.2、§7 |
| 概念稿 §9 记忆 | 本文 §2.6、§9 Phase 3 |
| 概念稿 §10 DSH 差距 | 本文 §9 分阶段补齐 |
| 与 Rust Harness 的对照 | harness-rust-architecture.md §31（能力映射 + 待补差距清单；v1.1 增补） |

---

*（END）*
