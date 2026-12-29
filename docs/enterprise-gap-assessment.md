# open-harness 企业级 Agent Runtime 差距评估

> 版本：v1.0（2026-12-28）
> 评估基准：工作区当前代码（M7 已落地，§24.1 注册 42 个 RPC 方法，`SCHEMA_VERSION=14`，架构文档 v0.25）
> 评估方式：基于仓库源码逐项核实（`harness-server` / `harness-security` / `harness-sandbox` / `harness-persist` / `.github/workflows/ci.yml` / `docs/harness-rust-architecture.md`），非凭印象。

## 结论先行

**架构底子很扎实，但当前是"单机个人工具 / 嵌入式运行时"的完成态，不是"企业级多租户服务"。**

要成为企业级 Agent Runtime，缺口不在功能清单，而在 **身份与治理、运行时生命周期、审计完整性、SLA 与部署形态** 四个维度。下面按严重度排序。

---

## 一、P0 —— 不补无法上生产的硬伤

### 1. 审计是 fail-open，不是合规级审计链

`crates/harness-server/src/handlers/mod.rs::audit()`：

```rust
if let Err(e) = state.audit.record(&entry).await {
    tracing::error!(error = %e, kind, "audit record lost");
}
```

**审计写入失败只打日志，请求照常成功返回。** 对企业合规（金融、医疗、SOC2）这是不可接受的——"审计丢失"本身就是需要告警 + 阻断的事件。且 audit sink 是 `Arc<dyn AuditSink>`，SQLite 后端没有持久化队列 / 重试。

**补法**：
- 审计写失败 → 请求返回 5xx（或专门的 audit-failure 错误码）+ 触发告警；
- 或引入独立审计队列（WAL + 异步落盘 + 监控积压），与业务请求解耦但保证最终一致。

### 2. 认证是企业入场券，当前只有"自签 JWT + 共享 token"

- `[auth]` 只支持 Hmac / Ed25519 / RS256 **自签** JWT，`POST /auth/token` 自己签发。没有 OIDC / OAuth2 委托人、没有 IdP 对接、没有 token 吊销 / 黑名单、没有 refresh token、没有 MFA。
- **没有 RBAC**：`Principal` 只有 `scope + actor`（`crates/harness-server/src/handlers/mod.rs`），没有角色 / 权限矩阵。`tools/call`、`gate/run`、`update/apply`、`skill/install` 都是 scope 级放行，无法表达"谁能调高危工具 / 谁能升级 / 谁能装技能"。
- MCP 通道（`crates/harness-mcp`）同受 `[auth]` 约束，但仍是同一套自签 JWT。

**补法**：接标准 IdP（OIDC 授权码流），引入 role / permission 模型（放 JWT claims 或服务端策略表），高危方法按角色二次鉴权；token 吊销用 JTI 黑名单或短 TTL + refresh。

### 3. 没有真正的健康检查端点

只有 JSON-RPC `health/ping`（`crates/harness-server/src/handlers/admin.rs`），是纯函数 `Ok(json!({"status":"ok"}))`——**不检查 SQLite pool、审计 sink、LLM 连通性、磁盘水位**。K8s `liveness/readiness` 探针、负载均衡、OTA 灰度健康回滚（§11.7 观察期"以健康检查为准"）都没有可用的依赖。

**补法**：加 HTTP `/healthz`（进程存活）和 `/readyz`（DB / 审计 / 依赖就绪），ready 失败要能进入"拒绝新 turn"状态。

> **状态（2026-12-29）**：✅ 已落地。`GET /healthz` 返回存活 `ok`；`GET /readyz` 在「未 drain 且 store 的 `SELECT 1` 探活成功」时 200，否则 503（`SessionPersistence::ping`，`harness-server/src/lib.rs::ready_http`）。既有 `/health` 保留兼容。审计 sink / LLM 连通性 / 磁盘水位尚未纳入 ready 探测。

### 4. 没有 graceful shutdown / 会话 drain

`crates/harness-server/src/main.rs`：Ctrl-C 后直接 `telemetry.shutdown()` 退出。**进行中的 turn、未刷盘的审计、未完成的工具执行会被直接切断**。§15 的崩溃恢复协议能兜底（重启后标 `interrupted`），但企业服务要求"排空再停"。

**补法**：SIGTERM → 停止接受新连接 → 等待进行中 turn 完成（带超时）→ 刷审计 → 关 DB → 退出；配合 systemd / supervisor 的 stop 超时。

> **状态（2026-12-29）**：✅ 已落地。`main.rs` 监听 Ctrl-C / SIGTERM → `start_draining`（`/readyz`→503、`session/send`→1007 BUSY）→ 在 `[server].shutdown_grace_secs`（默认 10s）内等 `active_turns` 归零 → `close_connections`（`axum::serve` 的 graceful shutdown + WS 循环退出）→ `telemetry.shutdown` 刷盘 → 有界退出。见 `harness-server/src/{main,lib,state,ws}.rs`。

---

## 二、P1 —— 决定"能不能规模化的多租户服务"的差距

### 5. 隔离只覆盖会话数据，凭据 / 审计 / 工具权限 / 配置视图没按租户分区

§16 文档说"会话数据、凭据、工具权限、配置视图、审计日志全部按 scope 划分"，但代码证据：

- `EncryptedFileStore`（`crates/harness-security/src/credentials.rs`）确实按 `scope_dir` 分目录隔离 ✅
- **审计链不分租户**：`AuditLog` 是单链（`crates/harness-persist/src/audit.rs` 链式哈希），`audit/list` 只能按 `scope` **过滤读**，但写是共享一条链。跨租户审计完整性无法独立验证（一个租户的审计可以被另一个租户的写入污染链）。
- **工具权限没有 scope 维度**：`tools/call` → `RegistryInvoker`（`crates/harness-server/src/state.rs`），工具注册表全局共享，没有按租户的可见工具集（§10.2 条件 5"服务隔离让不同产品看到不同能力集"未落地）。
- `config/get` 是全局配置视图，没有按 scope 过滤的配置视图。
- 沙箱工作区是否按租户隔离：未确认（`SandboxConfig` 单一 workspace）。

**补法**：审计按租户分链（或链内 scope 前缀 + 分租户验证 API）；工具注册表支持 scope 过滤视图；沙箱工作区按 `scope` 分区。

### 6. 凭据主密钥 = 环境变量，不符合企业密钥管理

`crates/harness-security/src/credentials.rs::from_env()`：`HARNESS_MASTER_KEY`（hex 32 字节）兜底；keyring feature 可选。**企业要求 KMS / Vault / HSM 集成、密钥轮换、硬件背书**。且 `EncryptedFileStore` 用 AAD 为空、无版本化密钥（轮换 = 全量重加密）。

**补法**：抽象 `KeyProvider` trait，接 AWS KMS / Vault transit / 本地 keyring；支持密钥版本 + 按版本解密；AAD 绑定 scope。

### 7. 沙箱跨平台承诺未兑现，且无网络 / 资源配额治理

- 代码里只有 `LocalSandbox`（受限子进程：cwd 固定、env 白名单、超时、输出上限）和 `BwrapSandbox`（Linux，`--unshare-net` 默认）。**Windows job object、macOS seatbelt、远程 exec host 都未实现**（文档明说 "land after M2"，实际没有）。
- `Sandbox::build(Auto)`（`crates/harness-sandbox/src/lib.rs`）在 bwrap 不可用时**静默降级到 local**（只 warn）——企业安全配置不允许"配置了强沙箱却自动降级"。
- 没有按工具 / 租户的 CPU / 内存 / 网络配额（wasmtime 插件有资源上限，但 bash / fs 工具没有）。

**补法**：跨平台沙箱补齐或明确支持矩阵；`Auto` 降级改为 fail-closed（或显式配置允许降级）；工具级资源配额。

### 8. 事件日志 append-only 的"不可变"缺少加密背书

§17.1 信封校验是 `[len][crc32][json]`（crc32 只防半写，**不防篡改**）；§18 审计链才是 sha256。**会话事件日志本身没有防篡改链**——企业级 agent 的会话记录（尤其涉及代码 / 凭据操作）需要完整性证明。

**补法**：事件表加哈希链（每事件存 `prev_hash`），或至少对敏感事件类型做签名；导出 JSONL 时附校验链。

---

## 三、P2 —— 运维与体验层面的差距

### 9. 可观测性有骨架但缺闭环

- 有 `harness-telemetry`（OTel span + metrics + OTLP 导出），`rpc` span 记录 `rpc.ok` / `rpc.error_code` ✅
- **缺**：结构化日志到日志平台的标准集成、trace 与审计关联 ID、指标大盘（SLO 定义：§20 只有 projection 性能预算，没有可用性 / 延迟 SLO）、审计导出 / 归档策略。

### 10. 无速率限制 / 配额 / 滥用防护

`tools/call`、`session/send`（LLM 调用 = 花钱）没有 per-tenant / per-connection 的速率限制、token 配额、并发上限。多租户公网暴露时这是成本失控和 DoS 面。

### 11. 无配置热加载与密钥轮换运行时

§21 是 figment 五层启动时层叠，`HarnessConfig` 是 `Arc` 不可变。企业需要动态配置（feature flag、限流阈值、租户策略）不重启生效。

### 12. 测试覆盖强，但缺企业级场景

CI 有 fmt / clippy / msrv / 三平台 test / deny / wasm / perf / product-neutral 八道门（`.github/workflows/ci.yml`）。但缺：
- 多租户并发压力测试；
- 审计注入故障演练（fail-open 场景）；
- 沙箱逃逸的完整攻击面测试（§8 风险表承诺的"安全测试门"归 M8，未落地）；
- 升级回滚演练（OTA 灰度只到 CLI / RPC 层）。

### 13. 前端 / 桌面端不入主门

`desktop/` 被 workspace exclude、CI 明确不带（Tauri 原生 webkit2gtk 依赖）；`ui/` + `sdk/` 有独立 npm gate。企业若以桌面形态交付，这条要重估。

---

## 四、P3 —— 锦上添花

- **多模型路由 / 降级**：`LlmAdapter` 注册表有，但没有按租户 / 成本的模型路由与故障转移策略。
- **会话级 RBAC 委派**：subagent fork 继承父租户（有），但没有"委派给同事 / 跨团队共享会话"的授权模型。
- **数据保留与 GDPR**：无会话数据 TTL、导出 / 删除的合规 API（有 `session/export`，无 `session/delete`）。
- **插件供应链治理**：wasm 插件有签名校验，但无插件来源白名单 / 签名者信任库 / 审计记录谁装的插件。

---

## 五、项目自己承认的差距（§36 对账表，供交叉验证）

架构文档 v0.22 引入的 §36 明确标注 `[spec]`（仅设计定稿未落地）的项（从已读部分）：

- §15.2 步 2 / 步 3 曾标 `[spec]`（快照验证与归因重建）——**M6 PR-F / PR-D 已清账**；
- 文档 §3 对账：`harness-format` / `harness-attribution` / `harness-gate` / `harness-replay` 四个 crate "至今仍不存在"——**PR-C/D/E/F 已把它们并进 core / persist 落地**；
- v0.21 自认未做：scope 树持久化索引 / SQL 优化、`SessionId` 带 scope 前缀的 wire 形态、M3 legacy 握手 scope 参数（标 M7 移除，现仍在）。

**要点**：项目对"实现 vs 设计"的自我对账是诚实且严格的，这本身是优点。但 §36 对账的是"协议 / 功能清单"，**不是企业级非功能需求**——健康检查、优雅停机、审计 fail-closed、RBAC、密钥管理、限流这些在架构文档里根本没有条目，属于"设计盲区"而非"未落地"。

---

## 六、优先级路线图建议

| 优先级 | 动作 | 工作量 |
|---|---|---|
| **P0-1** | 审计 fail-closed + 审计队列（保最终一致） | M |
| **P0-2** | ~~`/healthz` `/readyz` + graceful shutdown drain~~ ✅ 已落地（2026-12-29） | S |
| **P0-3** | OIDC 接入 + RBAC（角色 / 权限矩阵 + 高危方法二次鉴权） | L |
| **P1-1** | 凭据 KeyProvider 抽象（KMS / Vault + 密钥版本） | M |
| **P1-2** | 审计按租户分链 + 工具按 scope 过滤视图 | M |
| **P1-3** | 沙箱支持矩阵明确 + 降级 fail-closed + 工具资源配额 | M–L |
| **P2-1** | 限流 / 配额（按租户 × 方法 × token 预算） | M |
| **P2-2** | 事件日志哈希链 + 导出校验 | S–M |
| **P2-3** | 配置热加载 + 密钥轮换运行时 | M |
| **P2-4** | 安全测试门（沙箱逃逸攻击面、审计故障演练、多租户压力） | M |

> S = 1–2 周，M = 2–4 周，L = 1–2 月（单人全职估算）

---

## 七、一句话结论

open-harness 的**内核质量（事件溯源、租户隔离、审计链、沙箱、OTA）明显高于同类项目平均水平**，文档-代码对账也诚实；但它现在证明的是"**能跑在单机上的可靠 agent runtime**"，企业级还差"**身份治理、审计保证、生命周期管理、SLA 部署形态**"这四根柱子——其中审计 fail-open 和缺健康检查 / 优雅停机是必须先补的两块，否则任何生产环境验收都会卡住。

---

## 附录：评估中核实的关键代码位置

| 证据点 | 位置 |
|---|---|
| 审计 fail-open | `crates/harness-server/src/handlers/mod.rs`（`audit()`，`audit record lost` 分支） |
| 认证自签 JWT / 无 RBAC | `crates/harness-server/src/auth.rs`、`handlers/mod.rs::Principal`、`ws.rs`（握手） |
| 健康检查纯函数 | `crates/harness-server/src/handlers/admin.rs::ping` |
| 无 graceful drain | `crates/harness-server/src/main.rs`（Ctrl-C 直接退出） |
| 凭据主密钥 env | `crates/harness-security/src/credentials.rs::from_env` |
| 沙箱仅 local + bwrap、Auto 降级 | `crates/harness-sandbox/src/lib.rs`、`bwrap.rs`、`local.rs` |
| 工具注册表全局共享 | `crates/harness-server/src/state.rs`（`SharedRegistry`、`RegistryInvoker`） |
| 审计单链 | `crates/harness-persist/src/audit.rs` |
| CI 八道门 | `.github/workflows/ci.yml` |
| §36 对账 / §15.2 / §16 / §17.1 | `docs/harness-rust-architecture.md` |
