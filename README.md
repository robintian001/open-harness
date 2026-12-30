# open-harness

Rust Agent Runtime — event-sourced session log + capability seams + plugin host.

Design: [`docs/harness-rust-architecture.md`](docs/harness-rust-architecture.md) v0.24.

## Status

Milestone **M7** (OTA self-update + first-class Skills + audit wire + Web UI
Skills panel) has landed at version `0.7.0`. It follows **M6**
(protocol-surface close-out, `0.6.0`), which itself follows M1 (vertical slice,
`0.1.0`), M2 (concurrency, durability, real tools, metering, `0.2.0`), M3
(JSON-RPC/WS server + security foundation, `0.3.0`), M4 (plugin host +
multi-agent orchestration, `0.4.0`) and M5 (access authentication +
frontend-facing surface, `0.5.0`).
**M7 ran A1 … C3 on the same `0.6.0` and settled with a single `0.7.0` bump at
C3** (tag `m7-complete`): the A-line closed the OTA loop (signed manifest +
ed25519 trust primitives, plugin hot-replace, core self-update + session
recovery, canary/rollback/offline channel, the `update/*` RPC group + SDK +
telemetry instruments), the B-line made Skills first-class (data model + V14 +
four event kinds, filesystem discoverer, AgentLoop injection + `SkillTool`, the
`skill/*` RPC group + SDK + CLI + install channel), and C wrapped up (`audit/*`
wire read surface, the Web UI Skills panel, the version settlement). See the
"What M7 added" section below and §36 in `docs/harness-rust-architecture.md`
for the code-as-truth ledger (42 registered RPC methods, 38 event kinds,
`SCHEMA_VERSION` 14, 14 crates).

The prior milestone **M6** (protocol-surface close-out, `0.6.0`).
**M6 ran PR-1 … PR-G on the same `0.5.0` and settled with a single `0.6.0`
bump at PR-G** (tag `m6-complete`): PR-1 landed the §27 scope tree and the write
side of tenancy, PR-2 wired scope validation into every trust boundary and pushed
tenant visibility filtering into SQL, PR-3 delivered the event identity + DAG
truth + the §22.1 `checkpoint_wait` suspension point (making error code 1011
reachable for the first time). The close-out round then followed: PR-A gave the
three consumers (SDK / UI / CLI) the checkpoint surface and corrected the
reconciliation ledger, PR-B landed §18 observability — the new `harness-telemetry`
crate plus a tamper-evident audit chain in `harness-persist` — PR-C completed
§17.2 (the last two session event kinds, `system/message@1` and
`session/end-seed@1`, both with real producers) and §17.4's payload migration
chain as pure functions, PR-D built the §32 attribution index, PR-E the §33 gate
runner (making 1009 reachable) and PR-F the §34 replay engine + snapshot store
(making 1010 reachable and finally giving `branch` a producer), and PR-G delivered
the `intent/*` / `task/*` RPC group (making 1008 reachable), removed the
`#[deprecated] SessionLog` alias and bumped the workspace to `0.6.0`. For a
code-as-truth ledger *as settled at M6* (31 of the §24 methods, 27 event kinds,
`SCHEMA_VERSION` 12 — §36 has since advanced to the M7 `42 / 37 / 14` ledger
noted above) lives in **§36 (implementation-status
reconciliation)** in `docs/harness-rust-architecture.md` — the design doc's "done"
markers mean *specified*, not *implemented*. Current workspace (14 crates):

| crate                 | role                                                        |
|-----------------------|-------------------------------------------------------------|
| `harness-core`        | event model, session, agent loop, persistence/context traits |
| `harness-llm`         | `LlmAdapter` backends — OpenAI-compatible + mock             |
| `harness-tools`       | registry + 7-stage pipeline + `fs.read/write/list/grep`, `bash`  |
| `harness-persist`     | SQLite (WAL) source of truth + JSONL export/import          |
| `harness-sandbox`     | `Sandbox` backends — `local` and `bwrap`                    |
| `harness-context`     | token metering, window budget, compaction, spill store      |
| `harness-security`    | credential vault + approval policy engine + secret redaction |
| `harness-server`      | axum JSON-RPC 2.0 over WebSocket (§24, L2 access) + JWT auth (`POST /auth/token`) + health probes (`/healthz`, `/readyz`) + SIGTERM graceful drain |
| `harness-mcp`         | HTTP/SSE Model Context Protocol server (§26, `initialize`/`tools/list`/`tools/call`) |
| `harness-plugin`      | plugin host — static registry + capability checks; wasmtime component host behind `wasm` (§5.3, §30) |
| `harness-orchestration` | sub-agents, agent teams, workflow DAG, goal state machine, Intent/Task (§14) |
| `harness-telemetry`   | §18 OpenTelemetry pipeline — `tracing` layer + OTLP exporter, span/metric vocabulary, `Metrics` implementing core's `UsageSink` |
| `harness-update`      | §11 / §25 OTA self-update — signed `UpdateManifest` + ed25519 verify, `Fetcher` (http/`file://`/offline dir), atomic `applier` + rollback, `Updater` check/apply/status/resume state machine, §27 canary rollout gate |
| `harness-cli`         | `harness-cli chat / session / tools / plugin / agent / team / workflow / goal` entrypoint |

Beyond the Rust workspace, M5 ships three front-end artifacts under the repo root:
`sdk/` (`@open-harness/sdk`, a TypeScript client for the §24 protocol), `ui/` (a
React/TS SPA built with Vite that consumes the SDK) and `desktop/` (a Tauri v2
shell wrapping the same SPA — a standalone cargo project excluded from the
workspace so its heavy native deps stay out of the main CI/MSRV/deny gates).

M1 acceptance — a scripted turn that calls one tool and appends every
event to the session log — is now covered against the durable backend by
`crates/harness-cli/tests/e2e.rs::golden_mock_chat_emits_expected_event_sequence`
(SQLite write, reopen-and-read, JSONL round-trip).

## What M2 added

- **SQLite is the only source of truth** (§5.4). WAL mode, versioned schema
  migrations, `events` / `session_meta` / `session_projection` /
  `replay_snapshots` (table reserved for M8). Seq and ts — and, since M6 PR-3,
  the event's random `event_id` — are assigned inside a
  `BEGIN IMMEDIATE` transaction, so concurrent sessions cannot collide.
  JSONL survives as an export/import codec (`session export --out FILE`).
- **Multi-session concurrency** (§7-2): one turn per session (a second attempt
  gets `Busy` / RPC 1007), parallel `tool_call` execution bounded by
  `HARNESS_TOOL_CONCURRENCY`, and `Session::subscribe()` for live event fan-out.
- **Streaming** (§7-2): `start_turn` returns a `TurnHandle` carrying
  `TurnUpdate`s on a non-durable channel — chunks are display-only, the log
  still stores one complete `assistant/message@1`.
- **Failure, retry, cancellation** (§7-2, §15.2): `assistant/attempt@1` per
  attempt, exponential backoff for retryable LLM errors, `CancellationToken`
  per turn, and `session cancel <id>` closing a turn a dead process abandoned.
- **Real tools behind a sandbox** (§5.2, §23): the seven-stage pipeline
  `dispatch → validate → capability → sandbox_prepare → execute → post_process
  → record` (`approval` is an M3 slot), `LocalSandbox` everywhere and
  `BwrapSandbox` on Linux with an automatic fallback.
- **Token metering and basic compaction** (§12): `request/context@1.tokens`
  comes from an injectable estimator, provider-reported usage is accumulated
  into `TurnOutcome::usage` and `session_meta`, and an over-budget history is
  folded at most once per turn into a `compaction/apply@1` whose summary body
  lives in the spill directory.

## What M3 added

- **Security foundation** (§13): `harness-security` gives an encrypted credential
  vault, an approval policy engine, and secret redaction; the tool pipeline's
  `approval` stage (the former M3 slot in the seven-stage §23 pipeline) is wired
  up, and two events `approval/request@1` / `approval/decision@1` joined the log.
- **L2 server** (§24): `harness-server` exposes the runtime over JSON-RPC 2.0 on
  WebSocket, so external consumers drive sessions cross-process instead of only
  embedding the crates (L1).
- **Event bus + hooks** (§5.1, §22): an `EventBus` for live fan-out and a
  `HookRegistry` for turn lifecycle interception.
- **Layered config** (§21): a five-layer figment stack (defaults → file →
  profile → env → `--set`) replaces ad-hoc parsing; the API key lives only in an
  env var name, never in the config file (§13 red line).

## What M4 added

- **Plugin host** (§5.3, §30): `harness-plugin` ships a compile-time static
  registration macro plus capability declaration/validation, and a full wasmtime
  component host behind the optional `wasm` feature (WIT interface,
  capability-gated imports, epoch + memory resource limits). The default build
  needs no wasm toolchain.
- **Multi-agent orchestration** (§14): `harness-orchestration` runs sub-agents
  (`fork` / `spawn`, in-process only for now, with depth/concurrency/cancellation
  guards), agent teams with task assignment, a topologically-scheduled workflow
  DAG (pipeline + barrier phases), a goal state machine, and Intent/Task stores.
- **Eight orchestration events** (§17.3): `subagent/spawn@1`,
  `subagent/result@1`, `team/assign@1`, `workflow/phase@1`, `task/state@1`,
  `intent/version@1`, `checkpoint/hit@1`, `goal/state@1` — total payload kinds
  grow 14 → 22. Kinds and error codes are append-only, so this stays
  backward-compatible.
- Orchestration and plugins are exposed at the library layer and through new
  `harness-cli` subcommands; the `harness-server` `intent/*` / `task/*` RPC is
  deferred to M6 (§31.3).

## What M5 added

- **Access authentication** (§16, §24): `harness-core` gains an `[auth]` config
  section (`AuthConfig` / `JwtAlg` — `Hmac` | `Ed25519` | `Rs256`); the signing
  key is only ever an env var name, never a value in the config (§13 red line).
  `harness-server` self-issues JWTs via `POST /auth/token` and verifies them on
  the WS handshake, deriving the tenant **scope only from the verified claim**
  (`scope` → `sub` → `default_scope`) instead of trusting a client-supplied
  scope. `session/list` is filtered by scope; `enforce = false` keeps the M3
  `--token` / `--insecure` single-tenant path intact. No new protocol kinds or
  error codes were introduced — only the transport/auth layer grew.
- **MCP server** (§26): the new `harness-mcp` crate exposes the tool registry
  over HTTP + SSE using a hand-written JSON-RPC subset (`initialize` /
  `tools/list` / `tools/call`), gated by the same `[auth]` JWT tenancy.
- **TypeScript SDK** (§26): `@open-harness/sdk` (top-level `sdk/`) — a
  `HarnessClient` mirroring the §24 method table plus `fetchToken`; published as
  an npm package, not a cargo member.
- **Web UI + desktop shell**: `ui/` is a React/Vite SPA (login → connect →
  sessions → live event stream → tool/approval panels) built on the SDK; `desktop/`
  wraps the same SPA in a Tauri v2 shell (excluded from the workspace).

## What M6 landed (PR-1 … PR-G, settled at `0.6.0`)

The first M6 PR (still version `0.5.0` — no bump until the milestone closes)
turns the §27 scope tree from a design sketch into real code and closes the
**write** side of §16 tenancy:

- **Scope tree API** (§27): `ScopeId` gains `parse` / `segments` / `tenant` /
  `product` / `leaf` / `depth` / `child` / `parent` / `is_ancestor_of` /
  `is_descendant_of` / `can_access(target, tree)`, plus `assert_access` and a
  `Scope = ScopeId` alias. New `ScopeError` and `CoreError::ScopeDenied` map to
  the **existing** `SCOPE_DENIED` (1003) — no new wire code, event kind, or
  serialization change.
- **Scoped-create** (§16): sessions are created in the *connection's* tenant
  instead of a hardcoded `local/default`. `SessionManager` is now tenant-aware
  (`with_tenancy`, `create_in`, `open_in`, `get_in`, `list_in`), treats the
  persisted `session_meta.scope` as authoritative — which also closes a real
  hole where an idempotent `ensure_session` reopen could desynchronise a cached
  handle's scope past the `require_scope` gate — and gates cached handles too.
- **Hierarchical visibility, opt-in**: `[auth].scope_tree = false` (default,
  exact-match semantics identical to M3/M5) or `true`, which lets an ancestor
  scope read, drive and subscribe to its descendants. Both modes are covered by
  end-to-end tests.
- **Propagation**: `EventBus::subscribe_scoped(scope, tree)` (the MCP SSE stream
  follows `[auth].scope_tree`), and `harness-orchestration` sub-agent sessions
  inherit the parent session's tenant — a cross-tenant `fork` is refused.
- **Deprecation**: the M3 legacy handshake's self-declared `auth.params.scope`
  still works but logs a `WARN` and is scheduled for removal in M7.

The second M6 PR closes the remaining tenancy gaps — the §27 validators finally
got plugged into the trust boundaries, and listing got pushed down to SQL (still
version `0.5.0`, still no protocol change):

- **Scope parsing at every boundary**: `AuthConfig::parsed_default_scope()` is
  new, and `ScopeId::parse` now guards the config default (validated once during
  `ServerBuilder::build()`, so a bad `default_scope` fails startup with
  `CoreError::Config`), the verified JWT claim, the legacy self-declared scope,
  the scope a wasm plugin passes in from its guest side (the grant set is
  exact-match, so this layer is defence in depth — validating the scopes a
  *manifest declares* is still open), and the MCP default.
  Previously all of these accepted malformed paths silently.
- **No silent fallback**: `scope_from_claims` returns `Result`; a claim whose
  `scope`/`sub` is not path-safe is refused with `UNAUTHORIZED` (1002) rather
  than merged into the default tenant — so different principals cannot end up
  sharing one partition by accident.
- **SQL-side visibility**: `SqlitePersistence::list_sessions_visible` overrides
  the trait's in-memory default with `substr`/`length`, matching the §27 segment
  rule byte-exactly. `LIKE` is deliberately avoided (it folds ASCII case, so
  `org` would match `Org/Team-A`) and `GLOB` too (it has no escape character, so
  a `*` stored by a legacy row would widen the match). An equivalence test drives
  both backends over the same fixture so they cannot drift.
- **Tests**: `crates/harness-persist/tests/tenancy.rs` (4 cases) plus an
  end-to-end case asserting a malformed scope is refused at every boundary.
- **Deliberately deferred**: removing the `#[deprecated] SessionLog` alias. It is
  a public API break and would require a version bump, so it waits for the M6
  close-out (`0.6.0`). The same settlement covers PR-3's `append` signature
  change and the removal of `Session::append_with_parent`.

The third M6 PR stops *declaring* protocol fields that nothing produces and
starts *filling* them (still `0.5.0`, still no new event kind or error code):

- **Event identity** (§17.1): `SessionEvent` gains `event_id: Option<EventId>`,
  minted by the backend inside the append transaction — the same place `seq` and
  `ts` are assigned — so `§14.3 at_event_id`, `§15.3 ReplaySnapshot.event_id` and
  `parent_event_id` can finally point at a real event. Events built purely in
  memory (`EventBuilder` fixtures, projection repairs) have none. Ids are
  *random*, not derived from `(session, seq)`, because JSONL import renumbers
  dense seqs and derived ids would orphan every parent link. `resolve_event(id)`
  (trait default: linear scan; SQLite: indexed lookup) turns an id back into a
  `seq`.
- **A real write channel** (§17.1): `EventDraft{event_id, parent, branch, task_id,
  intent}` replaces the fourth `append` parameter (**breaking signature** — a
  consumer-supplied backend must mint `event_id` itself). `Session::append` is now
  a thin `append_draft(&EventDraft::default())` shell. JSONL import preserves the
  source identity verbatim, which also fixes a pre-existing bug where import
  silently dropped `branch` and `intent_version`.
- **DAG truth** (§17.1): the agent loop keeps `TurnAnchors` and fills every
  event's parent from the rule table in the architecture doc (retries are
  *siblings* under `request/header@1`, not a chain). Links are built within one
  session only — events are sharded per session, so a cross-session id could
  never resolve.
- **Attribution truth** (§14): `Session::set_attribution` is a sticky slot the
  backend consults when a draft leaves `task_id` / `intent_version` unset, and
  `harness-orchestration` (create/revise intent, transit/assign task) is its real
  producer — `create_intent` no longer swallows a write error.
- **Schema** (§15.2, §17.4): migrations V2/V3 add the envelope columns plus the
  armed `checkpoints` table (`SCHEMA_VERSION` 5 → 7), with a new `POST_MIGRATIONS`
  hook that backfills existing rows' ids in Rust (deterministic, idempotent). A
  legacy database upgrades in place and stays readable.
- **Suspension point** (§22.1): new `harness-core::checkpoint`
  (`Checkpoint` / `CheckpointStatus` / `CheckpointStore` / `CheckpointWatch`) and
  the `checkpoint/set` / `checkpoint/clear` / `checkpoint/release` methods
  (**12 → 15 registered**). A hit parks the turn *in place* — still holding the
  session slot — so `session/send` answers **1011 `CHECKPOINT_WAITING`** rather
  than `BUSY` 1007; that ordering is what makes the code reachable, and an
  end-to-end test locks it. `agent/pre-checkpoint` fires for real for the first
  time (it may rewrite the release directive; `Reject` downgrades to stop). No
  answer by `[session].checkpoint_timeout` takes the conservative branch: the
  checkpoint is cleared and the turn ends `interrupted` with `error.code = 1011`
  — an unanswered gate is never silently walked through.
- **What is *not* claimed**: `branch` is now readable and writable, but nothing
  in the runtime produces a non-`main` branch (§34 has not started) — the channel
  exists, the capability does not. §32 attribution, §33 gate and §34 replay
  remain PR-4/PR-5 work, so 1008 / 1009 / 1010 / 1012 stay unreachable and the
  `intent/*`, `task/*`, `update/*` method groups still answer `-32601`.

The first close-out PR (PR-A) finished the *consumer* half of `checkpoint/*`,
which existed only on the server side before (still `0.5.0`, still 15 methods):

- **SDK** (§26): `checkpointSet` / `checkpointClear` / `checkpointRelease` plus
  `CheckpointStatus`, `ReleaseNext` (request) and `ReleaseNextEcho` (reply, which
  only ever says `advance|hold`); `Codes` now carries the whole §24.2 table, so
  1006 and 1008–1012 are nameable from TypeScript.
- **UI**: error **1011 is no longer shown as an unknown failure** — it drives a
  suspension panel (continue / insert instruction / stop), and `checkpoint/hit@1`
  notifications add a transition badge to the event timeline.
- **CLI**: a `checkpoint {arm|list|clear|release}` subcommand; `chat` polls the
  durable checkpoint state every 200 ms, so arming or releasing from *another*
  process parks and resumes a running turn, and a second run against a session
  held by an unanswered gate is refused instead of silently queueing.

The second close-out PR (PR-B) is §18 observability, the one place this round
adds a crate:

- **Traces**: `harness-telemetry` builds the subscriber from `[telemetry]` and
  exports over OTLP HTTP only when `otlp_endpoint` is set — the default exports
  nothing, so enabling tracing never creates an outbound connection by accident.
  The span vocabulary (`rpc` → `turn` → `step` → `tool`, plus `llm.request`,
  `compaction`, `approval`, `subagent.spawn`) lives in one file and the core opens
  the tree with plain `tracing` macros, so **`harness-core` still depends on no
  OTel crate**; a grep for `opentelemetry` under `crates/harness-core/src` must
  stay empty.
- **Metrics**: the 12 §18 instrument names are declared once in
  `harness-telemetry::metrics` and recorded by the hosts. `harness.token.*` cannot
  come from the event log, so it arrives through
  `harness_core::observability::UsageSink`, a trait the core owns and `Metrics`
  implements; `harness.sessions.active` and `harness.token.budget_remaining` are
  gauges because a turn *reports* a reading rather than spending a delta.
- **Audit** (§18 tamper-evidence): migration **V8** adds `audit`, where every row
  stores `hash = sha256(prev_hash || canonical_row)` per scope chain, and
  `BEFORE UPDATE` / `BEFORE DELETE` triggers reject rewriting at the schema layer
  — not merely in the Rust API. `session/start|cancel|export`, `tools/call`,
  `approval/decision`, the three `checkpoint/*` transitions and cross-tenant
  refusals (1003) are written, from all three front doors: server, MCP and CLI.
- **Not claimed**: `harness.update.*` metrics (M7 has no update state machine),
  online acceptance against a real collector, and audit export over the wire —
  §24.1 has no `audit/*` method, so reading a chain is a host-side call today.

The third close-out PR (PR-C) finishes the event model itself — §17.2's two
missing kinds and §17.4's replay-as-pure-function rule, with no new crate:

- **`system/message@1`**: text the harness puts into the conversation in its own
  voice now has a kind, and it folds into the derived history as a `Role::System`
  turn. Three real producers, not fixtures: the compaction notice
  (`reason=prompt_segment`), the per-turn step cap and the crash-recovery
  statement (`reason=policy`). Before this, a replay could not tell a harness
  statement from a model statement.
- **`session/end-seed@1`**: the frame a derived history stops at. `Session::close`
  writes it into the durable log (idempotent, and the log stays appendable);
  `session/export` appends one to the *stream* only, because exporting must never
  close a live session. Re-import drops the `exported` seal (counted as
  `ImportReport.sealed`) and keeps a `closed` one as the boundary. The projection
  cache parks its watermark at the seed, so §19's "cache == cold replay" still
  holds after a close.
- **§17.4 payload chain** (`harness-core::event`'s new `migrate` module): stepwise,
  pure and additive. `@0 → @1` is real read compatibility — pre-§17.1 exports spell
  kinds without `@n` and carry neither `branch` nor `scope`, so they do not
  deserialize at all today. `@1 → @2` is *declared but unpublished*: renaming a
  shipped kind is a wire break that owes a version bump (§35.3), so the chain can
  produce the frame while no producer writes it. `harness-persist`'s import path now
  runs the chain, and a frame that is intact but unreadable-by-version is a hard
  error rather than a silent truncation.
- **Kinds 22 → 24**, mirrored in `@open-harness/sdk` as an exported `EVENT_KINDS`
  `as const` array (the §36.4 check diffs the two lists directly). No new RPC
  method, no error-code change, and `SCHEMA_VERSION` stays **8** — this PR touches
  payloads, not DDL.

The fourth close-out PR (PR-D) builds the §32 attribution index **inside
`harness-core` + `harness-persist`** — no new crate (still `0.5.0`):

- **`file/change@1`** (§17.3): the tool pipeline's `post_process` stage diffs a
  write against the prior file (`similar`) and the loop appends one attributed
  change per touched file, keyed by a new `ChangeId`.
- **Lookup + history** (§24): `attribution/lookup(session, file, line)` and
  `attribution/history` RPC, backed by migrations V9/V10 (`SCHEMA_VERSION` → 10).
  An empty range is a first-class verdict ("no attributed change covers this"),
  not a miss — the SDK carries `rangeIsEmpty()` / `rangeCovers()` so both sides
  read the same rule. **1012 `ATTRIBUTION_STALE`** becomes reachable.
- **Release budget** (§20): `attribution_budgets` asserts lookup stays under 5 ms
  over 10⁵ blocks and a cold index rebuild under 3 s (release profile, CI perf job).

The fifth close-out PR (PR-E) delivers the §33 gate runner, again **in core +
`harness-tools`** rather than a new crate (still `0.5.0`):

- **`gate/result@1`** (§17.3): L0–L3 verification levels; `harness-tools`
  reuses the sandbox to run the commands, and an unfinished run publishes
  nothing — `pending`/`running` are *not* a verdict.
- **RPC + DAG** (§24): `gate/run` / `gate/status` / `gate/list`, migration V11
  (`SCHEMA_VERSION` → 11). A task whose prerequisite bar is unmet is refused
  **1009 `TASK_GATE_UNMET`** — an adjudication, not a retryable failure; the same
  sentence also arrives as a `gate/list` `blocked` reply, so it has two exits.
- **Release budget** (§20): `gate_l0_under_100ms` / `gate_l1_startup_under_5s`.

The sixth close-out PR (PR-F) ships the §34 replay engine and the §15.3 snapshot
store, once more without a dedicated crate (still `0.5.0`):

- **`session/branch_promoted@1`** (§17.3): replay runs from an anchor under a new
  instruction, produces a branch, and promotion appends onto `main` — **this is
  the runtime's first non-`main` `branch` producer**, so the §36.2 branch row moves
  from half-done to `[code]` (the capability is *replay-scoped*, not general
  forking).
- **Read-only branches** (§24): `replay/start` / `replay/status` / `replay/diff` /
  `replay/promote`, migration V12 (`SCHEMA_VERSION` → **12**). Writing to an
  un-promoted branch raises **1010 `REPLAY_READONLY`** via
  `Session::ensure_writable`; the correct response is `replay/promote`, not a retry.
  `SnapshotStore` (save/load/gc/checksum) lets derived history start from a
  snapshot, and a checksum mismatch falls back to full replay.
- **Release budget** (§20): `replay_start_under_2s` / `replay_diff_under_500ms` /
  `snapshot_save_under_200ms`, plus the §19 branch-diff and snapshot-consistency
  contract tests.

The final close-out PR (PR-G) is the API settlement and the **`0.5.0` → `0.6.0`
bump** — one commit, the only place this milestone tags and pushes:

- **`intent/*` + `task/*` RPC** (§24.1): `intent/create` / `intent/get` /
  `intent/list` / `intent/update` and `task/list` / `task/get` / `task/state/set`
  (**24 → 31 registered**). `harness-server` depends on `harness-orchestration`
  for the first time — the read projection hangs off a per-session lazily built
  `Orchestrator`, while the durable source of truth stays the event stream
  (`intent/version@1` / `task/state@1`, kinds both pre-existing — **PR-G adds no
  new kind**). There is no `task/create`: tasks are born in the loop / sub-agents.
- **1008 `INTENT_VERSION_STALE` becomes reachable** (its first and only
  production point): `intent/update` refuses a silent intent-chain fork when the
  client's `intent_version` trails the head; a version *ahead* of head is a bad
  anchor and returns `-32602` instead.
- **API settlement**: the `#[deprecated] pub use Session as SessionLog` alias is
  removed, so PR-3's `EventDraft` breaking signature and the deletion of
  `append_with_parent` take effect with the release. Consumer doc §8 moves from
  "pending inside 0.5.0" to "settled at 0.6.0".
- **SDK** (§26): `intentCreate/Get/List/Update` + `taskList/Get/StateSet` (9
  types) — SDK wrapper count now **31 = server registrations 31**.
- **Still `-32601`**: the three `update/*` methods, which belong to **M7** (OTA,
  §11) — deliberately out of M6.

## What M7 landed (A1 … C3, settled at `0.7.0`)

M7 ran two lines in parallel plus a close-out, all on `0.6.0` until a single
`0.7.0` bump at C3 (tag `m7-complete`). Registered RPC methods went **31 → 42**,
event kinds **27 → 37**, `SCHEMA_VERSION` **12 → 14**, workspace crates **13 →
14** (new `harness-update`), and error codes reached **1013 / 1014 / 1015**.

**OTA line (A1 – A5) — the self-update loop, §11 / §25:**

- **A1** — new `harness-update` crate: `UpdateManifest` signed/verified with
  ed25519 (round-trip, tamper/expiry/hash-mismatch refusals), `Target{Core,
  Plugin, Skill}`, `[update]` config defaulting to `enabled = false` (zero
  outbound until turned on), and migration **V13** `update_manifests`.
- **A2** — plugin **hot-replace without downtime**: `ToolRegistry::replace/
  remove`, a shared `Arc<RwLock<ToolRegistry>>`, `GrantedTool` revocation so a
  swapped-out plugin's stale handle returns `PluginUnavailable` (never entering
  retired code); event kinds `plugin/loaded@1` / `plugin/unloaded@1`.
- **A3** — core self-update state machine (`Updater::check/apply/status/
  resume_pending`, atomic `.new`→`.old` swap), session recovery across restart,
  and CLI `update check|apply|status`.
- **A4** — canary rollout gate (all / none / scope-allowlist by `ScopeId`),
  reversible `rollback` (+ `update/rollback@1`), and an offline `file://` /
  `offline_dir` fetch channel.
- **A5** — the `update/{check,apply,rollback,status}` RPC group + SDK wrappers +
  four `harness.update.*` telemetry instruments; a disabled/no-backend
  `apply`/`rollback` returns **1013 `UPDATE_UNAVAILABLE`** (the zero-outbound red
  line carried onto the wire).

**Skills line (B1 – B4) — Skills become first-class, §11:**

- **B1** — `harness-core::skill`: `Skill` / `SkillMeta` (YAML frontmatter) /
  `SkillSource{Filesystem, Plugin}` / `SkillRegistry` + `SharedSkillRegistry`,
  four kinds `skill/{loaded,unloaded,invoked,toggle}@1`, migration **V14**
  `skills` (plugin-sourced rows only; filesystem skills are re-scanned).
- **B2** — filesystem discoverer (`<root>/*/SKILL.md`, non-recursive, project
  overrides user) behind `SkillsConfig`.
- **B3** — `AgentLoop` injects enabled-skill summaries as a system turn and
  exposes each enabled skill as a `SkillTool` (reusing the §23 pipeline, so §13
  approval applies); a matched call appends `skill/invoked@1`.
- **B4** — the `skill/{list,get,toggle,install,uninstall}` RPC group + SDK +
  CLI; `install` promotes a plugin's durable skills into the live registry (the
  A2 seam). Unknown/cross-scope id → **1014 `SKILL_NOT_FOUND`**; enabling an inert
  skill (its `allowed_tools` name no loaded tool) → **1015 `SKILL_DENIED`**.

**Close-out (C1 – C3):**

- **C1** — the `audit/{list,verify}` wire read surface (§18): `list` returns a
  scope's tamper-evident chain rows, `verify` re-hashes it and reports the first
  broken link. Read-only and audit-silent; the read contract goes through a new
  core `AuditReader` trait (server never names SQLite, upholding the §18 red
  line); memory backend / `audit_enabled = false` answers `available: false`.
- **C2** — the Web UI **Skills panel** (9th Inspector tab): a `SkillsState`
  slice + five `useHarness` wrappers over the existing `skill/*` methods, with a
  live enable/disable switch, body preview, plugin install/uninstall and a
  stream-driven invoked history — no new RPC/SDK/kind/schema.
- **C3** — the `0.6.0` → `0.7.0` settlement across the workspace, SDK, UI, and
  desktop package metadata + lockfiles.

## Build & Run

Rust **1.94** is the MSRV (`workspace.package.rust-version`) — the floor the
resolved dependency tree imposes, `sqlx` 0.9 being the binding constraint (0.9
rather than 0.8 because 0.8 pins a bundled SQLite affected by RUSTSEC-2026-0459).
CI checks it in a dedicated `msrv` job; development stays on `stable` via
`rust-toolchain.toml`.

```bash
cargo build --workspace
cargo test  --workspace
# §20 latency gate (projection over 10k events) — run it in release
cargo test  --release -p harness-persist -- --nocapture
cargo run   -p harness-cli -- chat --provider mock -- "读 README.md 内容"
cargo run   -p harness-cli -- chat --provider mock --no-stream -- "读 README.md 内容"
cargo run   -p harness-cli -- session list
cargo run   -p harness-cli -- session export <session-id> --out archive.jsonl
cargo run   -p harness-cli -- session cancel <session-id>
cargo run   -p harness-cli -- tools list
HARNESS_ENABLE_BASH=1 cargo run -p harness-cli -- chat --provider mock -- "列出 README 并用 bash 统计行数"

# M3: L2 server (JSON-RPC over WebSocket)
cargo run   -p harness-server

# M5: JWT access auth (enforced) — signing key lives only in the named env var
#   [auth] section: enforce=true, alg="hmac", secret_env="HARNESS_AUTH_SECRET", ...
HARNESS_AUTH_SECRET=devsecret cargo run -p harness-server    # POST /auth/token + Bearer WS
# M5: MCP server (HTTP + SSE) over the same [auth] tenancy
cargo run   -p harness-mcp -- --host 127.0.0.1 --port 8766

# M5: front-end artifacts (own toolchains, not cargo members)
cd sdk     && npm install && npm run build && npm test   # @open-harness/sdk
cd ../ui    && npm install && npm run build && npm test   # React SPA (consumes the SDK)
cd ../desktop && npm install && npm run dev               # Tauri v2 shell (needs system WebView; see desktop/README.md)

# M4: plugin host
cargo run   -p harness-cli -- plugin list                 # static + [plugins] declarations
cargo run   -p harness-cli -- plugin load --manifest p.json   # validate a manifest -> capability grant
cargo build -p harness-plugin --features wasm             # wasmtime component host (opt-in)

# M4: multi-agent orchestration (spec is a positional arg, not a flag)
cargo run   -p harness-cli -- agent spawn  -- "子任务：分析日志"
cargo run   -p harness-cli -- agent fork   --resume <session-id> -- "继续"
cargo run   -p harness-cli -- team assign  --role worker --task "写模块A"
cargo run   -p harness-cli -- workflow run workflow.toml
cargo run   -p harness-cli -- goal status  --resume <session-id>
```

Environment overrides (see `harness_core::config`):

- `HARNESS_LLM_PROVIDER=mock|openai`
- `HARNESS_LLM_BASE_URL=https://api.openai.com/v1`
- `HARNESS_LLM_MODEL=gpt-4o-mini`
- `HARNESS_LLM_API_KEY_ENV=OPENAI_API_KEY`
- `HARNESS_SESSION_DIR=.harness/sessions`
- `HARNESS_WORKSPACE=.`
- `HARNESS_STORAGE_BACKEND=sqlite|memory`
- `HARNESS_SANDBOX_BACKEND=auto|local|bwrap`
- `HARNESS_ENABLE_BASH=1` — register and enable the `bash` tool
- `HARNESS_SERVER__SHUTDOWN_GRACE_SECS=<n>` — `[server]` graceful-shutdown drain window on SIGTERM/Ctrl-C (default `10`): refuse new turns (`session/send`→1007, `/readyz`→503), wait for in-flight turns, then close connections
- `HARNESS_TOOL_CONCURRENCY=<n>` — parallel tool calls per turn
- `HARNESS_WINDOW_TOKENS=<n>` — context window the budget is measured against
- `HARNESS_COMPACTION=basic|off`
- `HARNESS_SPILL_DIR=<path>` — where compaction summaries are stored
- `RUST_LOG=warn` — CLI logging goes to stderr so `--json` stdout stays an event stream

The API key itself is **never** stored in the config file; only the env var
name lives there (§13 red line).

### Sandbox dependency

`bash` runs inside [bubblewrap](https://github.com/containers/bubblewrap)
(`bwrap`) on Linux. It is probed at runtime: when `bwrap` is missing or cannot
create user namespaces, the CLI logs a warning and falls back to
`LocalSandbox`, which still enforces cwd, environment whitelist, timeout and
output caps. The escape tests skip themselves when no usable `bwrap` is
present, so CI never depends on it. Windows and macOS use `LocalSandbox` only.

## Repository boundary

`open-harness` is standalone (architecture doc §35). Consumers depend on it
through `Cargo.toml` version ranges; the runtime contract is JSON-RPC 2.0
over WebSocket (§24) plus the thin SDK (§26). No product name (ADE or
otherwise) may appear under `crates/**` outside this README and `docs/`.

## What M8-A added (orchestration tools on the agent loop)

M8-A wires the existing `harness-orchestration` components (SubAgentCoordinator,
Orchestrator, Workflow DAG) into the LLM-visible tool surface so a running turn
can plan, delegate and gate without leaving the loop. Four phases, all landed
in this repo on top of `0.7.0`:

- **`agent.spawn` / `task.create` / `task.transit`** — three tools registered by
  `register_orchestration_tools*` (`crates/harness-orchestration/src/tools.rs`)
  into the shared `ToolRegistry`. Server `ServerBuilder::build()` and CLI
  `orchestration_stack()` both plug them in through the same assembly function.
  `task.transit` inherits §33 gate enforcement for free — entering `Running`
  with an unmet bar returns `TASK_GATE_UNMET` (`CoreError::TaskGateUnmet`, wire
  code `1009`) that the tool re-raises as a clean `ToolError::Other`.
- **`ToolContext.session_id: Option<SessionId>`** — non-breaking field added to
  `harness-tools::ToolContext`; `run_tool_with_session` in the §23 pipeline
  fills it from the current turn. Task tools use it to look up a per-session
  `Orchestrator` through the new `SessionOrchestratorResolver` trait, which the
  server implements with a `Weak<ServerState>` (breaks the ownership cycle). All
  pre-existing built-in tools keep working because `Default` gives `None`.
- **`SubAgentPhaseRunner` + `WorkflowSpec::edge_gates`** — M8-A Phase 3 turns
  the workflow DAG's `PhaseRunner` abstraction into something that actually
  drives sub-agents. `Workflow::run` is unchanged; the new
  `Workflow::run_with_gate_check(session, runner, predicate)` consults a
  caller-supplied `GateCheck` before scheduling a downstream phase whose edge
  carries a `GateLevel`, and any unmet bar fails the run with `GATE_UNMET`
  rather than silently deferring.
- **`harness-cli workflow run --live`** — swaps the default `EchoRunner` for
  `SubAgentPhaseRunner`, so a TOML spec like
  [`examples/weekly-report.toml`](examples/weekly-report.toml) fans out real
  sub-agent turns (one per unit). The captured event stream lives in
  [`examples/fixtures/`](examples/fixtures/); design notes and API feel are in
  [`docs/orchestration-m8a-usage.md`](docs/orchestration-m8a-usage.md).

M8-A kept the event-sourcing invariants intact — no new RPC method, no new
`EventPayload` kind, `SCHEMA_VERSION` unchanged — reusing the already-shipped
`workflow/phase@1`, `subagent/spawn@1`, `subagent/result@1`, `task/state@1`,
`tool/call@1` / `tool/result@1` frames.

M8-B (pipeline relay) still adds no RPC method and no DDL, so `SCHEMA_VERSION`
stays 14, but it introduces exactly one new event kind, `workflow/unit-output@1`:
the durable copy of the per-unit relay text a downstream phase consumes (the
in-memory `{phase}/{unit}` output map, written as an event only when a unit's
output is non-empty). It is a plain append on the existing `events` table (the
`kind` column is free-form text), so replay/export hosts read it without a
migration — the §17.4 chain derives its row automatically from
`EventPayload::KINDS`.

## What comes next (M8+)

M1–M7 are on `main` (tags `m1-complete` … `m7-complete`, the last at `0.7.0`).
M7 shipped the `update/*` RPC group (OTA self-update, canary/rollback) and the
`skill/*` group, so those methods no longer answer `-32601`. Remaining roadmap
items:

- **M8** — removal of the M3 legacy handshake `auth.params.scope` (deprecated
  since M6 PR-1); publishing the §17.4 `@1 → @2` payload declaration (declared
  in M6 PR-C's chain, unpublished because renaming a shipped kind is a wire
  break); §10.4 platform acceptance, cross-platform sandbox/plugin security test
  gates, and a `SessionId` wire form carrying its scope prefix (currently enforced
  by two runtime checks).
- Later — sub-agent / plugin **separate-process** hosts (the event `host` enum is
  reserved) and further platform work.

A note on the envelope fields (`parent_event_id`, `branch`, `task_id`,
`intent_version`) and the `event_id` PR-3 added: the log mints, stores and
round-trips all five, and the agent loop plus `harness-orchestration` are real
producers for `event_id`, `parent_event_id`, `task_id` and `intent_version`.
`branch` now has a producer too, but only via the §34 replay engine (PR-F): a
replay writes a `branch_N`, and only `session/branch_promoted@1` folds it back
onto `main`. There is still **no general forking of a live session onto a branch**,
so a consumer must not build a branch-aware trajectory graph on `main` alone
(see §36 of the architecture doc). Hosts that append events outside the agent loop
must pass `EventDraft` explicitly or set `Session::set_attribution`; the defaults
will not invent a parent.

## License

Dual-licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE)
  <http://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT)
  <http://opensource.org/licenses/MIT>)

at your option. This matches `workspace.package.license = "MIT OR Apache-2.0"`;
the two texts are committed because a declared license with no accompanying text
is unusable for a consumer's legal review or distribution tooling.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this crate by you, as defined in the Apache-2.0 license, shall
be dual licensed as above, without any additional terms or conditions.
