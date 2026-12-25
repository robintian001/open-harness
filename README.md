# open-harness

Rust Agent Runtime — event-sourced session log + capability seams + plugin host.

Design: [`docs/harness-rust-architecture.md`](docs/harness-rust-architecture.md) v0.21.

## Status

Milestone **M5** (access authentication + frontend-facing surface) has landed at
version `0.5.0`. It follows M1 (vertical slice, `0.1.0`), M2 (concurrency,
durability, real tools, metering, `0.2.0`), M3 (JSON-RPC/WS server + security
foundation, `0.3.0`) and M4 (plugin host + multi-agent orchestration, `0.4.0`).
**M6 is in progress on the same `0.5.0`** (no bump until the milestone closes):
PR-1 landed the §27 scope tree and the write side of tenancy, PR-2 wired scope
validation into every trust boundary and pushed tenant visibility filtering into
SQL. For a code-as-truth list of what the protocol surface actually implements
(12 of the §24 methods today), see **§36 (implementation-status reconciliation)**
in `docs/harness-rust-architecture.md` — the design doc's "done" markers mean
*specified*, not *implemented*. Current workspace (12 crates):

| crate                 | role                                                        |
|-----------------------|-------------------------------------------------------------|
| `harness-core`        | event model, session, agent loop, persistence/context traits |
| `harness-llm`         | `LlmAdapter` backends — OpenAI-compatible + mock             |
| `harness-tools`       | registry + 7-stage pipeline + `fs.read/write/list`, `bash`  |
| `harness-persist`     | SQLite (WAL) source of truth + JSONL export/import          |
| `harness-sandbox`     | `Sandbox` backends — `local` and `bwrap`                    |
| `harness-context`     | token metering, window budget, compaction, spill store      |
| `harness-security`    | credential vault + approval policy engine + secret redaction |
| `harness-server`      | axum JSON-RPC 2.0 over WebSocket (§24, L2 access) + JWT auth (`POST /auth/token`) |
| `harness-mcp`         | HTTP/SSE Model Context Protocol server (§26, `initialize`/`tools/list`/`tools/call`) |
| `harness-plugin`      | plugin host — static registry + capability checks; wasmtime component host behind `wasm` (§5.3, §30) |
| `harness-orchestration` | sub-agents, agent teams, workflow DAG, goal state machine, Intent/Task (§14) |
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
  `replay_snapshots` (table reserved for M8). Seq and ts are assigned inside a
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

## What M6 has landed (still `0.5.0`)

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
  close-out (`0.6.0`).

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

## What comes next (M6+)

M1–M5 are on `main` (tags `m1-complete` … `m5-complete`). Remaining roadmap items:

- **M6** — after PR-1 (write isolation) and PR-2 (trust-boundary validation +
  SQL filtering), what remains is protocol delivery rather than tenancy: the
  `intent/*` / `task/*` RPC group (§31.3), which also starts writing the
  session-envelope `task_id` / `intent_version` columns that today are carried
  only inside orchestration event payloads; a `SessionId` wire form carrying its
  scope prefix (currently enforced by two runtime checks); and the close-out
  bump to `0.6.0` (which is where `SessionLog` finally goes away).
- Later — sub-agent / plugin **separate-process** hosts (the event `host` enum is
  reserved), Bundle packaging / OTA (§11), and further platform work.

A note on the reserved envelope fields (`parent_event_id`, `branch`, `task_id`,
`intent_version`): the log stores and round-trips them, but **nothing in the
runtime writes a non-null value yet** — `Session::append` passes `None` and there
is no `append_with_parent` caller outside the definition. They are carried
inertly until the DAG producer lands, so consumers must not build a trajectory
graph on them yet (see §36 of the architecture doc).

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
