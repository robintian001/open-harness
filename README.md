# open-harness

Rust Agent Runtime — event-sourced session log + capability seams + plugin host.

Design: [`docs/harness-rust-architecture.md`](docs/harness-rust-architecture.md) v0.17.

## Status

Milestone **M2** (concurrency, durability, real tools, metering) landed. Current workspace:

| crate              | role                                                        |
|--------------------|-------------------------------------------------------------|
| `harness-core`     | event model, session, agent loop, persistence/context traits |
| `harness-llm`      | `LlmAdapter` backends — OpenAI-compatible + mock             |
| `harness-tools`    | registry + 7-stage pipeline + `fs.read/write/list`, `bash`  |
| `harness-persist`  | SQLite (WAL) source of truth + JSONL export/import          |
| `harness-sandbox`  | `Sandbox` backends — `local` and `bwrap`                    |
| `harness-context`  | token metering, window budget, compaction, spill store      |
| `harness-cli`      | `harness-cli chat / session / tools` entrypoint             |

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

## M3 preview

The next milestone grows the axum JSON-RPC / WebSocket server (§24), the
approval flow and credential handling (§13), and the plugin host (§4).
Fields already reserved inside the event envelope (`parent_event_id`,
`branch`, `task_id`, `intent_version`) are written by the log today and start
being consumed by those subsystems.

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
