# open-harness

Rust Agent Runtime — event-sourced session log + capability seams + plugin host.

Design: [`docs/harness-rust-architecture.md`](docs/harness-rust-architecture.md) v0.17.

## Status

Milestone **M1** (vertical slice) landed. Current workspace:

| crate           | role                                                    |
|-----------------|---------------------------------------------------------|
| `harness-core`  | event model, session log, agent loop state machine      |
| `harness-llm`   | `LlmAdapter` backends — OpenAI-compatible + mock        |
| `harness-tools` | tool registry + execution pipeline + built-in `fs.read` |
| `harness-cli`   | `harness-cli chat / session / tools` entrypoint         |

M1 acceptance — a scripted turn that calls one tool and appends every
event to an append-only JSONL session log — is covered by
`crates/harness-cli/tests/e2e.rs::golden_mock_chat_emits_expected_event_sequence`.

## Build & Run

```bash
cargo build --workspace
cargo test  --workspace
cargo run   -p harness-cli -- chat --provider mock -- "读 README.md 内容"
cargo run   -p harness-cli -- session list
cargo run   -p harness-cli -- tools list
```

Environment overrides (see `harness_core::config`):

- `HARNESS_LLM_PROVIDER=mock|openai`
- `HARNESS_LLM_BASE_URL=https://api.openai.com/v1`
- `HARNESS_LLM_MODEL=gpt-4o-mini`
- `HARNESS_LLM_API_KEY_ENV=OPENAI_API_KEY`
- `HARNESS_SESSION_DIR=.harness/sessions`
- `HARNESS_WORKSPACE=.`

The API key itself is **never** stored in the config file; only the env var
name lives there (§13 red line).

## Repository boundary

`open-harness` is standalone (architecture doc §35). Consumers depend on it
through `Cargo.toml` version ranges; the runtime contract is JSON-RPC 2.0
over WebSocket (§24) plus the thin SDK (§26). No product name (ADE or
otherwise) may appear under `crates/**` outside this README and `docs/`.

## M2 preview

The next milestone grows `harness-persist` (SQLite backend + WAL),
`harness-sandbox` (bwrap / cap-std), and the axum JSON-RPC server. Fields
already reserved inside the M1 event envelope (`parent_event_id`, `branch`,
`task_id`, `intent_version`) will be populated as those subsystems land.
