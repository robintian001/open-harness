//! `harness-persist` — session persistence backends.
//!
//! SQLite in WAL mode is the primary event store (§5.4, §15); the JSONL
//! frame codec from `harness-core` is kept for export/import only. An
//! in-memory backend ships here as well so other crates can test against
//! the same `SessionPersistence` contract without touching the disk.
//!
//! Modules land with their own milestone PRs:
//!   * `memory` — `InMemoryPersistence` (PR-3)
//!   * `schema` / `sqlite` — WAL store, migrations, projection cache (PR-4)
//!   * `jsonl` — export / import with torn-tail repair (PR-4)

pub mod memory;

pub use memory::InMemoryPersistence;
