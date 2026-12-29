//! `harness-update` — OTA / self-update (§11, §25).
//!
//! A1 lands the trust primitive: the signed [`UpdateManifest`] model and its
//! ed25519 verification, plus the [`UpdateConfig`] switch in `harness-core`. The
//! fetch/apply/rollback state machine and the offline/canary channels build on
//! this in A3/A4, and the `update/*` RPC group surfaces it in A5.
//!
//! Nothing in this crate reaches the network or mutates a binary except through
//! [`updater::Updater`], which only does so when an operator has flipped
//! `[update].enabled` and set a `[update].fetch_url`; the fetch and apply steps stay
//! behind the [`fetcher::Fetcher`] seam and the [`applier::apply_bytes`] primitive so
//! the default (zero-outbound-connection) invariant is auditable at the boundary.

pub mod applier;
pub mod error;
pub mod fetcher;
pub mod manifest;
pub mod updater;

pub use applier::{apply_bytes, Applied};
pub use error::{Result, UpdateError};
pub use fetcher::{Fetcher, HttpFetcher};
pub use manifest::{now_ms, sha256_hex, Target, UpdateManifest};
pub use updater::{parse_manifests, ApplyReport, CheckReport, Updater};
