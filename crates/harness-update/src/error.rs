//! OTA update errors (§11.4).
//!
//! Kept separate from [`harness_core::error::CoreError`] so the crypto/verdict
//! failures carry structured detail (expected vs. actual digest, expiry times).
//! The server layer maps these onto a wire code (`1013`) once `update/*` RPC
//! lands (A5); a library consumer can match the specific variant directly.

use thiserror::Error;

/// Why a manifest or its payload was refused (§11.4).
#[derive(Debug, Error)]
pub enum UpdateError {
    /// The ed25519 signature does not verify over the manifest's signing bytes,
    /// i.e. the manifest was forged or altered after signing.
    #[error("manifest signature does not verify")]
    SignatureInvalid,
    /// The stored signature is not a well-formed hex-encoded ed25519 signature.
    #[error("malformed signature encoding: {0}")]
    SignatureEncoding(String),
    /// The manifest's validity deadline has passed, so applying it is refused
    /// even though the signature itself is intact (§11.4 freshness).
    #[error("manifest expired at {expires_at} (now {now})")]
    Expired { expires_at: u64, now: u64 },
    /// A payload's computed digest does not match the manifest's recorded hash.
    #[error("{algorithm} hash mismatch: expected {expected}, computed {actual}")]
    HashMismatch {
        algorithm: String,
        expected: String,
        actual: String,
    },
    /// The manifest records no digest under the algorithm required to verify a
    /// payload, so integrity cannot be established.
    #[error("manifest has no {0} hash")]
    MissingHash(String),
    /// An update was attempted with `[update].enabled` on but no `pubkey_path` to
    /// verify signatures against. Trust cannot be established, so the flow refuses
    /// rather than applying unverified bytes (§11 red line).
    #[error("no verification key configured (set [update].pubkey_path)")]
    NoPubkey,
    /// A payload's byte length does not match the manifest's declared `size`.
    #[error("payload size mismatch: expected {expected}, got {actual}")]
    SizeMismatch { expected: u64, actual: u64 },
    /// The manifest document could not be (de)serialized.
    #[error("malformed manifest: {0}")]
    Malformed(String),
    /// The fetch channel could not deliver the manifest list or an artifact: an
    /// HTTP failure, an unreachable host, or a non-2xx response (§11.4, A3).
    #[error("fetch failed: {0}")]
    Fetch(String),
    /// The applier could not stage, back up, or atomically rename a binary on disk
    /// (§11, A3). Carries the path so an operator can see what was being touched.
    #[error("apply failed on {path}: {reason}")]
    Io { path: String, reason: String },
    /// `update rollback` was asked for a target with no `.old` backup to restore — a
    /// binary that was never applied by this flow has nothing to roll back to (§11 A4).
    #[error("no backup to roll back on {path}")]
    NoBackup { path: String },
    /// The durable manifest queue ([`harness_core::update::UpdateManifestStore`])
    /// reported a persistence failure while parking or settling a manifest (§15, A3).
    #[error("manifest store error: {0}")]
    Store(#[from] harness_core::error::CoreError),
}

pub type Result<T> = std::result::Result<T, UpdateError>;

impl From<serde_json::Error> for UpdateError {
    fn from(e: serde_json::Error) -> Self {
        UpdateError::Malformed(e.to_string())
    }
}
