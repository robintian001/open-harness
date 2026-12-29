//! The signed update manifest and its verification (§11.4, §25).
//!
//! A manifest is the unit an operator publishes and a client consumes: it names
//! *what* is being updated ([`Target`]), *which* version, the artifact integrity
//! (`hashes` / `size`), the release `channel`, and a validity window (`ts` /
//! `expires_at`). The whole document is bound by an ed25519 signature over a
//! deterministic serialization of every field except the signature itself, so a
//! verifier can recompute the signing bytes and reject any post-signing edit.
//!
//! Nothing here touches the network or the disk: fetching and applying land in
//! A3/A4. This module is the trust primitive the rest of the OTA flow builds on.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use harness_core::config::UpdateChannel;
use harness_core::ids::{PluginId, SkillId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{Result, UpdateError};

/// What a manifest updates (§11.5). `Core` is the harness binary itself;
/// `Plugin` and `Skill` target a dynamically-loaded unit. The `Skill` variant
/// is reserved at A1 (the skill subsystem lands on the B line) so the wire form
/// is already stable when B4 starts shipping skills as plugin bundles.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Target {
    Core,
    Plugin(PluginId),
    Skill(SkillId),
}

impl Target {
    /// The kind label stored in the `update_manifests.target` column (§11.4).
    pub fn kind_label(&self) -> &'static str {
        match self {
            Target::Core => "core",
            Target::Plugin(_) => "plugin",
            Target::Skill(_) => "skill",
        }
    }

    /// The referenced id, if the target names one.
    pub fn id_str(&self) -> Option<String> {
        match self {
            Target::Core => None,
            Target::Plugin(id) => Some(id.to_string()),
            Target::Skill(id) => Some(id.to_string()),
        }
    }
}

/// A signed, self-describing update record (§11.4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateManifest {
    pub target: Target,
    pub version: String,
    pub channel: UpdateChannel,
    /// Artifact digests keyed by lowercase algorithm name (`"sha256"` → hex).
    /// A `BTreeMap` keeps serialization deterministic, which the signature
    /// depends on.
    pub hashes: BTreeMap<String, String>,
    /// Declared payload length in bytes, checked before hashing a download.
    pub size: u64,
    /// When the manifest was minted, ms since the Unix epoch.
    pub ts: u64,
    /// Validity deadline, ms since the Unix epoch; `None` means it never
    /// expires. A manifest is refused once `now >= expires_at` (§11.4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,
    /// Hex ed25519 signature over [`UpdateManifest::signing_bytes`]. Empty
    /// until [`UpdateManifest::sign`] runs.
    pub sig: String,
}

/// The field set the signature covers — every manifest field except `sig`.
/// Serialization order follows this declaration, so both signer and verifier
/// agree on the bytes.
#[derive(Serialize)]
struct SigningPayload<'a> {
    target: &'a Target,
    version: &'a str,
    channel: UpdateChannel,
    hashes: &'a BTreeMap<String, String>,
    size: u64,
    ts: u64,
    expires_at: Option<u64>,
}

impl UpdateManifest {
    /// Create an unsigned manifest (empty `sig`); hash the payload with
    /// [`UpdateManifest::with_sha256`] or fill `hashes` directly, then `sign`.
    pub fn new(
        target: Target,
        version: impl Into<String>,
        channel: UpdateChannel,
        size: u64,
        ts: u64,
    ) -> Self {
        Self {
            target,
            version: version.into(),
            channel,
            hashes: BTreeMap::new(),
            size,
            ts,
            expires_at: None,
            sig: String::new(),
        }
    }

    /// Record the sha256 digest of `payload` and its length, the common case of
    /// one artifact hash (§11.4).
    pub fn with_sha256(mut self, payload: &[u8]) -> Self {
        self.hashes
            .insert("sha256".to_string(), sha256_hex(payload));
        self.size = payload.len() as u64;
        self
    }

    /// Deterministic JSON encoding of every field except `sig`.
    pub fn signing_bytes(&self) -> Vec<u8> {
        let payload = SigningPayload {
            target: &self.target,
            version: &self.version,
            channel: self.channel,
            hashes: &self.hashes,
            size: self.size,
            ts: self.ts,
            expires_at: self.expires_at,
        };
        // Serializing this struct cannot fail: every field is a plain value.
        serde_json::to_vec(&payload).expect("signing payload is always serializable")
    }

    /// Sign this manifest in place with `key`, filling `sig`.
    pub fn sign(&mut self, key: &SigningKey) {
        let sig = key.sign(&self.signing_bytes());
        self.sig = hex::encode(sig.to_bytes());
    }

    /// Stable identity for the manifest, derived from its signing bytes (so it
    /// is independent of the signature value): the `update_manifests` primary
    /// key, letting a re-fetch of an identical manifest dedupe on insert.
    pub fn manifest_id(&self) -> String {
        sha256_hex(&self.signing_bytes())
    }

    /// Verify the manifest's authenticity and freshness against `pubkey`,
    /// checking expiry at the current wall-clock time.
    pub fn verify(&self, pubkey: &VerifyingKey) -> Result<()> {
        self.verify_at(pubkey, now_ms())
    }

    /// Expiry-injectable form of [`UpdateManifest::verify`]: a manifest is
    /// accepted only when its signature is intact *and* `now < expires_at`
    /// (when a deadline is set). Testable without waiting on a real clock.
    pub fn verify_at(&self, pubkey: &VerifyingKey, now: u64) -> Result<()> {
        let raw =
            hex::decode(&self.sig).map_err(|e| UpdateError::SignatureEncoding(e.to_string()))?;
        let bytes: [u8; 64] = raw
            .try_into()
            .map_err(|_| UpdateError::SignatureEncoding("signature is not 64 bytes".into()))?;
        let sig = Signature::from_bytes(&bytes);
        pubkey
            .verify_strict(&self.signing_bytes(), &sig)
            .map_err(|_| UpdateError::SignatureInvalid)?;
        if let Some(expires_at) = self.expires_at {
            if now >= expires_at {
                return Err(UpdateError::Expired { expires_at, now });
            }
        }
        Ok(())
    }

    /// Check a downloaded payload against the manifest's declared `size` and its
    /// `sha256` digest. The manifest itself must already have passed
    /// [`UpdateManifest::verify`] — this only proves the bytes match the (trusted)
    /// manifest (§11.4).
    pub fn verify_payload(&self, payload: &[u8]) -> Result<()> {
        if payload.len() as u64 != self.size {
            return Err(UpdateError::SizeMismatch {
                expected: self.size,
                actual: payload.len() as u64,
            });
        }
        let expected = self
            .hashes
            .get("sha256")
            .ok_or_else(|| UpdateError::MissingHash("sha256".into()))?;
        let actual = sha256_hex(payload);
        if &actual != expected {
            return Err(UpdateError::HashMismatch {
                algorithm: "sha256".into(),
                expected: expected.clone(),
                actual,
            });
        }
        Ok(())
    }
}

/// Lowercase hex sha256 of `bytes`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

/// Wall-clock milliseconds since the Unix epoch (0 if the clock predates it).
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> SigningKey {
        // A fixed seed keeps the test deterministic; no RNG dependency.
        SigningKey::from_bytes(&[7u8; 32])
    }

    fn pubkey() -> VerifyingKey {
        VerifyingKey::from(&key())
    }

    fn manifest() -> UpdateManifest {
        let mut m = UpdateManifest::new(
            Target::Core,
            "0.7.0",
            UpdateChannel::Stable,
            0,
            1_700_000_000_000,
        )
        .with_sha256(b"harness binary")
        .clone();
        m.expires_at = Some(1_800_000_000_000);
        m
    }

    #[test]
    fn sign_then_verify_round_trips() {
        let mut m = manifest();
        m.sign(&key());
        assert!(!m.sig.is_empty());
        // `now` well inside the validity window.
        assert!(m.verify_at(&pubkey(), 1_750_000_000_000).is_ok());
    }

    #[test]
    fn tampered_field_fails_verification() {
        let mut m = manifest();
        m.sign(&key());
        m.version = "0.9.9-malicious".into();
        assert!(matches!(
            m.verify_at(&pubkey(), 1_750_000_000_000),
            Err(UpdateError::SignatureInvalid)
        ));
    }

    #[test]
    fn expired_manifest_is_refused_even_with_valid_signature() {
        let mut m = manifest();
        m.sign(&key());
        let exp = m.expires_at.unwrap();
        // `now` at/after the deadline → refused despite an intact signature.
        assert!(matches!(
            m.verify_at(&pubkey(), exp),
            Err(UpdateError::Expired { .. })
        ));
        assert!(matches!(
            m.verify_at(&pubkey(), exp + 1),
            Err(UpdateError::Expired { .. })
        ));
    }

    #[test]
    fn malformed_signature_encoding_is_reported() {
        let mut m = manifest();
        m.sig = "not-hex".into();
        assert!(matches!(
            m.verify_at(&pubkey(), 1),
            Err(UpdateError::SignatureEncoding(_))
        ));
    }

    #[test]
    fn payload_matches_declared_hash_and_size() {
        let mut m = UpdateManifest::new(Target::Core, "1.0.0", UpdateChannel::Stable, 0, 0)
            .with_sha256(b"hello")
            .clone();
        m.sign(&key());
        assert!(m.verify_payload(b"hello").is_ok());
        assert!(matches!(
            m.verify_payload(b"hellp"),
            Err(UpdateError::HashMismatch { .. })
        ));
        assert!(matches!(
            m.verify_payload(b"tooo long"),
            Err(UpdateError::SizeMismatch { .. })
        ));
    }

    #[test]
    fn manifest_id_is_deterministic_and_content_sensitive() {
        let mut a = manifest();
        a.sign(&key());
        let mut b = manifest();
        b.sign(&key());
        // Same content, same identity regardless of signing.
        assert_eq!(a.manifest_id(), b.manifest_id());
        b.version = "0.7.1".into();
        assert_ne!(a.manifest_id(), b.manifest_id());
    }

    #[test]
    fn plugin_and_skill_targets_serialize_and_label() {
        let plug = Target::Plugin(PluginId::new());
        assert_eq!(plug.kind_label(), "plugin");
        assert!(plug.id_str().is_some());
        let skill = Target::Skill(SkillId::new());
        assert_eq!(skill.kind_label(), "skill");
        assert!(skill.id_str().is_some());
        assert_eq!(Target::Core.kind_label(), "core");
        assert_eq!(Target::Core.id_str(), None);
    }

    #[test]
    fn manifest_round_trips_through_json() {
        let mut m = manifest();
        m.sign(&key());
        let json = serde_json::to_string(&m).unwrap();
        let back: UpdateManifest = serde_json::from_str(&json).unwrap();
        assert_eq!(back, m);
        assert!(back.verify_at(&pubkey(), 1_750_000_000_000).is_ok());
    }

    #[test]
    fn sha256_hex_matches_known_vector() {
        // Empty-input sha256 is the well-known constant.
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }
}
