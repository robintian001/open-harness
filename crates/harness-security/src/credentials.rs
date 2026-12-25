//! Encrypted credential storage (§13).
//!
//! Credentials are encrypted at rest with ChaCha20-Poly1305 (via `ring`). The
//! master key is derived from the OS keyring (feature `keyring`) or from the
//! environment variable `HARNESS_MASTER_KEY` (hex-encoded 32 bytes). Plaintext
//! never touches disk.

use std::path::{Path, PathBuf};

use async_trait::async_trait;
use ring::aead::{LessSafeKey, UnboundKey, CHACHA20_POLY1305, NONCE_LEN};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};

use harness_core::error::{CoreError, Result};
use harness_core::ids::ScopeId;

/// A secret value that zeros itself on drop and never reveals its content in
/// Debug or Display output.
pub struct SecretBytes {
    inner: Vec<u8>,
}

impl SecretBytes {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self { inner: bytes }
    }

    pub fn expose(&self) -> &[u8] {
        &self.inner
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }
}

impl Drop for SecretBytes {
    fn drop(&mut self) {
        // Best-effort zero before the memory is reclaimed.
        for b in self.inner.iter_mut() {
            *b = 0;
        }
    }
}

impl std::fmt::Debug for SecretBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SecretBytes([REDACTED, {} bytes])", self.inner.len())
    }
}

impl std::fmt::Display for SecretBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.inner.len() <= 4 {
            write!(f, "****")
        } else {
            // Show only last 4 bytes as hex.
            let tail = &self.inner[self.inner.len() - 4..];
            write!(f, "****{}", hex::encode(tail))
        }
    }
}

impl Clone for SecretBytes {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

/// Abstraction over a persistent credential store, scoped by tenant/product.
#[async_trait]
pub trait CredentialStore: Send + Sync {
    async fn get(&self, scope: &ScopeId, key: &str) -> Result<Option<SecretBytes>>;
    async fn set(&self, scope: &ScopeId, key: &str, value: &[u8]) -> Result<()>;
    async fn delete(&self, scope: &ScopeId, key: &str) -> Result<()>;
    async fn list_keys(&self, scope: &ScopeId) -> Result<Vec<String>>;
}

/// File-backed encrypted store: one file per credential under
/// `<base_dir>/<scope_hash>/<key>.enc`.
pub struct EncryptedFileStore {
    base_dir: PathBuf,
    master_key: [u8; 32],
}

/// Serialized layout of an encrypted value: 12-byte nonce + ciphertext + tag.
#[derive(Serialize, Deserialize)]
struct EncBlob {
    nonce: Vec<u8>,
    ciphertext: Vec<u8>,
}

impl EncryptedFileStore {
    /// Build from a 32-byte master key.
    pub fn new(base_dir: impl Into<PathBuf>, master_key: [u8; 32]) -> Self {
        Self {
            base_dir: base_dir.into(),
            master_key,
        }
    }

    /// Attempt to load the master key from environment (`HARNESS_MASTER_KEY`,
    /// hex-encoded 64 chars = 32 bytes).
    pub fn from_env(base_dir: impl Into<PathBuf>) -> Result<Self> {
        let hex_str = std::env::var("HARNESS_MASTER_KEY").map_err(|_| {
            CoreError::Config("HARNESS_MASTER_KEY not set and keyring feature not available".into())
        })?;
        let key_bytes = hex::decode(&hex_str)
            .map_err(|e| CoreError::Config(format!("HARNESS_MASTER_KEY invalid hex: {e}")))?;
        if key_bytes.len() != 32 {
            return Err(CoreError::Config(
                "HARNESS_MASTER_KEY must be 32 bytes (64 hex chars)".into(),
            ));
        }
        let mut key = [0u8; 32];
        key.copy_from_slice(&key_bytes);
        Ok(Self::new(base_dir, key))
    }

    pub fn base_dir(&self) -> &Path {
        &self.base_dir
    }

    fn scope_dir(&self, scope: &ScopeId) -> PathBuf {
        // Use a filesystem-safe representation of the scope.
        let safe = scope.as_str().replace(['/', '\\'], "_");
        self.base_dir.join(safe)
    }

    fn encrypt(&self, plaintext: &[u8]) -> Result<Vec<u8>> {
        let rng = SystemRandom::new();
        let mut nonce_bytes = [0u8; NONCE_LEN];
        rng.fill(&mut nonce_bytes)
            .map_err(|_| CoreError::Persistence("ring RNG failure".into()))?;

        let key = UnboundKey::new(&CHACHA20_POLY1305, &self.master_key)
            .map_err(|_| CoreError::Persistence("invalid master key length".into()))?;
        let sealing_key = LessSafeKey::new(key);

        let mut in_out = plaintext.to_vec();
        sealing_key
            .seal_in_place_append_tag(
                ring::aead::Nonce::assume_unique_for_key(nonce_bytes),
                ring::aead::Aad::empty(),
                &mut in_out,
            )
            .map_err(|_| CoreError::Persistence("encryption failed".into()))?;

        let blob = EncBlob {
            nonce: nonce_bytes.to_vec(),
            ciphertext: in_out,
        };
        serde_json::to_vec(&blob).map_err(|e| CoreError::Persistence(e.to_string()))
    }

    fn decrypt(&self, data: &[u8]) -> Result<Vec<u8>> {
        let blob: EncBlob =
            serde_json::from_slice(data).map_err(|e| CoreError::Persistence(e.to_string()))?;

        if blob.nonce.len() != NONCE_LEN {
            return Err(CoreError::Persistence("invalid nonce length".into()));
        }
        let mut nonce = [0u8; NONCE_LEN];
        nonce.copy_from_slice(&blob.nonce);

        let key = UnboundKey::new(&CHACHA20_POLY1305, &self.master_key)
            .map_err(|_| CoreError::Persistence("invalid master key length".into()))?;
        let opening_key = LessSafeKey::new(key);

        let mut in_out = blob.ciphertext.clone();
        let plaintext = opening_key
            .open_in_place(
                ring::aead::Nonce::assume_unique_for_key(nonce),
                ring::aead::Aad::empty(),
                &mut in_out,
            )
            .map_err(|_| CoreError::Persistence("decryption failed".into()))?;

        Ok(plaintext.to_vec())
    }
}

#[async_trait]
impl CredentialStore for EncryptedFileStore {
    async fn get(&self, scope: &ScopeId, key: &str) -> Result<Option<SecretBytes>> {
        let path = self.scope_dir(scope).join(format!("{key}.enc"));
        match tokio::fs::read(&path).await {
            Ok(data) => {
                let plaintext = self.decrypt(&data)?;
                Ok(Some(SecretBytes::new(plaintext)))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(CoreError::Io(e)),
        }
    }

    async fn set(&self, scope: &ScopeId, key: &str, value: &[u8]) -> Result<()> {
        let dir = self.scope_dir(scope);
        tokio::fs::create_dir_all(&dir).await?;
        let path = dir.join(format!("{key}.enc"));
        let encrypted = self.encrypt(value)?;
        tokio::fs::write(&path, &encrypted).await?;
        Ok(())
    }

    async fn delete(&self, scope: &ScopeId, key: &str) -> Result<()> {
        let path = self.scope_dir(scope).join(format!("{key}.enc"));
        match tokio::fs::remove_file(&path).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(CoreError::Io(e)),
        }
    }

    async fn list_keys(&self, scope: &ScopeId) -> Result<Vec<String>> {
        let dir = self.scope_dir(scope);
        let mut keys = Vec::new();
        let mut entries = match tokio::fs::read_dir(&dir).await {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(keys),
            Err(e) => return Err(CoreError::Io(e)),
        };
        while let Some(entry) = entries.next_entry().await? {
            let name = entry.file_name().to_string_lossy().to_string();
            if let Some(key) = name.strip_suffix(".enc") {
                keys.push(key.to_string());
            }
        }
        keys.sort();
        Ok(keys)
    }
}

/// Minimal hex encoding (avoids pulling in the `hex` crate for one use case).
mod hex {
    pub fn encode(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    pub fn decode(s: &str) -> std::result::Result<Vec<u8>, HexError> {
        if !s.len().is_multiple_of(2) {
            return Err(HexError::OddLength);
        }
        (0..s.len())
            .step_by(2)
            .map(|i| {
                u8::from_str_radix(&s[i..i + 2], 16)
                    .map_err(|_| HexError::InvalidChar(s.as_bytes()[i] as char))
            })
            .collect()
    }

    #[derive(Debug)]
    pub enum HexError {
        OddLength,
        InvalidChar(char),
    }

    impl std::fmt::Display for HexError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                HexError::OddLength => write!(f, "odd-length hex string"),
                HexError::InvalidChar(c) => write!(f, "invalid hex character: {c}"),
            }
        }
    }

    impl std::error::Error for HexError {}
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_key() -> [u8; 32] {
        [42u8; 32]
    }

    #[tokio::test]
    async fn encrypt_decrypt_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let store = EncryptedFileStore::new(dir.path(), test_key());
        let scope = ScopeId::default_local();

        store
            .set(&scope, "api_key", b"sk-secret-123")
            .await
            .unwrap();
        let got = store.get(&scope, "api_key").await.unwrap();
        assert!(got.is_some());
        assert_eq!(got.unwrap().expose(), b"sk-secret-123");
    }

    #[tokio::test]
    async fn missing_key_returns_none() {
        let dir = tempfile::tempdir().unwrap();
        let store = EncryptedFileStore::new(dir.path(), test_key());
        let scope = ScopeId::default_local();

        let got = store.get(&scope, "nonexistent").await.unwrap();
        assert!(got.is_none());
    }

    #[tokio::test]
    async fn delete_removes_credential() {
        let dir = tempfile::tempdir().unwrap();
        let store = EncryptedFileStore::new(dir.path(), test_key());
        let scope = ScopeId::default_local();

        store.set(&scope, "temp", b"value").await.unwrap();
        store.delete(&scope, "temp").await.unwrap();
        assert!(store.get(&scope, "temp").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn scope_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let store = EncryptedFileStore::new(dir.path(), test_key());
        let scope_a = ScopeId::new("org/a");
        let scope_b = ScopeId::new("org/b");

        store.set(&scope_a, "key", b"value-a").await.unwrap();
        store.set(&scope_b, "key", b"value-b").await.unwrap();

        let a = store.get(&scope_a, "key").await.unwrap().unwrap();
        let b = store.get(&scope_b, "key").await.unwrap().unwrap();
        assert_eq!(a.expose(), b"value-a");
        assert_eq!(b.expose(), b"value-b");
    }

    #[tokio::test]
    async fn list_keys_returns_sorted_names() {
        let dir = tempfile::tempdir().unwrap();
        let store = EncryptedFileStore::new(dir.path(), test_key());
        let scope = ScopeId::default_local();

        store.set(&scope, "beta", b"1").await.unwrap();
        store.set(&scope, "alpha", b"2").await.unwrap();
        let keys = store.list_keys(&scope).await.unwrap();
        assert_eq!(keys, vec!["alpha", "beta"]);
    }

    // §6.2 integration flow: store a credential, read it back, and confirm the
    // secret survives decryption but is masked whenever it reaches display.
    #[tokio::test]
    async fn credential_flow_masks_on_output() {
        use crate::mask::secret_mask;

        let dir = tempfile::tempdir().unwrap();
        let store = EncryptedFileStore::new(dir.path(), test_key());
        let scope = ScopeId::default_local();

        let secret = "sk-live-AbCdEfGhIjKlMnOp";
        store
            .set(&scope, "openai_key", secret.as_bytes())
            .await
            .unwrap();

        // The stored value round-trips byte-for-byte for in-process use.
        let got = store.get(&scope, "openai_key").await.unwrap().unwrap();
        assert_eq!(got.expose(), secret.as_bytes());

        // Any log line that embeds the key has its body masked.
        let line = format!(
            "authorizing with {}",
            std::str::from_utf8(got.expose()).unwrap()
        );
        let masked = secret_mask(&line);
        assert!(!masked.contains("AbCdEfGhIjKl"), "{masked}");
        assert!(masked.contains("****"), "{masked}");
        // And the value's own Display / Debug never leak it either.
        assert!(!got.to_string().contains("AbCdEfGhIjKl"));
        assert!(!format!("{got:?}").contains(secret));
    }

    #[test]
    fn secret_bytes_display_masks() {
        let s = SecretBytes::new(b"abcdefgh".to_vec());
        let display = s.to_string();
        assert!(display.starts_with("****"));
        assert!(!display.contains("abcd"));
    }

    #[test]
    fn secret_bytes_debug_redacted() {
        let s = SecretBytes::new(b"secret".to_vec());
        let dbg = format!("{:?}", s);
        assert!(dbg.contains("[REDACTED"));
        assert!(!dbg.contains("secret"));
    }
}
