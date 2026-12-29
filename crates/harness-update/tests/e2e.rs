//! §11 / M7 A3 end-to-end: sign → fetch → verify → apply, and the §15.2 restart resume.
//!
//! The whole point of parking verified manifests as durable `pending` rows is that an
//! apply can straddle a process boundary. This test drives the real [`Updater`] against
//! an in-memory fetch channel and the reference manifest store, then simulates a restart
//! by dropping the first `Updater` and building a second over the same store: a manifest
//! parked but not yet applied by the first process is finished by the second, exactly as
//! a reboot between `update check` and `update apply` would.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use ed25519_dalek::SigningKey;
use harness_core::config::{UpdateChannel, UpdateConfig};
use harness_core::update::{InMemoryUpdateStore, ManifestStatus, UpdateManifestStore};
use harness_update::{Fetcher, Result, Target, UpdateError, UpdateManifest, Updater};

struct MapFetcher {
    routes: Mutex<BTreeMap<String, Vec<u8>>>,
}
impl MapFetcher {
    fn new() -> Self {
        Self {
            routes: Mutex::new(BTreeMap::new()),
        }
    }
    fn serve(&self, url: &str, bytes: &[u8]) {
        self.routes
            .lock()
            .unwrap()
            .insert(url.to_string(), bytes.to_vec());
    }
}
#[async_trait::async_trait]
impl Fetcher for MapFetcher {
    async fn fetch_bytes(&self, url: &str) -> Result<Vec<u8>> {
        self.routes
            .lock()
            .unwrap()
            .get(url)
            .cloned()
            .ok_or_else(|| UpdateError::Fetch(format!("no route for {url}")))
    }
}

const FETCH_URL: &str = "https://releases.example.test/manifests.json";

fn payload_url(m: &UpdateManifest) -> String {
    format!("payload://{}", m.manifest_id())
}

fn sign(payload: &[u8], version: &str, key: &SigningKey) -> UpdateManifest {
    let mut m = UpdateManifest::new(
        Target::Core,
        version,
        UpdateChannel::Stable,
        0,
        1_700_000_000_000,
    )
    .with_sha256(payload)
    .clone();
    m.expires_at = Some(1_900_000_000_000);
    m.sign(key);
    m
}

fn config(pubkey: &Path) -> UpdateConfig {
    UpdateConfig {
        enabled: true,
        channel: UpdateChannel::Stable,
        pubkey_path: Some(pubkey.to_path_buf()),
        fetch_url: Some(FETCH_URL.parse().unwrap()),
        offline_dir: None,
        rollout: Default::default(),
    }
}

#[tokio::test]
async fn check_then_apply_replaces_the_binary() {
    let dir = tempfile::tempdir().unwrap();
    let key = SigningKey::from_bytes(&[42u8; 32]);
    let pubkey = dir.path().join("pub.key");
    std::fs::write(&pubkey, hex::encode(key.verifying_key().to_bytes())).unwrap();

    let payload = b"the-new-harness-binary".to_vec();
    let m = sign(&payload, "0.7.0", &key);
    let fetcher = Arc::new(MapFetcher::new());
    fetcher.serve(FETCH_URL, &serde_json::to_vec(&vec![m.clone()]).unwrap());
    fetcher.serve(&payload_url(&m), &payload);

    let store = Arc::new(InMemoryUpdateStore::new());
    let u = Updater::new(config(&pubkey), store.clone(), fetcher);

    let report = u.check("0.6.0").await.unwrap();
    assert_eq!(report.payload.available_version.as_deref(), Some("0.7.0"));

    let target = dir.path().join("harness-server");
    std::fs::write(&target, b"old-binary").unwrap();
    let applied = u.apply(&target).await.unwrap();
    assert_eq!(applied.applied.len(), 1);
    assert_eq!(std::fs::read(&target).unwrap(), payload);
    assert_eq!(
        store.list_all().await.unwrap()[0].status,
        ManifestStatus::Applied
    );
}

#[tokio::test]
async fn a_restart_resumes_an_unfinished_apply() {
    let dir = tempfile::tempdir().unwrap();
    let key = SigningKey::from_bytes(&[7u8; 32]);
    let pubkey = dir.path().join("pub.key");
    std::fs::write(&pubkey, hex::encode(key.verifying_key().to_bytes())).unwrap();

    let payload = b"restarted-binary".to_vec();
    let m = sign(&payload, "0.7.0", &key);
    let fetcher = Arc::new(MapFetcher::new());
    fetcher.serve(FETCH_URL, &serde_json::to_vec(&vec![m.clone()]).unwrap());
    fetcher.serve(&payload_url(&m), &payload);

    let store = Arc::new(InMemoryUpdateStore::new());

    // Process one: check parks the manifest but the process dies before applying.
    {
        let u = Updater::new(config(&pubkey), store.clone(), fetcher.clone());
        u.check("0.6.0").await.unwrap();
    }
    assert_eq!(
        store.list_pending().await.unwrap().len(),
        1,
        "pending survived"
    );

    // Process two: a fresh Updater over the same durable store, no re-check needed.
    let target = dir.path().join("harness-server");
    std::fs::write(&target, b"old").unwrap();
    let u2 = Updater::new(config(&pubkey), store.clone(), fetcher);
    let resumed = u2.resume_pending(&target).await.unwrap();

    assert_eq!(
        resumed.applied.len(),
        1,
        "the parked manifest finished applying"
    );
    assert_eq!(std::fs::read(&target).unwrap(), payload);
    assert!(store.list_pending().await.unwrap().is_empty());
}

#[tokio::test]
async fn an_untrusted_manifest_never_reaches_the_disk() {
    let dir = tempfile::tempdir().unwrap();
    let key = SigningKey::from_bytes(&[3u8; 32]);
    // The configured pubkey is a *different* key, so the signature will not verify.
    let other = SigningKey::from_bytes(&[9u8; 32]);
    let pubkey = dir.path().join("pub.key");
    std::fs::write(&pubkey, hex::encode(other.verifying_key().to_bytes())).unwrap();

    let m = sign(b"evil", "9.9.9", &key);
    let fetcher = Arc::new(MapFetcher::new());
    fetcher.serve(FETCH_URL, &serde_json::to_vec(&vec![m]).unwrap());

    let store = Arc::new(InMemoryUpdateStore::new());
    let u = Updater::new(config(&pubkey), store.clone(), fetcher);
    assert!(
        u.check("0.6.0").await.is_err(),
        "a bad signature aborts the check"
    );
    assert!(
        store.list_pending().await.unwrap().is_empty(),
        "nothing was parked from an unverified feed"
    );
}
