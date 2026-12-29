//! §11 / M7 A3: the update state machine — check, apply, status.
//!
//! This is where the trust primitive ([`UpdateManifest`]), the fetch seam
//! ([`Fetcher`]), the durable queue ([`UpdateManifestStore`]) and the atomic
//! [`applier`](crate::applier) meet. The flow is deliberately split so the network
//! half (fetch + verify + park as `pending`) is separated from the irreversible half
//! (move a binary aside and rename a new one in), which is what lets a restart resume
//! between the two: `check` only ever writes `pending` rows, and `apply` only ever
//! consumes rows a prior `check` already verified.
//!
//! Zero-outbound by construction: every entry point first consults
//! `[update].enabled`. With it off (the default) nothing is fetched, no manifest is
//! parked, and no binary is touched — the operator has opted into nothing.

use std::path::Path;
use std::sync::Arc;

use ed25519_dalek::VerifyingKey;
use harness_core::config::{RolloutMode, UpdateChannel, UpdateConfig};
use harness_core::event::payload::{UpdateApplyPayload, UpdateCheckPayload, UpdateRollbackPayload};
use harness_core::ids::ScopeId;
use harness_core::update::{ManifestStatus, UpdateManifestRecord, UpdateManifestStore};

use crate::applier::{apply_bytes, Applied};
use crate::error::{Result, UpdateError};
use crate::fetcher::Fetcher;
use crate::manifest::{now_ms, Target, UpdateManifest};

/// Outcome of a `check`: what was asked, what was parked, and the newest candidate.
#[derive(Debug, Clone)]
pub struct CheckReport {
    /// Whether `[update].enabled` let the check run at all. When false nothing was
    /// fetched and `payload` simply records the current version.
    pub enabled: bool,
    /// The durable record to append as `update/check@1` (§17.2).
    pub payload: UpdateCheckPayload,
    /// The newest pending core manifest offered by the configured channel, if any.
    pub candidate: Option<UpdateManifest>,
}

/// Outcome of an `apply`: one entry per manifest whose bytes landed on disk.
#[derive(Debug, Clone, Default)]
pub struct ApplyReport {
    /// The durable records to append as `update/apply@1`.
    pub applied: Vec<UpdateApplyPayload>,
    /// The files that were replaced, in apply order.
    pub targets: Vec<Applied>,
}

/// The check / apply / status state machine over a manifest queue and a fetch channel.
pub struct Updater {
    config: UpdateConfig,
    store: Arc<dyn UpdateManifestStore>,
    fetcher: Arc<dyn Fetcher>,
}

impl Updater {
    pub fn new(
        config: UpdateConfig,
        store: Arc<dyn UpdateManifestStore>,
        fetcher: Arc<dyn Fetcher>,
    ) -> Self {
        Self {
            config,
            store,
            fetcher,
        }
    }

    /// The configured release channel as a wire string.
    pub fn channel(&self) -> UpdateChannel {
        self.config.channel
    }

    /// Load the ed25519 verifying key from `[update].pubkey_path`, when one is set.
    /// A file holding a hex-encoded 32-byte public key (§13: key material stays on
    /// disk, never inline in config).
    fn verifying_key(&self) -> Result<Option<VerifyingKey>> {
        let Some(path) = &self.config.pubkey_path else {
            return Ok(None);
        };
        let text = std::fs::read_to_string(path).map_err(|e| UpdateError::Io {
            path: path.display().to_string(),
            reason: e.to_string(),
        })?;
        let raw = hex::decode(text.trim())
            .map_err(|e| UpdateError::Malformed(format!("pubkey is not hex: {e}")))?;
        let bytes: [u8; 32] = raw
            .try_into()
            .map_err(|_| UpdateError::Malformed("pubkey is not 32 bytes".into()))?;
        VerifyingKey::from_bytes(&bytes)
            .map(Some)
            .map_err(|_| UpdateError::Malformed("pubkey is not a valid ed25519 key".into()))
    }

    /// Fetch the channel's manifest list, verify each signature, and park the valid
    /// core manifests for the configured channel as `pending`. Returns what to record
    /// as `update/check@1`. With `[update].enabled` off this fetches nothing.
    pub async fn check(&self, current_version: &str) -> Result<CheckReport> {
        let channel = self.config.channel.as_str().to_string();
        if !self.config.enabled {
            return Ok(CheckReport {
                enabled: false,
                payload: UpdateCheckPayload {
                    channel,
                    current_version: current_version.to_string(),
                    available_version: None,
                    manifest_id: None,
                },
                candidate: None,
            });
        }
        let bytes = match self.fetch_feed().await? {
            Some(b) => b,
            None => {
                // Enabled but neither a reachable feed nor a staged offline copy:
                // report the current version and fetch nothing (§11 zero-outbound).
                return Ok(CheckReport {
                    enabled: true,
                    payload: UpdateCheckPayload {
                        channel,
                        current_version: current_version.to_string(),
                        available_version: None,
                        manifest_id: None,
                    },
                    candidate: None,
                });
            }
        };
        let manifests = parse_manifests(&bytes)?;
        let pubkey = self.verifying_key()?;
        let now = now_ms();

        let mut candidate: Option<UpdateManifest> = None;
        for m in manifests {
            // Only `Core` self-update is applied here; plugin / skill targets ride the
            // plugin install channel (B4).
            if !matches!(m.target, Target::Core) {
                continue;
            }
            // A manifest with no configured key cannot be trusted; refuse rather than
            // apply unverified bytes (§11 red line).
            match &pubkey {
                Some(k) => m.verify_at(k, now)?,
                None => return Err(UpdateError::NoPubkey),
            }
            if m.channel != self.config.channel {
                continue;
            }
            self.store.insert(&record_from_manifest(&m)).await?;
            let better = candidate
                .as_ref()
                .map(|c: &UpdateManifest| version_gt(&m.version, &c.version))
                .unwrap_or(true);
            if better {
                candidate = Some(m);
            }
        }

        let available_version = candidate.as_ref().map(|c| c.version.clone());
        let manifest_id = candidate.as_ref().map(|c| c.manifest_id());
        Ok(CheckReport {
            enabled: true,
            payload: UpdateCheckPayload {
                channel,
                current_version: current_version.to_string(),
                available_version,
                manifest_id,
            },
            candidate,
        })
    }

    /// §11 / §27 / M7 A4: [`check`](Self::check) behind the rollout gate. The fetch /
    /// verify / park path runs identically — a gated-off tenant still keeps that path
    /// warm and its manifest still lands as a `pending` row — but when the requesting
    /// `scope` is outside `[update].rollout`, the candidate is withheld so the caller
    /// sees "up to date" and never reaches `apply`. `scope = None` is the unscoped
    /// CLI caller: it matches only under [`RolloutMode::All`], the default, so A3's
    /// scope-less flow is unchanged.
    pub async fn check_gated(
        &self,
        current_version: &str,
        scope: Option<&ScopeId>,
    ) -> Result<CheckReport> {
        let mut report = self.check(current_version).await?;
        if report.enabled && report.candidate.is_some() && !self.rollout_hits(scope) {
            report.candidate = None;
            report.payload.available_version = None;
            report.payload.manifest_id = None;
        }
        Ok(report)
    }

    /// Does `scope` fall inside the configured rollout? `All` always hits, `None`
    /// never does, and `Allowlist` hits only when `scope` equals or descends from an
    /// allowlist prefix (§27 segment-boundary match, never a raw string prefix). An
    /// unparseable allowlist entry is skipped rather than trusted.
    fn rollout_hits(&self, scope: Option<&ScopeId>) -> bool {
        match self.config.rollout.mode {
            RolloutMode::All => true,
            RolloutMode::None => false,
            RolloutMode::Allowlist => {
                let Some(scope) = scope else { return false };
                self.config
                    .rollout
                    .allowlist
                    .iter()
                    .filter_map(|s| ScopeId::parse(s).ok())
                    .any(|entry| *scope == entry || scope.is_descendant_of(&entry))
            }
        }
    }

    /// Drain the pending core queue and apply each manifest onto `target`, backing the
    /// previous binary up to `<target>.old`. A manifest whose artifact fails to fetch or
    /// to match its declared digest is settled as `aborted` and skipped — a bad download
    /// must never strand the whole queue nor leave a half-written binary. Returns one
    /// `update/apply@1` record per successful swap.
    pub async fn apply(&self, target: &Path) -> Result<ApplyReport> {
        let pending = self.store.list_pending().await?;
        let pubkey = self.verifying_key()?;
        let now = now_ms();
        let mut report = ApplyReport::default();

        for rec in pending.into_iter().filter(|r| r.target == "core") {
            let manifest = match deserialize_manifest(&rec.manifest_json) {
                Ok(m) => m,
                Err(_) => {
                    self.store
                        .set_status(&rec.manifest_id, ManifestStatus::Aborted)
                        .await?;
                    continue;
                }
            };
            // Re-verify the signature against the trusted key before touching the disk,
            // so a tampered row (or a now-expired manifest) is refused here too.
            if let Some(k) = &pubkey {
                if manifest.verify_at(k, now).is_err() {
                    self.store
                        .set_status(&rec.manifest_id, ManifestStatus::Aborted)
                        .await?;
                    continue;
                }
            }
            let payload = match self.fetch_payload(&manifest).await {
                Ok(b) => b,
                Err(_) => {
                    self.store
                        .set_status(&rec.manifest_id, ManifestStatus::Aborted)
                        .await?;
                    continue;
                }
            };
            if manifest.verify_payload(&payload).is_err() {
                self.store
                    .set_status(&rec.manifest_id, ManifestStatus::Aborted)
                    .await?;
                continue;
            }
            let applied = apply_bytes(target, &payload)?;
            self.store
                .set_status(&rec.manifest_id, ManifestStatus::Applied)
                .await?;
            report.targets.push(applied.clone());
            report.applied.push(UpdateApplyPayload {
                target: rec.target.clone(),
                version: manifest.version.clone(),
                manifest_id: rec.manifest_id.clone(),
                backup_path: applied.backup.as_ref().map(|p| p.display().to_string()),
            });
        }
        Ok(report)
    }

    /// Every manifest this build has fetched, newest first — what `update status`
    /// reports alongside the live queue depth.
    pub async fn status(&self) -> Result<Vec<UpdateManifestRecord>> {
        Ok(self.store.list_all().await?)
    }

    /// §15.2 restart handoff: after a crash between `check` and `apply`, a fresh
    /// process reopens the store and calls this to finish draining the pending queue.
    /// Identical to [`Updater::apply`] but named for the recovery call site so the
    /// intent is legible at the top of `main`.
    pub async fn resume_pending(&self, target: &Path) -> Result<ApplyReport> {
        self.apply(target).await
    }

    /// §11 / M7 A4: undo the most recent applied core update by restoring the `.old`
    /// backup [`apply_bytes`](crate::applier::apply_bytes) left behind, so the previous
    /// binary runs again on the next launch. Returns the record to append as
    /// `update/rollback@1`; the manifest queue is left as-is (the newer row stays
    /// `applied`), so a later `check` can offer it again. Fails with
    /// [`UpdateError::NoBackup`](crate::UpdateError::NoBackup) when there is nothing to
    /// roll back to.
    pub async fn rollback(&self, target: &Path) -> Result<UpdateRollbackPayload> {
        // Name the apply being reversed: the newest settled core row, if any.
        let last_applied = self
            .store
            .list_all()
            .await?
            .into_iter()
            .find(|r| r.target == "core" && r.status == ManifestStatus::Applied);
        let rolled = crate::applier::rollback(target)?;
        Ok(UpdateRollbackPayload {
            target: "core".to_string(),
            manifest_id: last_applied.map(|r| r.manifest_id).unwrap_or_default(),
            to_version: None,
            backup_path: rolled.displaced.as_ref().map(|p| p.display().to_string()),
        })
    }

    /// §11 / M7 A4: resolve the manifest feed. Try the configured `fetch_url` (an
    /// `http(s)://` release feed or a `file://` staged directory), and on an
    /// unreachable feed fall back to the staged `<offline_dir>/<name>` copy when one
    /// exists. With no feed configured at all, an `offline_dir` alone is still a valid
    /// source — that is the air-gapped channel. `Ok(None)` means nothing was configured
    /// to fetch from, which `check` reports as "no candidate" without any network.
    async fn fetch_feed(&self) -> Result<Option<Vec<u8>>> {
        if let Some(url) = self
            .config
            .fetch_url
            .as_ref()
            .map(|u| u.as_str().to_string())
        {
            match self.fetcher.fetch_bytes(&url).await {
                Ok(b) => return Ok(Some(b)),
                Err(e) => {
                    if let Some(b) = self.read_offline(&self.offline_manifest_name()) {
                        return Ok(Some(b));
                    }
                    return Err(e);
                }
            }
        }
        if let Some(b) = self.read_offline(&self.offline_manifest_name()) {
            return Ok(Some(b));
        }
        Ok(None)
    }

    /// Fetch one manifest's artifact: the derived payload URL, or the staged
    /// `<offline_dir>/<manifest-id>` copy when the feed is unreachable (§11 A4).
    async fn fetch_payload(&self, m: &UpdateManifest) -> Result<Vec<u8>> {
        let url = self.payload_url(m);
        match self.fetcher.fetch_bytes(&url).await {
            Ok(b) => Ok(b),
            Err(e) => match self.read_offline(&m.manifest_id()) {
                Some(b) => Ok(b),
                None => Err(e),
            },
        }
    }

    /// Read a file staged under `[update].offline_dir`, if that directory is set. A
    /// read error is treated as "not staged here" (returns `None`) so the caller can
    /// fall through to another source rather than failing the whole flow.
    fn read_offline(&self, name: &str) -> Option<Vec<u8>> {
        let dir = self.config.offline_dir.as_ref()?;
        std::fs::read(dir.join(name)).ok()
    }

    /// The manifest-list file name to look for in `offline_dir`: the last path segment
    /// of `fetch_url` when one is set, else `manifests.json`.
    fn offline_manifest_name(&self) -> String {
        self.config
            .fetch_url
            .as_ref()
            .and_then(|u| u.path().rsplit('/').next().map(|s| s.to_string()))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "manifests.json".to_string())
    }

    /// The artifact download location for a manifest. A `file://` feed stages its
    /// binaries beside the manifest list, named by manifest id (M7 A4 offline channel);
    /// otherwise the opaque `payload://<manifest-id>` convention is used, which the
    /// fetch seam resolves and A5 formalises into the release layout.
    fn payload_url(&self, m: &UpdateManifest) -> String {
        if let Some(url) = &self.config.fetch_url {
            if url.scheme() == "file" {
                if let Ok(path) = url.to_file_path() {
                    if let Some(dir) = path.parent() {
                        return format!("file://{}", dir.join(m.manifest_id()).display());
                    }
                }
            }
        }
        format!("payload://{}", m.manifest_id())
    }
}

/// Build a durable row from a verified manifest. `created_at` is when the row is first
/// parked (not the manifest's `ts`), so a re-fetch of an already-pending row keeps the
/// original queue position.
fn record_from_manifest(m: &UpdateManifest) -> UpdateManifestRecord {
    UpdateManifestRecord {
        manifest_id: m.manifest_id(),
        target: m.target.kind_label().to_string(),
        version: m.version.clone(),
        channel: m.channel.as_str().to_string(),
        status: ManifestStatus::Pending,
        manifest_json: serialize_manifest(m),
        created_at: now_ms() as i64,
    }
}

fn serialize_manifest(m: &UpdateManifest) -> String {
    // Every manifest field is serializable, so this cannot fail on a value that
    // already came off the wire.
    serde_json::to_string(m).expect("manifest serialization is infallible")
}

fn deserialize_manifest(json: &str) -> Result<UpdateManifest> {
    serde_json::from_str(json).map_err(|e| UpdateError::Malformed(e.to_string()))
}

/// Parse a fetched manifest list: either a JSON array of manifests or a single object.
pub fn parse_manifests(bytes: &[u8]) -> Result<Vec<UpdateManifest>> {
    if let Ok(list) = serde_json::from_slice::<Vec<UpdateManifest>>(bytes) {
        return Ok(list);
    }
    serde_json::from_slice::<UpdateManifest>(bytes)
        .map(|m| vec![m])
        .map_err(|e| UpdateError::Malformed(e.to_string()))
}

/// Numeric-tuple version comparison (`0.10.0 > 0.9.0`), used to pick the newest of the
/// pending candidates. Non-numeric segments fall back to a lexicographic compare so an
/// unexpected tag still orders deterministically.
fn version_gt(a: &str, b: &str) -> bool {
    let pa = parse_version(a);
    let pb = parse_version(b);
    match (pa, pb) {
        (Some(x), Some(y)) => x > y,
        _ => a > b,
    }
}

fn parse_version(v: &str) -> Option<Vec<u64>> {
    let core = v.split(['-', '+']).next().unwrap_or(v);
    let parts: Option<Vec<u64>> = core.split('.').map(|p| p.parse().ok()).collect();
    parts
}

#[cfg(test)]
mod tests {
    use super::*;
    use harness_core::config::UpdateChannel;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    // --- a fetcher that serves from an in-memory map, so no test touches the network --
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

    fn signed_manifest(
        payload: &[u8],
        version: &str,
    ) -> (UpdateManifest, ed25519_dalek::SigningKey) {
        use ed25519_dalek::SigningKey;
        let key = SigningKey::from_bytes(&[11u8; 32]);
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
        m.sign(&key);
        (m, key)
    }

    fn pubkey_path(dir: &Path, key: &ed25519_dalek::SigningKey) -> std::path::PathBuf {
        let p = dir.join("pub.key");
        std::fs::write(&p, hex::encode(key.verifying_key().to_bytes())).unwrap();
        p
    }

    fn config(dir: &Path, pubkey: &Path, enabled: bool) -> UpdateConfig {
        UpdateConfig {
            enabled,
            channel: UpdateChannel::Stable,
            pubkey_path: Some(pubkey.to_path_buf()),
            fetch_url: Some("https://example.test/manifests.json".parse().unwrap()),
            offline_dir: Some(dir.to_path_buf()),
            rollout: Default::default(),
        }
    }

    // The http-config tests serve artifacts under the opaque `payload://<id>` scheme,
    // which is exactly what `Updater::payload_url` derives for a non-`file://` feed.
    fn payload_url(m: &UpdateManifest) -> String {
        format!("payload://{}", m.manifest_id())
    }

    #[tokio::test]
    async fn a_disabled_update_never_fetches() {
        let fetcher = Arc::new(MapFetcher::new()); // serves nothing
        let store = Arc::new(harness_core::update::InMemoryUpdateStore::new());
        let u = Updater::new(
            UpdateConfig {
                enabled: false,
                ..Default::default()
            },
            store,
            fetcher,
        );
        let report = u.check("0.6.0").await.unwrap();
        assert!(!report.enabled);
        assert!(report.candidate.is_none());
        assert_eq!(report.payload.current_version, "0.6.0");
    }

    #[tokio::test]
    async fn check_verifies_signs_and_parks_pending_then_apply_swaps_the_binary() {
        let dir = tempfile::tempdir().unwrap();
        let payload = b"new harness bytes".to_vec();
        let (m, key) = signed_manifest(&payload, "0.7.0");
        let pubk = pubkey_path(dir.path(), &key);
        let list = serde_json::to_vec(&vec![m.clone()]).unwrap();

        let fetcher = Arc::new(MapFetcher::new());
        let fetch_url = "https://example.test/manifests.json";
        fetcher.serve(fetch_url, &list);
        fetcher.serve(&payload_url(&m), &payload);

        let store = Arc::new(harness_core::update::InMemoryUpdateStore::new());
        let u = Updater::new(config(dir.path(), &pubk, true), store.clone(), fetcher);

        let report = u.check("0.6.0").await.unwrap();
        assert!(report.enabled);
        assert_eq!(report.candidate.as_ref().unwrap().version, "0.7.0");
        assert_eq!(store.list_pending().await.unwrap().len(), 1);

        let target = dir.path().join("harness-cli");
        std::fs::write(&target, b"old").unwrap();
        let applied = u.apply(&target).await.unwrap();
        assert_eq!(applied.applied.len(), 1);
        assert_eq!(std::fs::read(&target).unwrap(), payload);
        // The queue drained: the row settled to applied.
        assert!(store.list_pending().await.unwrap().is_empty());
        assert_eq!(
            store.list_all().await.unwrap()[0].status,
            ManifestStatus::Applied
        );
        assert!(applied.applied[0].backup_path.is_some());
    }

    // §11 / §27 / M7 A4: the canary rollout gate withholds a verified candidate from
    // scopes outside `[update].rollout` while still fetching and parking it, so a
    // gated tenant keeps the path warm but can never reach `apply`.
    #[tokio::test]
    async fn rollout_gate_withholds_a_candidate_from_an_unlisted_scope() {
        use harness_core::config::{Rollout, RolloutMode};
        use harness_core::ids::ScopeId;

        let dir = tempfile::tempdir().unwrap();
        let payload = b"canary bytes".to_vec();
        let (m, key) = signed_manifest(&payload, "0.7.0");
        let pubk = pubkey_path(dir.path(), &key);
        let list = serde_json::to_vec(&vec![m.clone()]).unwrap();

        let fetcher = Arc::new(MapFetcher::new());
        fetcher.serve("https://example.test/manifests.json", &list);
        fetcher.serve(&payload_url(&m), &payload);

        let cfg = UpdateConfig {
            rollout: Rollout {
                mode: RolloutMode::Allowlist,
                allowlist: vec!["acme/canary".to_string()],
            },
            ..config(dir.path(), &pubk, true)
        };
        let store = Arc::new(harness_core::update::InMemoryUpdateStore::new());
        let u = Updater::new(cfg, store.clone(), fetcher);

        // A listed scope (and its descendants) sees the candidate.
        let insider = ScopeId::new("acme/canary/bot");
        let hit = u.check_gated("0.6.0", Some(&insider)).await.unwrap();
        assert_eq!(hit.payload.available_version.as_deref(), Some("0.7.0"));

        // An off-list scope is withheld, even though the manifest was still parked.
        let outsider = ScopeId::new("acme/prod");
        let miss = u.check_gated("0.6.0", Some(&outsider)).await.unwrap();
        assert!(miss.candidate.is_none());
        assert!(miss.payload.available_version.is_none());
        assert_eq!(
            store.list_all().await.unwrap().len(),
            1,
            "fetch+park still happened for the gated scope"
        );

        // No scope at all (the A3 CLI path) does not match an Allowlist rollout.
        let anon = u.check_gated("0.6.0", None).await.unwrap();
        assert!(anon.candidate.is_none());
    }

    #[tokio::test]
    async fn a_tampered_payload_is_aborted_and_the_live_binary_survives() {
        let dir = tempfile::tempdir().unwrap();
        let (m, key) = signed_manifest(b"genuine", "0.7.0");
        let pubk = pubkey_path(dir.path(), &key);
        let list = serde_json::to_vec(&vec![m.clone()]).unwrap();

        let fetcher = Arc::new(MapFetcher::new());
        fetcher.serve("https://example.test/manifests.json", &list);
        // The served artifact does not match the manifest's declared sha256.
        fetcher.serve(&payload_url(&m), b"corrupted");

        let store = Arc::new(harness_core::update::InMemoryUpdateStore::new());
        let u = Updater::new(config(dir.path(), &pubk, true), store.clone(), fetcher);
        u.check("0.6.0").await.unwrap();

        let target = dir.path().join("harness-cli");
        std::fs::write(&target, b"old").unwrap();
        let applied = u.apply(&target).await.unwrap();
        assert!(applied.applied.is_empty(), "no swap happened");
        assert_eq!(
            std::fs::read(&target).unwrap(),
            b"old",
            "live binary untouched"
        );
        assert_eq!(
            store.list_all().await.unwrap()[0].status,
            ManifestStatus::Aborted
        );
    }

    #[tokio::test]
    async fn check_without_a_pubkey_refuses_to_trust_anything() {
        let (m, _key) = signed_manifest(b"bytes", "0.7.0");
        let list = serde_json::to_vec(&vec![m]).unwrap();
        let fetcher = Arc::new(MapFetcher::new());
        fetcher.serve("https://example.test/manifests.json", &list);
        let store = Arc::new(harness_core::update::InMemoryUpdateStore::new());
        let u = Updater::new(
            UpdateConfig {
                enabled: true,
                channel: UpdateChannel::Stable,
                pubkey_path: None,
                fetch_url: Some("https://example.test/manifests.json".parse().unwrap()),
                offline_dir: None,
                rollout: Default::default(),
            },
            store,
            fetcher,
        );
        assert!(u.check("0.6.0").await.is_err());
    }

    // §11 / M7 A4: the offline channel — a staged `offline_dir` drives check+apply
    // with no feed configured and a fetcher that can reach nothing, so it proves the
    // air-gapped path never depends on the network.
    #[tokio::test]
    async fn an_offline_dir_drives_the_flow_without_a_feed() {
        let dir = tempfile::tempdir().unwrap();
        let payload = b"offline-binary".to_vec();
        let (m, key) = signed_manifest(&payload, "0.7.0");
        let pubk = pubkey_path(dir.path(), &key);
        let staged = dir.path().join("staged");
        std::fs::create_dir_all(&staged).unwrap();
        std::fs::write(
            staged.join("manifests.json"),
            serde_json::to_vec(&vec![m.clone()]).unwrap(),
        )
        .unwrap();
        std::fs::write(staged.join(m.manifest_id()), &payload).unwrap();

        let fetcher = Arc::new(MapFetcher::new()); // serves nothing — no feed
        let store = Arc::new(harness_core::update::InMemoryUpdateStore::new());
        let u = Updater::new(
            UpdateConfig {
                enabled: true,
                channel: UpdateChannel::Stable,
                pubkey_path: Some(pubk),
                fetch_url: None,
                offline_dir: Some(staged),
                rollout: Default::default(),
            },
            store.clone(),
            fetcher,
        );

        let report = u.check("0.6.0").await.unwrap();
        assert_eq!(report.payload.available_version.as_deref(), Some("0.7.0"));
        assert_eq!(store.list_pending().await.unwrap().len(), 1);

        let target = dir.path().join("harness-cli");
        std::fs::write(&target, b"old").unwrap();
        let applied = u.apply(&target).await.unwrap();
        assert_eq!(applied.applied.len(), 1, "the staged artifact landed");
        assert_eq!(std::fs::read(&target).unwrap(), payload);
    }

    #[test]
    fn version_ordering_understands_multi_digit_minor() {
        assert!(version_gt("0.10.0", "0.9.0"));
        assert!(!version_gt("0.9.0", "0.10.0"));
        assert!(version_gt("1.0.0", "0.99.99"));
    }
}
