//! §11 / M7 A3–A4: the OTA fetch channel.
//!
//! The trust primitives (manifest signature / payload digest) live in
//! [`crate::manifest`]; this module is the only place that reaches outside the
//! process. It is a thin seam — [`Fetcher::fetch_bytes`] turns a URL into bytes — so
//! the higher-level [`crate::updater::Updater`] can be driven against an injected stub
//! in tests while production runs on [`HttpFetcher`].
//!
//! [`HttpFetcher`] speaks two schemes: `http(s)://` over the reqwest/rustls stack, and
//! `file://` for the offline channel (M7 A4) — a release staged on disk or USB, so an
//! air-gapped host can still self-update without a socket. A `file://` read never
//! opens a connection, which is what keeps the §11 zero-outbound red line auditable at
//! this boundary: only an `http(s)` URL reaches the network, and only when an operator
//! flipped `[update].enabled` and set a `fetch_url`.

use async_trait::async_trait;

use crate::error::{Result, UpdateError};

/// Turn a URL into raw bytes. One method by design: manifest lists and artifact
/// payloads are both fetched the same way and differ only in what the caller parses.
#[async_trait]
pub trait Fetcher: Send + Sync {
    /// Fetch the full body at `url`. A non-2xx status (or an unreadable `file://`
    /// path) is an error, not a body.
    async fn fetch_bytes(&self, url: &str) -> Result<Vec<u8>>;
}

/// The online + offline channel: `http(s)://` over reqwest/rustls, `file://` over
/// the local filesystem (§11, M7 A4). Both are the same [`Fetcher`] so the `Updater`
/// stays agnostic to which one a deployment configured.
pub struct HttpFetcher {
    client: reqwest::Client,
}

impl HttpFetcher {
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::new(),
        }
    }
}

impl Default for HttpFetcher {
    fn default() -> Self {
        Self::new()
    }
}

/// Resolve a `file://` URL to a local path, or `None` for any other scheme. Uses the
/// `url` crate already pulled in transitively by reqwest, so a percent-escaped or
/// windows-style `file:///C:/…` path decodes correctly rather than by string slicing.
fn local_path(url: &str) -> Option<std::path::PathBuf> {
    reqwest::Url::parse(url)
        .ok()
        .filter(|u| u.scheme() == "file")?
        .to_file_path()
        .ok()
}

#[async_trait]
impl Fetcher for HttpFetcher {
    async fn fetch_bytes(&self, url: &str) -> Result<Vec<u8>> {
        // Offline channel first: a file:// source needs no socket (§11 red line).
        if let Some(path) = local_path(url) {
            return std::fs::read(&path)
                .map_err(|e| UpdateError::Fetch(format!("{}: {}", path.display(), e)));
        }
        let resp = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|e| UpdateError::Fetch(format!("{url}: {e}")))?;
        let status = resp.status();
        if !status.is_success() {
            return Err(UpdateError::Fetch(format!("{url}: HTTP {status}")));
        }
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| UpdateError::Fetch(format!("{url}: read body: {e}")))?;
        Ok(bytes.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_file_url_is_read_from_disk_without_a_socket() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("manifests.json");
        std::fs::write(&f, b"[]").unwrap();
        let url = format!("file://{}", f.display());
        let got = HttpFetcher::new().fetch_bytes(&url).await.unwrap();
        assert_eq!(got, b"[]");
    }

    #[tokio::test]
    async fn a_missing_file_url_reports_fetch_not_a_crash() {
        let url = "file:///nonexistent/harness-release/manifests.json";
        let err = HttpFetcher::new().fetch_bytes(url).await.unwrap_err();
        assert!(matches!(err, UpdateError::Fetch(_)), "{err:?}");
    }
}
