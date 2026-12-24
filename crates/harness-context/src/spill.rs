//! §12 spill store: compaction summaries live beside the log, not inside it.
//!
//! A `compaction/apply@1` event carries only a [`ContentRef`] (§17.3), because
//! the fold's summary text can be as large as the range it replaced — writing it
//! inline would make the log that is supposed to *save* context the thing that
//! consumes it. The body goes here, and a replay asks this store to turn the
//! reference back into the message ([`CompactionResolver`]).

use std::io;
use std::path::{Path, PathBuf};

use harness_core::chat::ChatMessage;
use harness_core::ids::ContentRef;
use harness_core::session::CompactionResolver;

/// One JSON file per reference under `dir`.
pub struct SpillStore {
    dir: PathBuf,
}

impl SpillStore {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// A fresh reference id. Names are opaque to the log, so anything unique
    /// works; the `spill_` prefix keeps them recognisable in a debugger.
    pub fn allocate_ref(&self) -> ContentRef {
        ContentRef::new(format!("spill_{}", uuid::Uuid::new_v4().simple()))
    }

    /// Store the message that replaces a folded range and return its reference:
    /// the pair a §17.3 event records (§12).
    pub fn write_content_ref(&self, message: &ChatMessage) -> io::Result<ContentRef> {
        let reference = self.allocate_ref();
        self.write(&reference, message)?;
        Ok(reference)
    }

    /// Write under a caller-chosen reference, so two compactions of identical
    /// content can deliberately share one body.
    pub fn write(&self, reference: &ContentRef, message: &ChatMessage) -> io::Result<PathBuf> {
        std::fs::create_dir_all(&self.dir)?;
        let path = self.path_for(reference);
        let body = serde_json::to_vec(message)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        // Write-then-rename: a crash cannot leave half a summary that a later
        // replay would happily accept.
        let tmp = path.with_extension("part");
        std::fs::write(&tmp, &body)?;
        match std::fs::rename(&tmp, &path) {
            Ok(()) => Ok(path),
            Err(e) => {
                let _ = std::fs::remove_file(&tmp);
                Err(e)
            }
        }
    }

    pub fn read(&self, reference: &ContentRef) -> io::Result<Option<ChatMessage>> {
        let bytes = match std::fs::read(self.path_for(reference)) {
            Ok(b) => b,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    /// Reference file name. A reference arrives from the log, so it is treated as
    /// untrusted input: only `[A-Za-z0-9_-]` survives, which makes a path
    /// separator — and therefore any escape — inexpressible.
    fn path_for(&self, reference: &ContentRef) -> PathBuf {
        let safe: String = reference
            .as_str()
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, '_' | '-') {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let name = if safe.is_empty() { "content" } else { &safe };
        self.dir.join(format!("{name}.json"))
    }
}

impl CompactionResolver for SpillStore {
    /// A missing body is not fatal: the fold is simply skipped and the range
    /// stays expanded, which costs tokens but keeps the history honest (§12).
    fn resolve(&self, reference: &ContentRef) -> Option<ChatMessage> {
        match self.read(reference) {
            Ok(Some(m)) => Some(m),
            Ok(None) => {
                tracing::warn!(reference = %reference, "compaction summary missing from spill");
                None
            }
            Err(e) => {
                tracing::warn!(reference = %reference, error = %e, "unreadable compaction summary");
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_written_summary_comes_back_as_the_same_message() {
        let dir = tempfile::tempdir().unwrap();
        let spill = SpillStore::new(dir.path());
        let message = ChatMessage::system("earlier: the user asked about README");
        let reference = spill.write_content_ref(&message).unwrap();
        let back = spill.read(&reference).unwrap().unwrap();
        assert_eq!(back, message);
        assert_eq!(spill.resolve(&reference), Some(message));
    }

    #[test]
    fn an_unknown_reference_resolves_to_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let spill = SpillStore::new(dir.path());
        assert_eq!(spill.resolve(&ContentRef::new("spill_missing")), None);
    }

    #[test]
    fn a_reference_cannot_point_outside_the_spill_directory() {
        let dir = tempfile::tempdir().unwrap();
        let spill = SpillStore::new(dir.path());
        let message = ChatMessage::system("x");
        let hostile = ContentRef::new("../../escape");
        // Every unsafe character is flattened, so the reference can only ever name
        // one component inside the store — a hostile log changes nothing.
        let path = spill.path_for(&hostile);
        assert_eq!(path.parent(), Some(dir.path()));
        let file_name = path.file_name().unwrap().to_string_lossy().to_string();
        assert!(file_name.ends_with(".json"), "{file_name}");
        let stem = path.file_stem().unwrap().to_string_lossy().to_string();
        assert!(!stem.contains('.') && !stem.contains('/'), "{stem}");
        spill.write(&hostile, &message).unwrap();
        let written: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(written.len(), 1, "{written:?}");
        assert!(!written[0].contains('/'), "{}", written[0]);
        assert_eq!(spill.resolve(&hostile), Some(message));
    }

    #[test]
    fn each_reference_gets_its_own_body() {
        let dir = tempfile::tempdir().unwrap();
        let spill = SpillStore::new(dir.path());
        let a = spill
            .write_content_ref(&ChatMessage::system("one"))
            .unwrap();
        let b = spill
            .write_content_ref(&ChatMessage::system("two"))
            .unwrap();
        assert_ne!(a, b);
        assert_eq!(spill.resolve(&a).unwrap().content.as_text(), Some("one"));
        assert_eq!(spill.resolve(&b).unwrap().content.as_text(), Some("two"));
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    }
}
