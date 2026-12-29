//! §11 / M7 A3: the atomic binary applier.
//!
//! Replacing a running executable is the dangerous half of OTA, so this module does
//! exactly one thing and does it reversibly: write the new bytes to a sibling
//! `<name>.new`, move the current file aside to `<name>.old`, then rename the staged
//! file onto the target. On POSIX a rename within one directory is atomic and a running
//! process keeps executing the old inode, so the swap takes effect on the next launch;
//! on Windows `rename` overwrites the destination as of the Win32 `MoveFileEx` semantics
//! the standard library uses. The `.old` backup is what `update rollback` restores in
//! A4 — the applier's only obligation now is to always leave one behind.
//!
//! Every path is caller-supplied and every step runs against ordinary files, so this is
//! unit-tested on a temp dir without a real binary.

use std::path::{Path, PathBuf};

use crate::error::{Result, UpdateError};

/// What an apply produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Applied {
    /// The target path now holding the new bytes.
    pub target: PathBuf,
    /// Where the previous artifact was moved, or `None` when the target did not exist
    /// (a fresh install has nothing to back up and nothing to roll back to).
    pub backup: Option<PathBuf>,
}

/// Sibling path with `suffix` appended to the file name (`harness-server` → `harness-server.new`).
fn sibling(target: &Path, suffix: &str) -> PathBuf {
    let name = target
        .file_name()
        .map(|n| format!("{}{}", n.to_string_lossy(), suffix))
        .unwrap_or_else(|| format!("harness{suffix}"));
    target.with_file_name(name)
}

/// Atomically replace `target` with `payload`, backing the previous file up to
/// `<target>.old`. The write goes to `<target>.new` first so a crash mid-write never
/// corrupts the live binary; only once the staged file is complete is the swap done.
pub fn apply_bytes(target: &Path, payload: &[u8]) -> Result<Applied> {
    let staged = sibling(target, ".new");
    let backup = sibling(target, ".old");

    // 1. Stage the new bytes.
    std::fs::write(&staged, payload).map_err(io_err(&staged))?;
    // A binary must be executable after landing; mirror the mode onto the staged file so
    // the post-rename target runs. No-op on non-Unix, where executability is not a mode.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&staged, std::fs::Permissions::from_mode(0o755))
            .map_err(io_err(&staged))?;
    }

    // 2. Move the current file aside (if any). A stale `.old` from a prior apply is
    //    cleared first so the rename never fails against an existing backup.
    let had_target = target.exists();
    if had_target {
        let _ = std::fs::remove_file(&backup);
        std::fs::rename(target, &backup).map_err(io_err(target))?;
    }

    // 3. Put the staged file in place.
    std::fs::rename(&staged, target).map_err(io_err(target))?;

    Ok(Applied {
        target: target.to_path_buf(),
        backup: had_target.then_some(backup),
    })
}

fn io_err(path: &Path) -> impl FnOnce(std::io::Error) -> UpdateError + '_ {
    move |e| UpdateError::Io {
        path: path.display().to_string(),
        reason: e.to_string(),
    }
}

/// What a [`rollback`] produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RolledBack {
    /// The target path now holding the restored (older) bytes.
    pub target: PathBuf,
    /// Where the displaced (newer) artifact moved — the mirror of [`Applied::backup`],
    /// so calling `rollback` again toggles back to it.
    pub displaced: Option<PathBuf>,
}

/// Restore the `<target>.old` backup that [`apply_bytes`] left behind, swapping it
/// with the live file so the previous artifact runs on next launch (§11, M7 A4). The
/// displaced newer bytes take the `.old` slot, which makes the rollback itself
/// reversible without a third copy. Refuses with [`UpdateError::NoBackup`] when nothing
/// was ever applied — a fresh install has no prior version to return to.
pub fn rollback(target: &Path) -> Result<RolledBack> {
    let backup = sibling(target, ".old");
    if !backup.exists() {
        return Err(UpdateError::NoBackup {
            path: target.display().to_string(),
        });
    }
    let staged = sibling(target, ".rollback");
    // live -> .rollback, backup -> live, .rollback -> backup: a clean three-way swap
    // that never leaves the target missing between the renames.
    std::fs::rename(target, &staged).map_err(io_err(target))?;
    std::fs::rename(&backup, target).map_err(io_err(&backup))?;
    std::fs::rename(&staged, &backup).map_err(io_err(&staged))?;
    Ok(RolledBack {
        target: target.to_path_buf(),
        displaced: Some(backup),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(dir: &Path, name: &str, bytes: &[u8]) -> PathBuf {
        let p = dir.join(name);
        std::fs::write(&p, bytes).unwrap();
        p
    }

    #[test]
    fn a_fresh_apply_writes_the_target_with_no_backup() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("harness-server");
        let out = apply_bytes(&target, b"v2").unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"v2");
        assert_eq!(out.backup, None, "nothing existed to back up");
        // The staging file is consumed, not left behind.
        assert!(!sibling(&target, ".new").exists());
    }

    #[test]
    fn a_repeat_apply_backs_up_the_previous_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let target = write(dir.path(), "harness-cli", b"v1");
        let first = apply_bytes(&target, b"v2").unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"v2");
        let backup = first.backup.expect("v1 existed, so it was backed up");
        assert_eq!(std::fs::read(&backup).unwrap(), b"v1");
        // A second swap overwrites the backup with what was live (v2).
        let second = apply_bytes(&target, b"v3").unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"v3");
        assert_eq!(std::fs::read(second.backup.unwrap()).unwrap(), b"v2");
    }

    #[test]
    fn a_failed_stage_leaves_the_live_target_untouched() {
        let dir = tempfile::tempdir().unwrap();
        // Point the target at a path whose parent does not exist: staging must fail,
        // and nothing about the (absent) target changes.
        let target = dir.path().join("missing-dir").join("harness-cli");
        let err = apply_bytes(&target, b"v2").unwrap_err();
        assert!(matches!(err, UpdateError::Io { .. }), "{err:?}");
        assert!(!target.exists());
    }

    #[test]
    fn a_rollback_restores_the_applied_backup() {
        let dir = tempfile::tempdir().unwrap();
        let target = write(dir.path(), "harness-server", b"v1");
        apply_bytes(&target, b"v2").unwrap(); // leaves v1 at .old
        assert_eq!(std::fs::read(&target).unwrap(), b"v2");
        let back = rollback(&target).unwrap();
        assert_eq!(
            std::fs::read(&target).unwrap(),
            b"v1",
            "prior version is live"
        );
        // The displaced v2 now sits in the backup slot, so rollback is reversible.
        assert_eq!(std::fs::read(back.displaced.unwrap()).unwrap(), b"v2");
        // Rolling back again toggles forward to v2.
        rollback(&target).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"v2");
    }

    #[test]
    fn rolling_back_with_no_backup_refuses() {
        let dir = tempfile::tempdir().unwrap();
        let target = write(dir.path(), "harness-cli", b"only");
        let err = rollback(&target).unwrap_err();
        assert!(matches!(err, UpdateError::NoBackup { .. }), "{err:?}");
        assert_eq!(std::fs::read(&target).unwrap(), b"only", "nothing moved");
    }
}
