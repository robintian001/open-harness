//! JSONL export / import for the event log (§17.1 framing, §5.4 debug path).
//!
//! With SQLite as the primary store, the length-prefix + CRC32 frame codec is
//! no longer the crash-recovery mechanism — WAL atomicity is. It survives here
//! as the exchange format, which is where a torn tail *can* legitimately show
//! up (a file copied mid-write, a truncated download), so M1's
//! `SessionLog::repair` truncation lives on as `repair_file` / `decode_repair`
//! ahead of an import.

use std::io::{BufReader, Cursor};
use std::path::Path;

use harness_core::error::{CoreError, Result};
use harness_core::event::payload::EndSeedReason;
use harness_core::event::{frame, migrate, SessionEvent};
use harness_core::ids::SessionId;
use harness_core::persist::{EventDraft, SessionPersistence};

/// Outcome of an import.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ImportReport {
    /// Events appended to the store.
    pub imported: u64,
    /// Bytes dropped from a torn tail before the last intact frame.
    pub dropped_bytes: u64,
    /// Frames read at a version older than the envelope and lifted along §17.4's
    /// migration chain before they were appended.
    pub migrated: u64,
    /// `session/end-seed@1` frames dropped because they seal the *file* rather than
    /// describe the session (reason `exported`, §17.2). A `closed` seed is kept:
    /// that one is the session's own history boundary.
    pub sealed: u64,
}

/// Read one frame and decode it, taking §17.4's migration chain when the body is
/// older than the current envelope.
///
/// `None` is a clean end of stream. A failure is reported with the variant that caused
/// it, because the two kinds of failure mean opposite things: a [`CoreError::Frame`]
/// says the bytes ran out or did not match, which is the torn-tail case the repair path
/// truncates, while any other error says an *intact* frame names a version this reader
/// cannot reach, which is data loss if it is treated as the end of the file.
fn next_frame<R: std::io::BufRead>(r: &mut R) -> Option<Result<Read>> {
    match frame::decode_raw_line(r) {
        Ok(None) => None,
        Err(e) => Some(Err(CoreError::Frame(e))),
        Ok(Some(body)) => {
            let detected = migrate::detect_version(
                &serde_json::from_slice::<serde_json::Value>(&body).unwrap_or_default(),
            );
            match migrate::decode_frame_line(&body) {
                Ok(ev) => {
                    let lifted = detected < migrate::CURRENT_VERSION;
                    if lifted {
                        tracing::debug!(
                            from = detected,
                            to = migrate::CURRENT_VERSION,
                            kind = ev.payload.kind(),
                            "jsonl import: lifted a pre-envelope frame along the §17.4 chain"
                        );
                    }
                    Some(Ok(Read { ev, lifted }))
                }
                Err(e) => Some(Err(e)),
            }
        }
    }
}

/// One frame as read, plus whether the chain had to lift it (§17.4 wants the count of
/// those visible to the importer, not silently folded into `imported`).
struct Read {
    ev: SessionEvent,
    lifted: bool,
}

/// A decoded stream: the frames that read, and what was lost past the last one.
struct Stream {
    reads: Vec<Read>,
    /// Bytes dropped from a torn tail, measured the way M1 measured it.
    dropped_bytes: u64,
}

/// Decode a whole stream into reads, stopping at the first frame the *framing* will not
/// give back. A frame that frames cleanly but cannot be read at any version in the
/// chain is an error, not an end of file (§17.4).
fn read_frames(bytes: &[u8]) -> Result<Stream> {
    let mut reader = BufReader::new(Cursor::new(bytes));
    let mut reads = Vec::new();
    loop {
        match next_frame(&mut reader) {
            None => break,
            Some(Ok(r)) => reads.push(r),
            Some(Err(e)) => {
                if !matches!(e, CoreError::Frame(_)) {
                    return Err(e);
                }
                let good = frame::last_good_offset(Cursor::new(bytes)).map_err(CoreError::Frame)?;
                let dropped = bytes.len() as u64 - good;
                tracing::warn!(
                    dropped,
                    error = %e,
                    "jsonl import: stopping at the first unreadable frame"
                );
                return Ok(Stream {
                    reads,
                    dropped_bytes: dropped,
                });
            }
        }
    }
    Ok(Stream {
        reads,
        dropped_bytes: 0,
    })
}

/// Whether this frame is the seal of an export rather than a fact about the session.
fn is_export_seed(ev: &SessionEvent) -> bool {
    matches!(
        &ev.payload,
        harness_core::event::payload::EventPayload::SessionEndSeed(p)
            if p.seed_ref.reason == EndSeedReason::Exported
    )
}

/// Decode framed JSONL, stopping at the first incomplete or corrupt frame.
///
/// Returns the intact events plus how many trailing bytes were discarded —
/// the same rule M1 applied in place on the session file.
///
/// Frames are read through §17.4's migration chain, so a log written before the
/// `@n` suffix / branch / scope existed still imports instead of failing on its
/// first line.
pub fn decode_repair(bytes: &[u8]) -> Result<(Vec<SessionEvent>, u64)> {
    let stream = read_frames(bytes)?;
    Ok((
        stream.reads.into_iter().map(|r| r.ev).collect(),
        stream.dropped_bytes,
    ))
}

/// Truncate a JSONL file back to its last intact frame and return the events
/// that survived. Missing files read as an empty log.
pub fn repair_file(path: impl AsRef<Path>) -> Result<Vec<SessionEvent>> {
    let (reads, _) = repair_file_reads(path)?;
    Ok(reads.into_iter().map(|r| r.ev).collect())
}

/// Same repair pass, keeping the §17.4 migration status of every frame so an import
/// can report how much of the source log the chain had to lift.
fn repair_file_reads(path: impl AsRef<Path>) -> Result<(Vec<Read>, u64)> {
    let path = path.as_ref();
    if !path.exists() {
        return Ok((Vec::new(), 0));
    }
    let bytes = std::fs::read(path)?;
    let good = frame::last_good_offset(Cursor::new(&bytes)).map_err(CoreError::Frame)?;
    if good != bytes.len() as u64 {
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .and_then(|f| {
                f.set_len(good)?;
                Ok::<(), std::io::Error>(())
            })?;
        tracing::warn!(
            path = %path.display(),
            dropped = bytes.len() as u64 - good,
            "jsonl: truncated torn tail"
        );
    }
    let bytes = std::fs::read(path)?;
    // The torn tail is already gone, so what is left either reads or the file names a
    // version the chain cannot reach — which the import reports as an error rather
    // than importing a prefix of an intact log.
    let stream = read_frames(&bytes)?;
    Ok((stream.reads, stream.dropped_bytes))
}

/// Append every event of a decoded log to `store`, preserving order.
///
/// Seq is assigned by the store, not copied from the file: a target session
/// that already has events would otherwise be handed colliding primary keys.
/// The original seq is returned in the report only through `imported`, and a
/// mismatch is logged so a partial export is visible rather than silent.
///
/// The §17.1 envelope is carried through verbatim — identity, DAG parent,
/// branch and attribution — because renumbering seq must not orphan the children
/// that point at a source `parent_event_id`, and an import that silently dropped
/// the branch or the intent would make the target log disagree with its own
/// export.
///
/// A `session/end-seed@1` whose reason is `exported` is **skipped** (§17.2): it seals
/// the file it came from, and appending it would stop the target session's derived
/// history at the moment of export. A `closed` seed is kept — that one is a fact about
/// the session, and re-importing a closed session must not resurrect it.
pub async fn import_events(
    store: &dyn SessionPersistence,
    session: SessionId,
    events: &[SessionEvent],
) -> Result<u64> {
    let mut imported = 0u64;
    for (idx, ev) in events.iter().enumerate() {
        if is_export_seed(ev) {
            tracing::debug!(
                seq = ev.seq,
                "jsonl import: dropping the export seal, which is not session content"
            );
            continue;
        }
        let expected = idx as u64 + 1;
        if ev.seq != expected && imported > 0 {
            tracing::warn!(
                seq = ev.seq,
                expected,
                "jsonl import: source log is not dense; renumbering on append"
            );
        }
        store
            .append(
                session,
                &ev.scope,
                ev.payload.clone(),
                &EventDraft::from_event(ev),
            )
            .await?;
        imported += 1;
    }
    Ok(imported)
}

/// Read a JSONL file (repairing a torn tail first) and import it.
pub async fn import_jsonl_file(
    store: &dyn SessionPersistence,
    session: SessionId,
    path: impl AsRef<Path>,
) -> Result<ImportReport> {
    let (reads, dropped_bytes) = repair_file_reads(path)?;
    import_reads(store, session, reads, dropped_bytes).await
}

/// Import from in-memory JSONL bytes.
pub async fn import_jsonl_bytes(
    store: &dyn SessionPersistence,
    session: SessionId,
    bytes: &[u8],
) -> Result<ImportReport> {
    let stream = read_frames(bytes)?;
    import_reads(store, session, stream.reads, stream.dropped_bytes).await
}

/// Append the frames a reader produced, reporting what the §17.4 chain lifted and how
/// many export seals were dropped on the way in.
async fn import_reads(
    store: &dyn SessionPersistence,
    session: SessionId,
    reads: Vec<Read>,
    dropped_bytes: u64,
) -> Result<ImportReport> {
    let migrated = reads.iter().filter(|r| r.lifted).count() as u64;
    let sealed = reads.iter().filter(|r| is_export_seed(&r.ev)).count() as u64;
    let events: Vec<SessionEvent> = reads.into_iter().map(|r| r.ev).collect();
    let imported = import_events(store, session, &events).await?;
    Ok(ImportReport {
        imported,
        dropped_bytes,
        migrated,
        sealed,
    })
}

/// Encode events as framed JSONL.
pub fn encode_all(events: &[SessionEvent]) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    for ev in events {
        buf.extend(frame::encode_line(ev).map_err(CoreError::Frame)?);
    }
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use harness_core::event::payload::{TurnCause, TurnStartPayload};
    use harness_core::event::EventPayload;
    use harness_core::ids::{AgentId, ScopeId, TurnId};
    use harness_core::persist::InMemoryPersistence;

    fn turn_payload() -> EventPayload {
        EventPayload::TurnStart(TurnStartPayload {
            turn_id: TurnId::new(),
            agent_id: AgentId::new(),
            cause: TurnCause::UserInput,
            input: None,
        })
    }

    #[tokio::test]
    async fn export_import_roundtrip_preserves_payloads() {
        let store = InMemoryPersistence::new();
        let sid = SessionId::new();
        for _ in 0..4 {
            store
                .append(
                    sid,
                    &ScopeId::default_local(),
                    turn_payload(),
                    &EventDraft::default(),
                )
                .await
                .unwrap();
        }
        let bytes = store.export_jsonl(sid).await.unwrap();
        let target = InMemoryPersistence::new();
        let sid2 = SessionId::new();
        let report = import_jsonl_bytes(&target, sid2, &bytes).await.unwrap();
        assert_eq!(report.imported, 4);
        assert_eq!(report.dropped_bytes, 0);
        let back = target.read(sid2, 0, None).await.unwrap();
        assert_eq!(back.len(), 4);
        let orig = store.read(sid, 0, None).await.unwrap();
        for (a, b) in orig.iter().zip(back.iter()) {
            assert_eq!(a.payload, b.payload);
            assert_eq!(a.seq, b.seq);
        }
    }

    #[test]
    fn decode_repair_drops_a_torn_tail() {
        let sid = SessionId::new();
        let events: Vec<SessionEvent> = (1..=3u64)
            .map(|seq| {
                harness_core::event::EventBuilder::new(seq, 1_700_000_000_000 + seq as i64, sid)
                    .scope(ScopeId::default_local())
                    .build(turn_payload())
            })
            .collect();
        let mut bytes = encode_all(&events).unwrap();
        let intact = bytes.len() as u64;
        bytes.extend_from_slice(&[0x00, 0x10, 0x20, 0x33]);
        let (decoded, dropped) = decode_repair(&bytes).unwrap();
        assert_eq!(decoded.len(), 3);
        assert_eq!(dropped, 4);
        assert_eq!(intact, bytes.len() as u64 - dropped);
        assert_eq!(decoded[0].payload, events[0].payload);
    }

    #[test]
    fn repair_file_truncates_the_file_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log.jsonl");
        let sid = SessionId::new();
        let events: Vec<SessionEvent> = (1..=2u64)
            .map(|seq| {
                harness_core::event::EventBuilder::new(seq, 1_700_000_000_000 + seq as i64, sid)
                    .scope(ScopeId::default_local())
                    .build(turn_payload())
            })
            .collect();
        let mut bytes = encode_all(&events).unwrap();
        let good = bytes.len();
        bytes.extend_from_slice(b"\xff\xff");
        std::fs::write(&path, &bytes).unwrap();

        let repaired = repair_file(&path).unwrap();
        assert_eq!(repaired.len(), 2);
        assert_eq!(std::fs::metadata(&path).unwrap().len() as usize, good);
    }
}
