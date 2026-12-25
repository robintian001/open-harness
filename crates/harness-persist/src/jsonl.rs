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
use harness_core::event::frame;
use harness_core::event::SessionEvent;
use harness_core::ids::SessionId;
use harness_core::persist::{EventDraft, SessionPersistence};

/// Outcome of an import.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ImportReport {
    /// Events appended to the store.
    pub imported: u64,
    /// Bytes dropped from a torn tail before the last intact frame.
    pub dropped_bytes: u64,
}

/// Decode framed JSONL, stopping at the first incomplete or corrupt frame.
///
/// Returns the intact events plus how many trailing bytes were discarded —
/// the same rule M1 applied in place on the session file.
pub fn decode_repair(bytes: &[u8]) -> Result<(Vec<SessionEvent>, u64)> {
    let mut reader = BufReader::new(Cursor::new(bytes));
    let mut events = Vec::new();
    loop {
        match frame::decode_line(&mut reader) {
            Ok(Some(ev)) => events.push(ev),
            Ok(None) => break,
            Err(e) => {
                let good = frame::last_good_offset(Cursor::new(bytes)).map_err(CoreError::Frame)?;
                let dropped = bytes.len() as u64 - good;
                tracing::warn!(
                    dropped,
                    error = %e,
                    "jsonl import: stopping at torn tail"
                );
                return Ok((events, dropped));
            }
        }
    }
    Ok((events, 0))
}

/// Truncate a JSONL file back to its last intact frame and return the events
/// that survived. Missing files read as an empty log.
pub fn repair_file(path: impl AsRef<Path>) -> Result<Vec<SessionEvent>> {
    let path = path.as_ref();
    if !path.exists() {
        return Ok(Vec::new());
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
    frame::read_all(Cursor::new(bytes)).map_err(CoreError::Frame)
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
pub async fn import_events(
    store: &dyn SessionPersistence,
    session: SessionId,
    events: &[SessionEvent],
) -> Result<u64> {
    let mut imported = 0u64;
    for (idx, ev) in events.iter().enumerate() {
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
    let events = repair_file(path)?;
    let imported = import_events(store, session, &events).await?;
    Ok(ImportReport {
        imported,
        dropped_bytes: 0,
    })
}

/// Import from in-memory JSONL bytes.
pub async fn import_jsonl_bytes(
    store: &dyn SessionPersistence,
    session: SessionId,
    bytes: &[u8],
) -> Result<ImportReport> {
    let (events, dropped_bytes) = decode_repair(bytes)?;
    let imported = import_events(store, session, &events).await?;
    Ok(ImportReport {
        imported,
        dropped_bytes,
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
