//! Append-only JSONL session log with crash-safe truncation recovery.
//!
//! §5.1 / §15 / §17.1 — a single writer task owns the file handle, assigns
//! monotonic `seq`, and encodes each event with the length-prefix + CRC32
//! frame codec. On open, a torn tail is truncated back to the last good
//! frame boundary before appends resume.

pub mod manager;

use std::fs::{File, OpenOptions};
use std::io::{BufReader, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::chat::ChatMessage;
use crate::error::{CoreError, Result};
use crate::event::payload::{
    AssistantMessagePayload, EventPayload, ToolResultPayload, UserMessagePayload,
};
use crate::event::{frame, EventBuilder, SessionEvent};
use crate::ids::{ScopeId, SessionId};

/// Timestamp source hook — overridable in tests for determinism.
fn now_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// A durable, append-only event log for one session.
///
/// The mutex guards the file handle and seq counter; the writer never
/// reorders appends. Callers may safely clone an `Arc<SessionLog>` across
/// tasks — appends will serialize.
pub struct SessionLog {
    path: PathBuf,
    session_id: SessionId,
    scope: ScopeId,
    inner: Mutex<LogInner>,
}

struct LogInner {
    file: File,
    next_seq: u64,
}

impl SessionLog {
    /// Open (or create) a session log at `path`, repairing any torn tail.
    /// Returns the log and the events recovered from prior runs.
    pub fn open(
        path: impl AsRef<Path>,
        session_id: SessionId,
    ) -> Result<(Self, Vec<SessionEvent>)> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let repaired = Self::repair(&path)?;
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(&path)?;
        // Determine next_seq from the tail of the recovered events.
        let next_seq = repaired.last().map(|e| e.seq + 1).unwrap_or(1);
        file.seek(SeekFrom::End(0))?;
        let log = Self {
            path,
            session_id,
            scope: ScopeId::default_local(),
            inner: Mutex::new(LogInner { file, next_seq }),
        };
        Ok((log, repaired))
    }

    /// Truncate the file back to the last fully-decoded frame boundary;
    /// returns the intact events read before truncation. Missing files are
    /// treated as an empty log.
    pub fn repair(path: impl AsRef<Path>) -> Result<Vec<SessionEvent>> {
        let path = path.as_ref();
        if !path.exists() {
            return Ok(Vec::new());
        }
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        let good = frame::last_good_offset(BufReader::new(&file))?;
        drop(file);
        if good != len {
            // Truncate the torn tail.
            let fw = OpenOptions::new().write(true).open(path)?;
            fw.set_len(good)?;
            drop(fw);
            tracing::warn!(
                path = %path.display(),
                dropped = len - good,
                "session log: truncated torn tail"
            );
        }
        let file = File::open(path)?;
        let events = frame::read_all(BufReader::new(file)).map_err(CoreError::Frame)?;
        Ok(events)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn session_id(&self) -> SessionId {
        self.session_id
    }
    pub fn scope(&self) -> ScopeId {
        self.scope.clone()
    }
    pub fn next_seq(&self) -> u64 {
        self.inner.lock().expect("session log poisoned").next_seq
    }

    /// Append an event; the log owns seq + ts assignment. The caller passes
    /// only the payload (plus optional parent for DAG semantics).
    pub fn append(&self, payload: EventPayload) -> Result<SessionEvent> {
        self.append_with_parent(payload, None)
    }

    pub fn append_with_parent(
        &self,
        payload: EventPayload,
        parent: Option<crate::ids::EventId>,
    ) -> Result<SessionEvent> {
        let mut guard = self.inner.lock().expect("session log poisoned");
        let seq = guard.next_seq;
        let ev = {
            let mut b = EventBuilder::new(seq, now_ms(), self.session_id).scope(self.scope.clone());
            if let Some(p) = parent {
                b = b.parent(p);
            }
            b.build(payload)
        };
        let bytes = frame::encode_line(&ev).map_err(CoreError::Frame)?;
        guard.file.write_all(&bytes)?;
        guard.file.flush()?;
        guard.next_seq = seq + 1;
        Ok(ev)
    }

    /// Read every intact event back from disk (does not include buffered
    /// appends — flush is synchronous per append, so all past appends are
    /// already visible).
    pub fn read_all(&self) -> Result<Vec<SessionEvent>> {
        let file = File::open(&self.path)?;
        // Borrow the file independently of the writer mutex; appends flush
        // before returning, so a fresh reader sees every completed append.
        frame::read_all(BufReader::new(file)).map_err(CoreError::Frame)
    }

    /// M1 simplification: linear replay → chat history. No compaction, no
    /// branch selection (single main branch guaranteed by loop).
    pub fn derive_history(&self) -> Result<Vec<ChatMessage>> {
        let events = self.read_all()?;
        Ok(events_to_history(&events))
    }
}

/// Convert a linear event stream into the LLM-facing message list.
pub fn events_to_history(events: &[SessionEvent]) -> Vec<ChatMessage> {
    let mut out = Vec::new();
    for ev in events {
        match &ev.payload {
            EventPayload::UserMessage(UserMessagePayload { content, .. }) => {
                if !content.is_empty() {
                    out.push(ChatMessage {
                        role: crate::chat::Role::User,
                        content: content.clone(),
                        tool_calls: Vec::new(),
                        tool_call_id: None,
                    });
                }
            }
            EventPayload::AssistantMessage(AssistantMessagePayload {
                content,
                tool_calls,
                ..
            }) => {
                if content.is_empty() && tool_calls.is_empty() {
                    continue;
                }
                out.push(ChatMessage {
                    role: crate::chat::Role::Assistant,
                    content: content.clone(),
                    tool_calls: tool_calls.clone(),
                    tool_call_id: None,
                });
            }
            EventPayload::ToolResult(ToolResultPayload {
                tool_call_id,
                output,
                ..
            }) => {
                out.push(ChatMessage {
                    role: crate::chat::Role::Tool,
                    content: output.clone(),
                    tool_calls: Vec::new(),
                    tool_call_id: Some(*tool_call_id),
                });
            }
            _ => {}
        }
    }
    out
}

// Silence an unused-import warning when `events_to_history` is reached
// through `derive_history` in production code but not exercised directly.
#[allow(dead_code)]
fn _unused_marker() {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::payload::{
        Content, FinishReason, ToolCallRef, ToolResultStatus, TurnCause, TurnEndPayload,
        TurnStartPayload, TurnStatus,
    };
    use crate::ids::{AgentId, MessageId, ToolCallId, TurnId};
    use serde_json::json;
    use tempfile::tempdir;

    fn user_text(sid: SessionId, seq: u64, text: &str) -> SessionEvent {
        EventBuilder::new(seq, 1_700_000_000_000 + seq as i64, sid).build(
            EventPayload::UserMessage(UserMessagePayload {
                message_id: MessageId::new(),
                content: Content::text(text),
                attachments: Vec::new(),
            }),
        )
    }

    #[test]
    fn open_creates_and_appends_flushes_immediately() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s1.jsonl");
        let sid = SessionId::new();
        let (log, _) = SessionLog::open(&path, sid).unwrap();
        let ev = log
            .append(EventPayload::UserMessage(UserMessagePayload {
                message_id: MessageId::new(),
                content: Content::text("hi"),
                attachments: Vec::new(),
            }))
            .unwrap();
        assert_eq!(ev.seq, 1);
        let on_disk = std::fs::read(&path).unwrap();
        assert!(!on_disk.is_empty());
        let back = log.read_all().unwrap();
        assert_eq!(back.len(), 1);
        assert_eq!(back[0], ev);
    }

    #[test]
    fn seq_is_monotonic_across_appends() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s2.jsonl");
        let (log, _) = SessionLog::open(&path, SessionId::new()).unwrap();
        for _ in 0..3 {
            log.append(EventPayload::TurnStart(TurnStartPayload {
                turn_id: TurnId::new(),
                agent_id: AgentId::new(),
                cause: TurnCause::UserInput,
                input: None,
            }))
            .unwrap();
        }
        assert_eq!(log.next_seq(), 4);
        assert_eq!(log.read_all().unwrap().len(), 3);
    }

    #[test]
    fn repair_truncates_torn_tail_and_returns_intact_events() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("s3.jsonl");
        let sid = SessionId::new();
        {
            let (log, _) = SessionLog::open(&path, sid).unwrap();
            log.append(EventPayload::TurnStart(TurnStartPayload {
                turn_id: TurnId::new(),
                agent_id: AgentId::new(),
                cause: TurnCause::UserInput,
                input: None,
            }))
            .unwrap();
            log.append(EventPayload::TurnEnd(TurnEndPayload {
                turn_id: TurnId::new(),
                status: TurnStatus::Completed,
                steps: 1,
                error: None,
            }))
            .unwrap();
        }
        // Simulate a half-written third event: append 5 junk bytes.
        let mut f = OpenOptions::new().append(true).open(&path).unwrap();
        f.write_all(&[0x00, 0x00, 0x01, 0x02, 0x03]).unwrap();
        f.flush().unwrap();
        drop(f);

        let (log, repaired) = SessionLog::open(&path, sid).unwrap();
        assert_eq!(repaired.len(), 2);
        // The file was truncated back to the last good frame boundary.
        let after = std::fs::metadata(&path).unwrap().len();
        let intact_len = frame::encode_line(&repaired[0]).unwrap().len()
            + frame::encode_line(&repaired[1]).unwrap().len();
        assert_eq!(after as usize, intact_len);
        // next_seq continues after the recovered events.
        assert_eq!(log.next_seq(), 3);
    }

    #[test]
    fn events_to_history_preserves_user_assistant_tool_order() {
        let sid = SessionId::new();
        let tcid = ToolCallId::new();
        let mut evs = Vec::new();
        evs.push(user_text(sid, 1, "read README"));
        evs.push(EventBuilder::new(2, 1_700_000_000_002, sid).build(
            EventPayload::AssistantMessage(AssistantMessagePayload {
                message_id: MessageId::new(),
                content: Content::Empty,
                finish_reason: FinishReason::ToolCalls,
                tool_calls: vec![ToolCallRef {
                    tool_call_id: tcid,
                    name: "fs.read".into(),
                    arguments: json!({"path": "README.md"}),
                }],
            }),
        ));
        evs.push(
            EventBuilder::new(3, 1_700_000_000_003, sid).build(EventPayload::ToolResult(
                ToolResultPayload {
                    tool_call_id: tcid,
                    status: ToolResultStatus::Ok,
                    output: Content::text("hello"),
                    truncated: false,
                    duration_ms: 1,
                    error: None,
                },
            )),
        );
        let hist = events_to_history(&evs);
        assert_eq!(hist.len(), 3);
        assert_eq!(hist[0].role, crate::chat::Role::User);
        assert_eq!(hist[1].role, crate::chat::Role::Assistant);
        assert_eq!(hist[1].tool_calls.len(), 1);
        assert_eq!(hist[2].role, crate::chat::Role::Tool);
        assert_eq!(hist[2].tool_call_id, Some(tcid));
    }
}
