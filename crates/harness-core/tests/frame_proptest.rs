//! Property tests for the JSONL frame codec (§15 half-write recovery).
//!
//! Two invariants we depend on:
//!   * `last_good_offset` on any byte stream returns an offset such that
//!     everything before it decodes cleanly and everything at/after it either
//!     is missing or corrupt.
//!   * Truncating the file to `last_good_offset` and reopening yields exactly
//!     the events that were fully written before the tear point.

use std::io::{BufReader, Cursor};

use harness_core::event::payload::{
    Content, EventPayload, TurnCause, TurnStartPayload, UserMessagePayload,
};
use harness_core::event::{frame, EventBuilder, SessionEvent};
use harness_core::ids::{AgentId, MessageId, SessionId, TurnId};

use proptest::prelude::*;

fn sample_event(sid: SessionId, seq: u64) -> SessionEvent {
    let payload = if seq.is_multiple_of(2) {
        EventPayload::TurnStart(TurnStartPayload {
            turn_id: TurnId::new(),
            agent_id: AgentId::new(),
            cause: TurnCause::UserInput,
            input: None,
        })
    } else {
        EventPayload::UserMessage(UserMessagePayload {
            message_id: MessageId::new(),
            content: Content::text(format!("msg-{seq}")),
            attachments: Vec::new(),
        })
    };
    EventBuilder::new(seq, 1_700_000_000_000 + seq as i64, sid).build(payload)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn full_roundtrip_preserves_sequence(n in 1usize..16usize) {
        let sid = SessionId::new();
        let events: Vec<_> = (0..n).map(|i| sample_event(sid, (i + 1) as u64)).collect();
        let mut buf = Vec::new();
        for e in &events {
            buf.extend_from_slice(&frame::encode_line(e).unwrap());
        }
        let decoded = frame::read_all(BufReader::new(Cursor::new(&buf))).unwrap();
        prop_assert_eq!(decoded.len(), events.len());
        for (a, b) in decoded.iter().zip(events.iter()) {
            prop_assert_eq!(a, b);
        }
    }

    #[test]
    fn torn_tail_is_detected_and_dropped(
        n in 3usize..12usize,
        drop_bytes in 1usize..40usize,
    ) {
        let sid = SessionId::new();
        let events: Vec<_> = (0..n).map(|i| sample_event(sid, (i + 1) as u64)).collect();
        let mut buf = Vec::new();
        let mut lens = Vec::with_capacity(events.len());
        for e in &events {
            let f = frame::encode_line(e).unwrap();
            lens.push(f.len());
            buf.extend_from_slice(&f);
        }
        // Corrupt the last frame by dropping 1..min(drop_bytes, last_frame_len-1)
        // bytes from the tail. This yields a partial header/payload/newline.
        let last = *lens.last().unwrap();
        let drop = drop_bytes.min(last - 1).max(1);
        let intact_end = buf.len() - drop;
        buf.truncate(intact_end);

        let good = frame::last_good_offset(Cursor::new(&buf)).unwrap() as usize;
        // All frames except the last are intact, so good == sum of first n-1
        // lens; the last partial frame contributes 0.
        let expected: usize = lens[..n - 1].iter().sum();
        prop_assert_eq!(good, expected);

        let decoded = frame::read_all(BufReader::new(Cursor::new(&buf))).unwrap();
        prop_assert_eq!(decoded.len(), n - 1);
        for (a, b) in decoded.iter().zip(events.iter()) {
            prop_assert_eq!(a, b);
        }
    }

    #[test]
    fn bit_flip_in_json_body_is_rejected_by_crc(
        seed_byte in 0u8..=255u8,
        flip_mask in 1u8..=255u8,
        offset_ratio in 0.0f32..1.0f32,
    ) {
        let sid = SessionId::new();
        let ev = sample_event(sid, 1);
        let mut bytes = frame::encode_line(&ev).unwrap();
        let body_start = 8;
        let body_end = bytes.len() - 1; // exclude trailing '\n'
        if body_end <= body_start {
            return Ok(());
        }
        let span = body_end - body_start;
        let idx = body_start + ((offset_ratio * span as f32) as usize).min(span - 1);
        let mask = if flip_mask == 0 { 1 } else { flip_mask };
        let _ = seed_byte; // silence unused
        bytes[idx] ^= mask;
        let mut reader = BufReader::new(Cursor::new(&bytes));
        let err = frame::decode_line(&mut reader).unwrap_err();
        // Any of checksum / invalid JSON is acceptable; must not silently
        // succeed. A corrupted header byte could also trip TooLarge.
        match err {
            harness_core::FrameError::ChecksumMismatch { .. }
            | harness_core::FrameError::InvalidJson(_)
            | harness_core::FrameError::TooLarge(_)
            | harness_core::FrameError::MissingNewline
            | harness_core::FrameError::HeaderTruncated
            | harness_core::FrameError::PayloadTruncated { .. } => {}
            other => prop_assert!(false, "unexpected error: {other:?}"),
        }
    }
}
