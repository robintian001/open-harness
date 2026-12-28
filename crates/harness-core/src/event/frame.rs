//! JSONL frame codec with length-prefix + CRC32 for crash-safe truncation
//! (§17.1 envelope framing, §15 half-write recovery).
//!
//! Wire format, one frame per line:
//!
//! ```text
//! [u32 be len][u32 be crc32][len bytes JSON][0x0A]
//! ```
//!
//! A truncated tail is detected when reading: header, payload, or newline is
//! incomplete → `FrameError::HeaderTruncated | PayloadTruncated | MissingNewline`.
//! A corrupted body is detected by CRC mismatch → `FrameError::ChecksumMismatch`.

use super::SessionEvent;
use crate::error::FrameError;
use std::io::{BufRead, Read, Write};

/// Maximum accepted payload size for a single event (1 MiB by default).
/// Anything larger is treated as corrupt and truncated at that point.
pub const MAX_FRAME_LEN: usize = 1024 * 1024;

/// Encode one event into a fresh byte buffer suitable for `write_all`.
pub fn encode_line(event: &SessionEvent) -> Result<Vec<u8>, FrameError> {
    encode_json(&serde_json::to_vec(event)?)
}

/// Frame an already-serialised JSON body.
///
/// The mirror of [`decode_raw_line`]: §17.4's migration chain handles bodies the
/// current `SessionEvent` deserialiser refuses — that refusal is the whole point of a
/// version step — so the framing half of the codec has to be reachable without the
/// typed half. Writers producing pre-envelope fixtures go through here.
pub fn encode_json(json: &[u8]) -> Result<Vec<u8>, FrameError> {
    if json.len() > MAX_FRAME_LEN {
        return Err(FrameError::TooLarge(json.len()));
    }
    let crc = crc32fast::hash(json);
    let mut buf = Vec::with_capacity(8 + json.len() + 1);
    buf.extend_from_slice(&(json.len() as u32).to_be_bytes());
    buf.extend_from_slice(&crc.to_be_bytes());
    buf.extend_from_slice(json);
    buf.push(b'\n');
    Ok(buf)
}

/// Write one event to any `Write` sink (newline-terminated).
pub fn write_event<W: Write>(w: &mut W, event: &SessionEvent) -> Result<(), FrameError> {
    let buf = encode_line(event)?;
    w.write_all(&buf).map_err(FrameError::Io)
}

/// Read one event from a `BufRead`. Returns `Ok(None)` at clean EOF (zero
/// bytes read), or a `FrameError` on any partial / corrupt frame — callers
/// treat errors as "stop replaying here, truncate to previous good offset".
pub fn decode_line<R: BufRead>(r: &mut R) -> Result<Option<SessionEvent>, FrameError> {
    match decode_raw_line(r)? {
        None => Ok(None),
        Some(json) => Ok(Some(serde_json::from_slice(&json)?)),
    }
}

/// Read one frame's JSON body, with the framing rules applied but no decoding.
///
/// Split out so a reader that does not stop at `@1` can run §17.4's migration chain
/// on the bytes: the frame layer knows the body is intact (length + CRC32), which is
/// exactly the distinction an importer needs between "old format" and "torn file".
pub fn decode_raw_line<R: BufRead>(r: &mut R) -> Result<Option<Vec<u8>>, FrameError> {
    let mut header = [0u8; 8];
    let status = fill_or_eof(&mut *r, &mut header)?;
    if status.got == 0 {
        return Ok(None);
    }
    if !status.is_complete() {
        return Err(FrameError::HeaderTruncated);
    }
    let len = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
    let expected_crc = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);
    if len > MAX_FRAME_LEN {
        return Err(FrameError::TooLarge(len));
    }
    let mut json = vec![0u8; len];
    let status = fill_or_eof(&mut *r, &mut json)?;
    if !status.is_complete() {
        return Err(FrameError::PayloadTruncated {
            declared: len,
            got: status.got,
        });
    }
    let actual = crc32fast::hash(&json);
    if actual != expected_crc {
        return Err(FrameError::ChecksumMismatch {
            expected: expected_crc,
            actual,
        });
    }
    let mut nl = [0u8; 1];
    let status = fill_or_eof(&mut *r, &mut nl)?;
    if !status.is_complete() || nl[0] != b'\n' {
        return Err(FrameError::MissingNewline);
    }
    Ok(Some(json))
}

/// Convenience: read every intact event from a byte stream, stopping at the
/// first incomplete/corrupt frame. Trailing bytes past the last good frame
/// are dropped (caller can `seek` to `last_good_offset` and truncate the
/// file — see `repair_file` in `harness-persist`'s jsonl module).
pub fn read_all<R: BufRead>(mut r: R) -> Result<Vec<SessionEvent>, FrameError> {
    let mut out = Vec::new();
    loop {
        match decode_line(&mut r) {
            Ok(Some(ev)) => out.push(ev),
            Ok(None) => break,
            Err(e) => {
                tracing::debug!(%e, "event log decode stopped");
                break;
            }
        }
    }
    Ok(out)
}

/// Byte offset of the last fully-decoded frame boundary. Used to truncate a
/// torn tail before reopening the file for append.
pub fn last_good_offset<R: Read>(mut r: R) -> Result<u64, FrameError> {
    let mut offset = 0u64;
    loop {
        let mut header = [0u8; 8];
        let status = read_exact_or_eof_generic(&mut r, &mut header)?;
        if !status.is_complete() {
            return Ok(offset);
        }
        let len = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
        let expected_crc = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);
        if len > MAX_FRAME_LEN {
            return Ok(offset);
        }
        let mut json = vec![0u8; len];
        let s1 = read_exact_or_eof_generic(&mut r, &mut json)?;
        if !s1.is_complete() {
            return Ok(offset);
        }
        let actual = crc32fast::hash(&json);
        if actual != expected_crc {
            return Ok(offset);
        }
        let mut nl = [0u8; 1];
        let s2 = read_exact_or_eof_generic(&mut r, &mut nl)?;
        if !s2.is_complete() || nl[0] != b'\n' {
            return Ok(offset);
        }
        offset += 8 + len as u64 + 1;
    }
}

// --- helpers ---------------------------------------------------------------

struct FillStatus {
    got: usize,
    want: usize,
}

impl FillStatus {
    fn is_complete(&self) -> bool {
        self.got == self.want
    }
}

fn fill_or_eof<R: BufRead + ?Sized>(r: &mut R, buf: &mut [u8]) -> Result<FillStatus, FrameError> {
    let mut got = 0usize;
    while got < buf.len() {
        let available = r.fill_buf().map_err(FrameError::Io)?;
        if available.is_empty() {
            break;
        }
        let n = available.len().min(buf.len() - got);
        buf[got..got + n].copy_from_slice(&available[..n]);
        r.consume(n);
        got += n;
    }
    Ok(FillStatus {
        got,
        want: buf.len(),
    })
}

fn read_exact_or_eof_generic<R: Read>(mut r: R, buf: &mut [u8]) -> Result<FillStatus, FrameError> {
    let mut got = 0usize;
    while got < buf.len() {
        match r.read(&mut buf[got..]) {
            Ok(0) => break,
            Ok(n) => got += n,
            Err(e) => return Err(FrameError::Io(e)),
        }
    }
    Ok(FillStatus {
        got,
        want: buf.len(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::{EventBuilder, TurnCause, TurnStartPayload};
    use crate::ids::{AgentId, MessageId, SessionId, TurnId};
    use std::io::BufReader;
    use std::io::Cursor;

    fn sample(seq: u64) -> SessionEvent {
        EventBuilder::new(seq, 1_700_000_000_000 + seq as i64, SessionId::new()).build(
            crate::event::EventPayload::TurnStart(TurnStartPayload {
                turn_id: TurnId::new(),
                agent_id: AgentId::new(),
                cause: TurnCause::UserInput,
                input: Some(MessageId::new()),
            }),
        )
    }

    #[test]
    fn roundtrip_single_frame() {
        let ev = sample(1);
        let bytes = encode_line(&ev).unwrap();
        let mut cur = Cursor::new(&bytes);
        let mut reader = BufReader::new(&mut cur);
        let back = decode_line(&mut reader).unwrap().unwrap();
        assert_eq!(ev, back);
    }

    #[test]
    fn roundtrip_multiple_frames() {
        let mut buf = Vec::new();
        let events: Vec<_> = (1..=3).map(sample).collect();
        for e in &events {
            write_event(&mut buf, e).unwrap();
        }
        let mut cur = Cursor::new(&buf);
        let mut reader = BufReader::new(&mut cur);
        let mut back = Vec::new();
        while let Some(e) = decode_line(&mut reader).unwrap() {
            back.push(e);
        }
        assert_eq!(events, back);
    }

    #[test]
    fn clean_eof_returns_none() {
        let mut reader = BufReader::new(Cursor::new(Vec::<u8>::new()));
        assert!(decode_line(&mut reader).unwrap().is_none());
    }

    #[test]
    fn header_truncated_when_shorter_than_8_bytes() {
        let mut reader = BufReader::new(Cursor::new(vec![0u8; 3]));
        let err = decode_line(&mut reader).unwrap_err();
        assert!(matches!(err, FrameError::HeaderTruncated));
    }

    #[test]
    fn payload_truncated_when_shorter_than_declared() {
        let ev = sample(1);
        let mut bytes = encode_line(&ev).unwrap();
        bytes.truncate(bytes.len() - 5); // drop part of JSON + newline
        let mut reader = BufReader::new(Cursor::new(bytes));
        let err = decode_line(&mut reader).unwrap_err();
        assert!(matches!(err, FrameError::PayloadTruncated { .. }));
    }

    #[test]
    fn checksum_mismatch_is_detected() {
        let mut bytes = encode_line(&sample(1)).unwrap();
        // Flip one byte in the JSON body (offset 10).
        bytes[10] ^= 0xFF;
        let mut reader = BufReader::new(Cursor::new(bytes));
        let err = decode_line(&mut reader).unwrap_err();
        assert!(matches!(err, FrameError::ChecksumMismatch { .. }));
    }

    #[test]
    fn missing_newline_is_detected() {
        let mut bytes = encode_line(&sample(1)).unwrap();
        let last = bytes.len() - 1;
        bytes[last] = b'X';
        let mut reader = BufReader::new(Cursor::new(bytes));
        let err = decode_line(&mut reader).unwrap_err();
        assert!(matches!(err, FrameError::MissingNewline));
    }

    #[test]
    fn last_good_offset_stops_at_first_bad_frame() {
        let a = encode_line(&sample(1)).unwrap();
        let b = encode_line(&sample(2)).unwrap();
        let mut buf = Vec::new();
        buf.extend_from_slice(&a);
        buf.extend_from_slice(&b);
        // Append a torn header.
        buf.extend_from_slice(&[0x00, 0x00, 0x01]);
        let off = last_good_offset(Cursor::new(&buf)).unwrap();
        assert_eq!(off as usize, a.len() + b.len());
    }

    #[test]
    fn read_all_stops_at_first_bad_frame() {
        let a = encode_line(&sample(1)).unwrap();
        let b = encode_line(&sample(2)).unwrap();
        let mut buf = Vec::new();
        buf.extend_from_slice(&a);
        buf.extend_from_slice(&b);
        buf.extend_from_slice(&[0xAA, 0xBB, 0xCC]); // corrupt tail
        let events = read_all(BufReader::new(Cursor::new(buf))).unwrap();
        assert_eq!(events.len(), 2);
    }
}
