//! Shared child-process plumbing for the backends.
//!
//! Both backends spawn a process and have to read two pipes without
//! deadlocking: the child fills a pipe and blocks while we wait for it to
//! exit. So the pipes are drained concurrently, and each stream is capped —
//! bytes past the cap are read and thrown away (the child keeps running)
//! rather than left in the pipe.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Child;
use tokio::task::JoinHandle;

use crate::types::{SandboxError, SandboxOutput};

/// How long to keep draining after the process is gone. A local background
/// process inherits the pipes and holds them open, so an unbounded drain would
/// hang the turn; whatever arrived before the grace expires is kept.
const DRAIN_GRACE: Duration = Duration::from_millis(500);
const CHUNK: usize = 16 * 1024;

struct Buffer {
    cap: usize,
    bytes: Mutex<Vec<u8>>,
    truncated: AtomicBool,
}

impl Buffer {
    fn new(cap: usize) -> Arc<Self> {
        Arc::new(Self {
            cap,
            bytes: Mutex::new(Vec::new()),
            truncated: AtomicBool::new(false),
        })
    }

    fn push(&self, incoming: &[u8]) {
        let mut held = self.bytes.lock().unwrap();
        let room = self.cap.saturating_sub(held.len());
        if room >= incoming.len() {
            held.extend_from_slice(incoming);
            return;
        }
        if room > 0 {
            held.extend_from_slice(&incoming[..room]);
        }
        self.truncated.store(true, Ordering::Relaxed);
    }

    fn finish(&self) -> (String, bool) {
        // The lock is only held by the pump task, which has been joined or
        // aborted by now; a cancelled task cannot be mid-write.
        let bytes = self.bytes.lock().unwrap().clone();
        (
            String::from_utf8_lossy(&bytes).into_owned(),
            self.truncated.load(Ordering::Relaxed),
        )
    }
}

async fn pump<R: AsyncRead + Unpin>(mut pipe: R, buffer: Arc<Buffer>) {
    let mut chunk = [0u8; CHUNK];
    loop {
        match pipe.read(&mut chunk).await {
            Ok(0) => break,
            Ok(n) => buffer.push(&chunk[..n]),
            // A pipe that breaks because the child was killed is normal.
            Err(_) => break,
        }
    }
}

/// Wait for `child`, enforcing the timeout and the per-stream output cap.
pub(crate) async fn supervise(
    mut child: Child,
    timeout: Duration,
    max_output_bytes: usize,
) -> Result<SandboxOutput, SandboxError> {
    let out = Buffer::new(max_output_bytes);
    let err = Buffer::new(max_output_bytes);
    let mut pumps: Vec<JoinHandle<()>> = Vec::new();
    if let Some(pipe) = child.stdout.take() {
        pumps.push(tokio::spawn(pump(pipe, out.clone())));
    }
    if let Some(pipe) = child.stderr.take() {
        pumps.push(tokio::spawn(pump(pipe, err.clone())));
    }

    let mut exit_code = None;
    let mut timed_out = false;
    match tokio::time::timeout(timeout, child.wait()).await {
        Ok(Ok(status)) => exit_code = status.code(),
        Ok(Err(e)) => return Err(SandboxError::Io(format!("waiting for the child: {e}"))),
        Err(_elapsed) => {
            timed_out = true;
            // `kill_on_drop` is a backstop; ask explicitly so the reaped status
            // is the killed one rather than a dropped future's guess.
            let _ = child.start_kill();
            if let Ok(Ok(status)) = tokio::time::timeout(DRAIN_GRACE, child.wait()).await {
                exit_code = status.code();
            }
        }
    }

    let drained = match tokio::time::timeout(DRAIN_GRACE, futures::future::join_all(pumps)).await {
        // A `JoinError` means the pump panicked or was cancelled, so the
        // stream it owned may be incomplete.
        Ok(handles) => handles.iter().any(|h| h.is_err()),
        // The grace expired with a pipe still open: keep what arrived.
        Err(_elapsed) => true,
    };

    let (stdout, out_cut) = out.finish();
    let (stderr, err_cut) = err.finish();
    Ok(SandboxOutput {
        stdout,
        stderr,
        exit_code,
        timed_out,
        truncated: out_cut || err_cut || drained,
    })
}
