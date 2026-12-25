//! Checkpoints: a human-set suspension point inside a live run (§14.3, §22.1).
//!
//! Two halves live here:
//!
//!   * [`CheckpointStore`] — the durable registry of armed anchors (§14.3's
//!     `Checkpoints` table). It must survive a restart: §15.2 step 5 re-arms
//!     what was still pending when the process died.
//!   * [`CheckpointWatch`] — the in-process signal a running turn consults before
//!     every append. A store alone cannot suspend anything; the loop needs
//!     something to await, and a release RPC needs something to wake it up.
//!
//! The hit rule (§22.1, D6) is *hold before the next write*: when the event last in
//! the log is named by an armed checkpoint, the turn parks before writing another
//! one. An anchor therefore has to name an event that already exists — the ids are
//! random (§17.1), so no one can point at a future write. This is a breakpoint on a
//! line, not a trapdoor.

use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;
use tokio::sync::Notify;

use crate::error::{CoreError, Result};
use crate::event::payload::CheckpointNext;
use crate::ids::{ActorId, CheckpointId, EventId, SessionId};

/// Lifecycle of one checkpoint (§14.3).
///
/// `Armed → Hit → Released` is the normal path. `Cleared` covers both an explicit
/// `checkpoint/clear` and the timeout / cancel branches, where the suspension is
/// dropped without ever letting the original path continue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointStatus {
    Armed,
    Hit,
    Released,
    Cleared,
}

impl CheckpointStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            CheckpointStatus::Armed => "armed",
            CheckpointStatus::Hit => "hit",
            CheckpointStatus::Released => "released",
            CheckpointStatus::Cleared => "cleared",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "armed" => Some(CheckpointStatus::Armed),
            "hit" => Some(CheckpointStatus::Hit),
            "released" => Some(CheckpointStatus::Released),
            "cleared" => Some(CheckpointStatus::Cleared),
            _ => None,
        }
    }
}

/// One armed suspension point (§14.3, verbatim fields).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Checkpoint {
    pub id: CheckpointId,
    pub session_id: SessionId,
    /// The event this checkpoint parks on. Must already be persisted, otherwise
    /// it can never be recognised (§22.1).
    pub at_event_id: EventId,
    pub created_by: ActorId,
    pub status: CheckpointStatus,
}

impl Checkpoint {
    pub fn armed(session_id: SessionId, at_event_id: EventId, created_by: ActorId) -> Self {
        Self {
            id: CheckpointId::new(),
            session_id,
            at_event_id,
            created_by,
            status: CheckpointStatus::Armed,
        }
    }
}

/// Durable checkpoint registry. `harness-persist` implements it on the same
/// SQLite pool as the event log; [`InMemoryCheckpointStore`] serves tests.
#[async_trait]
pub trait CheckpointStore: Send + Sync {
    /// Insert an armed checkpoint. Idempotent on `id`.
    async fn arm(&self, checkpoint: &Checkpoint) -> Result<()>;

    async fn get(&self, id: CheckpointId) -> Result<Option<Checkpoint>>;

    /// Move a checkpoint to a new state. `CheckpointNotFound` when the id is
    /// unknown, because silently ignoring it would leave a run parked forever.
    async fn set_checkpoint_status(&self, id: CheckpointId, status: CheckpointStatus)
        -> Result<()>;

    /// Checkpoints still waiting to fire, oldest first. `session = None` asks for
    /// every session — that is the §15.2 step 5 startup prewarm.
    async fn list_armed(&self, session: Option<SessionId>) -> Result<Vec<Checkpoint>>;

    /// Drop the suspension point without releasing the turn (§14.3 `clear`).
    /// Returns `false` if there was nothing to clear.
    async fn clear(&self, id: CheckpointId) -> Result<bool> {
        match self.get(id).await? {
            Some(_) => {
                self.set_checkpoint_status(id, CheckpointStatus::Cleared)
                    .await?;
                Ok(true)
            }
            None => Ok(false),
        }
    }
}

/// Reference [`CheckpointStore`] on a `HashMap`, for tests and for a harness
/// running without a durable registry.
#[derive(Debug, Default)]
pub struct InMemoryCheckpointStore {
    inner: Mutex<HashMap<CheckpointId, Checkpoint>>,
}

impl InMemoryCheckpointStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn with<T>(&self, f: impl FnOnce(&mut HashMap<CheckpointId, Checkpoint>) -> T) -> T {
        f(&mut self.inner.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

#[async_trait]
impl CheckpointStore for InMemoryCheckpointStore {
    async fn arm(&self, checkpoint: &Checkpoint) -> Result<()> {
        self.with(|map| {
            map.insert(checkpoint.id, checkpoint.clone());
        });
        Ok(())
    }

    async fn get(&self, id: CheckpointId) -> Result<Option<Checkpoint>> {
        Ok(self.with(|map| map.get(&id).cloned()))
    }

    async fn set_checkpoint_status(
        &self,
        id: CheckpointId,
        status: CheckpointStatus,
    ) -> Result<()> {
        self.with(|map| match map.get_mut(&id) {
            Some(cp) => {
                cp.status = status;
                Some(())
            }
            None => None,
        })
        .ok_or_else(|| CoreError::CheckpointNotFound(id.to_string()))?;
        Ok(())
    }

    async fn list_armed(&self, session: Option<SessionId>) -> Result<Vec<Checkpoint>> {
        let mut out = self.with(|map| {
            map.values()
                .filter(|cp| cp.status == CheckpointStatus::Armed)
                .filter(|cp| session.is_none_or(|s| cp.session_id == s))
                .cloned()
                .collect::<Vec<_>>()
        });
        out.sort_by_key(|cp| cp.id.to_string());
        Ok(out)
    }
}

/// What the caller decided a parked turn should do next (§22.1 `next`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReleaseDirective {
    /// Continue the original path; `text` is inserted as one `user/message@1`
    /// before the next event, so the instruction lands in the log rather than
    /// only in memory.
    Advance { text: Option<String> },
    /// End the turn as `stopped` instead of continuing.
    Stop,
    /// Not a decision yet, but the checkpoint is gone (cleared / session closed):
    /// take the conservative branch and stop parking.
    Abandon,
}

impl ReleaseDirective {
    /// The `next` tag written into `checkpoint/hit@1` (§17.3).
    pub fn as_next(&self) -> CheckpointNext {
        match self {
            ReleaseDirective::Advance { .. } => CheckpointNext::Advance,
            ReleaseDirective::Stop | ReleaseDirective::Abandon => CheckpointNext::Hold,
        }
    }
}

/// Pending state of one session's checkpoints.
struct WatchInner {
    armed: Vec<Checkpoint>,
    /// The checkpoint this turn is parked on, `Some` while suspended (§22.1).
    waiting: Option<CheckpointId>,
    /// Set by `release` / `clear`; consumed by the parked turn.
    decision: Option<(CheckpointId, ReleaseDirective)>,
}

/// In-process half of §22.1: before the loop writes an event it asks the watch
/// whether the event already last in the log is an anchor, and a
/// `checkpoint/release` RPC wakes the parked turn up.
///
/// Cheap to clone behind an `Arc`, which is how one server shares a watch between
/// the running turn and any number of connections to the same session.
pub struct CheckpointWatch {
    inner: Mutex<WatchInner>,
    wake: Notify,
}

impl Default for CheckpointWatch {
    fn default() -> Self {
        Self::new()
    }
}

impl CheckpointWatch {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(WatchInner {
                armed: Vec::new(),
                waiting: None,
                decision: None,
            }),
            wake: Notify::new(),
        }
    }

    /// Register an anchor with this process (§15.2 step 5 prewarm, `checkpoint/set`).
    pub fn arm(&self, checkpoint: Checkpoint) {
        self.with(|w| {
            if !w.armed.iter().any(|c| c.id == checkpoint.id) {
                w.armed.push(checkpoint);
            }
        });
    }

    /// Forget an anchor. If the turn is parked on it, wake the turn so it takes
    /// the `Abandon` branch rather than waiting out the timeout.
    pub fn clear(&self, id: CheckpointId) {
        let woke = self.with(|w| {
            w.armed.retain(|c| c.id != id);
            let was_waiting = w.waiting == Some(id);
            if was_waiting {
                w.decision = Some((id, ReleaseDirective::Abandon));
                w.waiting = None;
            }
            was_waiting
        });
        if woke {
            self.wake.notify_waiters();
        }
    }

    /// Is a turn of this session currently parked? Answering this before the busy
    /// check is what makes 1011 observable instead of 1007 (§19 contract test).
    pub fn is_waiting(&self) -> bool {
        self.with(|w| w.waiting.is_some())
    }

    /// The checkpoint a turn is parked on, for `session/status` and for the RPC
    /// error message.
    pub fn waiting_on(&self) -> Option<CheckpointId> {
        self.with(|w| w.waiting)
    }

    /// Refuse new input while a turn is parked (§22.1 → §24.2 1011).
    ///
    /// The rule sits here, beside the slot it reads, because it has to be asked
    /// *before* anything that could answer `BUSY` 1007: a parked turn still holds the
    /// session slot, and a caller told "busy" would retry instead of releasing
    /// (§19 checkpoint contract test).
    pub fn ensure_accepting_input(&self) -> Result<(), CoreError> {
        match self.waiting_on() {
            Some(id) => Err(CoreError::CheckpointWaiting(id.to_string())),
            None => Ok(()),
        }
    }

    /// Does any armed anchor name this event? Consumes the match so one checkpoint
    /// fires once (§14.3 arm → hit).
    pub fn take_hit(&self, event_id: EventId) -> Option<Checkpoint> {
        self.with(|w| {
            let idx = w
                .armed
                .iter()
                .position(|c| c.at_event_id == event_id && c.status == CheckpointStatus::Armed)?;
            let mut cp = w.armed.remove(idx);
            cp.status = CheckpointStatus::Hit;
            w.waiting = Some(cp.id);
            Some(cp)
        })
    }

    /// Hand a decision to the parked turn. `false` when nothing is parked on that
    /// id, which the server reports rather than pretending to release.
    pub fn release(&self, id: CheckpointId, directive: ReleaseDirective) -> bool {
        let accepted = self.with(|w| {
            if w.waiting != Some(id) {
                return false;
            }
            w.decision = Some((id, directive));
            w.waiting = None;
            true
        });
        if accepted {
            self.wake.notify_waiters();
        }
        accepted
    }

    /// Drop every anchor (used when a turn ends and nothing was released, so a
    /// stale checkpoint cannot park the next turn on an event it will never
    /// write again).
    pub fn clear_all(&self) {
        self.with(|w| {
            let was_waiting = w.waiting.take();
            w.armed.clear();
            w.decision = was_waiting.map(|id| (id, ReleaseDirective::Abandon));
        });
        self.wake.notify_waiters();
    }

    fn with<T>(&self, f: impl FnOnce(&mut WatchInner) -> T) -> T {
        f(&mut self.inner.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// Wait for a decision for `id`. Resolves to `None` only if the wait was
    /// superseded (another turn took the slot); callers treat that as `Abandon`.
    pub async fn await_decision(&self, id: CheckpointId) -> Option<ReleaseDirective> {
        loop {
            // Register the interest *before* re-reading the slot, or a release
            // that lands in between is lost and the turn parks until timeout.
            let notified = self.wake.notified();
            let decided = self.with(|w| match w.decision.take() {
                Some((got, directive)) if got == id => Some(Some(directive)),
                Some(_) => Some(None),
                None if w.waiting.is_none() => Some(None),
                None => None,
            });
            if let Some(out) = decided {
                return out;
            }
            notified.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{CheckpointId, EventId};

    fn cp(at: EventId) -> Checkpoint {
        Checkpoint::armed(SessionId::new(), at, ActorId::new())
    }

    #[tokio::test]
    async fn store_tracks_the_status_machine() {
        let store = InMemoryCheckpointStore::new();
        let c = cp(EventId::new());
        store.arm(&c).await.unwrap();
        assert_eq!(store.list_armed(None).await.unwrap().len(), 1);
        assert_eq!(
            store.get(c.id).await.unwrap().unwrap().status,
            CheckpointStatus::Armed
        );
        store
            .set_checkpoint_status(c.id, CheckpointStatus::Hit)
            .await
            .unwrap();
        assert!(store.list_armed(None).await.unwrap().is_empty());
        assert!(store.clear(c.id).await.unwrap());
        assert_eq!(
            store.get(c.id).await.unwrap().unwrap().status,
            CheckpointStatus::Cleared
        );
        assert!(!store.clear(CheckpointId::new()).await.unwrap());
        let missing = store
            .set_checkpoint_status(CheckpointId::new(), CheckpointStatus::Hit)
            .await;
        assert!(matches!(missing, Err(CoreError::CheckpointNotFound(_))));
    }

    #[tokio::test]
    async fn watch_fires_once_per_anchor() {
        let watch = CheckpointWatch::new();
        let anchor = EventId::new();
        watch.arm(cp(anchor));
        assert!(!watch.is_waiting());
        let hit = watch.take_hit(anchor).expect("anchor fires");
        assert_eq!(hit.status, CheckpointStatus::Hit);
        assert!(watch.is_waiting(), "the turn is now parked (§22.1)");
        assert!(watch.take_hit(anchor).is_none(), "one hit per checkpoint");
        assert!(watch.take_hit(EventId::new()).is_none());
    }

    #[tokio::test]
    async fn only_a_parked_turn_refuses_new_input() {
        let watch = CheckpointWatch::new();
        let anchor = EventId::new();
        watch.arm(cp(anchor));
        // Arming alone must not answer 1011: nothing is waiting, so refusing input
        // here would block a session whose turn may never reach the anchor.
        assert!(watch.ensure_accepting_input().is_ok());
        let hit = watch.take_hit(anchor).unwrap();
        let err = watch
            .ensure_accepting_input()
            .expect_err("parked turns refuse new input (§22.1 → 1011)");
        assert!(
            matches!(&err, CoreError::CheckpointWaiting(s) if s == &hit.id.to_string()),
            "{err}"
        );
        // Clearing answers the suspension, so the session accepts input again.
        watch.clear(hit.id);
        assert!(watch.ensure_accepting_input().is_ok());
    }

    #[tokio::test]
    async fn release_hands_the_decision_to_the_parked_turn() {
        let watch = std::sync::Arc::new(CheckpointWatch::new());
        let anchor = EventId::new();
        watch.arm(cp(anchor));
        let hit = watch.take_hit(anchor).unwrap();
        let waiter = {
            let watch = watch.clone();
            tokio::spawn(async move { watch.await_decision(hit.id).await })
        };
        tokio::task::yield_now().await;
        assert!(watch.release(
            hit.id,
            ReleaseDirective::Advance {
                text: Some("go".into())
            }
        ));
        let got = waiter.await.unwrap().unwrap();
        assert_eq!(
            got,
            ReleaseDirective::Advance {
                text: Some("go".into())
            }
        );
        assert!(!watch.is_waiting());
        assert!(
            !watch.release(hit.id, ReleaseDirective::Stop),
            "nothing is parked"
        );
    }

    #[tokio::test]
    async fn clearing_a_parked_checkpoint_wakes_it_as_abandon() {
        let watch = std::sync::Arc::new(CheckpointWatch::new());
        let anchor = EventId::new();
        watch.arm(cp(anchor));
        let hit = watch.take_hit(anchor).unwrap();
        let waiter = {
            let watch = watch.clone();
            tokio::spawn(async move { watch.await_decision(hit.id).await })
        };
        tokio::task::yield_now().await;
        watch.clear(hit.id);
        assert_eq!(waiter.await.unwrap(), Some(ReleaseDirective::Abandon));
    }

    #[tokio::test]
    async fn a_decision_recorded_before_the_wait_is_not_lost() {
        let watch = CheckpointWatch::new();
        let anchor = EventId::new();
        watch.arm(cp(anchor));
        let hit = watch.take_hit(anchor).unwrap();
        // Release first, then await: `await_decision` must see the stored decision
        // instead of blocking forever.
        watch.release(hit.id, ReleaseDirective::Stop);
        assert_eq!(
            watch.await_decision(hit.id).await,
            Some(ReleaseDirective::Stop)
        );
    }

    #[test]
    fn status_roundtrips_through_its_column_form() {
        for s in [
            CheckpointStatus::Armed,
            CheckpointStatus::Hit,
            CheckpointStatus::Released,
            CheckpointStatus::Cleared,
        ] {
            assert_eq!(CheckpointStatus::parse(s.as_str()), Some(s));
        }
        assert_eq!(CheckpointStatus::parse("bogus"), None);
    }
}
