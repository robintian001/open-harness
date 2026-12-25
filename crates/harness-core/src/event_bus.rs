//! Event bus — fan-out channel decoupled from the durable log (§5.1, §22).
//!
//! The durable session log (append-only) is the source of truth; the event bus
//! is an additive, best-effort broadcast for in-process consumers (hooks,
//! frontends, telemetry). A slow subscriber loses old events (broadcast
//! semantics) without affecting the log.

use std::sync::Arc;

use tokio::sync::broadcast;

use crate::event::SessionEvent;
use crate::ids::ScopeId;

/// Default capacity of the broadcast channel.
const DEFAULT_CAPACITY: usize = 1024;

/// Lightweight publish/subscribe bus for live event delivery.
///
/// Multiple `Session` handles can share one `EventBus` so a server with many
/// sessions has a single fan-out point. For scope-isolated subscribers, use
/// [`EventBus::subscribe_filtered`].
#[derive(Clone)]
pub struct EventBus {
    sender: broadcast::Sender<Arc<SessionEvent>>,
}

impl EventBus {
    pub fn new(capacity: usize) -> Self {
        let (sender, _) = broadcast::channel(capacity.max(1));
        Self { sender }
    }

    pub fn with_default_capacity() -> Self {
        Self::new(DEFAULT_CAPACITY)
    }

    /// Publish an event to all current subscribers. A full channel drops the
    /// oldest message (no back-pressure on the publisher).
    pub fn publish(&self, event: Arc<SessionEvent>) {
        // Ignore send error: means no receivers exist, which is fine.
        let _ = self.sender.send(event);
    }

    /// Get a receiver for all events (unfiltered).
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<SessionEvent>> {
        self.sender.subscribe()
    }

    /// Get a scope-filtered subscriber that only yields events belonging to
    /// the given scope (§16 broadcast partition). Exact match only.
    pub fn subscribe_filtered(&self, scope: ScopeId) -> ScopeSubscriber {
        self.subscribe_scoped(scope, false)
    }

    /// Scope-filtered subscriber honouring the §27 scope tree: with `tree` set,
    /// an ancestor scope also receives the events of its descendants (§16
    /// broadcast partition). `tree` mirrors `[auth].scope_tree`, so the default
    /// stays exact-match.
    pub fn subscribe_scoped(&self, scope: ScopeId, tree: bool) -> ScopeSubscriber {
        ScopeSubscriber {
            inner: self.sender.subscribe(),
            scope,
            tree,
        }
    }

    /// Number of active subscribers.
    pub fn receiver_count(&self) -> usize {
        self.sender.receiver_count()
    }
}

impl Default for EventBus {
    fn default() -> Self {
        Self::with_default_capacity()
    }
}

/// A broadcast receiver that discards events the subscriber's scope may not
/// reach (§16). With `tree`, descendants of the subscriber's scope pass too.
pub struct ScopeSubscriber {
    inner: broadcast::Receiver<Arc<SessionEvent>>,
    scope: ScopeId,
    tree: bool,
}

impl ScopeSubscriber {
    /// Receive the next event this subscriber's scope can see, or None when
    /// the channel is closed.
    pub async fn recv(&mut self) -> Option<Arc<SessionEvent>> {
        loop {
            match self.inner.recv().await {
                Ok(ev) if self.scope.can_access(&ev.scope, self.tree) => return Some(ev),
                Ok(_) => continue, // other tenant, skip
                Err(broadcast::error::RecvError::Closed) => return None,
                Err(broadcast::error::RecvError::Lagged(_)) => continue, // skip lost events
            }
        }
    }

    pub fn scope(&self) -> &ScopeId {
        &self.scope
    }

    /// Whether this subscriber follows the §27 scope tree.
    pub fn scope_tree(&self) -> bool {
        self.tree
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::payload::{EventPayload, TurnCause, TurnStartPayload};
    use crate::event::EventBuilder;
    use crate::ids::{AgentId, SessionId, TurnId};

    fn make_event(scope: ScopeId) -> Arc<SessionEvent> {
        let sid = SessionId::new();
        let payload = EventPayload::TurnStart(TurnStartPayload {
            turn_id: TurnId::new(),
            agent_id: AgentId::new(),
            cause: TurnCause::UserInput,
            input: None,
        });
        Arc::new(EventBuilder::new(1, 100, sid).scope(scope).build(payload))
    }

    #[tokio::test]
    async fn publish_subscribe_roundtrip() {
        let bus = EventBus::new(16);
        let mut rx = bus.subscribe();
        let ev = make_event(ScopeId::default_local());
        bus.publish(ev.clone());
        let got = rx.recv().await.unwrap();
        assert_eq!(got.seq, ev.seq);
    }

    #[tokio::test]
    async fn scope_filter_discards_non_matching() {
        let bus = EventBus::new(16);
        let scope_a = ScopeId::new("org/a");
        let scope_b = ScopeId::new("org/b");
        let mut sub_a = bus.subscribe_filtered(scope_a.clone());

        // Publish events in different scopes.
        bus.publish(make_event(scope_b.clone()));
        bus.publish(make_event(scope_a.clone()));
        bus.publish(make_event(scope_b));

        // The filtered subscriber only sees scope_a.
        let got = sub_a.recv().await.unwrap();
        assert_eq!(got.scope, scope_a);
    }

    #[tokio::test]
    async fn tree_subscriber_sees_descendants_but_not_siblings() {
        let bus = EventBus::new(16);
        let parent = ScopeId::new("acme/api");
        let child = ScopeId::new("acme/api/bot");
        let sibling = ScopeId::new("acme/apix");

        // A strict subscriber keeps today's exact-match behaviour...
        let mut strict = bus.subscribe_filtered(parent.clone());
        // ... while the tree subscriber receives its own level and below.
        let mut treed = bus.subscribe_scoped(parent.clone(), true);

        bus.publish(make_event(sibling));
        bus.publish(make_event(child.clone()));
        bus.publish(make_event(parent.clone()));

        let first = treed.recv().await.unwrap();
        assert_eq!(first.scope, child, "descendant events pass with the tree");
        let second = treed.recv().await.unwrap();
        assert_eq!(second.scope, parent);
        assert_eq!(strict.recv().await.unwrap().scope, parent);

        // Closing the bus drains the buffered events, so the next recv proves
        // nothing else was delivered: the sibling scope stayed out of both.
        drop(bus);
        assert!(
            treed.recv().await.is_none(),
            "the tree subscriber saw a third scope"
        );
        assert!(
            strict.recv().await.is_none(),
            "the strict subscriber leaked a descendant scope"
        );
        assert!(!strict.scope_tree());
        assert!(treed.scope_tree());
    }

    #[tokio::test]
    async fn no_subscribers_does_not_panic() {
        let bus = EventBus::new(4);
        // Nobody subscribed; publish should silently drop.
        bus.publish(make_event(ScopeId::default_local()));
        assert_eq!(bus.receiver_count(), 0);
    }
}
