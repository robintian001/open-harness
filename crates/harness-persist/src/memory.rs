//! In-memory reference backend (§5.4 test fixture).
//!
//! The implementation lives in `harness-core::persist` because the trait it
//! implements is defined there and the workspace forbids a
//! `harness-core → harness-persist` edge; `harness-core`'s own unit tests and
//! `harness-tools`' tests need the fixture too. This module is the consumer-
//! facing re-export so embedding code can spell it as
//! `harness_persist::memory::InMemoryPersistence` next to the SQLite backend.

pub use harness_core::persist::{
    find_dangling_turns, interrupt_events, now_ms, EventDraft, InMemoryPersistence, Projection,
    RecoveryReport, SessionMeta, SessionPersistence, SessionStatus,
};

#[cfg(test)]
mod tests {
    use super::*;
    use harness_core::event::payload::{TurnCause, TurnStartPayload};
    use harness_core::event::EventPayload;
    use harness_core::ids::{AgentId, ScopeId, SessionId, TurnId};
    use std::sync::Arc;

    /// The re-export is the same type the core contract uses, so a session
    /// opened through `harness-persist` satisfies the core trait object.
    #[tokio::test]
    async fn reexported_store_satisfies_the_core_contract() {
        let store: Arc<dyn SessionPersistence> = Arc::new(InMemoryPersistence::new());
        let sid = SessionId::new();
        store
            .ensure_session(sid, ScopeId::default_local())
            .await
            .unwrap();
        let ev = store
            .append(
                sid,
                &ScopeId::default_local(),
                EventPayload::TurnStart(TurnStartPayload {
                    turn_id: TurnId::new(),
                    agent_id: AgentId::new(),
                    cause: TurnCause::UserInput,
                    input: None,
                }),
                &EventDraft::default(),
            )
            .await
            .unwrap();
        assert_eq!(ev.seq, 1);
        assert_eq!(store.latest_seq(sid).await.unwrap(), 1);
    }
}
