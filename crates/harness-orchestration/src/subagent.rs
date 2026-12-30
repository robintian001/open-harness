//! Sub-agent fork / spawn, in-process host (§14, §17.3, M4 PR-4).
//!
//! A [`SubAgentCoordinator`] owns a [`SessionManager`], an [`AgentLoop`] and the
//! orchestration limits. `spawn` starts the child in a fresh, empty session;
//! `fork` first seeds the child with the tail of the parent's *derived* history
//! (read-only context inheritance — the parent's event log is never touched).
//! Either way the child runs one turn under a cancellation token linked to the
//! parent, and the whole lifecycle is recorded on the child session as a
//! `subagent/spawn@1` … `subagent/result@1` pair, observable on the shared bus.

use std::sync::Arc;

use harness_core::chat::Role;
use harness_core::config::OrchestrationConfig;
use harness_core::error::CoreError;
use harness_core::event::payload::{
    AssistantMessagePayload, EventPayload, FinishReason, SubagentHost, SubagentMode,
    SubagentResultPayload, SubagentSpawnPayload, SubagentStatus, TurnStatus, UserMessagePayload,
};
use harness_core::ids::{AgentId, ContentRef, MessageId, ScopeId};
use harness_core::loop_engine::{AgentLoop, LoopError, TurnOptions};
use harness_core::persist::InMemoryPersistence;
use harness_core::session::manager::SessionManager;
use harness_core::session::Session;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;

use crate::error::{OrchestrationError, Result};

/// How much of the parent's history a `fork` inherits (most recent messages).
const FORK_CONTEXT_TAIL: usize = 32;

/// Outcome of one sub-agent run.
#[derive(Debug, Clone)]
pub struct SubAgentResult {
    pub subagent_id: AgentId,
    pub session_id: harness_core::ids::SessionId,
    pub status: SubagentStatus,
    pub output: String,
    pub result_ref: Option<ContentRef>,
}

/// Drives sub-agent lifecycles against a shared manager / loop.
pub struct SubAgentCoordinator {
    manager: Arc<SessionManager>,
    engine: Arc<AgentLoop>,
    /// Nesting level of this coordinator's *parent* (0 for a root agent).
    depth: u32,
    /// Tenant the children of this coordinator belong to (§16). Inherited from
    /// the manager's default unless a caller names one, and from the parent
    /// session on a `fork`.
    scope: ScopeId,
    config: OrchestrationConfig,
    /// One permit per concurrently running agent (§14 concurrency cap).
    permits: Arc<Semaphore>,
}

impl SubAgentCoordinator {
    /// A fresh coordinator over an in-memory store (handy for tests / embedded
    /// use) with the given limits.
    pub fn in_memory(engine: Arc<AgentLoop>, config: OrchestrationConfig) -> Self {
        Self::new(
            Arc::new(SessionManager::new(Arc::new(InMemoryPersistence::new()))),
            engine,
            config,
        )
    }

    pub fn new(
        manager: Arc<SessionManager>,
        engine: Arc<AgentLoop>,
        config: OrchestrationConfig,
    ) -> Self {
        let permits = Arc::new(Semaphore::new(config.max_concurrent_agents.max(1)));
        Self {
            scope: manager.default_scope().clone(),
            manager,
            engine,
            depth: 0,
            config,
            permits,
        }
    }

    /// Run children under `scope` instead of the manager's default tenant (§16).
    pub fn with_scope(mut self, scope: ScopeId) -> Self {
        self.scope = scope;
        self
    }

    /// Tenant this coordinator forks / spawns into.
    pub fn scope(&self) -> &ScopeId {
        &self.scope
    }

    /// The shared manager (for opening / creating sessions, subscribing to the
    /// event bus, etc.).
    pub fn manager(&self) -> &Arc<SessionManager> {
        &self.manager
    }

    /// A view of this coordinator representing a child at `depth + 1`, so a
    /// nested spawn sees the right nesting level while sharing the store.
    pub fn child(&self) -> Self {
        Self {
            manager: self.manager.clone(),
            engine: self.engine.clone(),
            depth: self.depth + 1,
            scope: self.scope.clone(),
            config: self.config.clone(),
            permits: self.permits.clone(),
        }
    }

    /// Start a sub-agent in a brand-new session with no inherited context.
    pub async fn spawn(
        &self,
        parent: AgentId,
        task: &str,
        cancel: &CancellationToken,
    ) -> Result<SubAgentResult> {
        self.run_sub(SubagentMode::Spawn, None, parent, task, cancel)
            .await
    }

    /// Start a sub-agent whose first turn sees the tail of `parent_session`'s
    /// derived history (read-only inheritance; the parent log is unchanged).
    pub async fn fork(
        &self,
        parent_session: &Session,
        parent: AgentId,
        task: &str,
        cancel: &CancellationToken,
    ) -> Result<SubAgentResult> {
        self.run_sub(
            SubagentMode::Fork,
            Some(parent_session),
            parent,
            task,
            cancel,
        )
        .await
    }

    async fn run_sub(
        &self,
        mode: SubagentMode,
        parent_session: Option<&Session>,
        parent: AgentId,
        task: &str,
        cancel: &CancellationToken,
    ) -> Result<SubAgentResult> {
        // §18: one `subagent.spawn` segment per child — the child's own turn tree
        // hangs off it, so a nested fan-out is readable without the log.
        let span = tracing::info_span!(
            "subagent.spawn",
            subagent.mode = mode_label(mode),
            subagent.parent = %parent,
            scope = %self.scope(),
            subagent.depth = self.depth as i64,
        );
        self.run_sub_inner(mode, parent_session, parent, task, cancel)
            .instrument(span)
            .await
    }

    async fn run_sub_inner(
        &self,
        mode: SubagentMode,
        parent_session: Option<&Session>,
        parent: AgentId,
        task: &str,
        cancel: &CancellationToken,
    ) -> Result<SubAgentResult> {
        // Depth guard first: no session is created when we would exceed it.
        let child_depth = self.depth + 1;
        if child_depth > self.config.max_subagent_depth {
            return Err(OrchestrationError::DepthExceeded {
                depth: child_depth,
                max: self.config.max_subagent_depth,
            });
        }
        // Concurrency cap: hold a permit for the whole child turn.
        let _permit = self.permits.clone().try_acquire_owned().map_err(|_| {
            OrchestrationError::ConcurrencyExceeded {
                max: self.config.max_concurrent_agents,
            }
        })?;

        // A child session belongs to its parent's tenant, never to the store's
        // default (§16). `fork` inherits the parent session's own scope — and is
        // refused across tenants unless `[auth].scope_tree` allows it (§27).
        let tenant = match parent_session {
            Some(ps) => {
                let parent_scope = ps.scope();
                let tenant = self.scope.clone();
                if !self
                    .scope
                    .can_access(&parent_scope, self.manager.scope_tree())
                {
                    return Err(CoreError::ScopeDenied(format!(
                        "{tenant} cannot fork a session in {parent_scope} (depth {})",
                        self.depth
                    ))
                    .into());
                }
                parent_scope
            }
            None => self.scope.clone(),
        };
        let child = self.manager.create_in(&tenant).await?;
        let subagent_id = AgentId::new();

        // Fork: seed the child with the parent's derived context *before* the
        // subagent events, so the child's first request carries the history.
        if let Some(ps) = parent_session {
            self.inherit_context(ps, &child).await?;
        }

        child
            .append(EventPayload::SubagentSpawn(SubagentSpawnPayload {
                subagent_id,
                parent_id: parent,
                mode,
                host: SubagentHost::InProcess,
                task_ref: Some(ContentRef::new(format!("task:{subagent_id}"))),
            }))
            .await?;

        // A child token: cancelling the parent stops the sub-agent (§22 edge).
        let outcome = self
            .engine
            .run_turn_with(&child, task, TurnOptions::cancellable(cancel.child_token()))
            .await;

        let (status, output, result_ref) = match outcome {
            Ok(o) => match o.status {
                TurnStatus::Completed => (
                    SubagentStatus::Completed,
                    o.final_text.clone(),
                    Some(ContentRef::new(format!("session:{}", child.id()))),
                ),
                TurnStatus::Stopped | TurnStatus::Interrupted => {
                    (SubagentStatus::Cancelled, o.final_text.clone(), None)
                }
                // A failed turn usually leaves `final_text` empty; the real reason
                // is on `turn/end@1`'s `error`, so surface that instead of an empty
                // string. Callers format this as `subagent {id} failed: {output}`
                // (see tools::render_result / workflow PhaseRunner), so this is the
                // one place that decides what "why did the child die" means.
                TurnStatus::Error => (
                    SubagentStatus::Failed,
                    match o.error.as_ref() {
                        Some(e) => {
                            let retry = if e.retryable { ", retryable" } else { "" };
                            if o.final_text.is_empty() {
                                format!("error {}: {}{}", e.code, e.message, retry)
                            } else {
                                format!(
                                    "error {}: {}{} (partial output: {})",
                                    e.code, e.message, retry, o.final_text
                                )
                            }
                        }
                        None => o.final_text.clone(),
                    },
                    None,
                ),
            },
            Err(LoopError::Core(c)) => return Err(OrchestrationError::Core(c)),
            Err(e) => (SubagentStatus::Failed, e.to_string(), None),
        };

        child
            .append(EventPayload::SubagentResult(SubagentResultPayload {
                subagent_id,
                status,
                result_ref: result_ref.clone(),
            }))
            .await?;

        Ok(SubAgentResult {
            subagent_id,
            session_id: child.id(),
            status,
            output,
            result_ref,
        })
    }

    /// Replay the tail of the parent's derived history into the child as message
    /// events. Only user / assistant text is carried; the child re-derives the
    /// same `Vec<ChatMessage>` on its first turn. The parent is never written.
    async fn inherit_context(&self, parent: &Session, child: &Session) -> Result<()> {
        let history = parent.derive_history().await?;
        let tail: Vec<_> = history
            .iter()
            .rev()
            .take(FORK_CONTEXT_TAIL)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        for msg in tail {
            if msg.content.is_empty() {
                continue;
            }
            let payload = match msg.role {
                Role::User => EventPayload::UserMessage(UserMessagePayload {
                    message_id: MessageId::new(),
                    content: msg.content.clone(),
                    attachments: Vec::new(),
                }),
                Role::Assistant => EventPayload::AssistantMessage(AssistantMessagePayload {
                    message_id: MessageId::new(),
                    content: msg.content.clone(),
                    finish_reason: FinishReason::Stop,
                    tool_calls: msg.tool_calls.clone(),
                }),
                // System / tool messages are reconstituted by the child's own
                // loop; copying them verbatim would risk dangling tool refs.
                _ => continue,
            };
            child.append(payload).await?;
        }
        Ok(())
    }
}

/// §18 span attribute: the two creation modes, spelled as in `subagent/spawn@1`.
fn mode_label(mode: SubagentMode) -> &'static str {
    match mode {
        SubagentMode::Fork => "fork",
        SubagentMode::Spawn => "spawn",
    }
}
