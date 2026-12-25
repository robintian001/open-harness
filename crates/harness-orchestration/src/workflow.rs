//! Workflow DAG execution (§14, §17.3, M4 PR-6).
//!
//! A [`WorkflowSpec`] is a set of named [`Phase`]s plus dependency `edges`
//! (`from` must finish before `to`). The executor runs the graph in topological
//! *waves*: every phase whose predecessors are done is scheduled concurrently
//! (a `JoinSet`), the wave is joined (the DAG-level barrier), then the next wave
//! starts. Each phase emits `workflow/phase@1` `start` … `end`, and within a
//! phase a `Pipeline` runs its units one after another while a `Barrier` fans its
//! units out and joins them. The per-unit work is supplied by a [`PhaseRunner`]
//! (sub-agents / tasks in practice), so the graph engine stays reusable.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use async_trait::async_trait;
use harness_core::event::payload::{EventPayload, PhaseStatus, WorkflowPhasePayload};
use harness_core::ids::WorkflowId;
use harness_core::session::Session;
use tokio::task::JoinSet;

use crate::error::{OrchestrationError, Result};

/// How a phase runs its own units.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhaseKind {
    /// Units run sequentially, in order.
    Pipeline,
    /// Units fan out and are joined before the phase ends.
    Barrier,
}

/// One node of the workflow graph.
#[derive(Debug, Clone)]
pub struct Phase {
    pub name: String,
    pub kind: PhaseKind,
    /// Identifiers of the work to run in this phase (task / sub-agent refs).
    pub units: Vec<String>,
}

impl Phase {
    pub fn new(name: impl Into<String>, kind: PhaseKind) -> Self {
        Self {
            name: name.into(),
            kind,
            units: Vec::new(),
        }
    }
    pub fn with_units(mut self, units: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.units = units.into_iter().map(Into::into).collect();
        self
    }
}

/// The workflow graph: phases + dependency edges.
#[derive(Debug, Clone, Default)]
pub struct WorkflowSpec {
    pub phases: Vec<Phase>,
    /// `(from, to)`: `from` must complete before `to` begins.
    pub edges: Vec<(String, String)>,
}

impl WorkflowSpec {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn phase(&mut self, phase: Phase) -> &mut Self {
        self.phases.push(phase);
        self
    }

    pub fn edge(&mut self, from: impl Into<String>, to: impl Into<String>) -> &mut Self {
        self.edges.push((from.into(), to.into()));
        self
    }

    pub fn get(&self, name: &str) -> Option<&Phase> {
        self.phases.iter().find(|p| p.name == name)
    }

    /// Group phases into dependency-ordered waves. Phases in the same wave are
    /// independent and run concurrently. Errors on an unknown edge or a cycle.
    pub fn waves(&self) -> Result<Vec<Vec<String>>> {
        let names: HashSet<&str> = self.phases.iter().map(|p| p.name.as_str()).collect();
        let mut preds: HashMap<&str, HashSet<&str>> = HashMap::new();
        let mut succs: HashMap<&str, Vec<&str>> = HashMap::new();
        for p in &self.phases {
            preds.entry(p.name.as_str()).or_default();
        }
        for (from, to) in &self.edges {
            let (f, t) = (from.as_str(), to.as_str());
            if !names.contains(f) || !names.contains(t) {
                return Err(OrchestrationError::NotFound(format!(
                    "edge {f} → {t} references an unknown phase"
                )));
            }
            preds.entry(t).or_default().insert(f);
            succs.entry(f).or_default().push(t);
        }

        let mut indegree: HashMap<&str, usize> = self
            .phases
            .iter()
            .map(|p| {
                (
                    p.name.as_str(),
                    preds.get(p.name.as_str()).map(|s| s.len()).unwrap_or(0),
                )
            })
            .collect();
        let mut ready: VecDeque<&str> = self
            .phases
            .iter()
            .filter(|p| indegree[p.name.as_str()] == 0)
            .map(|p| p.name.as_str())
            .collect();

        let mut waves = Vec::new();
        let mut seen = 0usize;
        while !ready.is_empty() {
            let wave: Vec<String> = ready.iter().map(|s| s.to_string()).collect();
            let this: Vec<&str> = ready.drain(..).collect();
            seen += this.len();
            for name in this {
                for s in succs.get(name).into_iter().flatten() {
                    *indegree.get_mut(s).unwrap() -= 1;
                    if indegree[s] == 0 {
                        ready.push_back(s);
                    }
                }
            }
            waves.push(wave);
        }
        if seen != self.phases.len() {
            return Err(OrchestrationError::InvalidTransition(
                "workflow graph has a cycle".into(),
            ));
        }
        Ok(waves)
    }
}

/// Supplies the actual work for a phase unit. Implementations fan sub-agents or
/// run tasks; the graph engine only sequences and records them.
#[async_trait]
pub trait PhaseRunner: Send + Sync {
    /// Run one unit of a phase; `Err(msg)` fails the workflow.
    async fn run_unit(&self, phase: &str, unit: &str) -> std::result::Result<(), String>;
}

/// Runs a [`WorkflowSpec`] against a session, emitting the phase lifecycle events.
pub struct Workflow {
    pub id: WorkflowId,
    pub spec: WorkflowSpec,
}

impl Workflow {
    pub fn new(id: WorkflowId, spec: WorkflowSpec) -> Self {
        Self { id, spec }
    }

    /// Execute the graph; returns completed phase names in finishing order. A
    /// failing unit aborts the run (the wave's remaining tasks are cancelled).
    pub async fn run(
        &self,
        session: &Arc<Session>,
        runner: Arc<dyn PhaseRunner>,
    ) -> Result<Vec<String>> {
        let waves = self.spec.waves()?;
        let mut completed = Vec::new();
        for wave in waves {
            let mut set = JoinSet::new();
            for name in wave {
                let phase = self
                    .spec
                    .get(&name)
                    .expect("wave phases come from spec")
                    .clone();
                let session = session.clone();
                let runner = runner.clone();
                let wf = self.id;
                set.spawn(async move {
                    Self::record(&session, wf, &phase.name, PhaseStatus::Start).await?;
                    let res = match phase.kind {
                        PhaseKind::Pipeline => {
                            let mut r = Ok(());
                            for u in &phase.units {
                                if let Err(e) = runner.run_unit(&phase.name, u).await {
                                    r = Err(e);
                                    break;
                                }
                            }
                            r
                        }
                        PhaseKind::Barrier => {
                            let mut inner = JoinSet::new();
                            for u in phase.units.clone() {
                                let runner = runner.clone();
                                let pn = phase.name.clone();
                                inner.spawn(async move { runner.run_unit(&pn, &u).await });
                            }
                            let mut r = Ok(());
                            while let Some(j) = inner.join_next().await {
                                match j {
                                    Ok(Ok(())) => {}
                                    Ok(Err(e)) => {
                                        if r.is_ok() {
                                            r = Err(e);
                                        }
                                        // Abort remaining barrier units.
                                        inner.shutdown().await;
                                        break;
                                    }
                                    Err(_) => {}
                                }
                            }
                            r
                        }
                    };
                    // Record the end even on failure, then surface the error.
                    Self::record(&session, wf, &phase.name, PhaseStatus::End).await?;
                    res.map(|_| phase.name)
                });
            }
            while let Some(j) = set.join_next().await {
                match j {
                    Ok(Ok(name)) => completed.push(name),
                    Ok(Err(e)) => {
                        set.shutdown().await;
                        return Err(OrchestrationError::Other(e));
                    }
                    Err(_) => {}
                }
            }
        }
        Ok(completed)
    }

    async fn record(
        session: &Arc<Session>,
        workflow_id: WorkflowId,
        phase: &str,
        status: PhaseStatus,
    ) -> std::result::Result<(), String> {
        session
            .append(EventPayload::WorkflowPhase(WorkflowPhasePayload {
                workflow_id,
                phase: phase.to_string(),
                status,
            }))
            .await
            .map_err(|e| e.to_string())?;
        Ok(())
    }
}
