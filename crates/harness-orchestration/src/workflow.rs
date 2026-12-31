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
//!
//! M8-A: an optional [`SubAgentPhaseRunner`] plugs `SubAgentCoordinator::spawn`
//! into the trait so a workflow phase actually drives sub-agents rather than
//! printing. The `WorkflowSpec::edge_gates` table binds a §33 [`GateLevel`] to
//! an edge; `Workflow::run_with_gate_check` consults a caller-supplied
//! predicate before scheduling a downstream phase, and any [`Workflow::run`]
//! variant without a check keeps the previous, ungated semantics.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use harness_core::event::payload::{
    EventPayload, PhaseStatus, SubagentStatus, UnitOutputPayload, WorkflowPhasePayload,
};
use harness_core::gate::GateLevel;
use harness_core::ids::{AgentId, WorkflowId};
use harness_core::session::Session;
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::error::{OrchestrationError, Result};
use crate::subagent::SubAgentCoordinator;

/// How a phase runs its own units.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PhaseKind {
    /// Units run sequentially, in order.
    #[default]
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
    /// M8-A §33 binding: an edge may additionally require that the *upstream*
    /// phase's `GateLevel` has been marked passed before the downstream phase
    /// is scheduled. Absent an entry means "no gate" and preserves the pre-
    /// M8-A behaviour. The predicate itself is supplied at run time because
    /// the gate ledger is per-session (see [`Workflow::run_with_gate_check`]).
    pub edge_gates: HashMap<(String, String), GateLevel>,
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

    /// Bind a §33 gate to an existing `(from, to)` edge. Adding a gate on an
    /// edge that is not present is a programming error — a caller who wants
    /// both should call [`Self::edge`] first.
    pub fn edge_gate(
        &mut self,
        from: impl Into<String>,
        to: impl Into<String>,
        level: GateLevel,
    ) -> &mut Self {
        self.edge_gates.insert((from.into(), to.into()), level);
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

    /// Transitive upstream phases of `phase` (everything reachable by walking
    /// `edges` backwards). Used to decide which accumulated unit outputs a
    /// phase is allowed to see — a phase never reads a sibling it does not
    /// depend on, so parallel branches stay isolated (M8-B data flow).
    pub fn ancestors(&self, phase: &str) -> HashSet<String> {
        // Reverse adjacency: `to` -> its `from`s.
        let mut preds: HashMap<&str, Vec<&str>> = HashMap::new();
        for (from, to) in &self.edges {
            preds.entry(to.as_str()).or_default().push(from.as_str());
        }
        let mut seen = HashSet::new();
        let mut stack: Vec<&str> = preds.get(phase).cloned().unwrap_or_default();
        while let Some(p) = stack.pop() {
            if seen.insert(p.to_string()) {
                if let Some(next) = preds.get(p) {
                    stack.extend(next.iter().copied());
                }
            }
        }
        seen
    }
}

/// Disk/wire form of a [`WorkflowSpec`]: the `[[phases]]` layout read by
/// `harness-cli workflow run` and, in future, a `workflow/create` RPC. It is
/// kept distinct from [`WorkflowSpec`] because the spec's `edge_gates` is a
/// `HashMap<(String, String), GateLevel>` internally — a tuple key neither TOML
/// nor JSON can express — so the on-disk form spells each gated dependency as
/// its own `[[edges]]` entry. Build it with serde, then convert with
/// [`WorkflowSpecFile::to_spec`].
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkflowSpecFile {
    pub phases: Vec<PhaseDef>,
    /// Explicit dependency edges, optionally binding a §33 gate. A phase's
    /// `depends_on` already creates the (ungated) edge; an entry here may bind
    /// a gate to such an edge or add a dependency the phase list omits.
    #[serde(default)]
    pub edges: Vec<EdgeDef>,
}

/// One `[[phases]]` block.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PhaseDef {
    pub name: String,
    /// `pipeline` (default) or `barrier`.
    #[serde(default)]
    pub kind: PhaseKind,
    #[serde(default)]
    pub units: Vec<String>,
    /// Phases that must finish before this one starts (creates ungated edges).
    #[serde(default)]
    pub depends_on: Vec<String>,
}

/// One `[[edges]]` block: a dependency, optionally with a gate.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EdgeDef {
    pub from: String,
    pub to: String,
    /// Absent → no gate (plain scheduling dependency).
    #[serde(default)]
    pub gate: Option<GateLevel>,
}

impl WorkflowSpecFile {
    /// Build the graph engine's [`WorkflowSpec`]. Edges contributed by both
    /// `depends_on` and `edges` are de-duplicated so a gated edge listed in
    /// `[[edges]]` reinforces — rather than repeats — a `depends_on` of the same
    /// name. Fails if any edge references an unknown phase or the graph cycles.
    pub fn to_spec(&self) -> Result<WorkflowSpec> {
        let mut s = WorkflowSpec::new();
        for p in &self.phases {
            s.phase(Phase {
                name: p.name.clone(),
                kind: p.kind,
                units: p.units.clone(),
            });
        }
        let mut seen: HashSet<(String, String)> = HashSet::new();
        for p in &self.phases {
            for dep in &p.depends_on {
                if seen.insert((dep.clone(), p.name.clone())) {
                    s.edge(dep.clone(), p.name.clone());
                }
            }
        }
        for e in &self.edges {
            if seen.insert((e.from.clone(), e.to.clone())) {
                s.edge(e.from.clone(), e.to.clone());
            }
            if let Some(level) = e.gate {
                s.edge_gate(e.from.clone(), e.to.clone(), level);
            }
        }
        // Validate before handing the spec back: unknown endpoints and cycles
        // surface at parse time rather than mid-run.
        let names: HashSet<&str> = s.phases.iter().map(|p| p.name.as_str()).collect();
        for (from, to) in &s.edges {
            if !names.contains(from.as_str()) || !names.contains(to.as_str()) {
                return Err(OrchestrationError::NotFound(format!(
                    "edge {from} → {to} references an unknown phase"
                )));
            }
        }
        s.waves()?;
        Ok(s)
    }
}

/// Supplies the actual work for a phase unit. Implementations fan sub-agents or
/// run tasks; the graph engine only sequences and records them.
///
/// M8-B (pipeline relay): a runner may override
/// [`PhaseRunner::run_unit_with_context`] to (a) read the *outputs of the phases
/// it depends on* — handed in as a read-only [`UnitContext`] — and (b) return
/// its own textual output, which the engine accumulates and feeds to downstream
/// phases. The default implementation delegates to [`PhaseRunner::run_unit`] and
/// returns an empty string, so a runner that only sequences (the CLI echo
/// printer, test recorders) keeps the classic signature untouched.
#[async_trait]
pub trait PhaseRunner: Send + Sync {
    /// Run one unit of a phase; `Err(msg)` is a *data* failure (e.g. a
    /// sub-agent that overran its step budget): the engine records it as that
    /// unit's output, marks the unit degraded, and continues the DAG rather
    /// than aborting (see [`Workflow::run_and_collect_report`]). Default
    /// implementation ignores upstream context and returns no output — override
    /// [`Self::run_unit_with_context`] for real data flow between phases.
    async fn run_unit_with_context(
        &self,
        phase: &str,
        unit: &str,
        ctx: &UnitContext<'_>,
    ) -> std::result::Result<String, String> {
        let _ = ctx;
        self.run_unit(phase, unit).await.map(|()| String::new())
    }

    /// Run one unit of a phase; `Err(msg)` marks the unit degraded but does not
    /// abort the run (a leaf failing must not nuke the whole DAG).
    async fn run_unit(&self, phase: &str, unit: &str) -> std::result::Result<(), String>;
}

/// Read-only view handed to [`PhaseRunner::run_unit_with_context`]: the textual
/// outputs of units in the phases the current phase transitively depends on,
/// keyed `"{phase}/{unit}"`. A root phase (no incoming edges) sees none. This is
/// the §14 phase→phase data-flow channel; it carries no identity of its own and
/// writes nothing — the durable trace of what a sub-agent saw is the
/// `user/message@1` on its own child session (the runner embeds these outputs in
/// the prompt it sends).
#[derive(Debug, Clone, Copy)]
pub struct UnitContext<'a> {
    pub upstream: &'a BTreeMap<String, String>,
}

impl<'a> UnitContext<'a> {
    /// A context with no upstream (used by the `run_unit` convenience path).
    pub fn empty() -> UnitContext<'static> {
        static NONE: std::sync::OnceLock<BTreeMap<String, String>> = std::sync::OnceLock::new();
        UnitContext {
            upstream: NONE.get_or_init(BTreeMap::new),
        }
    }

    /// True when this phase has no upstream outputs to build on.
    pub fn is_empty(&self) -> bool {
        self.upstream.is_empty()
    }
}

/// Per-run accumulator of unit outputs, shared across the tasks of one wave and
/// read by later waves. `std::sync::Mutex` is enough: it is only ever held for
/// the O(1) snapshot / insert, never across an `.await`.
type SharedOutputs = Arc<Mutex<BTreeMap<String, String>>>;

/// Keys (`"{phase}/{unit}"`) of units whose runner returned a *data* error.
/// Threaded beside [`SharedOutputs`] through one graph run so a caller can tell
/// a fully-clean DAG from one that degraded a leaf and still produced a report.
type SharedFailed = Arc<Mutex<BTreeSet<String>>>;

/// Record that `phase/unit` failed without aborting the run. Poison-safe like
/// [`record_output`]: a panicking unit must not wedge the failure ledger.
fn mark_failed(failed: &SharedFailed, phase: &str, unit: &str) {
    failed
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(format!("{phase}/{unit}"));
}

/// The product of a fault-tolerant graph run. `completed` lists phase names in
/// finishing order, `outputs` carries every unit's text keyed `"{phase}/{unit}"`
/// (a degraded unit's value is the error text its runner returned, so downstream
/// relay sees the gap), and `failed_units` lists the keys that degraded — empty
/// means the whole DAG succeeded cleanly. A non-empty `failed_units` with a
/// returned `Ok` is the point of M8-C tolerance: the run finished, but not every
/// leaf produced real content.
///
/// `empty_units` is a distinct signal from `failed_units`: it lists keys whose
/// runner *succeeded* (`Ok`) but handed back an empty/whitespace-only string, so
/// the unit is `Completed` yet delivered nothing. This is a real failure mode of
/// cognitive-layer switches — e.g. a sub-agent that emits a plan then blanks on
/// the acting step comes back `Ok("")` rather than an error — and counting it as
/// an ordinary success silently corrupts any downstream quality metric. Surfacing
/// it here makes a "silent blank deliverable" visible without the loop having to
/// fabricate content to fill the gap (the honest contract keeps `final_text` empty).
#[derive(Debug, Clone)]
pub struct RunReport {
    pub completed: Vec<String>,
    pub outputs: BTreeMap<String, String>,
    pub failed_units: Vec<String>,
    pub empty_units: Vec<String>,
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
    /// unit that fails on *data* (its runner returns `Err`) is recorded as
    /// degraded and the DAG keeps running — one leaf does not abort the tree.
    /// Only an infrastructure failure (a session append error) aborts. Use
    /// [`Self::run_and_collect_report`] to learn which units degraded.
    ///
    /// Behaves exactly as before M8-B for runners that ignore context; to also
    /// read the accumulated per-unit outputs (the pipeline relay product), call
    /// [`Self::run_and_collect`].
    pub async fn run(
        &self,
        session: &Arc<Session>,
        runner: Arc<dyn PhaseRunner>,
    ) -> Result<Vec<String>> {
        self.run_and_collect(session, runner).await.map(|(c, _)| c)
    }

    /// Execute the graph and additionally return the per-unit outputs the runner
    /// produced, keyed `"{phase}/{unit}"`. Downstream phases receive a phase's
    /// transitive-upstream slice of this map through [`UnitContext`], so the
    /// final stage's product (e.g. a `compose` phase's report) is readable here.
    pub async fn run_and_collect(
        &self,
        session: &Arc<Session>,
        runner: Arc<dyn PhaseRunner>,
    ) -> Result<(Vec<String>, BTreeMap<String, String>)> {
        self.run_graph(session, runner, None)
            .await
            .map(|(order, outputs, _)| (order, outputs))
    }

    /// Fault-tolerant run that also reports *which* units degraded: same engine
    /// as [`Self::run_and_collect`], but a unit whose runner returns `Err` is
    /// recorded (its error text becomes its relayed output so downstream stages
    /// can see the gap) and the DAG keeps going. The returned [`RunReport`]
    /// lists those `"{phase}/{unit}"` keys in `failed_units`; an empty list means
    /// every unit succeeded. Only an infrastructure failure aborts with `Err`.
    pub async fn run_and_collect_report(
        &self,
        session: &Arc<Session>,
        runner: Arc<dyn PhaseRunner>,
    ) -> Result<RunReport> {
        let (completed, outputs, failed_units) = self.run_graph(session, runner, None).await?;
        // A unit can come back `Ok` yet empty (e.g. a plan-then-blank sub-agent):
        // that is a silent blank deliverable, distinct from a data error. Flag it
        // so the operator/metric sees it rather than counting it as a real output.
        // Failed units are excluded — their value is already error text.
        let empty_units: Vec<String> = outputs
            .iter()
            .filter(|(k, v)| !failed_units.contains(k) && v.trim().is_empty())
            .map(|(k, _)| k.clone())
            .collect();
        Ok(RunReport {
            completed,
            outputs,
            failed_units,
            empty_units,
        })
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

// ---------------------------------------------------------------------------
// M8-A: gate-aware execution + a real sub-agent runner
// ---------------------------------------------------------------------------

/// Predicate consulted before a phase whose `edge_gates` binding is set is
/// scheduled. Receives `(upstream_phase, downstream_phase, required_level)`
/// and returns whether the upstream phase's `level` has been marked passed
/// against the current session's §33 ledger. A `false` fails the workflow —
/// waiting indefinitely is not what a synchronous `run` should do (§33
/// treats an unmet bar as a refusal, not a pause).
pub type GateCheck = Arc<dyn Fn(&str, &str, GateLevel) -> bool + Send + Sync + 'static>;

impl Workflow {
    /// Run the DAG, but before dispatching each phase check the §33 gate for
    /// every incoming edge that carries a `required_gate`. The caller supplies
    /// a predicate rather than a `Session` reference because phase names are
    /// strings while the gate ledger is per-task — mapping those is the
    /// host's job (`ServerState::orchestrator` + `Orchestrator::task`).
    ///
    /// `run` is unchanged; this is the gated path introduced in M8-A Phase 3.
    pub async fn run_with_gate_check(
        &self,
        session: &Arc<Session>,
        runner: Arc<dyn PhaseRunner>,
        gate_check: GateCheck,
    ) -> Result<Vec<String>> {
        self.run_graph(session, runner, Some(gate_check))
            .await
            .map(|(order, _, _)| order)
    }

    /// The composed path: a §33 [`GateCheck`] *and* the M8-B relayed per-unit
    /// outputs in one run. A gated pipeline (e.g. `collect → [gated] analyze →
    /// compose`) that must also hand its final products back to the caller uses
    /// this; [`Self::run_with_gate_check`] is the same engine dropping the
    /// output map, [`Self::run_and_collect`] is it without a gate.
    pub async fn run_and_collect_with_gate(
        &self,
        session: &Arc<Session>,
        runner: Arc<dyn PhaseRunner>,
        gate_check: GateCheck,
    ) -> Result<(Vec<String>, BTreeMap<String, String>)> {
        self.run_graph(session, runner, Some(gate_check))
            .await
            .map(|(order, outputs, _)| (order, outputs))
    }

    /// Single graph engine behind every run variant, so the pipeline relay (in
    /// [`Self::run_wave`]) and gate checking can never drift into two divergent
    /// loops. Runs waves in topological order; before each wave, when a
    /// [`GateCheck`] is supplied, a phase whose incoming edge binds a `GateLevel`
    /// is refused unless that gate passes. Returns the finishing order, the
    /// accumulated `"{phase}/{unit}"` outputs, and the keys of units that
    /// degraded (returned a data error but did not abort the run).
    async fn run_graph(
        &self,
        session: &Arc<Session>,
        runner: Arc<dyn PhaseRunner>,
        gate_check: Option<GateCheck>,
    ) -> Result<(Vec<String>, BTreeMap<String, String>, Vec<String>)> {
        let waves = self.spec.waves()?;
        let outputs: SharedOutputs = Arc::new(Mutex::new(BTreeMap::new()));
        let failed: SharedFailed = Arc::new(Mutex::new(BTreeSet::new()));
        let mut completed: HashSet<String> = HashSet::new();
        let mut order = Vec::new();
        for wave in waves {
            if let Some(check) = gate_check.as_ref() {
                // Refuse before starting any unit if a bound gate is unmet.
                for name in &wave {
                    for (from, to) in &self.spec.edges {
                        if to != name {
                            continue;
                        }
                        if let Some(level) = self.spec.edge_gates.get(&(from.clone(), to.clone())) {
                            // Only gates whose upstream phase already ran matter;
                            // the topological sort guarantees the upstream is in a
                            // previous wave before we look at it.
                            if !completed.contains(from.as_str()) {
                                return Err(OrchestrationError::InvalidTransition(format!(
                                    "edge {from} → {to} expected {from} to complete first"
                                )));
                            }
                            if !check(from, to, *level) {
                                return Err(OrchestrationError::Other(format!(
                                    "GATE_UNMET: {from} → {to} requires {level} to be passed",
                                    level = level.as_str()
                                )));
                            }
                        }
                    }
                }
            }
            let done = self
                .run_wave(session, &wave, runner.clone(), &outputs, &failed)
                .await?;
            for d in &done {
                completed.insert(d.clone());
                order.push(d.clone());
            }
        }
        let snapshot = outputs.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let failed_units: Vec<String> = failed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect();
        Ok((order, snapshot, failed_units))
    }

    /// One wave: every listed phase runs concurrently, each phase runs its
    /// units per its kind. Factored out so `run_and_collect` and
    /// `run_with_gate_check` share the exact scheduling semantics.
    ///
    /// M8-B (pipeline relay): before a phase dispatches its units it snapshots
    /// the accumulated outputs of its *transitive-upstream* phases and hands
    /// them to [`PhaseRunner::run_unit_with_context`]; each unit's returned text
    /// is recorded under `"{phase}/{unit}"` for downstream phases. A runner that
    /// ignores context returns `""`, so nothing is relayed and behaviour matches
    /// pre-M8-B exactly.
    async fn run_wave(
        &self,
        session: &Arc<Session>,
        wave: &[String],
        runner: Arc<dyn PhaseRunner>,
        outputs: &SharedOutputs,
        failed: &SharedFailed,
    ) -> Result<Vec<String>> {
        let mut set = JoinSet::new();
        for name in wave {
            let phase = self
                .spec
                .get(name)
                .expect("wave phases come from spec")
                .clone();
            let session = session.clone();
            let runner = runner.clone();
            let wf = self.id;
            let outputs = outputs.clone();
            let failed = failed.clone();
            // Ancestors are fixed for the whole run; resolve them once here so
            // the phase only ever sees a branch it actually depends on.
            let ancestors = self.spec.ancestors(&phase.name);
            set.spawn(async move {
                Self::record(&session, wf, &phase.name, PhaseStatus::Start).await?;
                // Snapshot upstream outputs (all from earlier waves, already
                // settled). Hold the shared lock only for the copy, never across
                // an await.
                let upstream: BTreeMap<String, String> = {
                    let all = outputs.lock().unwrap_or_else(|e| e.into_inner());
                    all.iter()
                        .filter(|(k, _)| {
                            k.split('/')
                                .next()
                                .map(|p| ancestors.contains(p))
                                .unwrap_or(false)
                        })
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect()
                };
                let ctx = UnitContext {
                    upstream: &upstream,
                };
                let res = match phase.kind {
                    PhaseKind::Pipeline => {
                        let mut r = Ok(());
                        for u in &phase.units {
                            // M8-C fault tolerance: a unit's *data* error (its
                            // runner returned `Err`) is recorded as that unit's
                            // output text and marked degraded, then the phase
                            // continues — a failing leaf must not abort the DAG.
                            // Only a failed session append (an infra error)
                            // aborts the run.
                            let text =
                                match runner.run_unit_with_context(&phase.name, u, &ctx).await {
                                    Ok(text) => text,
                                    Err(fail) => {
                                        mark_failed(&failed, &phase.name, u);
                                        fail
                                    }
                                };
                            if let Err(e) =
                                record_output(&session, wf, &outputs, &phase.name, u, text).await
                            {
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
                            let outputs = outputs.clone();
                            let failed = failed.clone();
                            let upstream = upstream.clone();
                            let session = session.clone();
                            inner.spawn(async move {
                                let ctx = UnitContext {
                                    upstream: &upstream,
                                };
                                // Same data-vs-infra split as the pipeline arm:
                                // the unit's own error is recorded and the run
                                // continues; only a failed append aborts.
                                let text = match runner.run_unit_with_context(&pn, &u, &ctx).await {
                                    Ok(text) => text,
                                    Err(fail) => {
                                        mark_failed(&failed, &pn, &u);
                                        fail
                                    }
                                };
                                record_output(&session, wf, &outputs, &pn, &u, text).await
                            });
                        }
                        let mut r = Ok(());
                        while let Some(j) = inner.join_next().await {
                            match j {
                                Ok(Ok(())) => {}
                                Ok(Err(e)) => {
                                    if r.is_ok() {
                                        r = Err(e);
                                    }
                                    inner.shutdown().await;
                                    break;
                                }
                                Err(_) => {}
                            }
                        }
                        r
                    }
                };
                Self::record(&session, wf, &phase.name, PhaseStatus::End).await?;
                res.map(|_| phase.name)
            });
        }
        let mut done = Vec::new();
        while let Some(j) = set.join_next().await {
            match j {
                Ok(Ok(name)) => done.push(name),
                Ok(Err(e)) => {
                    set.shutdown().await;
                    return Err(OrchestrationError::Other(e));
                }
                Err(_) => {}
            }
        }
        Ok(done)
    }
}

/// Record one unit's output under `"{phase}/{unit}"` and, when the text is
/// non-empty, persist it as a `workflow/unit-output@1` event so the M8-B relay
/// survives beyond this process (§17.3): the in-memory map is per-run, the event
/// is the durable copy a replay or another host can rebuild the relay from. A
/// sequencing-only runner returns `""`, so nothing is written and its log stays
/// exactly as sparse as before. The session append happens *before* taking the
/// shared lock, so no lock is ever held across an await; a poisoned mutex falls
/// back to its inner map so one panicking unit cannot wedge the rest of the run.
async fn record_output(
    session: &Arc<Session>,
    wf: WorkflowId,
    outputs: &SharedOutputs,
    phase: &str,
    unit: &str,
    text: String,
) -> std::result::Result<(), String> {
    if !text.is_empty() {
        session
            .append(EventPayload::UnitOutput(UnitOutputPayload {
                workflow_id: wf,
                phase: phase.to_string(),
                unit: unit.to_string(),
                text: text.clone(),
            }))
            .await
            .map_err(|e| e.to_string())?;
    }
    outputs
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(format!("{phase}/{unit}"), text);
    Ok(())
}

/// A [`PhaseRunner`] whose unit execution *is* a sub-agent turn. The unit
/// string is fed as the sub-agent's task prompt with the phase name prefixed
/// (`[{phase}] {unit}`) so the child's `user/message@1` shows which stage
/// dispatched it.
///
/// M8-B (pipeline relay): when a phase depends on earlier phases, their
/// accumulated unit outputs are appended under a `# 上游阶段产出` heading, so a
/// downstream sub-agent answers *from* the upstream work rather than guessing
/// (the gap that surfaced in `docs/orchestration-m8a-usage.md` §卡了的地方.7).
/// Embedding them in the prompt keeps the data flow durable for free: the
/// child's own `user/message@1` event now records exactly what it was fed — no
/// new event kind. On `Completed` the runner returns the child's output text so
/// the engine can relay it onward; on `Failed` / `Cancelled` it returns
/// `Err(msg)`, which M8-C treats as a *degraded* unit — recorded as that unit's
/// output (so the failure text flows into downstream prompts) and listed in
/// [`RunReport::failed_units`] — rather than aborting the whole DAG.
pub struct SubAgentPhaseRunner {
    coordinator: Arc<SubAgentCoordinator>,
    cancel: CancellationToken,
}

impl SubAgentPhaseRunner {
    pub fn new(coordinator: Arc<SubAgentCoordinator>, cancel: CancellationToken) -> Self {
        Self {
            coordinator,
            cancel,
        }
    }
}

/// Compose a sub-agent prompt: the phase-prefixed unit brief, plus (when this
/// phase has upstream dependencies) their recorded outputs under a factual
/// "do not fabricate" heading. Keys sort deterministically (BTreeMap).
///
/// M8-B (prompt budget): a wide fan-in multiplies upstream text straight into
/// every downstream child, so each entry is capped at
/// [`MAX_RELAY_CHARS_PER_UNIT`] chars and the whole `# 上游阶段产出` section is
/// capped at [`MAX_RELAY_TOTAL_CHARS`]; entries past the total budget are
/// dropped behind a deterministic marker. The *stored* relay (`outputs` /
/// [`UnitContext`]) keeps full text — only the composed prompt is bounded, so a
/// host reading the collected map later still sees everything.
fn build_prompt(phase: &str, unit: &str, ctx: &UnitContext<'_>) -> String {
    let mut prompt = format!("[{phase}] {unit}");
    if ctx.upstream.is_empty() {
        return prompt;
    }
    prompt.push_str("\n\n# 上游阶段产出（仅作事实依据，缺失处不要编造）");
    let mut used = 0usize;
    let mut omitted = 0usize;
    // BTreeMap iteration is already sorted by key; keep that so which entries
    // survive the total budget is stable across runs.
    for (idx, (key, text)) in ctx.upstream.iter().enumerate() {
        let (body, cut) = truncate_chars(text, MAX_RELAY_CHARS_PER_UNIT);
        let section = format!("\n\n## {key}\n{body}{}", if cut { "…" } else { "" });
        if used + section.chars().count() > MAX_RELAY_TOTAL_CHARS {
            omitted = ctx.upstream.len() - idx;
            break;
        }
        used += section.chars().count();
        prompt.push_str(&section);
    }
    if omitted > 0 {
        prompt.push_str(&format!(
            "\n\n（另有 {omitted} 个上游产出因超出提示预算被省略）"
        ));
    }
    prompt
}

/// Per-unit / total ceilings on how much upstream text one child prompt may
/// carry. Chosen so a normal few-phase DAG never truncates (weekly-report's
/// children are well under these) while a pathological wide fan-in or a runaway
/// upstream answer cannot blow the downstream context window. See
/// [`build_prompt`].
const MAX_RELAY_CHARS_PER_UNIT: usize = 1_200;
const MAX_RELAY_TOTAL_CHARS: usize = 6_000;

/// First `max` chars of `s`, plus whether truncation happened. Char-indexed
/// (not byte) so multi-byte CJK never splits mid-codepoint.
fn truncate_chars(s: &str, max: usize) -> (&str, bool) {
    match s.char_indices().nth(max) {
        Some((i, _)) => (&s[..i], true),
        None => (s, false),
    }
}

#[async_trait]
impl PhaseRunner for SubAgentPhaseRunner {
    async fn run_unit(&self, phase: &str, unit: &str) -> std::result::Result<(), String> {
        // Convenience path: no upstream. Delegates to the context-aware method
        // so a caller that invokes `run_unit` directly still runs a real turn.
        self.run_unit_with_context(phase, unit, &UnitContext::empty())
            .await
            .map(|_| ())
    }

    async fn run_unit_with_context(
        &self,
        phase: &str,
        unit: &str,
        ctx: &UnitContext<'_>,
    ) -> std::result::Result<String, String> {
        let prompt = build_prompt(phase, unit, ctx);
        let result = self
            .coordinator
            .spawn(AgentId::new(), &prompt, &self.cancel)
            .await
            .map_err(|e| e.to_string())?;
        match result.status {
            SubagentStatus::Completed => Ok(result.output),
            SubagentStatus::Failed => Err(format!(
                "subagent {} failed: {}",
                result.subagent_id, result.output
            )),
            SubagentStatus::Cancelled => {
                Err(format!("subagent {} was cancelled", result.subagent_id))
            }
        }
    }
}
