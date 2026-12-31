//! `harness-cli` — command-line entrypoint (§7).
//!
//! Subcommands:
//!   chat          start a session, run one turn against the configured LLM
//!   session list  list every session the store knows about
//!   session export print the raw JSONL bytes of one session
//!   tools list    dump every registered tool schema
//!   plugin        list / load (validate) static or — with `--features wasm` — .wasm plugins
//!   agent         spawn / fork a sub-agent turn (§14)
//!   team          assign work to a team member (§14)
//!   workflow      run a phase DAG (§14)
//!   goal          inspect the goal state machine (§14)
//!   checkpoint    arm / list / clear / release a §22.1 suspension point

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, Subcommand};

use harness_context::ContextWiring;
use harness_core::audit::{kinds, AuditEntry};
use harness_core::checkpoint::{
    Checkpoint, CheckpointStatus, CheckpointStore, CheckpointWatch, ReleaseDirective,
};
use harness_core::config::{HarnessConfig, LlmProviderKind, StorageBackend};
use harness_core::error::{CoreError, Result};
use harness_core::event::decode_line;
use harness_core::event::payload::{CheckpointTransition, EventPayload};
use harness_core::ids::{ActorId, AgentId, CheckpointId, EventId, PluginId, SessionId, SkillId};
use harness_core::llm::{ChatChunk, LlmAdapter};
use harness_core::loop_engine::{AgentLoop, TurnOptions, TurnUpdate};
use harness_core::persist::SessionPersistence;
use harness_core::session::manager::SessionManager;
use harness_core::session::{split_end_seed, Session};
use harness_core::SessionEvent;
use harness_llm::{build_adapter, MockAdapter};
use harness_orchestration::GoalTracker;
use harness_orchestration::{
    Orchestrator, PhaseRunner, SubAgentCoordinator, SubAgentPhaseRunner, WorkItem, Workflow,
    WorkflowSpecFile,
};
use harness_persist::{InMemoryPersistence, SqlitePersistence};
use harness_plugin::{static_plugin, PluginHost};
use harness_sandbox::Sandbox;
use harness_tools::{registry_for, shared_registry, RegistryInvoker, SharedRegistry};
use tokio_util::sync::CancellationToken;

mod print;

/// §7 chat-path behavioral scaffold.
///
/// The agent loop runs bare unless a host hands it a prompt (`AgentLoop::new`
/// leaves `system_prompt: None`). A real `chat … "review the whole project"`
/// run showed the cost: with no standing instructions the model dumped the repo
/// root recursively, wandered into `.git`, and read whole files instead of
/// grepping — inflating a single turn past 700k input tokens.
///
/// This prompt is a soft nudge toward better tool economy (prefer grep + a
/// bounded `max_bytes`, stay out of vcs/runtime internals, don't run recursive
/// `fs.list` on the root). It is guidance only: no new tool / RPC / event kind /
/// schema surface, and it does not alter the scripted `Mock` turns. Note it does
/// NOT guarantee the model stops to write — a weak model can still ignore the
/// wording. The hard "always end on a report" guarantee lives in the loop
/// itself (`AgentLoop`'s reserved final step, `FINAL_SYNTHESIS_DIRECTIVE` in
/// harness-core), not in this text. Promoting it to config, or extending it to
/// the `harness-server` path, is a separate call once it earns its keep.
const CHAT_SYSTEM_PROMPT: &str = concat!(
    "You are an autonomous coding agent working on a local workspace through a ",
    "small set of file tools: fs.read, fs.write, fs.list, fs.grep.\n\n",
    "Work efficiently:\n",
    "- Prefer fs.grep and targeted fs.read (pass a small max_bytes) over reading ",
    "whole files or dumping entire trees. Do not run recursive fs.list on the repo ",
    "root.\n",
    "- Stay out of version-control and runtime internals (.git, target, ",
    "node_modules, dist, .harness, logs) unless the task is explicitly about them.\n\n",
    "Manage your step budget:\n",
    "- You have only a limited number of tool steps this turn. Gather just what ",
    "you need, then STOP exploring and write the real answer in this same turn. ",
    "Never spend the whole budget reading and finish without producing the reply.\n\n",
    "Deliver quality:\n",
    "- Synthesize and prioritize; a report must judge and connect findings, not ",
    "just list file names.\n",
    "- Be concrete and cite specific paths and symbols.\n",
    "- If you changed code and a verification tool (verify.run) is available, run ",
    "it before you declare the work done, and report the verdict honestly; do not ",
    "claim it builds when you have not checked.\n",
    "- Answer in the user's language.",
);

#[derive(Parser)]
#[command(
    name = "harness-cli",
    version,
    about = "open-harness command-line entrypoint"
)]
struct Cli {
    /// Path to workspace root (defaults to $PWD or HARNESS_WORKSPACE).
    #[arg(long, global = true)]
    workspace: Option<PathBuf>,
    /// Override the session store directory.
    #[arg(long, global = true)]
    session_dir: Option<PathBuf>,
    /// Named profile to layer from `.harness/profiles/<name>.toml` (§21).
    #[arg(long, global = true)]
    profile: Option<String>,
    /// Ad-hoc dotted-key override applied as the topmost layer, e.g.
    /// `--set llm.model=gpt-4o`. Repeatable (§21).
    #[arg(long = "set", global = true, value_name = "KEY=VALUE")]
    set: Vec<String>,
    /// Print raw JSONL events instead of a human summary.
    #[arg(long, global = true)]
    json: bool,
    /// Buffer the whole turn and print it once it is finished (§7-2).
    #[arg(long, global = true)]
    no_stream: bool,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Start a new session and run one turn.
    Chat {
        /// Force a specific provider (overrides HARNESS_LLM_PROVIDER).
        #[arg(long, value_enum)]
        provider: Option<ProviderFlag>,
        /// Reuse an existing session id instead of creating one.
        #[arg(long)]
        resume: Option<String>,
        /// The user prompt (use `--` to disambiguate leading dashes).
        #[arg(last = true, required = true)]
        input: Vec<String>,
    },
    /// List sessions.
    Session {
        #[command(subcommand)]
        sub: SessionCmd,
    },
    /// Inspect the tool registry.
    Tools {
        #[command(subcommand)]
        sub: ToolsCmd,
    },
    /// Manage plugins (§5.3, §30).
    Plugin {
        #[command(subcommand)]
        sub: PluginCmd,
    },
    /// Sub-agent fork / spawn (§14).
    Agent {
        #[command(subcommand)]
        sub: AgentCmd,
    },
    /// Agent team assignment (§14).
    Team {
        #[command(subcommand)]
        sub: TeamCmd,
    },
    /// Workflow DAG (§14).
    Workflow {
        #[command(subcommand)]
        sub: WorkflowCmd,
    },
    /// Goal state machine (§14).
    Goal {
        #[command(subcommand)]
        sub: GoalCmd,
    },
    /// Checkpoint suspension points (§14.3, §22.1).
    Checkpoint {
        #[command(subcommand)]
        sub: CheckpointCmd,
    },
    /// Core self-update: check / apply / status (§11, M7 A3).
    Update {
        #[command(subcommand)]
        sub: UpdateCmd,
    },
    /// Inspect and manage skills (§11, M7 B4): list / show / enable / disable /
    /// install / uninstall / paths.
    Skill {
        #[command(subcommand)]
        sub: SkillCmd,
    },
}

#[derive(clap::ValueEnum, Clone, Copy, Debug)]
enum ProviderFlag {
    Mock,
    Openai,
}

#[derive(Subcommand)]
enum SessionCmd {
    List,
    Export {
        id: String,
        /// Write the frames to a file instead of decoding them to stdout (§5.4).
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Stop a turn that is running in this process, or close one that a
    /// previous process abandoned (§7-2 cancellation, §15.2 recovery).
    Cancel {
        id: String,
    },
}

#[derive(Subcommand)]
enum ToolsCmd {
    List,
}

#[derive(Subcommand)]
enum PluginCmd {
    /// List compiled-in static plugins plus `[plugins]` config declarations.
    List,
    /// Validate a plugin manifest (capability declaration) and print the grant.
    Load {
        /// Path to a `PluginManifest` JSON file.
        #[arg(long)]
        manifest: Option<PathBuf>,
        /// Load a `.wasm` component instead of a static manifest (needs
        /// `--features wasm`).
        #[arg(long)]
        wasm: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum AgentCmd {
    /// Run a fresh sub-agent in its own session.
    Spawn {
        #[arg(last = true, required = true)]
        input: Vec<String>,
    },
    /// Fork from an existing session (read-only context inheritance).
    Fork {
        /// Parent session id to inherit context from.
        #[arg(long)]
        resume: String,
        #[arg(last = true, required = true)]
        input: Vec<String>,
    },
}

#[derive(Subcommand)]
enum TeamCmd {
    /// Register a member and assign it a task, recording `team/assign@1`.
    Assign {
        /// Role for the member.
        #[arg(long, default_value = "worker")]
        role: String,
        /// Task title to delegate.
        #[arg(long)]
        task: String,
    },
}

#[derive(Subcommand)]
enum WorkflowCmd {
    /// Run a phase DAG defined in a TOML spec file (§14).
    Run {
        /// Path to a workflow spec TOML.
        spec: PathBuf,
        /// Drive each phase unit through a real `SubAgentCoordinator::spawn`
        /// turn instead of the echo printer. M8-A Phase 3: same engine that
        /// `agent spawn` uses, so the LLM adapter / sandbox / registry are
        /// identical between the two paths.
        #[arg(long)]
        live: bool,
    },
}

#[derive(Subcommand)]
enum GoalCmd {
    /// Recover goal state from a session log and print each goal's status.
    Status {
        /// Session id to read the `goal/state@1` events from.
        #[arg(long)]
        resume: String,
    },
}

#[derive(Subcommand)]
enum CheckpointCmd {
    /// Arm a gate on an event that is already in the session log (§22.1).
    Arm {
        /// Session id the gate belongs to.
        #[arg(long)]
        session: String,
        /// Existing event id to park after (`checkpoint/set`'s at_event_id).
        #[arg(long)]
        at: String,
        /// Actor id to record as the owner; a fresh one when omitted.
        #[arg(long)]
        actor: Option<String>,
    },
    /// List gates that are still armed (§14.3).
    List {
        /// Restrict to one session; every session when omitted.
        #[arg(long)]
        session: Option<String>,
    },
    /// Drop a gate without letting a parked run through (§14.3 `clear`).
    Clear {
        /// Checkpoint id (`ckpt_<uuid>` or the bare uuid).
        id: String,
    },
    /// Answer a parked run (§22.1 `next`).
    Release {
        /// Checkpoint id to answer.
        id: String,
        /// continue | insert | stop.
        #[arg(long, value_enum, default_value = "continue")]
        next: ReleaseFlag,
        /// One extra `user/message@1` to insert (only `insert`).
        #[arg(long)]
        text: Option<String>,
    },
}

#[derive(clap::ValueEnum, Clone, Copy, Debug)]
enum ReleaseFlag {
    Continue,
    Insert,
    Stop,
}

/// §11 / M7 A3: the self-update verbs. `check` only ever writes `pending` rows (it
/// fetches + verifies but never touches a binary); `apply` drains the verified queue
/// onto the target, backing the old one up; `status` reports the durable queue.
#[derive(Subcommand)]
enum UpdateCmd {
    /// Fetch the channel's signed manifests, verify, and park valid ones as pending.
    Check,
    /// Apply every pending core manifest onto the target binary (default: this exe).
    Apply {
        /// Binary to replace; defaults to the running `harness-cli` path.
        #[arg(long)]
        target: Option<PathBuf>,
    },
    /// List every manifest this build has parked, newest first, with its status.
    Status,
    /// Restore the `.old` backup the last apply left behind, so the previous
    /// binary runs again (default target: this exe). Fails when there is no backup.
    Rollback {
        /// Binary to restore; defaults to the running `harness-cli` path.
        #[arg(long)]
        target: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum SkillCmd {
    /// List every skill the workspace sees now: filesystem-discovered plus plugin-shipped.
    List,
    /// Print one skill in full — description, frontmatter authority and body.
    Show {
        /// The skill id (a `skill-…` uuid).
        id: String,
    },
    /// Turn a plugin-shipped skill on (persists the flag in the durable store).
    Enable { id: String },
    /// Turn a plugin-shipped skill off (persists the flag in the durable store).
    Disable { id: String },
    /// Report the skills a plugin ships, read back from the durable store (delivered
    /// over A2's plugin hot-replace); a running server seeds its live registry.
    Install {
        /// The plugin id whose recorded skills to (re)confirm.
        plugin_ref: String,
    },
    /// Withdraw a plugin's skills from the durable store — the reverse of install.
    Uninstall {
        /// The plugin id whose shipped skills to delete.
        plugin_ref: String,
    },
    /// Print the resolved skill discovery roots and whether each exists on disk.
    Paths,
}

/// Open the configured store. SQLite in WAL mode is the default backend and
/// the only durable one (§5.4); `memory` stays available for throwaway runs
/// and tests via `HARNESS_STORAGE_BACKEND=memory`.
async fn build_store(cfg: &HarnessConfig) -> Result<Arc<dyn SessionPersistence>> {
    match cfg.session.backend {
        StorageBackend::Sqlite => {
            let store = SqlitePersistence::open(&cfg.session.db_path).await?;
            Ok(Arc::new(store))
        }
        StorageBackend::Memory => Ok(Arc::new(InMemoryPersistence::new())),
    }
}

/// The §5.2 boundary dangerous tools run behind. `auto` picks bubblewrap where
/// it works and falls back to the in-process limiter elsewhere, so this never
/// fails a run — the fallback itself is reported through `tracing::warn!`.
async fn build_sandbox(cfg: &HarnessConfig) -> Arc<dyn Sandbox> {
    harness_sandbox::build(&cfg.sandbox, cfg.workspace.clone()).await
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let mut cfg = load_config(&cli);
    // §18: the subscriber comes from harness-telemetry, writing to stderr so that
    // `--json` stdout stays a clean event stream. A bare CLI run stays as quiet as
    // it always was (`warn`) unless the operator raises it through `RUST_LOG` or
    // `--set telemetry.filter=…`.
    if std::env::var_os("RUST_LOG").is_none()
        && cfg.telemetry.filter == harness_core::config::TelemetryConfig::default().filter
    {
        cfg.telemetry.filter = "warn".into();
    }
    let telemetry = match harness_telemetry::init_from_config_to_stderr(&cfg) {
        Ok(g) => g,
        Err(e) => {
            eprintln!("error: telemetry init failed: {e}");
            return ExitCode::FAILURE;
        }
    };

    // The registry follows the configuration: `bash` is only registered when the
    // operator enabled it (§5.2, §29). It is a shared handle so a plugin
    // hot-replace (§30, M7 A2) could mutate the same tool set the invoker reads.
    let registry = shared_registry(registry_for(&cfg));
    let result = run(cli, cfg, registry).await;
    // Flush whatever the run recorded before the process leaves (§18).
    let _ = telemetry.flush();
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn load_config(cli: &Cli) -> HarnessConfig {
    // §21 five-layer merge: defaults → profile TOML → user TOML → env → CLI
    // `--set` overrides. The explicit workspace/session-dir flags sit on top.
    let overrides: Vec<(String, String)> = cli
        .set
        .iter()
        .filter_map(|s| match s.split_once('=') {
            Some((k, v)) => Some((k.to_string(), v.to_string())),
            None => {
                tracing::warn!(value = %s, "ignoring malformed --set (expected KEY=VALUE)");
                None
            }
        })
        .collect();
    let mut cfg = HarnessConfig::load_layered(cli.profile.as_deref(), &overrides);
    if let Some(w) = &cli.workspace {
        cfg.workspace = w.clone();
    }
    if let Some(d) = &cli.session_dir {
        // The spill store lives beside the log, so one flag moves both (§12).
        cfg.set_store_dir(d.clone());
    }
    cfg
}

async fn run(cli: Cli, cfg: HarnessConfig, registry: SharedRegistry) -> Result<(), CoreError> {
    match cli.cmd {
        Cmd::Chat {
            provider,
            resume,
            input,
        } => {
            let mut cfg = cfg;
            if let Some(p) = provider {
                cfg.llm.provider = match p {
                    ProviderFlag::Mock => LlmProviderKind::Mock,
                    ProviderFlag::Openai => LlmProviderKind::OpenAi,
                };
            }
            let resumed = resume.is_some();
            let sid = match resume {
                Some(s) => s
                    .parse::<SessionId>()
                    .map_err(|e| CoreError::Config(format!("bad session id: {e}")))?,
                None => SessionId::new(),
            };
            // §12: one wiring object feeds the loop (estimator, budget, policy)
            // and the manager (spill resolver) so both read the same directory.
            let wiring = Arc::new(ContextWiring::for_config(&cfg));
            let store = build_store(&cfg).await?;
            // §18: the audit sink lives on the same store the session log goes to, and
            // the manager takes ownership of the handle, so keep one reference here.
            let audit_store = store.clone();
            // §14.3: the checkpoint registry rides on the same backend, so the CLI
            // needs one database — and so an armed gate outlives the process that
            // armed it, which is what makes `checkpoint arm` mean anything here.
            let checkpoints = store.checkpoint_store();
            let mgr =
                Arc::new(SessionManager::new(store).with_compaction_resolver(wiring.resolver()));
            // §22.1: a gate another process parked on and never answered is written in the
            // durable log, so this run refuses it instead of appending past a suspension it
            // does not own. The refusal sits *before* recovery on purpose: a parked run is not
            // an abandoned one, and closing its turn here would destroy the state the caller
            // is being told to answer. Over the wire the same condition answers 1011 (§24.2);
            // the CLI has no wire, so the error variant carries the id.
            let probe = mgr.open(sid).await?;
            if let Some(cp) = parked_checkpoint(&probe, checkpoints.as_ref()).await? {
                eprintln!(
                    "hint: a run is parked on checkpoint {cp} (§22.1). Answer it with\n      harness-cli checkpoint release {cp} --next continue|insert|stop\n      or drop the gate with `harness-cli checkpoint clear {cp}` once that run is gone."
                );
                return Err(CoreError::CheckpointWaiting(cp.to_string()));
            }
            // §15.2: a turn that was in flight when the last run died is closed
            // as interrupted rather than replayed as if it had finished.
            let report = mgr.recover().await?;
            if report.interrupted_turns > 0 {
                eprintln!(
                    "warn: closed {} abandoned turn(s), truncated {} event(s)",
                    report.interrupted_turns, report.truncated_events
                );
            }
            let session = mgr.open(sid).await?;
            // §18: running a turn from a terminal is an action an operator asks about
            // later, and this front door has no RPC layer to record it for us. Only the
            // identity is kept — a prompt is content, and the event log already has it.
            audit_cli(
                &cfg,
                &audit_store,
                kinds::SESSION_START,
                &sid.to_string(),
                serde_json::json!({ "resumed": resumed }),
            )
            .await;
            let prompt = input.join(" ");

            // §22.1 / §15.2 step 5: re-arm the gates this session still has open, so a
            // checkpoint armed by an earlier run (or by a server on the same store)
            // parks the run that finally reaches its anchor.
            let watch = Arc::new(CheckpointWatch::new());
            let armed = match &checkpoints {
                Some(reg) => reg.list_armed(Some(sid)).await?,
                None => Vec::new(),
            };
            for cp in &armed {
                watch.arm(cp.clone());
            }
            if !armed.is_empty() {
                eprintln!(
                    "note: {} armed checkpoint(s) can park this run — answer them with\n      harness-cli checkpoint release <id> [--next continue|insert|stop] [--text …]\n      from another terminal, or cap the wait with --set session.checkpoint_timeout=30 (§22.1)",
                    armed.len()
                );
            }
            // Two processes share nothing but the store, so the poller keeps both halves in
            // step: gates armed after this run started are imported, the park itself is
            // mirrored onto the row, and a release written elsewhere wakes the turn. The row
            // has no directive column, so a cross-process release resumes without inserted
            // text and `stop` arrives as a cleared gate (§22.1).
            let poller = checkpoints.clone().map(|reg| {
                let watch = watch.clone();
                tokio::spawn(async move {
                    let mut mirrored: Option<CheckpointId> = None;
                    loop {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        if let Ok(fresh) = reg.list_armed(Some(sid)).await {
                            for cp in fresh {
                                watch.arm(cp);
                            }
                        }
                        let Some(id) = watch.waiting_on() else {
                            continue;
                        };
                        let Ok(Some(cp)) = reg.get(id).await else {
                            continue;
                        };
                        match cp.status {
                            CheckpointStatus::Armed => {
                                if mirrored != Some(id)
                                    && reg
                                        .set_checkpoint_status(id, CheckpointStatus::Hit)
                                        .await
                                        .is_ok()
                                {
                                    mirrored = Some(id);
                                }
                            }
                            CheckpointStatus::Hit => mirrored = Some(id),
                            CheckpointStatus::Released => {
                                watch.release(id, ReleaseDirective::Advance { text: None });
                                mirrored = None;
                            }
                            CheckpointStatus::Cleared => {
                                watch.clear(id);
                                mirrored = None;
                            }
                        }
                    }
                })
            });
            let turn_opts = || {
                TurnOptions::default()
                    .with_checkpoints(watch.clone(), cfg.session.checkpoint_timeout)
            };

            // Mock path: use a scripted tool-using reply so a fresh user still
            // gets a working turn. With the shell enabled the script exercises
            // the real §23 pipeline end to end (fs.list → bash → answer).
            let bash_enabled = cfg.tool("bash").is_some_and(|t| t.enabled);
            let adapter = match cfg.llm.provider {
                LlmProviderKind::Mock if bash_enabled => {
                    Arc::new(MockAdapter::shell_scenario("README.md"))
                        as Arc<dyn harness_core::llm::LlmAdapter>
                }
                LlmProviderKind::Mock => Arc::new(MockAdapter::fs_read_scenario(
                    "README.md",
                    "(mock reply to CLI)",
                ))
                    as Arc<dyn harness_core::llm::LlmAdapter>,
                LlmProviderKind::OpenAi => {
                    build_adapter(&cfg.llm).map_err(|e| CoreError::Config(e.to_string()))?
                }
            };
            let sandbox = build_sandbox(&cfg).await;
            let invoker = Arc::new(RegistryInvoker::from_config(
                &cfg,
                registry.clone(),
                Some(sandbox),
            ));
            let loop_engine = Arc::new(
                wiring
                    .apply_to(AgentLoop::new(adapter, invoker, &cfg.llm))
                    // §7: give the otherwise-bare chat loop a behavioral scaffold
                    // nudging better tool economy (grep over tree dumps, bounded
                    // reads, stay out of vcs/runtime internals). The hard
                    // "end on a report" guarantee is the loop's reserved final
                    // step, not this text — see FINAL_SYNTHESIS_DIRECTIVE.
                    .with_system_prompt(CHAT_SYSTEM_PROMPT)
                    .with_tool_concurrency(cfg.max_tool_concurrency())
                    .with_retry(cfg.retry.clone())
                    // §18: token meters, bound to the pipeline this process installed
                    // (a no-op meter when `[telemetry]` is off).
                    .with_usage_sink(Arc::new(harness_telemetry::metrics::Metrics::global())),
            );
            // M8-A dogfood: expose the orchestration `agent.spawn` tool to a normal CLI
            // turn, mirroring what `harness-server` registers at build(). A model in a
            // plain `harness-cli chat` can now autonomously delegate a bounded side task
            // to a sub-agent in its own session. Only the spawn tool is wired — it needs
            // just a coordinator; the task tools would need an orchestrator-per-session
            // resolver this one-shot front door does not keep. Non-destructive: no new
            // RPC / event kind / schema change; the child runs on the same engine and
            // shared registry, so its events replay identically to a server turn.
            {
                let coordinator = Arc::new(SubAgentCoordinator::new(
                    mgr.clone(),
                    loop_engine.clone(),
                    cfg.orchestration.clone(),
                ));
                let mut reg = registry.write().unwrap_or_else(|e| e.into_inner());
                let _ = harness_orchestration::tools::register_orchestration_tools(
                    &mut reg,
                    coordinator,
                    CancellationToken::new(),
                );
            }
            if cli.no_stream {
                // One-shot path: nothing is printed until the turn is over.
                let out = loop_engine
                    .run_turn_with(&session, &prompt, turn_opts())
                    .await
                    .map_err(|e| CoreError::Config(e.to_string()))?;
                if cli.json {
                    let stdout = std::io::stdout();
                    let mut w = stdout.lock();
                    for ev in &out.events {
                        emit_json(ev, &mut w);
                    }
                } else {
                    print::render_turn(&out, &session);
                }
            } else {
                // Streaming path: events surface as they are appended and text
                // deltas as they arrive. The log is untouched by this choice —
                // the same turn replays identically either way (§19).
                let mut handle = loop_engine.start_turn_opts(&session, &prompt, turn_opts());
                {
                    let stdout = std::io::stdout();
                    let mut w = stdout.lock();
                    while let Some(update) = handle.updates.recv().await {
                        match update {
                            TurnUpdate::Event(ev) => {
                                if cli.json {
                                    emit_json(&ev, &mut w);
                                } else {
                                    print::render_stream_event(&ev, &mut w);
                                }
                            }
                            TurnUpdate::TextDelta { delta, .. } if !cli.json => {
                                use std::io::Write;
                                let _ = w.write_all(delta.as_bytes());
                                let _ = w.flush();
                            }
                            // Argument deltas are display-only detail.
                            _ => {}
                        }
                    }
                }
                let out = handle
                    .join()
                    .await
                    .map_err(|e| CoreError::Config(e.to_string()))?;
                if !cli.json {
                    print::render_stream_tail(&out, &session);
                }
            }
            if let Some(poller) = poller {
                poller.abort();
            }
        }
        Cmd::Session { sub } => match sub {
            SessionCmd::List => {
                let mgr = SessionManager::new(build_store(&cfg).await?);
                for meta in mgr.list().await? {
                    println!(
                        "{}  status={}  seq={}  created={}  tokens={}/{}",
                        meta.session_id,
                        meta.status.as_str(),
                        meta.last_flush_seq,
                        meta.created_at,
                        meta.input_tokens,
                        meta.output_tokens
                    );
                }
            }
            SessionCmd::Export { id, out } => {
                let sid = id
                    .parse::<SessionId>()
                    .map_err(|e| CoreError::Config(format!("bad session id: {e}")))?;
                let store = build_store(&cfg).await?;
                let mgr = SessionManager::new(store.clone());
                if mgr.get(sid).await?.is_none() {
                    return Err(CoreError::SessionNotFound(sid.to_string()));
                }
                let bytes = mgr.export_jsonl(sid).await?;
                // A frame is `[len][crc][json][nl]`, so the newline count is not
                // the frame count — decode the stream to learn what round-trips.
                let mut frames = Vec::new();
                {
                    let mut reader = std::io::BufReader::new(std::io::Cursor::new(&bytes));
                    while let Some(ev) = decode_line(&mut reader).map_err(CoreError::Frame)? {
                        frames.push(ev);
                    }
                }
                // §17.2: the last frame is the export's own seal, which describes the
                // file instead of the session. Counted apart, but still written out —
                // an archive that lost it would no longer be checkable.
                let (events, seal) = split_end_seed(frames);
                // §18: exporting hands the whole durable log to whoever runs the
                // command, so the read itself is an auditable action.
                audit_cli(
                    &cfg,
                    &store,
                    kinds::SESSION_EXPORT,
                    &sid.to_string(),
                    serde_json::json!({
                        "frames": events.len(),
                        "sealed": seal.is_some(),
                        "bytes": bytes.len(),
                    }),
                )
                .await;
                match out {
                    // The archived file is the frame stream itself, so it can be
                    // imported or repaired later without touching the store.
                    Some(path) => {
                        std::fs::write(&path, &bytes)?;
                        println!(
                            "wrote {} frame(s){} ({} bytes, every frame decoded back) to {}",
                            events.len(),
                            if seal.is_some() { " +1 end seed" } else { "" },
                            bytes.len(),
                            path.display()
                        );
                    }
                    None => {
                        // Decoded + re-emitted, so consumers see exactly the intact tail.
                        let stdout = std::io::stdout();
                        let mut w = stdout.lock();
                        for ev in &events {
                            emit_json(ev, &mut w);
                        }
                        if let Some(seal) = &seal {
                            emit_json(seal, &mut w);
                        }
                    }
                }
            }
            SessionCmd::Cancel { id } => {
                let sid = id
                    .parse::<SessionId>()
                    .map_err(|e| CoreError::Config(format!("bad session id: {e}")))?;
                let store = build_store(&cfg).await?;
                let mgr = SessionManager::new(store.clone());
                if mgr.cancel(sid).await? {
                    audit_cli(
                        &cfg,
                        &store,
                        kinds::SESSION_CANCEL,
                        &sid.to_string(),
                        serde_json::json!({ "cancelled": true }),
                    )
                    .await;
                    println!("cancelled the running turn of {sid}");
                    return Ok(());
                }
                // Nothing is in flight inside this process, so the only turn
                // left to stop is one an earlier process died inside (§15.2).
                let report = mgr.recover().await?;
                let status = mgr
                    .store()
                    .meta(sid)
                    .await?
                    .map(|m| m.status.as_str().to_string())
                    .unwrap_or_else(|| "unknown".into());
                println!(
                    "no live turn in this process; recovery closed {} dangling turn(s) — status={status}",
                    report.interrupted_turns
                );
            }
        },
        Cmd::Tools { sub } => match sub {
            ToolsCmd::List => {
                let sandbox = build_sandbox(&cfg).await;
                let schemas = registry.read().unwrap_or_else(|e| e.into_inner()).schemas();
                if cli.json {
                    let v = serde_json::to_value(&schemas).unwrap();
                    println!("{}", serde_json::to_string_pretty(&v).unwrap());
                    println!("# sandbox backend: {}", sandbox.name());
                    return Ok(());
                }
                // §23 capability is what the pipeline would really allow, so a
                // registered-but-disabled tool is visible instead of hidden.
                let capability = harness_tools::Capability::from_configs(&cfg.tools);
                println!("sandbox backend: {}", sandbox.name());
                println!(
                    "{:<10} {:<8} {:<10} {:<8} {:<8} DESCRIPTION",
                    "NAME", "ENABLED", "DANGEROUS", "SANDBOX", "NETWORK"
                );
                for s in &schemas {
                    println!(
                        "{:<10} {:<8} {:<10} {:<8} {:<8} {}",
                        s.name,
                        yes(capability.permits(s.name.as_str(), s.dangerous)),
                        yes(s.dangerous),
                        yes(s.needs_sandbox),
                        yes(s.network),
                        s.description
                    );
                }
            }
        },
        Cmd::Plugin { sub } => plugin_cmd(sub, &cfg)?,
        Cmd::Agent { sub } => agent_cmd(sub, &cfg).await?,
        Cmd::Team { sub } => team_cmd(sub, &cfg).await?,
        Cmd::Workflow { sub } => workflow_cmd(sub, &cfg).await?,
        Cmd::Goal { sub } => goal_cmd(sub, &cfg).await?,
        Cmd::Checkpoint { sub } => checkpoint_cmd(sub, &cfg).await?,
        Cmd::Update { sub } => update_cmd(sub, &cfg).await?,
        Cmd::Skill { sub } => skill_cmd(sub, &cfg).await?,
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// M4 orchestration + plugin assembly (§7 PR-7)
// ---------------------------------------------------------------------------

/// An engine + in-store manager for driving orchestration commands. The LLM
/// provider follows the same branch as `chat`: a real OpenAI-compatible
/// adapter when `HARNESS_LLM_PROVIDER=openai`, otherwise a scripted mock. The
/// mock backs eight turns so `workflow run --live` can drive a small DAG
/// offline; `agent spawn` and `team assign` only consume the first one.
async fn orchestration_stack(cfg: &HarnessConfig) -> Result<(Arc<AgentLoop>, Arc<SessionManager>)> {
    let wiring = Arc::new(ContextWiring::for_config(cfg));
    let mgr = Arc::new(
        SessionManager::new(build_store(cfg).await?).with_compaction_resolver(wiring.resolver()),
    );
    let adapter = match cfg.llm.provider {
        LlmProviderKind::OpenAi => {
            build_adapter(&cfg.llm).map_err(|e| CoreError::Config(e.to_string()))?
        }
        LlmProviderKind::Mock => Arc::new(MockAdapter::new(
            (0..8)
                .map(|_| {
                    vec![
                        ChatChunk::TextDelta("(orchestration reply)".to_string()),
                        ChatChunk::Done,
                    ]
                })
                .collect(),
        )) as Arc<dyn LlmAdapter>,
    };
    let registry = shared_registry(registry_for(cfg));
    let sandbox = build_sandbox(cfg).await;
    let invoker = Arc::new(RegistryInvoker::from_config(cfg, registry, Some(sandbox)));
    let engine = Arc::new(
        wiring
            .apply_to(AgentLoop::new(adapter, invoker, &cfg.llm))
            .with_max_steps(cfg.orchestration.max_steps_per_subagent_turn)
            .with_usage_sink(Arc::new(harness_telemetry::metrics::Metrics::global())),
    );
    Ok((engine, mgr))
}

fn plugin_cmd(sub: PluginCmd, cfg: &HarnessConfig) -> Result<()> {
    use harness_plugin::{validate, PluginManifest};
    match sub {
        PluginCmd::List => {
            let host = PluginHost::new();
            for factory in static_plugin::take_registered() {
                let plugin = factory();
                let m = plugin.manifest();
                match host.register(plugin) {
                    Ok(_) => println!("plugin {} ({}) v{} — granted", m.id, m.name, m.version),
                    Err(e) => println!("plugin {} ({}) — REJECTED: {e}", m.id, m.name),
                }
            }
            for pc in &cfg.plugins {
                println!(
                    "[plugins] {} enabled={} tools={:?} events={:?}",
                    pc.id, pc.enabled, pc.capabilities.tools, pc.capabilities.event_subscriptions
                );
            }
            if host.is_empty() && cfg.plugins.is_empty() {
                println!("(no plugins registered or declared)");
            }
            Ok(())
        }
        PluginCmd::Load { manifest, wasm } => {
            if let Some(path) = wasm {
                return load_wasm(&path, cfg);
            }
            let path = manifest.ok_or_else(|| {
                CoreError::Config("provide --manifest <path> or --wasm <path>".into())
            })?;
            let text = std::fs::read_to_string(&path)
                .map_err(|e| CoreError::Config(format!("read manifest: {e}")))?;
            let m = PluginManifest::from_json(&text)
                .map_err(|e| CoreError::Config(format!("manifest: {e}")))?;
            // Report == declaration: mint the grant the capability gate would give.
            let grant = validate(m.id, &m.capabilities, &m.capabilities)
                .map_err(|e| CoreError::Config(format!("grant: {e}")))?;
            let tools: Vec<&str> = grant.declared_tools().collect();
            println!(
                "granted plugin {} ({}) v{}: tools={tools:?} network={} mem={:?} cpu={:?}",
                m.name,
                m.id,
                m.version,
                grant.network(),
                grant.max_memory_bytes(),
                grant.max_cpu_ms()
            );
            Ok(())
        }
    }
}

#[cfg(feature = "wasm")]
fn load_wasm(path: &std::path::Path, cfg: &HarnessConfig) -> Result<()> {
    use harness_core::config::CapabilityDecl;
    let bytes =
        std::fs::read(path).map_err(|e| CoreError::Config(format!("read component: {e}")))?;
    // A CLI-loaded component is granted exactly what its host config declares;
    // here we mint a permissive-but-empty grant and let the guest self-report,
    // which the host still bounds by the manifest it registers.
    let decl = cfg
        .plugins
        .iter()
        .find_map(|p| (p.enabled).then(|| p.capabilities.clone()))
        .unwrap_or_else(CapabilityDecl::default);
    let grant = std::sync::Arc::new(
        harness_plugin::validate(harness_core::ids::PluginId::new(), &decl, &decl)
            .map_err(|e| CoreError::Config(format!("grant: {e}")))?,
    );
    let plugin = harness_plugin::WasmPlugin::load(
        &bytes,
        grant,
        None,
        harness_core::ids::ScopeId::default_local(),
    )
    .map_err(|e| CoreError::Config(format!("wasm load: {e}")))?;
    for t in plugin.tool_declarations() {
        println!(
            "wasm tool: {} (dangerous={} network={})",
            t.name, t.dangerous, t.network
        );
    }
    Ok(())
}

#[cfg(not(feature = "wasm"))]
fn load_wasm(_path: &std::path::Path, _cfg: &HarnessConfig) -> Result<()> {
    Err(CoreError::Config(
        "component loading needs a build with --features wasm".into(),
    ))
}

async fn agent_cmd(sub: AgentCmd, cfg: &HarnessConfig) -> Result<()> {
    let (engine, mgr) = orchestration_stack(cfg).await?;
    let coord = SubAgentCoordinator::new(mgr, engine, cfg.orchestration.clone());
    let res = match sub {
        AgentCmd::Spawn { input } => {
            let prompt = input.join(" ");
            coord
                .spawn(AgentId::new(), &prompt, &CancellationToken::new())
                .await
        }
        AgentCmd::Fork { resume, input } => {
            let prompt = input.join(" ");
            let sid = resume
                .parse::<SessionId>()
                .map_err(|e| CoreError::Config(format!("bad session id: {e}")))?;
            let parent = coord.manager().open(sid).await?;
            coord
                .fork(&parent, AgentId::new(), &prompt, &CancellationToken::new())
                .await
        }
    }
    .map_err(|e| CoreError::Config(e.to_string()))?;

    println!(
        "sub-agent {} status={:?} session={}",
        res.subagent_id, res.status, res.session_id
    );
    if let Some(r) = &res.result_ref {
        println!("  result_ref: {r}");
    }
    let child = coord
        .manager()
        .get(res.session_id)
        .await?
        .expect("child session exists");
    for ev in child.read_all().await? {
        println!("  event {}", ev.payload.kind());
    }
    Ok(())
}

async fn team_cmd(sub: TeamCmd, cfg: &HarnessConfig) -> Result<()> {
    let TeamCmd::Assign { role, task } = sub;
    let (_engine, mgr) = orchestration_stack(cfg).await?;
    let session = mgr.create().await?;
    let orch = Orchestrator::new(
        session.clone(),
        AgentId::new(),
        harness_core::ids::ScopeId::default_local(),
    );
    let member = AgentId::new();
    orch.register_member(member, role.clone()).await;
    let task_id = orch.create_task(task.clone(), None).await;
    let t = orch.task(task_id).await.expect("task registered");
    let item = WorkItem {
        task: t,
        brief: format!("please {task}"),
    };
    let payload = orch
        .assign(member, role, Some(task_id), item)
        .await
        .map_err(|e| CoreError::Config(e.to_string()))?;
    println!(
        "assigned team/{} member={} task={:?}",
        payload.team_id, payload.member_id, payload.task_id
    );
    for ev in session.read_all().await? {
        println!("  event {}", ev.payload.kind());
    }
    Ok(())
}

/// A [`PhaseRunner`] that reports each unit to stdout — enough to demonstrate the
/// DAG sequencing from the CLI without wiring real sub-agent work into phases.
struct EchoRunner;

#[async_trait::async_trait]
impl PhaseRunner for EchoRunner {
    async fn run_unit(&self, phase: &str, unit: &str) -> std::result::Result<(), String> {
        println!("  run {phase}/{unit}");
        Ok(())
    }
}

async fn workflow_cmd(sub: WorkflowCmd, cfg: &HarnessConfig) -> Result<()> {
    let WorkflowCmd::Run { spec, live } = sub;
    use figment::providers::Format;
    let file: WorkflowSpecFile = figment::Figment::from(figment::providers::Toml::file(&spec))
        .extract()
        .map_err(|e| CoreError::Config(format!("parse {}: {e}", spec.display())))?;
    // M8-B: the graph shape (phases + dependency edges + §33 edge gates) now
    // lives in `harness-orchestration`; `to_spec` de-duplicates `depends_on`
    // against `[[edges]]` and rejects unknown-phase or cyclic graphs before any
    // session work starts. `[[edges]] gate = "l3"` binds a gate to a given edge.
    let s = file
        .to_spec()
        .map_err(|e| CoreError::Config(e.to_string()))?;
    // The offline `workflow run` path schedules on the DAG alone and has no §33
    // gate ledger to consult, so a declared `[[edges]] gate` cannot be evaluated
    // here. Say so instead of silently dropping it — a host that owns a ledger
    // enforces gates via `Workflow::run_and_collect_with_gate` (relay + gate).
    if !s.edge_gates.is_empty() {
        println!(
            "  note: {} edge gate(s) declared; the offline runner has no §33 ledger, so they are scheduling-only here",
            s.edge_gates.len()
        );
    }

    let (engine, mgr) = orchestration_stack(cfg).await?;
    let session = mgr.create().await?;
    let wf = Workflow::new(harness_core::ids::WorkflowId::new(), s);
    let runner: Arc<dyn PhaseRunner> = if live {
        let coordinator = Arc::new(SubAgentCoordinator::new(
            mgr.clone(),
            engine.clone(),
            cfg.orchestration.clone(),
        ));
        Arc::new(SubAgentPhaseRunner::new(
            coordinator,
            CancellationToken::new(),
        ))
    } else {
        Arc::new(EchoRunner)
    };
    let report = wf
        .run_and_collect_report(&session, runner)
        .await
        .map_err(|e| CoreError::Config(e.to_string()))?;
    let completed = report.completed;
    let outputs = report.outputs;
    println!("workflow completed phases: {completed:?}");
    // M8-C fault tolerance: a unit that failed on data (e.g. a sub-agent that
    // overran its step budget) no longer aborts the DAG — the run still
    // finished, but these leaves produced an error rather than real content,
    // and their error text was relayed downstream so the final stage could
    // degrade honestly. Surface them so the operator sees a partial delivery.
    if !report.failed_units.is_empty() {
        println!(
            "  degraded units (failed but did not abort the DAG): {}",
            report.failed_units.len()
        );
        for k in &report.failed_units {
            println!("    ! {k}");
        }
    }
    // A unit can also come back Ok but empty (e.g. a plan-then-blank sub-agent).
    // That is a silent blank deliverable — a success only in name — so flag it
    // separately from real failures rather than letting it count as a delivery.
    if !report.empty_units.is_empty() {
        println!(
            "  empty-output units (completed but produced nothing): {}",
            report.empty_units.len()
        );
        for k in &report.empty_units {
            println!("    ~ {k}");
        }
    }
    println!("  session id: {}", session.id());
    for ev in session.read_all().await? {
        if let harness_core::EventPayload::WorkflowPhase(p) = &ev.payload {
            println!("  parent {} {} {:?}", ev.payload.kind(), p.phase, p.status);
        }
    }
    // M8-B --live: `run_and_collect` hands back each unit's captured output, and
    // the engine already fed a phase's transitive-upstream slice into its
    // sub-agents' prompts (see `SubAgentPhaseRunner`). Printing the map shows
    // the pipeline relay end-to-end — e.g. the `compose` report built on the
    // `collect` output, not invented from the unit label alone.
    if live && !outputs.is_empty() {
        println!("  relayed unit outputs (phase/unit → text):");
        for (k, v) in &outputs {
            let preview: String = v.chars().take(120).collect::<String>().replace('\n', " ");
            println!("    {k} → {} chars: {preview}", v.chars().count());
        }
    }
    // M8-A --live: children are opened against the same manager; walking
    // them shows that `SubAgentPhaseRunner` really drove a turn per unit
    // rather than the echo printer. On the default path no children exist.
    if live {
        for m in mgr.list().await? {
            if m.session_id == session.id() {
                continue;
            }
            let child = mgr.get(m.session_id).await?.expect("child session");
            let mut events = 0u32;
            let mut final_status = String::new();
            for ev in child.read_all().await? {
                events += 1;
                if let harness_core::EventPayload::SubagentResult(p) = &ev.payload {
                    final_status = format!("{:?}", p.status);
                }
            }
            println!(
                "  child {} events={} subagent/result={}",
                m.session_id, events, final_status
            );
        }
    }
    Ok(())
}

async fn goal_cmd(sub: GoalCmd, cfg: &HarnessConfig) -> Result<()> {
    let GoalCmd::Status { resume } = sub;
    let mgr = SessionManager::new(build_store(cfg).await?);
    let sid = resume
        .parse::<SessionId>()
        .map_err(|e| CoreError::Config(format!("bad session id: {e}")))?;
    let session = mgr.open(sid).await?;
    let tracker = GoalTracker::recover(session)
        .await
        .map_err(|e| CoreError::Config(e.to_string()))?;
    let goals = tracker.all().await;
    if goals.is_empty() {
        println!("no goals recorded for {sid}");
        return Ok(());
    }
    for g in goals {
        println!("goal {} status={:?}", g.id, g.status);
    }
    Ok(())
}

/// The §14.3 registry sharing the configured event store, so the CLI needs one
/// database rather than two. `memory` keeps no checkpoint table, and a
/// process-local registry that dies with the command would look like a working
/// gate while arming nothing — so this says so instead of pretending.
async fn checkpoint_registry(
    cfg: &HarnessConfig,
) -> Result<(Arc<dyn SessionPersistence>, Arc<dyn CheckpointStore>)> {
    let store = build_store(cfg).await?;
    let registry = store.checkpoint_store().ok_or_else(|| {
        CoreError::Config(
            "this storage backend keeps no checkpoint table; use the sqlite session store (§22.1)"
                .to_string(),
        )
    })?;
    Ok((store, registry))
}

fn parse_session_id(raw: &str) -> Result<SessionId> {
    raw.parse::<SessionId>()
        .map_err(|e| CoreError::Config(format!("bad session id: {e}")))
}

fn parse_checkpoint_id(raw: &str) -> Result<CheckpointId> {
    raw.parse::<CheckpointId>()
        .map_err(|e| CoreError::Config(format!("bad checkpoint id: {e}")))
}

/// The gate this session is parked on, if no release answered it yet (§22.1).
///
/// The log is the authority: a `checkpoint/hit@1(hit)` with no later
/// `released`/`cleared` behind it means a run is still suspended there, whether or
/// not it lives in this process. The durable row can close the gate on its own —
/// `harness-cli checkpoint clear` settles a run that died before it could write its
/// own transition, and leaving that parked forever would make the session unusable.
pub(crate) async fn parked_checkpoint(
    session: &Session,
    registry: Option<&Arc<dyn CheckpointStore>>,
) -> Result<Option<CheckpointId>> {
    let mut open: Option<CheckpointId> = None;
    for ev in session.read_all().await? {
        let EventPayload::CheckpointHit(hit) = ev.payload else {
            continue;
        };
        match hit.transition {
            CheckpointTransition::Hit => open = Some(hit.checkpoint_id),
            CheckpointTransition::Released | CheckpointTransition::Cleared
                if open == Some(hit.checkpoint_id) =>
            {
                open = None;
            }
            _ => {}
        }
    }
    let Some(id) = open else { return Ok(None) };
    if let Some(reg) = registry {
        if let Some(cp) = reg.get(id).await? {
            if matches!(
                cp.status,
                CheckpointStatus::Released | CheckpointStatus::Cleared
            ) {
                return Ok(None);
            }
        }
    }
    Ok(Some(id))
}

async fn checkpoint_cmd(sub: CheckpointCmd, cfg: &HarnessConfig) -> Result<()> {
    match sub {
        CheckpointCmd::Arm { session, at, actor } => {
            let (store, registry) = checkpoint_registry(cfg).await?;
            let mgr = SessionManager::new(store.clone());
            let sid = parse_session_id(&session)?;
            let at = at
                .parse::<EventId>()
                .map_err(|e| CoreError::Config(format!("bad event id: {e}")))?;
            let session = mgr
                .get(sid)
                .await?
                .ok_or_else(|| CoreError::SessionNotFound(sid.to_string()))?;
            // §22.1: the anchor must already be persisted, otherwise no turn can ever
            // recognise it and the gate parks nothing. An id from another session
            // resolves to nothing here, which is the same refusal the RPC makes.
            if session.resolve_event(at).await?.is_none() {
                return Err(CoreError::Config(format!(
                    "no such event in session {sid}: {at}"
                )));
            }
            let created_by = match actor {
                Some(raw) => raw
                    .parse::<ActorId>()
                    .map_err(|e| CoreError::Config(format!("bad actor: {e}")))?,
                None => ActorId::new(),
            };
            let cp = Checkpoint::armed(sid, at, created_by);
            registry.arm(&cp).await?;
            audit_cli(
                cfg,
                &store,
                kinds::CHECKPOINT_SET,
                &sid.to_string(),
                serde_json::json!({
                    "checkpoint_id": cp.id.to_string(),
                    "status": cp.status.as_str(),
                    "at_event_id": cp.at_event_id.to_string(),
                }),
            )
            .await;
            println!(
                "armed {} on session {} after event {} (actor {})",
                cp.id, sid, cp.at_event_id, cp.created_by
            );
            println!(
                "the next run that opens this session re-arms from this row and parks there (§15.2 step 5)"
            );
        }
        CheckpointCmd::List { session } => {
            let (_store, registry) = checkpoint_registry(cfg).await?;
            let sid = match session {
                Some(raw) => Some(parse_session_id(&raw)?),
                None => None,
            };
            let rows = registry.list_armed(sid).await?;
            if rows.is_empty() {
                println!("no armed checkpoints");
                return Ok(());
            }
            println!(
                "{:<44} {:<44} {:<44} {:<44} STATUS",
                "ID", "SESSION", "AT_EVENT", "ACTOR"
            );
            for cp in rows {
                println!(
                    "{:<44} {:<44} {:<44} {:<44} {}",
                    cp.id,
                    cp.session_id,
                    cp.at_event_id,
                    cp.created_by,
                    cp.status.as_str()
                );
            }
        }
        CheckpointCmd::Clear { id } => {
            let (store, registry) = checkpoint_registry(cfg).await?;
            let cid = parse_checkpoint_id(&id)?;
            if registry.clear(cid).await? {
                audit_cli(
                    cfg,
                    &store,
                    kinds::CHECKPOINT_CLEAR,
                    &cid.to_string(),
                    serde_json::json!({ "checkpoint_id": cid.to_string() }),
                )
                .await;
                println!("cleared {cid} — a run parked on it takes the abandon branch, not a resume (§22.1)");
            } else {
                println!("no checkpoint {cid}");
            }
        }
        CheckpointCmd::Release { id, next, text } => {
            let (store, registry) = checkpoint_registry(cfg).await?;
            let cid = parse_checkpoint_id(&id)?;
            let cp = registry
                .get(cid)
                .await?
                .ok_or_else(|| CoreError::CheckpointNotFound(cid.to_string()))?;
            let insert_text = match next {
                ReleaseFlag::Insert => text,
                ReleaseFlag::Continue | ReleaseFlag::Stop => {
                    if text.is_some() {
                        eprintln!("warn: --text is only carried by --next insert; ignoring it");
                    }
                    None
                }
            };
            let carries_text = insert_text.is_some();
            let directive = match next {
                ReleaseFlag::Continue | ReleaseFlag::Insert => {
                    ReleaseDirective::Advance { text: insert_text }
                }
                ReleaseFlag::Stop => ReleaseDirective::Stop,
            };
            // The durable row records the answer, so a restart does not re-arm a gate
            // that was already granted (§15.2 step 5 must not hand out twice). It has
            // no column for the directive, so `stop` — which ends a live turn as
            // `stopped` — can only be recorded as a gate that no longer lets it through.
            let status = match next {
                ReleaseFlag::Stop => CheckpointStatus::Cleared,
                _ => CheckpointStatus::Released,
            };
            registry.set_checkpoint_status(cid, status).await?;
            audit_cli(
                cfg,
                &store,
                kinds::CHECKPOINT_RELEASE,
                &cp.session_id.to_string(),
                serde_json::json!({
                    "checkpoint_id": cid.to_string(),
                    "status": status.as_str(),
                    "released": status == CheckpointStatus::Released,
                    "next": next_label_of(&directive),
                }),
            )
            .await;
            let next_label = match directive.as_next() {
                harness_core::event::payload::CheckpointNext::Advance => "advance",
                harness_core::event::payload::CheckpointNext::Hold => "hold",
            };
            println!(
                "checkpoint {cid} -> {} (next={next_label})",
                status.as_str()
            );
            if cp.status == CheckpointStatus::Armed {
                println!("note: the gate was never hit, so nothing was parked — this only keeps a future run from parking on it");
            } else {
                println!("note: no turn is parked inside this process; a `chat` run parked on it picks this up within 200 ms (§22.1)");
            }
            if carries_text {
                // Honest about the one thing the row cannot carry: an instruction needs a
                // write inside the parked turn, and this process does not own that turn. The
                // run resumes on its original path without the inserted message.
                println!(
                    "note: --text is dropped at the process boundary (the checkpoint row has no directive column); run `chat` in this process to insert an instruction (§22.1)"
                );
            }
        }
    }
    Ok(())
}

/// §11 / M7 A3: drive the self-update state machine from a terminal.
///
/// The three verbs mirror the trust split in [`harness_update::Updater`]: `check`
/// only ever parks verified `pending` rows (fetch + verify, never a disk write),
/// `apply` consumes those rows to swap the binary, and `status` just reads the queue.
/// Each command records its outcome as `update/*@1` events on a dedicated session
/// (§17.2) so a self-update is part of the same append-only audit the chat turns are,
/// and with `[update].enabled` off (the default) `check` fetches nothing and simply
/// reports the current version — zero outbound by construction (§11 red line).
async fn update_cmd(sub: UpdateCmd, cfg: &HarnessConfig) -> Result<()> {
    use harness_update::{HttpFetcher, Updater};

    let store = build_store(cfg).await?;
    let queue = store.update_store().ok_or_else(|| {
        CoreError::Config(
            "this storage backend keeps no update-manifest table; use the sqlite session store (§11)"
                .to_string(),
        )
    })?;
    let mgr = SessionManager::new(store);
    let session = mgr.create().await?;
    let current = env!("CARGO_PKG_VERSION");
    let updater = Updater::new(
        cfg.update.clone(),
        queue,
        std::sync::Arc::new(HttpFetcher::new()),
    );

    match sub {
        UpdateCmd::Check => {
            let report = updater
                .check(current)
                .await
                .map_err(|e| CoreError::Config(e.to_string()))?;
            let payload = report.payload.clone();
            session
                .append(EventPayload::UpdateCheck(payload.clone()))
                .await?;
            if !report.enabled {
                println!(
                    "self-update is off ([update].enabled=false); current {current}, nothing fetched"
                );
            } else if let Some(av) = payload.available_version.as_deref() {
                println!(
                    "update available on {}: {current} -> {av} (manifest {})",
                    payload.channel,
                    payload.manifest_id.as_deref().unwrap_or("?"),
                );
                println!("run `harness-cli update apply` to install it (§11)");
            } else {
                println!(
                    "up to date on channel {} (current {current})",
                    payload.channel
                );
            }
        }
        UpdateCmd::Apply { target } => {
            let target = match target {
                Some(p) => p,
                None => std::env::current_exe()
                    .map_err(|e| CoreError::Config(format!("resolve current exe: {e}")))?,
            };
            // §15.2: this is also the restart-resume entry point — a manifest parked by
            // an earlier `check` (even a prior process) is drained here, so a crash
            // between check and apply loses nothing.
            let report = updater
                .apply(&target)
                .await
                .map_err(|e| CoreError::Config(e.to_string()))?;
            if report.applied.is_empty() {
                println!("no pending core manifests to apply (run `update check` first)");
                return Ok(());
            }
            for p in &report.applied {
                session.append(EventPayload::UpdateApply(p.clone())).await?;
                println!(
                    "applied {} v{} onto {} (backup: {})",
                    p.target,
                    p.version,
                    target.display(),
                    p.backup_path.as_deref().unwrap_or("none"),
                );
            }
            println!("the swap takes effect on the next launch (§11)");
        }
        UpdateCmd::Status => {
            let rows = updater
                .status()
                .await
                .map_err(|e| CoreError::Config(e.to_string()))?;
            if rows.is_empty() {
                println!("no update manifests parked (current {current})");
                return Ok(());
            }
            println!(
                "{:<44} {:<7} {:<9} {:<7} {:<8} CREATED",
                "ID", "TARGET", "VERSION", "CHANNEL", "STATUS"
            );
            for r in &rows {
                println!(
                    "{:<44} {:<7} {:<9} {:<7} {:<8} {}",
                    r.manifest_id,
                    r.target,
                    r.version,
                    r.channel,
                    r.status.as_str(),
                    r.created_at,
                );
            }
        }
        UpdateCmd::Rollback { target } => {
            let target = match target {
                Some(p) => p,
                None => std::env::current_exe()
                    .map_err(|e| CoreError::Config(format!("resolve current exe: {e}")))?,
            };
            // §11 A4: restore the `.old` backup the last apply left behind; the newer
            // row stays `applied` in the queue, so a later `check` can offer it again.
            let payload = updater
                .rollback(&target)
                .await
                .map_err(|e| CoreError::Config(e.to_string()))?;
            session
                .append(EventPayload::UpdateRollback(payload.clone()))
                .await?;
            println!(
                "rolled back {} (undid manifest {}, displaced to {}); previous binary runs on next launch",
                target.display(),
                if payload.manifest_id.is_empty() {
                    "?"
                } else {
                    &payload.manifest_id
                },
                payload.backup_path.as_deref().unwrap_or("none"),
            );
        }
    }
    Ok(())
}

/// §11 / M7 B4: the local face of the `skill/*` RPCs. Where the RPC drives a running
/// server's live registry, this drives the same two sources the server seeds from at
/// start — the filesystem scan (authoritative on disk, re-read now) and the durable
/// plugin-skill table A2's hot-replace records into. A filesystem skill's `enabled`
/// flag lives in its `SKILL.md`, so only a plugin skill's toggle is persisted here.
async fn skill_cmd(sub: SkillCmd, cfg: &HarnessConfig) -> Result<()> {
    use harness_core::skill::{default_roots, discover_with_config, Skill, SkillSource};

    let scope = cfg
        .auth
        .parsed_default_scope()
        .map_err(|e| CoreError::Config(e.to_string()))?;
    let store = build_store(cfg).await?;
    let skill_store = store.skill_store();

    let report = discover_with_config(&cfg.skills, &cfg.workspace, &scope);
    let fs_skills = report.skills;
    let plugin_skills = match skill_store.as_ref() {
        Some(s) => s.list_all().await?,
        None => Vec::new(),
    };
    let find = |id: SkillId| -> Option<Skill> {
        fs_skills
            .iter()
            .chain(plugin_skills.iter())
            .find(|s| s.id == id)
            .cloned()
    };

    let toggle_to = match &sub {
        SkillCmd::Enable { .. } => Some(true),
        SkillCmd::Disable { .. } => Some(false),
        _ => None,
    };
    match sub {
        SkillCmd::List => {
            let rows: Vec<&Skill> = fs_skills.iter().chain(plugin_skills.iter()).collect();
            if rows.is_empty() {
                println!("no skills discovered (see `skill paths` for the scanned roots)");
            } else {
                println!(
                    "{:<44} {:<18} {:<11} {:<16} ENABLED",
                    "ID", "NAME", "SOURCE", "SCOPE"
                );
                for s in &rows {
                    println!(
                        "{:<44} {:<18} {:<11} {:<16} {}",
                        s.id,
                        s.name,
                        skill_source_kind(s),
                        s.scope.as_str(),
                        yes(s.enabled),
                    );
                }
            }
            for e in &report.errors {
                eprintln!("skill load error: {}", e.path.display());
            }
        }
        SkillCmd::Show { id } => {
            let sid = parse_skill_id(&id)?;
            let skill = find(sid).ok_or_else(|| {
                CoreError::Config(format!("no skill {id} is visible here (1014)"))
            })?;
            println!("id:      {skill_id}", skill_id = skill.id);
            println!("name:    {}", skill.name);
            println!("desc:    {}", skill.description);
            println!("source:  {}", skill_source_detail(&skill));
            println!("scope:   {}", skill.scope.as_str());
            println!("enabled: {}", skill.enabled);
            let tools = if skill.frontmatter.allowed_tools.is_empty() {
                "(any)".to_string()
            } else {
                skill.frontmatter.allowed_tools.join(", ")
            };
            println!("allowed_tools: {tools}");
            println!("--- body ---\n{}", skill.body);
        }
        SkillCmd::Enable { id } | SkillCmd::Disable { id } => {
            let enable = toggle_to.unwrap();
            let sid = parse_skill_id(&id)?;
            let skill = find(sid).ok_or_else(|| {
                CoreError::Config(format!("no skill {id} is visible here (1014)"))
            })?;
            match &skill.source {
                SkillSource::Plugin(_) => {
                    let s = skill_store.as_ref().ok_or_else(|| {
                        CoreError::Config("this backend keeps no skill table; use the sqlite store (§11)".into())
                    })?;
                    s.set_enabled(sid, enable).await?;
                    println!(
                        "skill {} -> {}",
                        skill.name,
                        if enable { "enabled" } else { "disabled" }
                    );
                }
                SkillSource::Filesystem(p) => println!(
                    "{} is a filesystem skill; its enabled flag lives in its SKILL.md frontmatter, not a store (path: {})",
                    skill.name,
                    p.display()
                ),
            }
        }
        SkillCmd::Install { plugin_ref } => {
            let pid = parse_plugin_id(&plugin_ref)?;
            let s = skill_store.as_ref().ok_or_else(|| {
                CoreError::Config(
                    "this backend keeps no skill table; use the sqlite store (§11)".into(),
                )
            })?;
            let rows = s.list_by_plugin(&pid).await?;
            if rows.is_empty() {
                println!("plugin {plugin_ref} ships no skills in the durable store (nothing to install) (1014)");
            } else {
                println!("plugin {plugin_ref} ships {} skill(s):", rows.len());
                for r in &rows {
                    println!(
                        "  {r_id} ({r_name}): {state}",
                        r_id = r.id,
                        r_name = r.name,
                        state = if r.enabled { "on" } else { "off" }
                    );
                }
                println!("the durable record is already here; a running server promotes it via `skill/install` (§11 B4)");
            }
        }
        SkillCmd::Uninstall { plugin_ref } => {
            let pid = parse_plugin_id(&plugin_ref)?;
            let s = skill_store.as_ref().ok_or_else(|| {
                CoreError::Config(
                    "this backend keeps no skill table; use the sqlite store (§11)".into(),
                )
            })?;
            let rows = s.list_by_plugin(&pid).await?;
            let n = rows.len();
            for r in rows {
                s.remove(r.id).await?;
            }
            println!("withdrew {n} skill(s) shipped by plugin {plugin_ref} from the durable store");
        }
        SkillCmd::Paths => {
            println!("[skills].enabled = {}", cfg.skills.enabled);
            for root in default_roots(&cfg.skills, &cfg.workspace) {
                let mark = if root.is_dir() { "" } else { "  (missing)" };
                println!("  {}{mark}", root.display());
            }
        }
    }
    Ok(())
}

fn parse_skill_id(raw: &str) -> Result<SkillId> {
    raw.parse::<SkillId>()
        .map_err(|e| CoreError::Config(format!("bad skill id: {e}")))
}

fn parse_plugin_id(raw: &str) -> Result<PluginId> {
    raw.parse::<PluginId>()
        .map_err(|e| CoreError::Config(format!("bad plugin id: {e}")))
}

fn skill_source_kind(skill: &harness_core::skill::Skill) -> &'static str {
    match &skill.source {
        harness_core::skill::SkillSource::Plugin(_) => "plugin",
        harness_core::skill::SkillSource::Filesystem(_) => "filesystem",
    }
}

fn skill_source_detail(skill: &harness_core::skill::Skill) -> String {
    match &skill.source {
        harness_core::skill::SkillSource::Plugin(p) => format!("plugin {p}"),
        harness_core::skill::SkillSource::Filesystem(path) => format!("{}", path.display()),
    }
}

fn yes(flag: bool) -> &'static str {
    if flag {
        "yes"
    } else {
        "no"
    }
}

/// The `next` vocabulary the §18 audit row carries, matching the RPC reply so one
/// event reads the same whether it was answered over the wire or on a terminal.
fn next_label_of(directive: &ReleaseDirective) -> &'static str {
    match directive.as_next() {
        harness_core::event::payload::CheckpointNext::Advance => "continue",
        harness_core::event::payload::CheckpointNext::Hold => "stop",
    }
}

/// §18: the CLI changes durable state too, so its gate and export actions land in
/// the same append-only chain the RPC path writes — with the OS user as the actor,
/// because a CLI run has no token to name anyone else.
///
/// Best effort on purpose: an unreachable audit store is reported on stderr and
/// never turns a completed action into a failed command.
async fn audit_cli(
    cfg: &HarnessConfig,
    store: &Arc<dyn SessionPersistence>,
    kind: &'static str,
    target: &str,
    payload: serde_json::Value,
) {
    let Some(sink) = store.audit_sink() else {
        tracing::debug!(kind, "storage backend has no audit channel; skipping");
        return;
    };
    let scope = match cfg.auth.parsed_default_scope() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("warn: audit row skipped: {e}");
            return;
        }
    };
    let entry = AuditEntry::new(scope, cli_actor(), kind)
        .target(target)
        .payload(payload);
    if let Err(e) = sink.record(&entry).await {
        eprintln!("warn: audit record lost: {e}");
    }
}

/// Who the CLI is, for the audit trail: `$USER`, falling back to a label that at
/// least says "a terminal" rather than inventing a person.
fn cli_actor() -> String {
    std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .map(|v| v.trim().to_string())
        .unwrap_or_else(|_| "cli".into())
}

fn emit_json<W: std::io::Write>(ev: &SessionEvent, w: &mut W) {
    if let Ok(bytes) = harness_core::encode_line(ev) {
        // strip the length + crc + trailing newline for a plain JSON line
        if bytes.len() > 9 {
            let json = &bytes[8..bytes.len() - 1];
            let _ = w.write_all(json);
            let _ = w.write_all(b"\n");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::CHAT_SYSTEM_PROMPT;

    /// The chat scaffold exists to break the two failure modes seen in a real
    /// run: dumping whole trees, and never stopping to synthesize. Lock those
    /// directives so the prompt cannot be gutted back to nothing.
    #[test]
    fn chat_system_prompt_carries_the_exploration_and_synthesis_brakes() {
        let lower = CHAT_SYSTEM_PROMPT.to_ascii_lowercase();
        assert!(
            lower.contains("stop exploring") && lower.contains("same turn"),
            "must force a stop-and-synthesize before the budget runs out: {CHAT_SYSTEM_PROMPT}"
        );
        assert!(
            lower.contains("fs.grep") && lower.contains("max_bytes"),
            "must steer toward targeted reads over tree dumps: {CHAT_SYSTEM_PROMPT}"
        );
        assert!(
            lower.contains(".git") && lower.contains("node_modules"),
            "must keep the agent out of vcs/runtime internals: {CHAT_SYSTEM_PROMPT}"
        );
        assert!(
            lower.contains("verify.run") && lower.contains("declare the work done"),
            "must nudge the agent to self-verify before delivering code changes: {CHAT_SYSTEM_PROMPT}"
        );
    }
}
