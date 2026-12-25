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

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand};

use harness_context::ContextWiring;
use harness_core::config::{HarnessConfig, LlmProviderKind, StorageBackend};
use harness_core::error::{CoreError, Result};
use harness_core::event::decode_line;
use harness_core::ids::{AgentId, SessionId};
use harness_core::llm::{ChatChunk, LlmAdapter};
use harness_core::loop_engine::{AgentLoop, TurnUpdate};
use harness_core::persist::SessionPersistence;
use harness_core::session::manager::SessionManager;
use harness_core::SessionEvent;
use harness_llm::{build_adapter, MockAdapter};
use harness_orchestration::{GoalTracker, Phase};
use harness_orchestration::{
    Orchestrator, PhaseKind, PhaseRunner, SubAgentCoordinator, WorkItem, Workflow, WorkflowSpec,
};
use harness_persist::{InMemoryPersistence, SqlitePersistence};
use harness_plugin::{static_plugin, PluginHost};
use harness_sandbox::Sandbox;
use harness_tools::{registry_for, RegistryInvoker};
use tokio_util::sync::CancellationToken;

mod print;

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
    // Warnings and above go to stderr, so `--json` stdout stays a clean event
    // stream. `RUST_LOG` overrides the default when a caller wants more.
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .init();
    let cli = Cli::parse();
    let cfg = load_config(&cli);

    // The registry follows the configuration: `bash` is only registered when the
    // operator enabled it (§5.2, §29).
    let registry = Arc::new(registry_for(&cfg));
    let result = run(cli, cfg, registry).await;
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

async fn run(
    cli: Cli,
    cfg: HarnessConfig,
    registry: Arc<harness_tools::ToolRegistry>,
) -> Result<(), CoreError> {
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
            let sid = match resume {
                Some(s) => s
                    .parse::<SessionId>()
                    .map_err(|e| CoreError::Config(format!("bad session id: {e}")))?,
                None => SessionId::new(),
            };
            // §12: one wiring object feeds the loop (estimator, budget, policy)
            // and the manager (spill resolver) so both read the same directory.
            let wiring = Arc::new(ContextWiring::for_config(&cfg));
            let mgr = SessionManager::new(build_store(&cfg).await?)
                .with_compaction_resolver(wiring.resolver());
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
            let prompt = input.join(" ");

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
            let loop_engine = wiring
                .apply_to(AgentLoop::new(adapter, invoker, &cfg.llm))
                .with_tool_concurrency(cfg.max_tool_concurrency())
                .with_retry(cfg.retry.clone());
            if cli.no_stream {
                // One-shot path: nothing is printed until the turn is over.
                let out = loop_engine
                    .run_turn(&session, &prompt)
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
                let mut handle = loop_engine.start_turn(&session, &prompt);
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
                let mgr = SessionManager::new(build_store(&cfg).await?);
                if mgr.get(sid).await?.is_none() {
                    return Err(CoreError::SessionNotFound(sid.to_string()));
                }
                let bytes = mgr.export_jsonl(sid).await?;
                // A frame is `[len][crc][json][nl]`, so the newline count is not
                // the frame count — decode the stream to learn what round-trips.
                let mut events = Vec::new();
                {
                    let mut reader = std::io::BufReader::new(std::io::Cursor::new(&bytes));
                    while let Some(ev) = decode_line(&mut reader).map_err(CoreError::Frame)? {
                        events.push(ev);
                    }
                }
                match out {
                    // The archived file is the frame stream itself, so it can be
                    // imported or repaired later without touching the store.
                    Some(path) => {
                        std::fs::write(&path, &bytes)?;
                        println!(
                            "wrote {} frame(s) ({} bytes, every frame decoded back) to {}",
                            events.len(),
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
                    }
                }
            }
            SessionCmd::Cancel { id } => {
                let sid = id
                    .parse::<SessionId>()
                    .map_err(|e| CoreError::Config(format!("bad session id: {e}")))?;
                let mgr = SessionManager::new(build_store(&cfg).await?);
                if mgr.cancel(sid).await? {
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
                let schemas = registry.schemas();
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
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// M4 orchestration + plugin assembly (§7 PR-7)
// ---------------------------------------------------------------------------

/// A mock-backed engine + in-store manager for driving orchestration commands
/// offline: sub-agent turns, team/task recording and workflow phases all run
/// against the real `AgentLoop` / `SessionManager`, just with a scripted reply.
async fn orchestration_stack(cfg: &HarnessConfig) -> Result<(Arc<AgentLoop>, Arc<SessionManager>)> {
    let wiring = Arc::new(ContextWiring::for_config(cfg));
    let mgr = Arc::new(
        SessionManager::new(build_store(cfg).await?).with_compaction_resolver(wiring.resolver()),
    );
    let adapter = Arc::new(MockAdapter::new(vec![vec![
        ChatChunk::TextDelta("(orchestration reply)".to_string()),
        ChatChunk::Done,
    ]])) as Arc<dyn LlmAdapter>;
    let registry = Arc::new(registry_for(cfg));
    let sandbox = build_sandbox(cfg).await;
    let invoker = Arc::new(RegistryInvoker::from_config(cfg, registry, Some(sandbox)));
    let engine = Arc::new(wiring.apply_to(AgentLoop::new(adapter, invoker, &cfg.llm)));
    Ok((engine, mgr))
}

fn plugin_cmd(sub: PluginCmd, cfg: &HarnessConfig) -> Result<()> {
    use harness_plugin::{validate, PluginManifest};
    match sub {
        PluginCmd::List => {
            let mut host = PluginHost::new();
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

/// The on-disk workflow spec (`[[phases]]` blocks) parsed via figment/TOML.
#[derive(serde::Deserialize)]
struct WfFile {
    phases: Vec<PhaseFile>,
}

#[derive(serde::Deserialize)]
struct PhaseFile {
    name: String,
    #[serde(default = "default_kind")]
    kind: String,
    #[serde(default)]
    units: Vec<String>,
    #[serde(default)]
    depends_on: Vec<String>,
}

fn default_kind() -> String {
    "pipeline".to_string()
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
    let WorkflowCmd::Run { spec } = sub;
    use figment::providers::Format;
    let file: WfFile = figment::Figment::from(figment::providers::Toml::file(&spec))
        .extract()
        .map_err(|e| CoreError::Config(format!("parse {}: {e}", spec.display())))?;
    let mut s = WorkflowSpec::new();
    for p in &file.phases {
        let kind = match p.kind.as_str() {
            "barrier" => PhaseKind::Barrier,
            _ => PhaseKind::Pipeline,
        };
        s.phase(Phase {
            name: p.name.clone(),
            kind,
            units: p.units.clone(),
        });
    }
    for p in &file.phases {
        for dep in &p.depends_on {
            s.edge(dep.clone(), p.name.clone());
        }
    }

    let (_engine, mgr) = orchestration_stack(cfg).await?;
    let session = mgr.create().await?;
    let wf = Workflow::new(harness_core::ids::WorkflowId::new(), s);
    let completed = wf
        .run(&session, Arc::new(EchoRunner))
        .await
        .map_err(|e| CoreError::Config(e.to_string()))?;
    println!("workflow completed phases: {completed:?}");
    for ev in session.read_all().await? {
        if let harness_core::EventPayload::WorkflowPhase(p) = &ev.payload {
            println!("  {} {} {:?}", ev.payload.kind(), p.phase, p.status);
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

fn yes(flag: bool) -> &'static str {
    if flag {
        "yes"
    } else {
        "no"
    }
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
