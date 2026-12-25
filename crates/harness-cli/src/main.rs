//! `harness-cli` — command-line entrypoint (§7).
//!
//! Subcommands:
//!   chat          start a session, run one turn against the configured LLM
//!   session list  list every session the store knows about
//!   session export print the raw JSONL bytes of one session
//!   tools list    dump every registered tool schema

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand};

use harness_context::ContextWiring;
use harness_core::config::{HarnessConfig, LlmProviderKind, StorageBackend};
use harness_core::error::{CoreError, Result};
use harness_core::event::decode_line;
use harness_core::ids::SessionId;
use harness_core::loop_engine::{AgentLoop, TurnUpdate};
use harness_core::persist::SessionPersistence;
use harness_core::session::manager::SessionManager;
use harness_core::SessionEvent;
use harness_llm::{build_adapter, MockAdapter};
use harness_persist::{InMemoryPersistence, SqlitePersistence};
use harness_sandbox::Sandbox;
use harness_tools::{registry_for, RegistryInvoker};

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
