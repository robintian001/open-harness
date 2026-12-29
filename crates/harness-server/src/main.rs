//! `harness-server` binary — starts the JSON-RPC-over-WebSocket listener.
//!
//! Decoupled from `harness-cli` (§5.5) so the L2 host ships on its own. Config
//! comes from the §21 layered load; a bearer token gates connections unless
//! `--insecure` opts into single-tenant dev mode.

use std::net::SocketAddr;
use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;

use harness_core::config::HarnessConfig;
use harness_server::{bind, ServerBuilder, ServerState};

#[derive(Parser)]
#[command(
    name = "harness-server",
    version,
    about = "open-harness L2 JSON-RPC/WebSocket server"
)]
struct Args {
    /// Address to bind (default 127.0.0.1).
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    /// Port to bind. `0` picks a free one and prints the resolved address.
    #[arg(long, default_value_t = 8765)]
    port: u16,
    /// Named profile to layer from `.harness/profiles/<name>.toml` (§21).
    #[arg(long)]
    profile: Option<String>,
    /// Ad-hoc dotted-key override, repeatable, e.g. `--set llm.model=gpt-4o`.
    #[arg(long = "set", value_name = "KEY=VALUE")]
    set: Vec<String>,
    /// Bearer token clients must present (§24.3). Omit with `--insecure`.
    #[arg(long)]
    token: Option<String>,
    /// Start without authentication (local development only).
    #[arg(long)]
    insecure: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    if args.token.is_none() && !args.insecure {
        eprintln!("error: refusing to start without a token; pass --token <t> or --insecure");
        return ExitCode::FAILURE;
    }

    let overrides: Vec<(String, String)> = args
        .set
        .iter()
        .filter_map(|s| {
            s.split_once('=')
                .map(|(k, v)| (k.to_string(), v.to_string()))
        })
        .collect();
    let cfg = HarnessConfig::load_layered(args.profile.as_deref(), &overrides);

    // §18: the subscriber comes from the telemetry pipeline, so `RUST_LOG` still
    // wins over `[telemetry].filter` and a stock server logs exactly as before.
    // Nothing is exported unless `[telemetry].otlp_endpoint` names a collector.
    let telemetry = match harness_telemetry::init_from_config(&cfg) {
        Ok(g) => Some(g),
        Err(e) => {
            eprintln!("error: bad [telemetry] configuration: {e}");
            return ExitCode::FAILURE;
        }
    };

    let addr: SocketAddr = match format!("{}:{}", args.host, args.port).parse() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("error: bad bind address: {e}");
            return ExitCode::FAILURE;
        }
    };

    let state = match ServerBuilder::new(cfg).token(args.token).build().await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("error: failed to build server state: {e}");
            return ExitCode::FAILURE;
        }
    };

    match bind(state.clone(), addr).await {
        Ok((local, serve_handle)) => {
            println!("harness-server listening on ws://{local}/ws");
            // §P0-2: park until Ctrl-C or SIGTERM, then drain gracefully rather than
            // cutting off in-flight turns, un-flushed audit and open tools.
            wait_for_shutdown().await;
            tracing::info!("shutdown signal received; draining gracefully");
            // Soft drain first: /readyz drops to 503 and session/send refuses, so an
            // orchestrator routes new work away while turns already running continue.
            state.start_draining();
            drain_inflight(&state).await;
            // Then close: the watch flips, so the accept loop stops taking
            // connections and every WS loop breaks after its turn finishes streaming.
            state.close_connections();
            // Give the accept-loop task a bounded moment to return; a turn that
            // outlived the grace window must not hang the process forever.
            let _ = tokio::time::timeout(Duration::from_secs(5), serve_handle).await;
            // Push whatever the last turns buffered before exiting (§18).
            if let Some(t) = telemetry {
                if let Err(e) = t.shutdown() {
                    eprintln!("warning: telemetry flush failed: {e}");
                }
            }
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("error: failed to bind {addr}: {e}");
            ExitCode::FAILURE
        }
    }
}

/// §P0-2: resolve on Ctrl-C or (unix) SIGTERM, whichever arrives first. systemd and
/// container runtimes stop with SIGTERM, so honouring it is what makes a rolling
/// restart drain instead of hard-kill.
async fn wait_for_shutdown() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = ctrl_c => {}
                    _ = term.recv() => {}
                }
            }
            // No SIGTERM handler (not under a unix signal-capable runtime): still
            // respond to Ctrl-C rather than never shutting down cleanly.
            Err(_) => {
                let _ = ctrl_c.await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = ctrl_c.await;
    }
}

/// §P0-2: wait for in-flight turns to reach zero, bounded by
/// `[server].shutdown_grace_secs`. A grace of 0 (or one already elapsed) stops the
/// wait immediately so an operator can trade drain completeness for shutdown speed.
async fn drain_inflight(state: &ServerState) {
    let grace = Duration::from_secs(state.config.server.shutdown_grace_secs);
    if grace.is_zero() {
        return;
    }
    let deadline = tokio::time::Instant::now() + grace;
    while state.active_turn_count() > 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let remaining = state.active_turn_count();
    if remaining > 0 {
        tracing::warn!(
            remaining,
            grace_secs = grace.as_secs(),
            "grace window elapsed with turns still running; closing anyway"
        );
    }
}
