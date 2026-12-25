//! `harness-server` binary — starts the JSON-RPC-over-WebSocket listener.
//!
//! Decoupled from `harness-cli` (§5.5) so the L2 host ships on its own. Config
//! comes from the §21 layered load; a bearer token gates connections unless
//! `--insecure` opts into single-tenant dev mode.

use std::net::SocketAddr;
use std::process::ExitCode;

use clap::Parser;

use harness_core::config::HarnessConfig;
use harness_server::{bind, ServerBuilder};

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
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_ansi(false)
        .init();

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

    match bind(state, addr).await {
        Ok((local, _handle)) => {
            println!("harness-server listening on ws://{local}/ws");
            // Park until Ctrl-C; the accept loop runs on the spawned task.
            let _ = tokio::signal::ctrl_c().await;
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("error: failed to bind {addr}: {e}");
            ExitCode::FAILURE
        }
    }
}
