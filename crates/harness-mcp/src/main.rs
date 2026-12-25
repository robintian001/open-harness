//! `harness-mcp` binary — starts the Model Context Protocol HTTP/SSE server.
//!
//! It assembles the same L2 runtime as `harness-server` (a [`ServerState`]) and
//! exposes the tool surface over MCP instead of WebSocket. Config comes from the
//! §21 layered load; `[auth]` governs whether a bearer JWT is required, exactly
//! as on the WebSocket path (§24.3, §16).

use std::net::SocketAddr;
use std::process::ExitCode;

use clap::Parser;

use harness_core::config::HarnessConfig;
use harness_mcp::bind;
use harness_server::ServerBuilder;

#[derive(Parser)]
#[command(
    name = "harness-mcp",
    version,
    about = "open-harness Model Context Protocol (HTTP/SSE) server"
)]
struct Args {
    /// Address to bind (default 127.0.0.1).
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    /// Port to bind. `0` picks a free one and prints the resolved address.
    #[arg(long, default_value_t = 8766)]
    port: u16,
    /// Named profile to layer from `.harness/profiles/<name>.toml` (§21).
    #[arg(long)]
    profile: Option<String>,
    /// Ad-hoc dotted-key override, repeatable, e.g. `--set auth.enforce=true`.
    #[arg(long = "set", value_name = "KEY=VALUE")]
    set: Vec<String>,
    /// Bearer token gating the /auth/token mint route (bootstrap secret). JWT
    /// verification itself is driven by `[auth]`; this only guards token issue.
    #[arg(long)]
    token: Option<String>,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    let overrides: Vec<(String, String)> = args
        .set
        .iter()
        .filter_map(|s| {
            s.split_once('=')
                .map(|(k, v)| (k.to_string(), v.to_string()))
        })
        .collect();
    let cfg = HarnessConfig::load_layered(args.profile.as_deref(), &overrides);

    // §18: the subscriber and (when `[telemetry].enabled`) the OTel pipeline come
    // from harness-telemetry, so the MCP front door traces with the same vocabulary
    // as the WebSocket server. With the defaults this is a plain log subscriber and
    // no exporter is built.
    let telemetry = match harness_telemetry::init_from_config(&cfg) {
        Ok(g) => Some(g),
        Err(e) => {
            eprintln!("error: telemetry init failed: {e}");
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

    match bind(state, addr).await {
        Ok((local, _handle)) => {
            println!("harness-mcp listening on http://{local}/mcp (SSE at /sse)");
            let _ = tokio::signal::ctrl_c().await;
            if let Some(t) = telemetry {
                let _ = t.shutdown();
            }
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("error: failed to bind {addr}: {e}");
            ExitCode::FAILURE
        }
    }
}
