//! Wasm component backend tests (§30, M4 PR-3).
//!
//! These only run under `--features wasm`. The reference guest is built by the
//! `wasm-plugin` CI job (or `cargo test -p harness-plugin --features wasm
//! --ignored rebuild_fixture`) into `tests/fixtures/echo_plugin.wasm`; when that
//! artifact is absent (e.g. a machine without the wasm toolchain) the live tests
//! skip rather than fail, so the default workspace suite stays green.

#![cfg(feature = "wasm")]

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use harness_core::config::CapabilityDecl;
use harness_core::ids::{PluginId, ScopeId};
use harness_plugin::validate;
use harness_plugin::wasm::WasmPlugin;
use harness_tools::{ToolContext, ToolName, ToolRegistry};
use serde_json::json;

fn fixture_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("echo_plugin.wasm")
}

/// A grant covering exactly what the echo guest declares.
fn echo_grant() -> Arc<harness_plugin::CapabilityGrant> {
    let declared = CapabilityDecl {
        tools: vec!["echo".into()],
        event_subscriptions: vec!["tool/call@1".into()],
        credential_scopes: vec!["vault".into()],
        network: false,
        max_memory_bytes: Some(16 * 1024 * 1024),
        max_cpu_ms: Some(5000),
    };
    Arc::new(validate(PluginId::new(), &declared, &declared).expect("grant should mint"))
}

/// Load the fixture, or `None` (with a printed notice) if it was never built.
fn maybe_load() -> Option<Arc<WasmPlugin>> {
    let path = fixture_path();
    let bytes = match std::fs::read(&path) {
        Ok(b) => b,
        Err(_) => {
            eprintln!(
                "SKIP wasm test: {} not present. Build it with \
                 `cargo test -p harness-plugin --features wasm --ignored rebuild_fixture`.",
                path.display()
            );
            return None;
        }
    };
    let wasm = WasmPlugin::load(&bytes, echo_grant(), None, ScopeId::default_local())
        .expect("component should load + run setup");
    Some(Arc::new(wasm))
}

#[tokio::test]
async fn setup_registers_only_declared_tools() {
    let Some(wasm) = maybe_load() else { return };
    let tools = wasm.declared_tools();
    assert!(
        tools.contains(&"echo".to_string()),
        "echo must register: {tools:?}"
    );
    // The guest tried to register `sneaky` (dangerous + network) — the host must
    // have refused it at the boundary.
    assert!(
        !tools.contains(&"sneaky".to_string()),
        "undeclared tool leaked past the grant: {tools:?}"
    );
    assert_eq!(wasm.subscriptions(), vec!["tool/call@1".to_string()]);
}

#[tokio::test]
async fn echo_runs_through_the_tool_pipeline() {
    let Some(wasm) = maybe_load() else { return };
    let mut registry = ToolRegistry::new();
    for t in wasm.tools() {
        registry.register(t).unwrap();
    }
    let tool = registry
        .get(&ToolName::new("echo"))
        .expect("echo installed");
    let ctx = ToolContext::new(Path::new("."));
    let out = tool.run(&ctx, json!({"msg": "hi"})).await.unwrap();
    assert!(
        out.as_str().contains("hi"),
        "echo output: {:?}",
        out.as_str()
    );
}

#[tokio::test]
async fn unknown_tool_errors_without_crashing_host() {
    let Some(wasm) = maybe_load() else { return };
    // Calling a tool the guest never registered must surface as an error, not a
    // host panic (§30 error isolation).
    let err = tokio::task::spawn_blocking(move || wasm.call_tool("nope", "{}"))
        .await
        .unwrap();
    assert!(err.is_err(), "unknown tool must fail");
}

/// Rebuild the fixture. Needs `cargo-component` + the `wasm32-unknown-unknown`
/// target (a WASI-free guest keeps the host linker minimal — no `wasi:*` imports
/// to satisfy), so it is `#[ignore]`d by default and runs only in the dedicated
/// CI job.
#[test]
#[ignore = "requires cargo-component + wasm32-unknown-unknown toolchain"]
fn rebuild_fixture() {
    let guest_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("examples")
        .join("harness-wasm-plugin");
    let status = Command::new("cargo")
        .args([
            "component",
            "build",
            "--release",
            "--target",
            "wasm32-unknown-unknown",
        ])
        .current_dir(&guest_dir)
        .status()
        .expect("cargo-component must be installed to rebuild the fixture");
    assert!(status.success(), "cargo component build failed");

    // cargo honours CARGO_TARGET_DIR; fall back to the in-tree target dir.
    let target_root = std::env::var("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| guest_dir.join("target"));
    let built = target_root
        .join("wasm32-unknown-unknown")
        .join("release")
        .join("echo_plugin.wasm");
    assert!(built.exists(), "expected component at {}", built.display());
    std::fs::create_dir_all(fixture_path().parent().unwrap()).unwrap();
    std::fs::copy(&built, fixture_path()).expect("copy fixture");
}
