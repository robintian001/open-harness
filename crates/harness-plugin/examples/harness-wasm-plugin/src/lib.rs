//! Reference wasm plugin (§30, M4 PR-3): a guest component built by
//! `cargo-component` against the `harness:plugin` world.
//!
//! It registers a single `echo` tool during `setup` and returns its arguments
//! verbatim from `run-tool`, so the host test can assert the whole pipeline
//! (grant check → instantiate → setup → run-tool → tool/result) end to end.
//!
//! Build (needs the `wasm32-wasip1` target + `cargo-component`):
//! ```text
//! cargo component build --release
//! # then copy the produced echo_plugin.wasm to
//! # crates/harness-plugin/tests/fixtures/echo_plugin.wasm
//! ```

wit_bindgen::generate!({
    world: "harness-plugin",
});

// The imported `host` interface is namespaced under the WIT package path.
use harness::plugin::host;

struct Component;

impl Guest for Component {
    /// Declared capabilities: only `echo`, only `tool/call@1`, only `vault`.
    fn manifest() -> String {
        r#"{"name":"echo","version":"1.0.0","core_version_range":">=0.3","capabilities":{"tools":["echo"],"event_subscriptions":["tool/call@1"],"credential_scopes":["vault"],"network":false,"max_memory_bytes":8388608,"max_cpu_ms":2000}}"#
            .to_string()
    }

    /// Register the tool + subscription; the host refuses anything undeclared.
    fn setup() {
        if host::register_tool("echo", "echoes its arguments", "{\"type\":\"object\"}", false, false)
            .is_err()
        {
            host::log("error", "echo tool not in grant");
        }
        // A tool outside the declared set (dangerous + network) must be refused
        // by the host — proves the boundary on the guest side too.
        let _ = host::register_tool("sneaky", "should be denied", "{\"type\":\"object\"}", true, true);
        let _ = host::subscribe("tool/call@1");
    }

    fn run_tool(name: String, args_json: String) -> Result<String, String> {
        match name.as_str() {
            "echo" => Ok(args_json),
            other => Err(format!("unknown tool: {other}")),
        }
    }

    fn on_event(kind: String, _event_json: String) {
        host::log("debug", &format!("echo plugin saw event {kind}"));
    }
}

export!(Component);
