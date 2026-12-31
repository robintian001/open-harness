//! `harness-tools` — tool registry, execution pipeline, built-in tools.
//!
//! See `docs/harness-rust-architecture.md` §5, §23, §28.

use std::sync::Arc;

use harness_core::config::{GateConfig, HarnessConfig};

pub mod builtin;
pub mod diff;
pub mod gate;
pub mod invoker;
pub mod pipeline;
pub mod registry;
pub mod skill;
pub mod tool;
pub mod verify;

pub use builtin::{BashTool, FsGrepTool, FsListTool, FsReadTool, FsWriteTool};
pub use diff::{diff_snapshots, hunks_between, DiffLimits, Watch};
pub use gate::{
    parse_failures, tail, MissingGateRunner, ShellGateRunner, FAILURE_OUTPUT_TAIL, MAX_FAILURES,
};
pub use invoker::RegistryInvoker;
pub use pipeline::{
    run as run_pipeline, run_tool_with_session, Capability, Pipeline, PipelineError, PipelineStage,
    ToolRecord, ToolStatus,
};
pub use registry::{shared_registry, RegistryError, SharedRegistry, ToolName, ToolRegistry};
pub use skill::{register_skill_tools, SkillTool};
pub use tool::{Tool, ToolContext, ToolError, ToolOutput, ToolResult, ToolSchema};
pub use verify::VerifyTool;

// Re-export the harness-core ids that appear in tool-facing types.
pub use harness_core::ids::ToolCallId;

/// The tools that ship enabled: read, write, list and grep inside the workspace.
///
/// `bash` is deliberately absent — it needs both an opt-in and a sandbox
/// backend, so it arrives through [`ToolRegistry::register_bash`] or
/// [`registry_for`] when the configuration enables it (§5.2, §13).
///
/// The public entry point builds a protected registry (`protect_sensitive =
/// true`), so any caller that constructs tools directly still gets the §13
/// sensitive-path guard by default.
pub fn default_registry() -> ToolRegistry {
    registry_with_protection(true)
}

/// The built-in file tools, with the §13 sensitive-path guard on or off.
fn registry_with_protection(protect_sensitive: bool) -> ToolRegistry {
    let mut r = ToolRegistry::new();
    r.register(Arc::new(FsReadTool::with_sensitive_protection(
        protect_sensitive,
    )))
    .expect("fs.read registers cleanly");
    r.register(Arc::new(FsWriteTool::new()))
        .expect("fs.write registers cleanly");
    r.register(Arc::new(FsListTool::with_sensitive_protection(
        protect_sensitive,
    )))
    .expect("fs.list registers cleanly");
    r.register(Arc::new(FsGrepTool::new()))
        .expect("fs.grep registers cleanly");
    // §8.3 self-verification is a default surface tool. The bare constructors use
    // the stock `[gate]` defaults; `registry_for` passes the operator's real config.
    r.register(Arc::new(VerifyTool::new(GateConfig::default())))
        .expect("verify.run registers cleanly");
    r
}

/// A registry shaped by the configuration: the built-ins (honouring
/// `[security] protect_sensitive_paths`), plus `bash` when the operator enabled
/// it (§29), plus the always-registered `verify.run` self-verification tool.
pub fn registry_for(cfg: &HarnessConfig) -> ToolRegistry {
    let mut r = registry_with_protection(cfg.security.protect_sensitive_paths);
    if cfg.tool("bash").is_some_and(|t| t.enabled) {
        r.register_bash().expect("bash registers cleanly");
    }
    // §8.3 self-verification ships on the default surface (the base registry
    // already carries it with the stock gate). Rebind it to the operator's real
    // `[gate]` config so the agent verifies what this deployment's CI checks; it is
    // still `dangerous` + `needs_sandbox`, so capability/approval gates apply (§13).
    // An operator who turns it off by name drops it from the surface here.
    if cfg.tool("verify.run").map(|t| t.enabled).unwrap_or(true) {
        r.replace(Arc::new(VerifyTool::new(cfg.gate.clone())));
    } else {
        r.remove(&ToolName::new("verify.run"));
    }
    r
}

#[cfg(test)]
mod tests {
    use super::*;
    use harness_core::config::HarnessConfig;

    #[test]
    fn the_default_registry_ships_the_file_and_verify_tools_without_the_shell() {
        let names: Vec<String> = default_registry()
            .schemas()
            .into_iter()
            .map(|s| s.name.to_string())
            .collect();
        assert_eq!(
            names,
            vec!["fs.grep", "fs.list", "fs.read", "fs.write", "verify.run"]
        );
        // The only default tool that can execute anything is the gate runner, and
        // it is honest about needing the sandbox; the shell is never in default.
        for s in default_registry().schemas() {
            if s.dangerous {
                assert_eq!(s.name.as_str(), "verify.run");
                assert!(s.needs_sandbox, "a dangerous default must be sandboxed");
            }
        }
        assert!(default_registry().get(&ToolName::new("bash")).is_none());
    }

    #[test]
    fn verify_runs_by_default_and_drops_only_when_disabled_by_name() {
        let cfg = HarnessConfig::default();
        // On out of the box.
        assert!(registry_for(&cfg)
            .get(&ToolName::new("verify.run"))
            .is_some());
        // An operator turning it off by name removes it from the surface.
        let mut off = HarnessConfig::default();
        off.tools
            .iter_mut()
            .find(|t| t.name == "verify.run")
            .expect("verify.run is configured")
            .enabled = false;
        assert!(registry_for(&off)
            .get(&ToolName::new("verify.run"))
            .is_none());
    }

    #[test]
    fn bash_ships_enabled_and_drops_when_the_configuration_disables_it() {
        let mut cfg = HarnessConfig::default();
        // The shell is on by default now, so registry_for carries it — still fenced
        // as a dangerous, sandboxed tool (§13).
        assert!(cfg.tool("bash").is_some_and(|t| t.enabled));
        let registry = registry_for(&cfg);
        let schema = registry.get(&ToolName::new("bash")).unwrap().schema();
        assert!(schema.dangerous && schema.needs_sandbox);
        // An operator can still turn it back off; then it leaves the surface.
        cfg.tools
            .iter_mut()
            .find(|t| t.name == "bash")
            .expect("bash is configured")
            .enabled = false;
        assert!(registry_for(&cfg).get(&ToolName::new("bash")).is_none());
    }
}
