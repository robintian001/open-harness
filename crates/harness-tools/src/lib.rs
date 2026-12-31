//! `harness-tools` — tool registry, execution pipeline, built-in tools.
//!
//! See `docs/harness-rust-architecture.md` §5, §23, §28.

use std::sync::Arc;

use harness_core::config::HarnessConfig;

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
    r
}

/// A registry shaped by the configuration: the built-ins (honouring
/// `[security] protect_sensitive_paths`), plus `bash` when the operator enabled
/// it (§29).
pub fn registry_for(cfg: &HarnessConfig) -> ToolRegistry {
    let mut r = registry_with_protection(cfg.security.protect_sensitive_paths);
    if cfg.tool("bash").is_some_and(|t| t.enabled) {
        r.register_bash().expect("bash registers cleanly");
    }
    // §8.3 self-verification: expose the existing gate runner on the tool surface,
    // only when the operator opts in (like bash — it runs build/test commands).
    if cfg.tool("verify.run").is_some_and(|t| t.enabled) {
        r.register(Arc::new(VerifyTool::new(cfg.gate.clone())))
            .expect("verify.run registers cleanly");
    }
    r
}

#[cfg(test)]
mod tests {
    use super::*;
    use harness_core::config::HarnessConfig;

    #[test]
    fn the_default_registry_ships_the_file_tools_without_the_shell() {
        let names: Vec<String> = default_registry()
            .schemas()
            .into_iter()
            .map(|s| s.name.to_string())
            .collect();
        assert_eq!(names, vec!["fs.grep", "fs.list", "fs.read", "fs.write"]);
        // Nothing enabled by default can execute a command.
        assert!(default_registry()
            .schemas()
            .iter()
            .all(|s| !s.dangerous && !s.needs_sandbox));
    }

    #[test]
    fn bash_appears_only_when_the_configuration_enables_it() {
        let mut cfg = HarnessConfig::default();
        // Registered as a capability entry, but off: the registry stays clean.
        assert!(cfg.tool("bash").is_some_and(|t| !t.enabled));
        assert!(registry_for(&cfg).get(&ToolName::new("bash")).is_none());
        cfg.tools
            .iter_mut()
            .find(|t| t.name == "bash")
            .expect("bash is configured")
            .enabled = true;
        let registry = registry_for(&cfg);
        let schema = registry.get(&ToolName::new("bash")).unwrap().schema();
        assert!(schema.dangerous && schema.needs_sandbox);
    }
}
