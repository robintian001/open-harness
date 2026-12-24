//! `harness-tools` — tool registry, execution pipeline, built-in tools.
//!
//! See `docs/harness-rust-architecture.md` §5, §23, §28.

pub mod builtin;
pub mod invoker;
pub mod pipeline;
pub mod registry;
pub mod tool;

pub use builtin::FsReadTool;
pub use invoker::RegistryInvoker;
pub use pipeline::{run as run_pipeline, PipelineError, ToolRecord, ToolStatus};
pub use registry::{RegistryError, ToolName, ToolRegistry};
pub use tool::{Tool, ToolContext, ToolError, ToolOutput, ToolResult, ToolSchema};

// Re-export the harness-core ids that appear in tool-facing types.
pub use harness_core::ids::ToolCallId;

/// Return a registry pre-populated with M1 built-ins.
pub fn default_registry() -> ToolRegistry {
    let mut r = ToolRegistry::new();
    r.register(std::sync::Arc::new(FsReadTool::new()))
        .expect("fs.read registers cleanly");
    r
}
