//! Plugin host errors (§5.3).

use thiserror::Error;

/// Everything that can go wrong while registering or running a plugin.
#[derive(Debug, Error)]
pub enum PluginError {
    /// The plugin's implementation reported a capability it never declared
    /// ("undeclared means denied", §30).
    #[error("undeclared capability: {0}")]
    Undeclared(String),
    /// A tool was invoked that the grant does not cover.
    #[error("tool not granted: {0}")]
    ToolDenied(String),
    /// An event subscription was outside the grant.
    #[error("event not granted: {0}")]
    EventDenied(String),
    /// A credential scope read was outside the grant (§13 red line).
    #[error("credential scope denied: {0}")]
    CredentialDenied(String),
    /// No plugin with that id is registered (§30 uninstall / replace, M7 A2).
    #[error("plugin not found: {0}")]
    NotFound(String),
    /// The manifest failed to parse or is internally inconsistent.
    #[error("manifest error: {0}")]
    Manifest(String),
    /// The wasm component failed to load or instantiate (PR-3).
    #[error("wasm load error: {0}")]
    Wasm(String),
    /// A guest trap / panic isolated by the host (§30 error isolation).
    #[error("plugin execution failed: {0}")]
    Execution(String),
    /// Anything else surfaced from the underlying store or bus.
    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, PluginError>;
