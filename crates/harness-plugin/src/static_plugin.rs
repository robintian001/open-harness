//! Static (trait-object) plugin backend + the process-global registration
//! inventory the `register_plugin!` macro feeds (§5.3).
//!
//! A plugin compiled into the binary calls `register_plugin!(MyPlugin)` at
//! module scope. The macro expands to a `#[ctor]` initializer that pushes a
//! factory into a process-global list before `main`. The host later drains that
//! list with [`take_registered`] during assembly, so no consumer has to keep a
//! manual registry in sync.

use std::sync::{Arc, Mutex, OnceLock};

use crate::Plugin;

/// A zero-argument constructor for a static plugin. Kept as a plain `fn`
/// pointer (not `dyn`) so the inventory stays `Send`-friendly across ctor
/// ordering.
pub type PluginFactory = fn() -> Arc<dyn Plugin>;

fn inventory() -> &'static Mutex<Vec<PluginFactory>> {
    static INVENTORY: OnceLock<Mutex<Vec<PluginFactory>>> = OnceLock::new();
    INVENTORY.get_or_init(|| Mutex::new(Vec::new()))
}

/// Push a factory into the global inventory. Called by `register_plugin!`.
pub fn register_factory(factory: PluginFactory) {
    inventory()
        .lock()
        .expect("plugin inventory poisoned")
        .push(factory);
}

/// Drain every registered factory. Idempotent: the second call returns an empty
/// vector, so assembly can take ownership exactly once.
pub fn take_registered() -> Vec<PluginFactory> {
    std::mem::take(&mut *inventory().lock().expect("plugin inventory poisoned"))
}

/// Current count without draining (used by tests / `plugin list`).
pub fn registered_count() -> usize {
    inventory().lock().expect("plugin inventory poisoned").len()
}
