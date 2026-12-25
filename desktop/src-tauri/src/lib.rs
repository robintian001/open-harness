//! The open-harness desktop shell.
//!
//! Deliberately a *pure native wrapper*: the UI is the same Vite SPA the browser
//! uses (loaded from `frontendDist`), and it reaches the runtime over the
//! WebSocket/JSON-RPC SDK against a locally started `harness-server` or a remote
//! URL. No harness crates are compiled in here — that keeps Tauri's native
//! dependency tree (and its system-library needs) entirely out of the main Rust
//! workspace gates (§7 PR-6). The one plugin, `opener`, lets the webview open
//! external links in the user's browser.

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_opener::init())
        .run(tauri::generate_context!())
        .expect("error while running open-harness desktop");
}
