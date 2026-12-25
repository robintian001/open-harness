//! Desktop binary entry point. All application logic lives in the lib so the
//! same `run` is reachable from mobile targets too (Tauri v2 convention).
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

fn main() {
    harness_desktop_lib::run()
}
