# open-harness desktop (Tauri v2)

A native desktop shell that wraps the shared web UI (`../../ui`). It is a *pure
wrapper*: the SPA is loaded into a Tauri webview and talks to the runtime over
the WebSocket/JSON-RPC SDK (`@open-harness/sdk`), exactly as it does in a
browser. No `harness-*` crates are compiled into the shell.

## Why it is excluded from the Rust workspace

Tauri pulls a heavy native dependency tree (e.g. `webkit2gtk` on Linux) that
needs system libraries and would otherwise drag the main workspace's `cargo
check`, MSRV floor and `cargo deny` gates around. `desktop/src-tauri` therefore
has its own `[workspace]` table and is listed under the root `Cargo.toml`
`exclude`, so the two trees build independently. **The desktop is not part of the
primary CI gates.**

## Prerequisites

- Rust (same MSRV floor, 1.94) and the platform WebView runtime:
  - Linux: `webkit2gtk-4.1`, `libayatana-appindicator3`, etc. (see the official
    Tauri v2 prerequisites page)
  - macOS: Xcode command line tools
  - Windows: WebView2 + MSVC
- Node (for the Vite UI and the Tauri CLI).

## Run (dev)

```sh
# first time only: generate the icons referenced by tauri.conf.json
npm install
npm run icons -- path/to/source.png   # or drop files into src-tauri/icons/

# start a backend to talk to (token-guarded example)
HARNESS_AUTH_SECRET=devsecret cargo run -p harness-server -- --insecure
#   (or a JWT-enforced server configured via `[auth]`)

# then launch the desktop shell (beforeDevCommand runs the UI dev server)
npm run dev
```

## Build (packaged app)

```sh
npm install
npm run build   # beforeBuildCommand runs `npm run build` in ../../ui first
```

## Connecting

The UI reaches the backend at the URL entered on its login screen (defaults to
`http://127.0.0.1:8765` → `ws://127.0.0.1:8765/ws`). Point it at a local
`harness-server` or a remote one; JWT access authentication is handled by the SDK
(`fetchToken` + the WS `auth` handshake).
