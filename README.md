# SubAgents-Tab

**Русская версия: [README.ru.md](README.ru.md)**

SubAgents-Tab is a custom tab for Devin Desktop that streams live subagent activity into a dedicated side panel. It shows which subagents are running, which have completed, and which appear stalled without manually scanning sessions or repeatedly refreshing a list.

## The problem it solves

Devin can delegate work to multiple subagents in parallel, but the native interface does not provide a compact operational view of their lifecycle. When several agents are running, it is difficult to answer simple questions quickly:

- Which subagents are still active?
- Which ones finished, and what did they conclude?
- Which ones have been silent for too long?
- How can I reuse a subagent's final answer in the current chat?

SubAgents-Tab answers those questions in one persistent tab. It reads Devin's local session database read-only, detects changes as they happen, and pushes updates to the UI in near real time.

## Screenshot

![SubAgents-Tab showing live subagent activity: running agents on top, finished below](docs/screenshot.png)

![All-in view: every running subagent in its own live mini window, finished ones behind the bottom strip](docs/screenshot-allin.png)

## Features

- **Real-time streaming without polling.** The backend watches `sessions.db`, `sessions.db-wal`, and `sessions.db-shm` with filesystem notifications, debounces write bursts, and pushes only changed or removed agents through the DevinTabAPI daemon.
- **Clear lifecycle statuses.** Agents are grouped and counted as **active**, **completed**, or **stalled**. A non-final agent with no database activity for 20 minutes is marked stalled; a 60-second timer re-evaluates this even when no database write occurs.
- **Tab badge counter.** The tab strip badge shows the number of currently running subagents and clears itself when none are running.
- **Detailed execution view.** Selecting an agent opens its message chain, including user prompts, assistant messages, thinking blocks, tool calls, and tool results with collapsible long output.
- **All-in view mode.** A header button switches the list into a grid of mini windows: every running subagent gets its own window streaming its message chain live, two windows per row, each scrolling independently. Finished and stalled agents stay hidden behind a thin bottom strip that unfolds into the familiar card list inside the common scroll. Clicking a mini window header opens that agent's full view, and the back button returns to whichever mode you came from. The mode choice persists in `localStorage`.
- **Insert into chat.** A dedicated button copies the subagent's latest final assistant answer into the Devin chat composer without sending it.
- **Alt+S hotkey.** The tab registers an `Alt+S` shortcut intended to focus the Subagents tab. In current DevinTabAPI hosts, real tab activation may be host-dependent; the implementation falls back to focusing the tab container.
- **English/Russian UI toggle.** The flag button switches the interface language immediately and persists the choice in `localStorage`. English is the default.
- **Theme integration.** The UI follows the host light/dark theme when the SDK exposes it, with DOM and media-query fallbacks.
- **Self-healing daemon state.** If the daemon is not ready during client startup, the tab retries quietly in the background instead of requiring manual recovery.
- **Read-only data access.** The backend opens Devin's SQLite database in read-only mode and does not modify session data.

## Architecture

```text
Devin Desktop renderer                 DevinTabAPI daemon                    SubAgents-Tab backend
┌──────────────────────┐  WebSocket   ┌────────────────────────┐  NDJSON stdio  ┌──────────────────────────┐
│ SubAgents-Tab UI     │ ◄══════════► │ router + process       │ ◄════════════► │ JSON-RPC dispatcher      │
│ index.js             │  127.0.0.1   │ manager                │                │ sqlite watcher + scanner │
│ context.rpc          │  :8793       │ backend lifecycle      │                └────────────┬─────────────┘
└──────────────────────┘              └────────────────────────┘                             │
                                                                                             ▼
                                                                              %APPDATA%\devin\cli\sessions.db
                                                                              read-only SQLite + WAL files
```

Data flow:

1. The backend scans `subagent_heads` and reconstructs each agent's message chain from `message_nodes`.
2. A filesystem watcher observes the SQLite database and WAL files. After a 100 ms quiet window, the scanner re-reads only what is needed, diffs the new snapshot against the previous one, and emits a `subagents:update` notification.
3. The daemon routes backend notifications to subscribed frontends over `ws://127.0.0.1:8793`.
4. The frontend merges the diff into its local state and updates the list, badge, and detail view.
5. On-demand calls use JSON-RPC methods for the initial list and full detail chains.

## Installation

### Prerequisites

- Devin Desktop with a local session database at `%APPDATA%\devin\cli\sessions.db`.
- The DevinTabAPI platform installed and operational: <https://github.com/TheFirstyForever/DevinTabAPI>
- Rust stable. This repository includes `backend/rust-toolchain.toml`, which selects `stable-x86_64-pc-windows-gnu` on Windows.
- On Windows, a MinGW-w64 toolchain available on `PATH`. It is required to compile the bundled SQLite C library used by `rusqlite` and to link the GNU-target Rust binary.
- Git Bash or an equivalent shell if you use the copy commands below verbatim.

### 1. Build the backend

```bash
cd backend
cargo build --release
```

On Windows with MinGW-w64 installed outside the default `PATH`, add it first. Example for Git Bash:

```bash
export PATH="/c/mingw64/bin:$PATH"
cargo build --release
```

The expected output is:

```text
backend/target/release/subagents-tab.exe
```

### 2. Install the tab

Create the tab directory and copy the runtime files:

```bash
mkdir -p ~/.devin/tabs/subagents-tab
cp index.js devin-tab.json ~/.devin/tabs/subagents-tab/
cp backend/target/release/subagents-tab.exe ~/.devin/tabs/subagents-tab/
```

The installed layout must be:

```text
~/.devin/tabs/subagents-tab/
├── devin-tab.json
├── index.js
└── subagents-tab.exe
```

`devin-tab-api.d.ts` is development documentation for the SDK types and is not required at runtime.

### 3. Start or restart the platform

Start the DevinTabAPI daemon if it is not already running:

```bash
devin-tab-cli daemon
```

Then reload or restart Devin Desktop according to the DevinTabAPI platform instructions. The daemon discovers `devin-tab.json`, starts `subagents-tab.exe`, and exposes the tab backend through the local WebSocket router.

## Usage

1. Open the **Subagents** tab in Devin Desktop.
2. The list view shows active agents first, followed by completed agents. The header displays live counts by status.
3. Click an agent card to open its detailed execution chain.
4. Use the collapse controls to expand or hide long thinking blocks, tool arguments, and tool results.
5. Click **Insert into chat** on an agent card to copy that agent's latest final assistant answer into the chat composer. Review or edit it before sending; the button never sends the message automatically.
6. Click the flag button in the list header to switch between English and Russian. The selection persists across restarts.
7. Click the ▦ button next to the flag to switch between the list and the all-in view. In all-in mode every active agent is visible at once in its own mini window, each scrolling independently; finished and stalled agents unfold from the thin strip at the bottom. To pick up mode changes on an already open tab, just close and reopen it. Restarting the client is not needed.
8. Press `Alt+S` to use the registered focus shortcut when supported by the host.

If the panel reports that the daemon is unavailable, start `devin-tab-cli daemon`. The tab retries automatically every few seconds; the manual retry button is also available.

## Configuration

Runtime configuration is declared in `devin-tab.json`. The current manifest is:

```json
{
  "id": "subagents-tab",
  "title": "Subagents",
  "icon": "<svg …/>",
  "entry": "index.js",
  "backend": {
    "command": "./subagents-tab.exe",
    "args": []
  }
}
```

### `devin-tab.json` schema reference

| Field | Type | Required | Description |
|---|---|---:|---|
| `id` | string | yes | Unique tab identifier. Must match the plugin id registered by `index.js` and the directory name expected by the daemon. |
| `title` | string | yes | Human-readable title shown in the Devin Desktop tab strip. |
| `icon` | string | no | Inline SVG markup or a `data:` URL used for the tab strip icon. If omitted, the host may use a fallback glyph. |
| `entry` | string | yes | Frontend JavaScript entry point, resolved relative to the manifest directory. For this tab: `index.js`. |
| `backend` | object | no | Backend process declaration. If omitted, the daemon does not spawn a backend and RPC calls for the tab fail. |
| `backend.command` | string | yes when `backend` exists | Executable path resolved relative to the manifest directory. For this tab: `./subagents-tab.exe`. |
| `backend.args` | string[] | no | Command-line arguments passed to the backend process. This backend currently takes no arguments. |

Operational constants are compiled into the backend rather than exposed in the manifest:

| Constant | Value | Effect |
|---|---:|---|
| Database debounce quiet window | 100 ms | Coalesces bursts of SQLite writes into one rescan. |
| Status tick | 60 s | Re-evaluates time-dependent stalled statuses without database writes. |
| Stall threshold | 20 min | Marks a non-final agent as stalled after this much silence. |
| Chain walk limit for summaries | 400 nodes | Bounds work for list snapshots. |
| Chain walk limit for details | 2000 nodes | Bounds work for a full detail view. |

The interface language is stored in `localStorage` under `dta-subagents-lang` and can be `en` or `ru`. The chosen view mode is stored under `dta-subagents-viewmode` and can be `list` or `allin`.

## Protocol reference summary

SubAgents-Tab implements the backend side of the DevinTabAPI daemon protocol. The full transport contract (envelope routing, subscriptions, reconnect behavior, id namespacing, and error codes) is documented in the platform repository: <https://github.com/TheFirstyForever/DevinTabAPI>

Local transport facts:

- Frontend ↔ daemon: one JSON object per WebSocket text frame at `ws://127.0.0.1:8793`.
- Daemon ↔ backend: newline-delimited JSON-RPC over stdin/stdout.
- Backend stdout is reserved exclusively for protocol messages; diagnostics go to stderr.
- The backend exits promptly when stdin closes.

### Methods

| Method | Params | Result | Notes |
|---|---|---|---|
| `subagents.list` | `{ "sessionId"?: string }` | `{ "agents": AgentSummary[] }` | Without `sessionId`, returns agents across all sessions. Database errors produce an empty list rather than killing the backend. |
| `subagents.getDetails` | `{ "sessionId": string, "subagentId": string }` | `{ "messages": MessageNode[] }` | Returns the reconstructed chain oldest-first. Unknown ids or missing params return JSON-RPC error `-32602`. |
| `subagents.cancel` | `{ "sessionId": string, "subagentId": string }` | none | Currently unsupported; returns error `-32601` with an explicit message. |

### Push channel

| Channel | Payload | Meaning |
|---|---|---|
| `subagents:update` | `{ "changed": AgentSummary[], "removed": { "session_id": string, "agent_id": string }[] }` | Incremental snapshot diff. `changed` contains full replacement summaries; `removed` identifies agents that disappeared. |

### Core object shapes

`AgentSummary`:

| Field | Type | Description |
|---|---|---|
| `session_id` | string | Owning Devin session id. |
| `session_title` | string | Session title, or the session id when no title exists. |
| `agent_id` | string | Stable subagent identifier within the session. |
| `head` | number/string/null | Current head node id as stored in SQLite. |
| `updated_at` | number/null | Last update timestamp from SQLite; milliseconds are normalized by the status logic. |
| `n_messages` | number | Number of reconstructed chain nodes, bounded by the summary walk limit. |
| `first_prompt` | string | First non-empty user prompt, truncated to 140 characters. |
| `status` | string | `running`, `done`, or `stalled`. The UI labels these as active, completed, and stalled. |

`MessageNode` entries contain `node`, `parent`, `role`, `content`, `thinking`, `tool_calls`, `tool_call_id`, `tool_success`, `tool_kind`, and `ts`, preserving the local extractor's data shape.

## Development

### Repository layout

```text
.
├── index.js                 # Frontend plugin entry point
├── devin-tab.json           # Tab manifest consumed by the daemon
├── devin-tab-api.d.ts       # Ambient TypeScript declarations for the SDK
├── backend/
│   ├── Cargo.toml           # Rust crate definition
│   ├── Cargo.lock           # Locked dependency versions
│   ├── rust-toolchain.toml  # Windows GNU toolchain selection
│   ├── src/
│   │   ├── main.rs          # Process bootstrap and protocol task wiring
│   │   ├── rpc.rs           # NDJSON JSON-RPC stdin/stdout implementation
│   │   ├── db.rs            # Read-only SQLite extraction and status logic
│   │   └── watcher.rs       # Filesystem watcher, scanner, cache, and diffs
│   └── tests/
│       └── rpc_smoke.py     # End-to-end backend protocol smoke test
├── README.md
├── README.ru.md
├── LICENSE
└── .gitignore
```

### Backend tests

Run Rust unit tests:

```bash
cd backend
cargo test
```

Build the release binary and run the protocol smoke test:

```bash
cd backend
cargo build --release
py tests/rpc_smoke.py target/release/subagents-tab.exe
```

The smoke test verifies the ready handshake, list filtering, detail-chain shape, error codes, malformed-input tolerance, stdout purity, and prompt shutdown when stdin closes.

### Extractor parity

`backend/src/db.rs` is intentionally a line-level Rust port of the Python extractor used during development: same tables, SQL, chain-walking behavior, status rules, and output field names. In the development workspace, parity fixtures were compared at 90/90 and 92/92 rows with zero differences. Preserve that parity when changing extraction logic: update both implementations or document an intentional protocol evolution.

### Frontend constraints

- The client enforces Trusted Types. Do not use `innerHTML`, `outerHTML`, or `DOMParser`; build UI with `createElement` and `textContent`.
- SDK modules may be absent or injected lazily. Feature-check every `context.*` capability before use.
- The frontend must not poll the daemon. Use the initial invoke plus `subagents:update` subscription; the only periodic frontend work is cosmetic re-rendering of relative timestamps.
- Code comments and API documentation are English-only.

## Contributing

Issues and pull requests are welcome. Please keep changes focused, preserve protocol compatibility unless a versioned change is intentional, and include test coverage for backend behavior.

Before submitting a pull request:

1. Run `cargo test` in `backend/`.
2. Build with `cargo build --release`.
3. Run `py backend/tests/rpc_smoke.py backend/target/release/subagents-tab.exe` from the repository root, or the equivalent command from `backend/`.
4. Verify that no `target/` artifacts, logs, or local machine paths are committed.
5. Keep documentation in sync in both `README.md` and `README.ru.md`.

## License

SubAgents-Tab is free software licensed under the GNU General Public License, either version 3 of the License or, at your option, any later version.

Copyright (C) 2025 TheFirstyForever

See [LICENSE](LICENSE) for the full license text.
