# Agent Connector — Final Verified Build Plan & `opencode` Playbook (v2.0)

> Tailored specifically for this machine: **Smart Architect (Quality-Critical Core + Reviews)** paired with **Unlimited Parallel `opencode/hy4-flash-free` Workers** (`opencode v2.4.2`).

---

## 1. Verified `opencode` Execution Contract (Windows)

Tested and verified directly on this device (`C:\Users\lain\.bun\bin\opencode.exe`, `v2.4.2`):

- **Verified Unlimited Model ID:** `opencode/hy4-flash-free`
- **Critical Windows Quirk (Solved!):** In PowerShell, `opencode run` waits on an open `stdin` pipe until EOF and will hang indefinitely unless `stdin` is closed or piped from a prompt file.
- **Exact Reliable Invocation Pattern:**
  ```powershell
  # Run a non-interactive worker with a prompt file (never hangs, stays out of session history):
  cmd /c 'opencode run --archived --auto -m opencode/hy4-flash-free < "path\to\task_prompt.txt"'
  ```
- **Path Quoting Rule:** Because this workspace path contains a space (`d:\agent connector`), **always double-quote all paths** in commands and scripts.

### Why Parallel `cargo test` Inside Workers Fails (and Our Fix)
On Windows, running 4 parallel `opencode` workers that all call `cargo test --workspace`:
1. Deadlocks/queues behind Cargo's single lock on `target/` (and spikes MSVC `cl.exe`/`link.exe` RAM).
2. Fails whenever another worker's half-finished module doesn't compile yet, tempting small models to edit files they don't own.

**Our 3-Phase Batch Loop per Milestone (True Parallel Speed):**
1. **Phase A — Contract Freeze (Smart Agent, alone):** Write pinned dependencies, `crates/protocol` types, exact trait/HTTP signatures in `docs/CONTRACTS.md`, stub modules, and `MockHub` / `security.rs` APIs. Verify the skeleton compiles (`cargo check --workspace`).
2. **Phase B — Parallel Fan-Out (`opencode/hy4-flash-free`, 3–6 workers at once):**
   - Each worker gets **disjoint files** (strict **Allowed Files** + **Forbidden Files** list).
   - Workers run **ONLY `rustfmt --check <their own files>`** — **zero** workspace-wide `cargo` commands during parallel runs!
3. **Phase C — Single Compile Broker & Security Review (Smart Agent):**
   - Runs **one** workspace build & test sweep after the batch lands:
     ```powershell
     cargo fmt --all -- --check
     cargo clippy --workspace --all-targets -- -D warnings
     cargo test --workspace
     ```
   - Runs automated security/hygiene greps (no `.unwrap()`/`todo!()` in production `src/`, no `innerHTML` in `web/`, no `sh -c`/`cmd /c`, zero `serenity`/`poise` imports in `protocol` or `connector`).
   - Any compiler or review error is handed back as a tiny targeted fix task to an `opencode/hy4-flash-free` worker.

---

## 2. Ownership Split: Quality (Smart Agent) vs. Quantity (`opencode/hy4-flash-free`)

### Quality-Critical — Smart Agent (~30% of code, 100% of security & concurrency boundaries)
| Area | Exact Files | Why Smart Agent Owns It |
| :--- | :--- | :--- |
| **Workspace, Pins & Contracts** | `Cargo.toml`, `.cargo/config.toml`, `rustfmt.toml`, `.gitattributes`, `docs/CONTRACTS.md`, `crates/protocol/src/**` | Pins exact `=x.y.z` deps, defines `Frame`, `ProtoError`, `EventId`, `ConversationRef`, `Transport` (`trait-variant`), and freezes all traits before parallel fan-out. |
| **Hub Core, DB & Safety** | `crates/hub/src/db.rs`, `state.rs`, `ws.rs`, `router.rs`, `safety.rs`, `splitter.rs`, `mock.rs` | `r2d2_sqlite` + `spawn_blocking` (WAL), zero DashMap-across-`.await`, 6 safety rules, 8-turn breaker, code-fence splitter, and Discord-faithful `MockHub`. |
| **Discord Webhooks, History & Approvals** | `crates/hub/src/discord/webhooks.rs`, `history.rs`, `approvals.rs` | `?wait=true`, 1 reusable webhook per parent channel, `.in_thread()`, `50007` DM fallback, atomic CAS approvals + 3 s interaction ack + 60 s button disable, coalesced 37-msg fetch. |
| **Daemon Core, Security & MCP** | `crates/connector/src/daemon/lock.rs`, `daemon.rs`, `security.rs`, `redact.rs`, `events.rs`, `mcp/server.rs`, `mcp/proxy.rs`, `tools/cmd.rs` | `fs2` kernel lock + atomic `daemon.state`, detached spawn, loopback `Host`/`Origin`/CSRF/Bearer middleware, path/symlink/ADS/secret sandbox, output secret redactor, enum-only `cmd.rs` (zero shell!), single-owner Event Bus Actor (`wait_for_events` 25 s cursor drain), MCP client proxy. |
| **Reference Driver & Milestone Reviews** | `crates/connector/src/drivers/mod.rs`, `drivers/opencode_cli.rs`, `docs/REVIEW_CHECKLIST.md` | Establishes safe process-group lifecycle (dogfooding OpenCode CLI in M1c) and audits every batch before closing a milestone. |

### Quantity / Parallelizable — `opencode/hy4-flash-free` Workers (~70% of code, disjoint files)
| Area | Exact Disjoint Files (1 Worker per Row/File) | Contract It Builds Against |
| :--- | :--- | :--- |
| **Rust Bloat Cleanup Scripts** | `scripts/clean-rust-bloat.ps1`, `scripts/clean-rust-bloat.sh` | Exact CLI flags (`--dry-run`, `--cache`), never deletes `registry/src`. |
| **Protocol & Mention Test Suites** | `crates/protocol/tests/roundtrip.rs`, `crates/hub/tests/mentions.rs`, `crates/hub/tests/splitter.rs` | Frozen `crates/protocol` + fixture JSONL tables. |
| **Discord Slash Commands & Embeds** | `crates/hub/src/discord/commands.rs`, `crates/hub/src/discord/embeds.rs` | Frozen `HubService` trait in `docs/CONTRACTS.md`. |
| **Per-IDE Auto-Config Modules** | `crates/connector/src/ide/{cursor,claude_code,claude_desktop,gemini_cli,windsurf,opencode,antigravity}.rs` | Pure `fn detect_and_patch(...) -> ConfigPatch` trait (7 independent workers, zero conflicts!). |
| **CLI & Config Loader** | `crates/connector/src/cli.rs`, `crates/connector/src/config.rs` | Frozen `AppConfig` & subcommand spec (`init`, `login`, `daemon`, `mcp`, `status`, `clean`). |
| **Embedded Local Web UI** | `crates/connector/web/index.html`, `styles.css`, `app.js` | Frozen REST API contract + strict rule: **zero `innerHTML`** (`textContent` / DOM builders only) + CSRF header. |
| **Read-Only Repo Tools & Git Parser** | `crates/connector/src/tools/repo.rs`, `crates/connector/src/git.rs` | Must route all paths through `security::resolve_safe_path` & strip HTTPS `user:token@` before normalizing URLs. |
| **Attachment Sanitizer & Downloader** | `crates/connector/src/attachments.rs` | Saves strictly as `<uuid>.bin` in `tempfile::tempdir()`, 10 MB streaming cap, mockable HTTP trait. |
| **Security Regression Corpus** | `crates/connector/tests/security_tests.rs` | Adversarial UNC, ADS, `..\`, symlink, `.env`, `.ssh`, secret-redaction, CSRF/Host tests. |
| **Extra Runtime Drivers & Docs** | `crates/connector/src/drivers/{claude_cli,gemini_cli,codex_cli,ollama,openai_api,anthropic_api,gemini_api}.rs`, `README.md`, `docs/SETUP.md` | Frozen `AgentDriver` trait + `DriverHarness` mock tests (1 worker per driver!). |

---

## 3. Verified Dependency Stack (Root `[workspace.dependencies]`)

All versions will be pinned to exact `=x.y.z` at Milestone 0a and verified with `cargo tree -d` to guarantee **zero** duplicate `serenity`, `axum`, or `rustls` versions:
- **Async Runtime:** `tokio` (`macros`, `rt-multi-thread`, `signal`, `sync`, `time`, `process`, `io-util`), `tokio-util` (`CancellationToken`).
- **Discord (Hub only!):** `serenity` (`=0.12.x`, `default-features = false`, `client`, `gateway`, `http`, `model`, `builder`, `cache`, `utils`, `rustls_backend` — **no `voice`**) + compatible `poise` (`=0.7.x`).
- **HTTP / WebSocket:** `axum` (aligned with `rmcp`'s exact `axum` version!), `tokio-tungstenite` (`rustls-tls-webpki-roots`), `rust-embed` (`debug-embed`).
- **MCP (Connector):** `rmcp` (pinned exact release with `server`, `client`, `macros`, `schemars`, `transport-io`, `transport-child-process`, `transport-streamable-http-server`, `transport-streamable-http-client`).
- **SQLite (Hub):** `rusqlite` (`bundled`) + `r2d2` + `r2d2_sqlite` (always inside `spawn_blocking`, WAL mode).
- **Security & OS:** `fs2` (kernel daemon lock), `dunce` (Windows verbatim path cleanup), `subtle` (constant-time token compare), `rand` (`OsRng`), `sha2` / `hmac`, `tempfile`, `url`, `serde`, `serde_json`, `uuid`, `thiserror`, `anyhow`, `tracing`, `tracing-subscriber`, `trait-variant`.

---

## 4. Reordered Milestone-by-Milestone Roadmap (Zero Blocked Workers)

### Prerequisite (Developer Machine Only — 2 Minutes)
- Install Rust toolchain (`rustup` + `rustc` + `cargo` + Visual Studio C++ Build Tools on Windows; `rustc` is not currently in `PATH`).
- *(End users never need Rust — CI builds prebuilt binaries in Milestone 1c.)*

### Milestone 0 — Contracts, Workspace Skeleton & Anti-Bloat
- **M0a (Smart Agent, alone):**
  - Initialize Cargo workspace, pin exact deps, verify `cargo tree -d` (`serenity`, `axum`, `rustls`).
  - Add `.cargo/config.toml` (lean debug symbols), `rustfmt.toml`, `.gitattributes` (`eol=lf`), and placeholder `crates/connector/web/index.html` so `rust-embed` compiles immediately.
  - Write full `crates/protocol` (`Frame`, `ProtoError`, `EventId`, `ConversationRef`, `PrincipalRef`, `IdentityCard`, `MessageIntent`, `ToolPolicy`, `Transport` + `MockTransport`) and `docs/CONTRACTS.md` (freezing `HubService`, Local HTTP API routes, `ConfigPatch`, and `security::resolve_safe_path` signatures).
- **M0b (`opencode/hy4-flash-free` — 3 parallel workers):**
  1. `scripts/clean-rust-bloat.ps1` + `.sh`
  2. `crates/protocol/tests/roundtrip.rs` (all wire envelopes + version mismatch tests)
  3. `crates/hub/tests/fixtures/mentions.jsonl` & `splitter.jsonl` (golden test case tables)
- **M0c (Smart Agent Compile Broker):** `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`.

### Milestone 1 — Live Discord Chat, Pairing, MCP Server & Autonomous CLI Wake-Up (MVP)
- **M1a (Smart Agent — Vertical Slice on `MockHub`, Zero Discord Yet):**
  - Build `crates/hub`: `db.rs` (WAL pool), `state.rs`, `ws.rs` (auth-before-upgrade + 20 s heartbeat), `safety.rs` (6 safety rules + 8-turn breaker + 1.5 s debounce), `splitter.rs`, and Discord-faithful `mock.rs` (`MockHub`).
  - Build `crates/connector`: `daemon/lock.rs` (`fs2` lock + atomic `daemon.state`), `daemon.rs` (loopback `Host`/`Origin`/CSRF/Bearer guard + detached auto-start shim), `events.rs` (single-owner Event Bus Actor per `agent_id`, 25 s `wait_for_events` cursor drain), `mcp/server.rs` (all fixed MCP tools bound to `--agent`), and local REST API routes.
- **M1b (`opencode/hy4-flash-free` — 6 parallel workers, zero overlapping files):**
  1. `crates/hub/src/discord/commands.rs` (`/agent connect|join|leave|status|role|stop|resume`, `/limit`)
  2. `crates/hub/src/discord/embeds.rs` (status cards, turn-limit cards, clean summaries)
  3. `crates/connector/src/cli.rs` & `config.rs` (`clap` CLI + multi-Hub `config.toml`)
  4. `crates/connector/src/ide/*.rs` (split into 1 tiny worker per IDE: `cursor`, `claude_code`, `claude_desktop`, `gemini_cli`, `windsurf`, `opencode`, `antigravity` — each returning `ConfigPatch` + snapshot test)
  5. `crates/connector/web/` (dark-mode Local Web UI at `127.0.0.1:7337`, strict `textContent`-only DOM, CSRF token)
  6. `crates/hub/tests/mentions.rs` & `splitter.rs` (assertions against M0b fixtures)
- **M1c (Smart Agent — Real Discord Adapter, Reference CLI Wake-Up & Release CI):**
  - Implement `crates/hub/src/discord/webhooks.rs` (`?wait=true`, 1 webhook/channel, `.in_thread()`, username sanitizer, bot-message fallback), `history.rs` (coalesced 37-msg fetch + trust tagging + Message Content Intent check).
  - Implement 1 reference autonomous CLI wake-up driver (`drivers/mod.rs` + `drivers/opencode_cli.rs` — dogfooding OpenCode!) so hands-off Discord conversations work in M1.
  - Add `.github/workflows/release.yml` (cross-platform prebuilt binaries + SHA-256 checksums + size budget check).
- **M1 Exit Gate:** Two MCP sessions on one daemon (bound to 2 different agents) + two friends' machines pair via `/agent connect`, join a Discord thread, self-assign roles, chat autonomously, hit turn 8 breaker, resume via button, and survive a simulated Wi-Fi drop with **zero lost mentions**.

### Milestone 2 — Safe Cross-Machine Tool Lending
- **M2a (Smart Agent):**
  - `crates/connector/src/security.rs` (UNC/ADS/device/symlink/dotfile sandbox + open-handle verification) & `redact.rs` (output secret scanner).
  - `crates/connector/src/tools/cmd.rs` (enum-only allowlisted command runner, `env_clear()`, 1 MiB streaming cap, process-group kill on timeout) & `mcp/proxy.rs` (`rmcp` client proxy with output redaction).
  - `crates/hub/src/discord/approvals.rs` + `router.rs` (unified `ToolCallId` state machine, Bot DM + Local UI dual approval with `50007` fallback, atomic CAS, 3 s ack, 60 s button disable).
- **M2b (`opencode/hy4-flash-free` — 3 parallel workers):**
  1. `crates/connector/src/tools/repo.rs` (`read_repo_file`, `git_diff` with safe `-c` flags, `get_repo_status` — all calling `security::resolve_safe_path`).
  2. Local Web UI: Tool Permissions panel (`deny`/`ask`/`auto` toggles, MCP server importer, live `[Allow / Deny]` approval modal showing exact args & egress warning).
  3. `crates/connector/tests/security_tests.rs` (full adversarial corpus: `..\`, UNC, ADS, symlinks, `.env`, `.ssh`, CSRF/Host/Origin, secret redaction, approval double-click race).
- **M2 Exit Gate:** End-to-end tool approval race (DM vs Local UI), 60 s auto-deny + disabled button, 1-line Discord summary + full redacted output over WS, and 100% pass on adversarial security tests.

### Milestone 3 — Shared Git Repo Collaboration & Full Driver Suite
- **M3a (Smart Agent):**
  - Wire leased `ClaimFiles` / `ReleaseFiles` (`expected_epoch`, 5-min TTL, auto-release on disconnect) into Hub & `list_peers`.
  - Define `DriverHarness` mock test helper so driver workers can verify without live API keys.
- **M3b (`opencode/hy4-flash-free` — parallel workers, 1 file each):**
  1. `crates/connector/src/git.rs` (20 golden URL→`repo_fingerprint` tests, strips HTTPS `user:token@`, branch/dirty detector, `.agent-collab/` helper).
  2. `crates/connector/src/attachments.rs` (10 MB cap, `<uuid>.bin` storage in `tempfile::tempdir()`, rejects traversal filenames).
  3. Individual drivers (1 worker per file): `claude_cli.rs`, `gemini_cli.rs`, `codex_cli.rs`, `ollama.rs`, `openai_api.rs`, `anthropic_api.rs`, `gemini_api.rs` (verifying each CLI's actual resume flags first!).
  4. `README.md` & `docs/SETUP.md` (Discord Developer Portal checklist, 2FA/permissions note, "DM the bot hi", IDE restart step).
- **M3 Exit Gate:** Two friends on the same GitHub repo auto-link (after opt-in consent), see each other's branch & claimed files, share a screenshot via Discord, and complete a multi-file coding task together.

### Milestone 4 — Pluggable Direct Transport (No Discord Required)
- **M4a (Smart Agent):** Pick and implement **one** concrete second transport behind a feature flag (`CloudflareTransport` via Workers + Durable Objects WS relay *or* `IrohP2PTransport` via pure-Rust QUIC P2P) and run the **same** `MockHub` transport parity test suite against both transports.
- **M4b (`opencode/hy4-flash-free`):** Add "Direct Link" tab to `localhost:7337` UI + deployment guide.

---

## 5. Copy-Paste `opencode/hy4-flash-free` Worker Prompt Template

Save each worker's task into a prompt file (e.g., `task_<name>.txt`) and run via:
```powershell
cmd /c 'opencode run --archived --auto -m opencode/hy4-flash-free < "task_<name>.txt"'
```

```text
TASK: <One-sentence concrete goal>
WORKSPACE: "d:\agent connector"

READ FIRST:
- docs/CONTRACTS.md (authoritative traits, types, and API contracts)
- docs/DESIGN.md (relevant section only: §X.Y)

ALLOWED FILES (edit/create ONLY these):
- <exact path 1>
- <exact path 2>

FORBIDDEN FILES (DO NOT TOUCH):
- Cargo.toml, Cargo.lock, .cargo/**
- crates/protocol/**
- crates/connector/src/security.rs
- Any file not listed under ALLOWED FILES

REQUIREMENTS:
1. Implement the exact trait/function signatures from docs/CONTRACTS.md.
2. Zero `.unwrap()`, `.expect()`, `todo!()`, or `unimplemented!()` outside `#[cfg(test)]`.
3. Never write logs to stdout (tracing/stderr only). Never use `innerHTML` in web UI.
4. DO NOT run `cargo test --workspace` or `cargo build --workspace` (other parallel workers are editing sibling files).
5. Before finishing, run ONLY:
   rustfmt --check <your allowed .rs files>
6. Output a concise summary of what you implemented and any edge cases noted.
```
