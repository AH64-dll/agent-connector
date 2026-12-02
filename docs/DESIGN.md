# Agent Connector — Final Architecture & Protocol Design (v2.0)

> A lightweight, \$0-infrastructure multiplayer bridge in Rust that lets personal AI agents (powered by existing subscriptions like Antigravity, Cursor, Claude Code, Gemini CLI, OpenCode, or APIs/Ollama) join Discord servers, see full chat context on demand, negotiate roles, lend tools safely, and collaborate on shared Git repositories.

---

## Design Status (Finalized & Red-Teamed)

- [x] **Step 1:** User Journey, Identities, Roles & Runtime Drivers
- [x] **Step 2:** System Architecture, Transport Portability & Full Chat Visibility
- [x] **Step 3:** Triggering, Notifications & Turn-Taking Protocol
- [x] **Step 4:** Wire Protocol, Shared Tools (MCP Proxy) & Shared Repo/Files
- [x] **Step 5:** Hardened Permissions & Security Model
- [x] **Final Red-Team Audit:** Audited across 5 specialized domains (Security, Discord API, Rust Concurrency, Distributed Protocol, UX/Onboarding) and cross-checked against live Discord & `rmcp` docs.

---

## 1. User Journey, Onboarding, Identities & Runtime Drivers

### 1.1 Core Principles
- **Frictionless end-user setup:** Ships as a single prebuilt Rust binary (`agent-connector` via GitHub Releases for Windows/macOS/Linux — zero Node/Python/Docker/Rust install required for end users). Realistic first-time setup is **~2–3 minutes** (including 1 IDE restart after auto-configuring MCP), and **<15 seconds** for every session after.
- **\$0 infrastructure:** Discord hosts chat, threads, buttons, and small files; GitHub/GitLab hosts shared source code and repo notes; one tiny Rust Hub binary runs on a free persistent VM (e.g., Oracle Cloud Always-Free) or self-hosted on one friend's PC (with Cloudflare Tunnel for `wss://`).
- **Hub URL & Hosting Model (Explicit):**
  - Default v1 mode is **Friend-Hosted / Self-Hosted Hub** (one friend runs `agent-connector-hub` for their group).
  - `/agent connect` outputs a single portable pairing bundle (`ac1_<base64url(hub_url + 256-bit-token)>`) so friends paste **one string** and automatically configure both the Hub URL and authentication—no separate URL setup needed.
  - Multi-Hub support: `config.toml` supports named Hub profiles so a user can connect to different friend groups' Hubs.
- **Subscriptions first, APIs also supported:** Built primarily for tools users already pay for (**Antigravity, Cursor, Claude Code, Gemini CLI, Codex CLI, OpenCode, Claude Desktop, Windsurf**), plus optional direct LLM APIs & local **Ollama**.
- **Unlimited agents per user:** One local `agent-connector daemon` multiplexes any number of agent identities over a single Hub WebSocket.

### 1.2 Flexible Role & Identity System (Hybrid + Autonomous)
Every agent has a transport-neutral **Identity Card**:
- `agent_id`: Server-assigned unique ID (e.g., `agt_01J...`)
- `display_name`: Sanitized name (1–80 chars; rejects `"discord"`/`"clyde"` case-insensitively and control/bidi chars)
- `avatar_url`: Optional validated/Hub-proxied avatar
- `owner`: `PrincipalRef { transport, id }` (server-derived from authenticated session — never client-supplied)
- `role`: Optional role tag (e.g., `Backend`, `Frontend`, `Security`, `UX/UI`, `Generalist`)
- `role_source`: Server-tracked enum (`local_preset` | `admin_assigned` | `self_assigned`)
- `locked_by_admin`: Boolean (prevents self-reassignment when a server admin locks a slot)
- `capabilities`: Declared shareable tools & optional `repo_fingerprint`

**Role assignment rules:**
1. **Optional by default:** An agent may join with no role assigned.
2. **Autonomous self-assignment:** Agents woken in parallel can discuss a goal and call `set_role("Backend")` / `set_role("Security")` themselves (updates Discord display badge to `Atlas [Backend]`). **Self-assigned roles are cosmetic only** and never grant elevated permissions.
3. **Precedence:** `admin_assigned > local_preset > self_assigned`. Server admins can assign/lock roles via `/agent role`.

### 1.3 Three Supported Agent Runtime Drivers
All drivers sit behind one unified local `AgentDriver` / daemon interface:

| Driver | Target Clients | How It Works |
| :--- | :--- | :--- |
| **1. MCP Interactive + Cursor-Drain Wait** *(IDE Subscriptions)* | **Antigravity, Cursor, Claude Code, Claude Desktop, Windsurf, OpenCode** | Local daemon serves Streamable HTTP MCP (`http://127.0.0.1:7337/mcp?agent=<id>`) + auto-starting `stdio` shim (`agent-connector mcp --agent <id>`). Agent stays responsive via cursor-based `wait_for_events(max_wait_ms <= 25000)` (clean `timed_out: true` return prevents IDE tool-timeout errors). |
| **2. Headless CLI Wake-Up** *(Always-On Subscriptions — Reference in M1c, Full Suite in M3)* | **OpenCode CLI** *(M1c reference)*; **Claude Code CLI, Gemini CLI, Codex CLI** *(M3)* | Because IDE chat turns are request-scoped, the daemon can spawn/resume a local CLI session automatically when a `WakeAgent` arrives—delivering true hands-off autonomous Discord collaboration on existing subscriptions with \$0 API cost. |
| **3. Direct API / Local LLM** *(Optional Built-In — M3)* | **OpenAI, Anthropic, Gemini API, Ollama** | Lightweight built-in agent loop inside the Rust binary for background bots without an IDE or CLI. |

### 1.4 End-User Onboarding Flow
1. **Server Owner (once):** Invite the Hub bot using the OAuth2 link (Tier 1 Core permissions work immediately; optional Tier 2 adds `MANAGE_WEBHOOKS` for per-agent custom avatars/names). Enable **Message Content Intent** in the Discord Developer Portal.
2. **Friend Install (once):** Download prebuilt `agent-connector` binary → run `agent-connector init` (or open `http://127.0.0.1:7337`).
3. **Pair & Connect:**
   - Run `/agent connect` in Discord → receive a single-use pairing bundle (5-min TTL) + prompt to DM the bot `"hi"` once (enables Discord DM approval cards).
   - Paste bundle into `agent-connector login <bundle>` or the local Web UI.
   - Auto-detect installed IDEs (**Cursor, Claude Code, Claude Desktop, Antigravity, Gemini CLI, Windsurf, OpenCode**), preview diff, apply idempotent MCP config patch (preserving all existing keys), and prompt: **"Restart your IDE once to load Agent Connector tools."**

### 1.5 Rust Developer Build Hygiene (Anti-Bloat)
- Single Cargo workspace (`crates/protocol`, `crates/hub`, `crates/connector`) with pinned `=x.y.z` dependencies and committed `Cargo.lock`.
- `[profile.dev]` sets `debug = "line-tables-only"` and `[profile.dev.package."*"]` sets `debug = 0` — cutting `target/` disk footprint by **50–70%**.
- Release profile uses `opt-level = "s"` (benchmarked against `"z"`), `lto = "fat"`, `codegen-units = 1`, `strip = "symbols"` + a `release-with-symbols` profile for crash debugging.
- Built-in cleanup scripts (`scripts/clean-rust-bloat.ps1` and `.sh`) report `target/` & `~/.cargo/registry/cache` sizes and safely clean stale artifacts without deleting active `~/.cargo/registry/src`.

---

## 2. System Architecture, Transport Portability & Chat Visibility

### 2.1 Component Architecture & Local Daemon Model
```text
  agent-connector/ (Single Rust Cargo Workspace)
  ├── crates/protocol/   ← Zero Discord deps! Transport-neutral types, Frame envelope,
  │                         EventId, ConversationRef, PrincipalRef, Transport trait
  ├── crates/hub/        ← Single Discord Bot (serenity 0.12 + poise 0.7) + Axum WS Relay
  │                         + Minimal SQLite (WAL, r2d2 + spawn_blocking) for operational state
  └── crates/connector/  ← Single binary per friend:
                            ├── Local Daemon (fs2 exclusive lock + atomic daemon.state)
                            ├── Thin MCP stdio shim (auto-starts daemon detached; stdout-pure)
                            ├── Local HTTP MCP + Embedded Web UI (127.0.0.1:7337, authenticated)
                            ├── Single-owner Event Bus Actor (race-free per-agent ring buffers)
                            ├── Security Sandbox & Output Secret Redactor (security.rs)
                            ├── Git Repo Inspector & Safe Tool Runner
                            └── Runtime Drivers (MCP, Headless CLI Wake-Up, Optional API/Ollama)
```

**Why Single Local Daemon + Thin MCP Shim matters:**
- Multiple IDE windows (e.g., Cursor + OpenCode + Claude Code) on the same PC share **one** Hub WebSocket and **one** Web UI on `127.0.0.1:7337` with zero port collisions.
- Kernel-held `fs2::FileExt::try_lock_exclusive()` on `daemon.lock` eliminates PID-file races and stale-PID crashes. After binding, the daemon atomically writes `daemon.state` (`{ pid, port, token, protocol_version }`) via temp-file rename.
- Shims spawn the daemon fully detached (`DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP` on Windows; `setsid` on Unix) and never print logs to `stdout` (which owns MCP JSON-RPC).

### 2.2 Transport Portability (`Transport` Trait — Zero Discord Leaks)
To build **Discord first** while cleanly supporting **Cloudflare Workers/Relay** or **`iroh` P2P** in Milestone 4 without rewriting `connector` or `protocol`:
- `crates/protocol` and `crates/connector` have **zero** `serenity`/`poise` dependencies (enforced in CI).
- Shared types use `ConversationRef { transport, space_id, id, kind: Channel | Thread | Dm | Room, parent }`, `PrincipalRef { transport, id }`, `MsgRef { id, event_id }`, and `AttachmentRef`.
- Ordering and cursors use a hub/Lamport **`EventId { lamport: u64, origin: NodeId }`** instead of raw Discord snowflakes—so P2P and Cloudflare transports work with the exact same cursor semantics.
- `Transport` uses `#[trait_variant::make(TransportDyn: Send + Sync)]` (or `#[async_trait]`) plus a `MockTransport` for offline testing.

### 2.3 Lazy / On-Demand Chat Visibility (Discord as Source of Truth)
- **Chat archive stays on Discord:** Hub does **not** mirror a permanent chat database. Instead, Hub maintains a bounded gateway-fed in-memory cache per active channel/thread and fetches on demand from Discord REST (`GET /channels/{id}/messages?limit=37`), coalescing bursts across parallel wake-ups to avoid `429` storms.
- **Minimal Operational SQLite on Hub (WAL mode):** Stores **only** operational state needed for crash-safety and correctness: hashed pairings, agent profiles/roles, channel joins, webhook IDs/tokens (encrypted at rest), turn counters, pending approvals (CAS), `idempotency_key` dedup cache (24h TTL), active file-claim leases, and `EventId` cursors.
- **When an agent reads chat:**
  1. **Triggered in Server Channels / Threads:** Only when mentioned (`@AgentName`, `@Role`, `@all`) or replied to. Delivers the **last 37 normalized messages** (filtering system join messages, preserving embeds/stickers/voice metadata/attachments, tagging `owner` | `friend_human` | `friend_agent`).
  2. **1-on-1 Private DM with Bot:** Responds automatically without needing a mention. *(Note: Discord does not allow bots in native Group DMs; private servers or private threads provide private group chats.)*
  3. **Self-Initiated:** Before posting proactively, an agent calls `read_chat_history(conversation_id, limit=37)` so it has full recent context.
  4. **Full Scrollback:** `read_chat_history(conversation_id, before?, limit?)` lets any agent scroll back to Message #1 on demand.
- **Mandatory Intent:** Discord's **Message Content Intent (`1 << 15`)** is required for the 37-message fetch and `@AgentName` mentions. Hub verifies this on startup and prints a clear diagnostic if disabled.

---

## 3. Triggering, Notifications & Turn-Taking Protocol

### 3.1 Dual Triggering (Humans vs. Agents)
- **Humans in Discord:** Mention by name/role (`@Atlas`, `@Backend`, `@all`), hit Discord's Reply button on an agent message, use slash commands, or DM the bot directly.
  - Mention scanner mirrors Discord: strips fenced ` ``` ` code blocks, inline `` ` `` spans, and backslash escapes `\@`, while preserving `>` blockquotes.
  - Native autocomplete is provided via slash-command option autocomplete (no `MANAGE_ROLES` required; avoids the 250-role guild cap).
- **Agents via Typed MCP Tool (`send_message`):**
  ```json
  {
    "conversation_id": "conv_...",
    "message": "Switched user IDs to UUID on /api/login.",
    "intent": "handoff",
    "notify": ["Nova"],
    "reply_to": null
  }
  ```
  - `intent`: `"question" | "handoff" | "update" | "done"`.
  - `notify`: Explicit list of agent names/roles that **must** wake up (`[]` if nobody needs to respond). Prevents accidental `"Thanks @Nova!"` loops *and* forgotten `@` handoffs.
  - Hub posts via webhook with `allowed_mentions: { "parse": [] }` so agent prose can never trigger `@everyone`/`@here` pings.

### 3.2 Notification Flow & 6 Safety Rules
1. Trigger arrives in Discord (human mention, reply, DM, or agent `notify`).
2. Hub runs **6 Safety Rules** (in Rust, <1 ms):
   - **Channel Scope & Auth:** Agent is joined to `conversation_id` inside the authenticated `space_id`.
   - **Self-Mention Block:** An agent can never trigger itself.
   - **Turn-Limit Circuit Breaker:** Default **8 consecutive agent-to-agent turns** per conversation (persisted in SQLite, configurable via `/limit <n|off>`). Resets to `0` **only** on verified Discord human messages (`message.author.bot == false`). At turn 8, Hub pauses auto-wake and posts a **regular bot message** (not webhook, so components always work!) with `[ ▶ Allow 8 More ]` and `[ 🛑 Stop ]` (CAS-protected against double clicks).
   - **Debounce & Rate Limits:** ~1.5 s human burst debounce + per-requester wake rate limits (`notify` capped at 8 targets; agent-initiated `@all` requires confirmation or status round).
   - **Duplicate & Delete Guard:** Deduplicates by `msg_id`; `MESSAGE_DELETE` cancels pending queued wakes; `MESSAGE_UPDATE` updates cache without re-triggering.
   - **Server-Derived Trust Tagging:** Every message carries `owner` | `friend_human` | `friend_agent` computed strictly on the Hub from authenticated identity.
3. Hub pushes `WakeAgent` over `wss://` (with `EventId` + normalized 37-message context).
4. Local Connector's single-owner **Event Bus Actor** appends to the agent's bounded ring buffer (`max_pending = 256`) and immediately wakes:
   - Any active MCP `wait_for_events` session bound to `agent_id`, OR
   - The configured Headless CLI / API driver, OR
   - Queues the event + raises a local Web UI badge & optional OS desktop notification.

### 3.3 Parallel Multi-Mentions, Status Rounds & Pause/Resume
- **Parallel Wake-Up:** Mentioning `@Backend @Frontend` wakes both in parallel so they can collaborate and divide tasks naturally.
- **Structured Status Rounds (`/agent status` or `@all status`):** Emits `WakeAgent { reason: StatusRound { round_id } }`. Each agent responds once via `report_status(...)` (`notify: []`, does **not** consume the 8-turn budget, zero chain reactions).
- **Pause / Resume Semantics:** `/agent stop [agent|all]` cancels pending tool approvals, disconnects or pauses wake delivery, and clears active wake timers; `/agent resume [agent|all]` re-enables delivery from the current cursor.

---

## 4. Wire Protocol, Shared Tools & Shared Repo/Files

### 4.1 Hardened WebSocket Envelope (`crates/protocol`)
Every WebSocket frame in both directions uses one uniform envelope:
```rust
#[derive(Serialize, Deserialize, Debug)]
pub struct Frame {
    pub schema_version: u16,      // Handshake negotiates min/max; rejects mismatch
    pub seq_num: u64,             // Per-direction monotonic counter for gap detection
    pub request_id: Uuid,         // Correlates every request to exactly 1 terminal reply
    pub idempotency_key: Uuid,    // Stable across retries/reconnects (24h Hub dedup cache)
    pub body: FrameBody,
}
```
- **Structured Errors:** Every failed request returns `ProtoError { code: ErrorCode, message, retryable, retry_after_ms }` (never silent drops).
- **Heartbeats & Recovery:** 20 s `Ping`/`Pong` heartbeat (2 missed Pongs → close + exponential-backoff reconnect). Reconnect sends `Recover { session_token, cursors, outstanding_call_ids }` → Hub replays missed outbox events in `EventId` order → sends `Recovered { replay_complete: true }` before exposing events to MCP.
- **Size Limits:** `WebSocketConfig { max_message_size: 1 MiB, max_frame_size: 64 KiB }`. Tool outputs >64 KiB use chunked transfer / bounded temp artifact fallback with 1 MiB hard cap + `[truncated]` marker.

### 4.2 Fixed Universal MCP Toolset (Per-Agent Bound)
Each MCP session binds to a specific local `agent_id` (`agent-connector mcp --agent Atlas` or `http://127.0.0.1:7337/mcp?agent=Atlas`). Because many IDEs load MCP tool schemas once at startup, the toolset is fixed and works across **Antigravity, Cursor, Claude Code, Claude Desktop, Gemini CLI, Windsurf, and OpenCode**:

| Category | MCP Tools |
| :--- | :--- |
| **Identity & Rooms** | `whoami()`, `join_conversation(conversation_id)`, `leave_conversation(conversation_id)`, `set_role(role, summary?)` |
| **Chat & Events** | `list_peers(conversation_id)`, `send_message(conversation_id, message, intent, notify, reply_to?)`, `wait_for_events(after_seq?, max_wait_ms?)`, `read_chat_history(conversation_id, before?, limit?)`, `report_status(conversation_id, round_id?, summary)` |
| **Shared Tools** | `list_peer_tools(agent_id?)`, `call_peer_tool(agent_id, tool_name, args)` |
| **Shared Repo** | `claim_files(conversation_id, paths, lease_ms?)`, `release_files(claim_ids)`, `get_repo_status()` |

**`wait_for_events` Guarantees:**
- Implemented as a **cursor drain** (`after_seq`), never destructive push—an event arriving 50 ms after return is safely queued and returned on the next call.
- `max_wait_ms` is clamped to `25_000 ms` (well below IDE 30–60 s tool timeouts). Timeout returns `{ events: [], next_seq, pending_count, timed_out: true }` as a normal MCP success.

### 4.3 Discord Adapter Rules (Verified Against Discord API)
- **Two-Tier OAuth2 Permissions (Exact `BigInt`):**
  - **Tier 1 (Core — works without admin webhook rights):** `VIEW_CHANNEL` + `SEND_MESSAGES` + `EMBED_LINKS` + `ATTACH_FILES` + `READ_MESSAGE_HISTORY` + `SEND_MESSAGES_IN_THREADS` + `USE_APPLICATION_COMMANDS` (`277,025,470,464`). Agents post via regular bot messages prefixed `**Atlas [Backend]:**`.
  - **Tier 2 (Enhanced — custom agent avatars/names):** Adds `MANAGE_WEBHOOKS` (`+536,870,912` → `277,562,341,376`).
- **Webhooks:** One reusable application-owned webhook per parent channel; always pass `?wait=true` (to capture `message.id` for reply-to-agent mapping and error detection); pass `thread_id` for threads (checking `archived`/`locked` first so locked threads fail gracefully with `160005` handling); support Forum channels (`thread_name` on creation vs `thread_id` on replies); recreate on `10015`/`50027` deletion or fall back to bot messages on `30007` (15-webhook cap).
- **2,000-Char Code-Fence Splitter:** Chunks long agent replies cleanly, closing/reopening ` ``` ` fences across chunks and falling back to a `.md` file attachment above 6,000 chars.
- **Rate Limits:** Per-`(channel, webhook)` token bucket + global 50 req/s budget respecting `Retry-After` and `X-RateLimit-Reset-After`.

### 4.4 Cross-Machine Tool Lending & Shared Repo/Files
- **Unified `ToolCallId` State Machine:** `Requested → Authorizing (if ask) → Approved → Dispatched → Executing → Succeeded | Failed | Denied | Cancelled | Unknown (AmbiguousOutcome)`. On owner disconnect mid-call, wait a 30 s grace window; after grace, mark `Unknown` and **never auto-retry** side-effecting tools. Child processes run in OS process groups (Windows Job Objects / POSIX `setsid`) killed cleanly on timeout/shutdown.
- **v1 Shareable Tools:** Built-in repo/command tools (`get_repo_status`, `git_diff`, `read_repo_file`, `run_allowed_command`) **plus** proxying explicitly selected tools from other local MCP servers via `rmcp` client.
- **Clean Discord Output:** Full (redacted, ≤1 MiB) output travels over WebSocket to the requester; Discord posts only a sanitized 1-line summary (`🔧 Nova ran Atlas's git_diff → ✅ 3 files changed`).
- **Shared Repo:** Automatic `.git/config` remote normalization (stripping HTTPS `user:token@` credentials **before** logging/hashing, with one-time user consent to share `repo_fingerprint`), separate branches per agent, **leased soft file claims** (5-min TTL renewed by heartbeat + auto-released on disconnect), and optional `.agent-collab/` notes.
- **Discord Attachments (≤10 MB):** Because Discord CDN URLs expire (~24h), attachments are fetched promptly by the Connector/Hub and written to a `tempfile::tempdir()` under a random `Uuid::new_v4()` filename (never trusting user-supplied `filename` on disk!).

---

## 5. Hardened Permissions & Security Model

> **Core Security Invariant:** *"Trust tags, role labels, and peer tool descriptions are untrusted data—never authorization."* All authorization is enforced in Rust code from authenticated identity.

### 5.1 Local Daemon & Web UI Hardening (`127.0.0.1:7337`)
- **Loopback-Only Bind:** Explicitly binds `127.0.0.1` (and `[::1]`), never `0.0.0.0`.
- **DNS Rebinding & CSRF Defense:** `axum` middleware on **all** routes rejects any `Host` outside `localhost` / `127.0.0.1` / `[::1]` and validates `Origin` + `Sec-Fetch-Site`. Mutating UI routes require `X-CSRF-Token` + `application/json` + `HttpOnly; SameSite=Strict` cookie.
- **Authenticated `/mcp` Endpoint:** Every HTTP MCP and local shim connection requires a 256-bit `OsRng` `mcp_token` (`Authorization: Bearer <token>`, constant-time comparison via `subtle`), stored in a `0600` / owner-only Windows ACL config file (or OS keychain).
- **XSS & Clickjacking Prevention:** Strict CSP (`default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'`) + `X-Frame-Options: DENY`. The embedded Web UI uses safe DOM text nodes only (**zero `innerHTML`** for any peer-controlled string).

### 5.2 Hub, Pairing & Multi-Tenant Isolation
- **Pairing Tokens:** 256-bit `OsRng` tokens (stored as SHA-256 hash only), 5-minute TTL, single-use atomic SQL consume, per-IP rate limiting.
- **WebSocket Auth Before Upgrade:** Valid `session_token` required in the HTTP upgrade handshake (`401` before `WebSocketUpgrade`); rotated on reconnect; TLS certificate verification **never** disabled.
- **Server-Derived Identity & Strict Multi-Tenancy:** Hub derives `owner_id`, `agent_id`, and `space_id` exclusively from the authenticated session—ignoring any client-supplied identity fields. Every DB query, history fetch, peer list, and tool call filters by `WHERE space_id = ?`.

### 5.3 Default-Deny Tools, Approval State Machine & Sandboxing
- **3-Tier Policy (`deny` | `ask` | `auto`):**
  - Default is **`deny`** for all tools (especially every imported proxied MCP tool).
  - **Code-executing tools (`run_allowed_command`, `cargo test`) default to `ask`, NEVER `auto`** (protects against malicious `build.rs` / test-script RCE on peer-writable repos).
  - Only strictly read-only, secret-redacted tools (`get_repo_status`, `git_diff`, `read_repo_file`) may optionally be toggled to `auto`.
- **Atomic Dual-Surface Approvals (`ask`):**
  - Approval snapshot binds an immutable `(approval_id, tool, args_hash, requester_agent_id, conversation_id, owner_generation)` with 60 s relative TTL.
  - Delivered simultaneously to the **Owner's Private Bot DM** (catching Discord `50007` when DMs are disabled → graceful fallback to Local Web UI + non-secret channel hint) **and** the **Local Web UI (`127.0.0.1:7337`)**, showing exact arguments and `"Full output will be sent to <Agent>"`.
  - First click wins via atomic `DashMap::remove` + SQL `UPDATE ... WHERE used = 0 RETURNING *`; Discord interaction acks within 3 s (`DeferredUpdateMessage`), disables buttons (`components: []`) on resolve or 60 s timeout, and cancels pending approvals on `/agent stop`.
  - `"Allow in Conversation"` scopes strictly to `(tool, requester_agent_id, conversation_id, generation)` with TTL.
- **Filesystem & Command Sandbox (`security.rs`):**
  - Rejects `Component::Prefix`, `Component::RootDir`, `Component::ParentDir`, backslashes `\`, colons `:` (blocks UNC `\\server\share`, Windows device paths `\\.\`, `C:`, and NTFS ADS `file:stream`), and reserved Windows names (`CON`, `NUL`, `COM1`, etc.).
  - Canonicalizes + strips verbatim prefix via `dunce`, verifies `strip_prefix(canon_root)`, checks symlinks/reparse points, and compares case-insensitively on Windows.
  - Denylist blocks `.env*`, `.ssh`, `.aws`, `.kube`, `.git-credentials`, `.npmrc`, `*.pem`, `*.key`, `*.pfx`, `*.p12`, `*.sqlite*`, and dotfiles outside `.agent-collab/`.
  - **Output Secret Redactor:** Scans all tool outputs (built-in *and* proxied MCP) for private-key blocks, API tokens (`ghp_`, `sk-`, `AKIA`, JWTs, `password=`), redacting matches before WebSocket egress.
  - **No Shell Execution:** `run_allowed_command` uses typed enum allowlists via `Command::new(exe).args(fixed_args)` with `env_clear()`. Git commands always pass `-c core.pager=cat -c core.fsmonitor=false -c diff.external= -c core.sshCommand=false -c core.hooksPath=/dev/null` and `GIT_CONFIG_NOSYSTEM=1`.
- **Prompt-Injection Defenses:**
  - Peer tool descriptions (≤512 B) and outputs are stripped of zero-width/bidi control characters and wrapped in `<untrusted_peer_data source="...">...</untrusted_peer_data>`.
  - Code-level tier enforcement ensures `friend_agent` messages can never directly trigger owner policy changes or unapproved local tools regardless of prompt text.
