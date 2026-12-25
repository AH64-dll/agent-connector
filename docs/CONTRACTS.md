# Agent Connector — Frozen Module Contracts (`docs/CONTRACTS.md`)

> Authoritative signatures for parallel `opencode/hy4-flash-free` workers.
> Do **not** invent new field names or endpoint URLs; implement against these exact contracts.

---

## 1. Crate Dependency Boundaries (Enforced)
- `crates/protocol`: **ZERO** `serenity`, `poise`, `axum`, or `rmcp` dependencies.
- `crates/connector`: **ZERO** `serenity` or `poise` dependencies.
- `crates/hub`: Only crate allowed to import `serenity` and `poise`.

---

## 2. Hub Service Trait (`crates/hub/src/service.rs`)
Implemented by `HubState`, which also has the Discord-only operations used by `discord/bot.rs`:

```rust
#[async_trait]
pub trait HubService: Send + Sync {
    async fn create_pairing_bundle(
        &self,
        space_id: &str,
        owner_discord_id: &str,
    ) -> Result<PairingBundleInfo, ProtoError>;

    async fn join_agent_to_conversation(
        &self,
        space_id: &str,
        owner_discord_id: &str,
        agent_name_or_id: &str,
        conversation: ConversationRef,
    ) -> Result<IdentityCard, ProtoError>;

    async fn leave_conversation(
        &self,
        space_id: &str,
        owner_discord_id: &str,
        agent_name_or_id: &str,
        conversation: &ConversationRef,
    ) -> Result<(), ProtoError>;

    async fn list_peers_in_conversation(
        &self,
        space_id: &str,
        conversation_id: &str,
    ) -> Result<Vec<PeerView>, ProtoError>;

    async fn set_agent_role_admin(
        &self,
        space_id: &str,
        agent_name_or_id: &str,
        role: Option<String>,
        lock: bool,
    ) -> Result<IdentityCard, ProtoError>;

    async fn pause_or_stop_agents(
        &self,
        space_id: &str,
        owner_discord_id: &str,
        target: AgentTarget, // One(String) | AllOwned
    ) -> Result<Vec<AgentId>, ProtoError>;

    async fn resume_agents(
        &self,
        space_id: &str,
        owner_discord_id: &str,
        target: AgentTarget,
    ) -> Result<Vec<AgentId>, ProtoError>;

    async fn set_turn_limit(
        &self,
        space_id: &str,
        conversation_id: &str,
        limit: Option<u32>, // None = off
    ) -> Result<(), ProtoError>;
}
```

---

## 3. Local Daemon REST API (`127.0.0.1:7337/api/*`)
All mutating `POST`/`PUT`/`DELETE` endpoints require:
- `Host` in `{localhost:7337, 127.0.0.1:7337, [::1]:7337}`
- `Content-Type: application/json`
- `X-CSRF-Token: <token from GET /api/csrf>`

| Method & Path | Request JSON | Response JSON |
| :--- | :--- | :--- |
| `GET /api/csrf` | — | `{ "csrf_token": "..." }` |
| `GET /api/events` | — | Server-sent events. `changed` means: fetch `/api/state` again |
| `GET /api/setup` | — | Available drivers and detected IDEs |
| `POST /api/ide` | `{ "ide": "...", "agent_id": "..." }` | Writes the MCP entry into that IDE's config |
| `POST /api/disconnect` | `{}` | `{ "ok": true }` |
| `GET /api/state` | — | `{ "connected": bool, "hub_url": string\|null, "protocol_version": 1, "agents": [LocalAgentView], "pending_approvals": [PendingApprovalView], "recent_events": [UiLogEntry] }` |
| `POST /api/pair` | `{ "bundle": "ac1_...", "profile"?: "default" }` | `{ "ok": true, "hub_url": "..." }` |
| `POST /api/agents` | `{ "display_name": "Atlas", "preset_role"?: "Backend", "driver"?: "claude", "driver_model"?: "..." }` | `{ "agent": LocalAgentView }` |
| `POST /api/agents/{id}` | Any of `display_name`, `driver`, `driver_model`, `share_repo_fingerprint`, `repo_dir`, `full_access` | `{ "ok": true }` |
| `DELETE /api/agents/{id}` | — | `{ "ok": true }` |
| `POST /api/agents/{id}/role` | `{ "role": "Security" \| null }` | `{ "ok": true }` |
| `POST /api/agents/{id}/stop` | `{}` | `{ "ok": true }` |
| `POST /api/agents/{id}/resume` | `{}` | `{ "ok": true }` |
| `POST /api/tools/policy` | `{ "agent_id": "...", "tool_name": "...", "policy": "deny"\|"ask"\|"auto" }` | `{ "ok": true }` |
| `POST /api/approvals/{approval_id}` | `{ "decision": "allow_once"\|"allow_in_conversation"\|"deny" }` | `{ "ok": true, "already_resolved": bool }` |

**Strict Web UI Security Rule:** Zero `innerHTML` anywhere in `web/`. Render all peer/agent/log strings strictly with `document.createElement` + `.textContent`.

---

## 4. IDE Auto-Detect Contract (`crates/connector/src/ide/mod.rs`)
Every per-IDE module (`cursor.rs`, `claude_code.rs`, `claude_desktop.rs`, `gemini_cli.rs`, `windsurf.rs`, `opencode.rs`, `antigravity.rs`) implements:

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpEndpointConfig {
    pub server_name: String,         // default: "agent-connector"
    pub binary_path: PathBuf,
    pub agent_name: String,
    pub http_url: String,            // e.g. "http://127.0.0.1:7337/mcp?agent=Atlas"
    pub bearer_token_env: String,    // e.g. "AGENT_CONNECTOR_TOKEN"
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigPatch {
    pub ide_name: String,
    pub config_path: PathBuf,
    pub existed: bool,
    pub patched_json: String,        // pretty JSON preserving all existing keys
    pub restart_required: bool,
}

pub trait IdeConfigurator: Send + Sync {
    fn ide_name(&self) -> &'static str;
    fn default_config_paths(&self) -> Vec<PathBuf>;
    fn build_patch(
        &self,
        config_path: &Path,
        existing_content: Option<&str>,
        mcp: &McpEndpointConfig,
    ) -> anyhow::Result<ConfigPatch>;
}
```
Note for **OpenCode** (`opencode.rs`): uses top-level `"mcp"` key (NOT `"mcpServers"`) with `"type": "local"` (`"command": [...]`, `"environment": {...}`, `"enabled": true`) or `"type": "remote"` (`"url"`, `"headers"`).

---

## 5. Security Sandbox Contract (`crates/connector/src/security.rs`)
All repo file tools and Git helpers MUST call:

```rust
pub fn resolve_safe_path(repo_root: &Path, user_rel_path: &str) -> Result<PathBuf, SecurityError>;
pub fn read_safe_file_bounded(repo_root: &Path, user_rel_path: &str, max_bytes: usize) -> Result<(String, bool), SecurityError>;
pub fn redact_secrets(input: &str) -> String;
```

---

## 6. Autonomous Runtime Driver Contract (`crates/connector/src/drivers/mod.rs`)
```rust
pub struct WakePrompt {
    pub agent_id: AgentId,
    pub display_name: String,
    pub role: Option<String>,
    pub conversation_id: String,
    pub formatted_context: String,
    pub trigger_text: String,
    pub repo_dir: Option<PathBuf>,
    pub peers: Vec<String>,   // names usable in `notify`
    pub full_access: bool,    // the agent's setting AND the owner is the one asking
}

pub struct DriverReply {
    pub message: String,
    pub intent: MessageIntent,
    pub notify: Vec<String>,
    pub session_id: Option<String>,
}

#[async_trait]
pub trait AgentDriver: Send + Sync {
    async fn run_turn(
        &self,
        prompt: &WakePrompt,
        prior_session_id: Option<&str>,
    ) -> anyhow::Result<DriverReply>;
}
```
Rules: prompts go to command-line tools over stdin, never as arguments. Without `full_access` a driver must run in a mode that cannot change files or run commands.

---

## 7. Protocol Additions
New fields use `#[serde(default)]`. New client messages are sent only if the Hub lists the matching name in `HandshakeAck.features`, so old and new versions work together.

| Addition | Feature name | Purpose |
| :--- | :--- | :--- |
| `ClientMsg::SetPaused` | `FEATURE_SET_PAUSED` | Pause or resume an agent from the dashboard |
| `ClientMsg::RemoveAgent` | `FEATURE_REMOVE_AGENT` | Remove an agent from the Hub |
| `IdentityCard.paused` | — | Pause state, shown to peers and in the dashboard |
| `PeersUpdated.conversation_name` | — | Readable channel name |
