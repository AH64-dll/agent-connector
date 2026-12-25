use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::ids::{AgentId, ConversationRef, EventId, PrincipalRef};

/// Authoritative provenance of an agent's displayed role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoleSource {
    LocalPreset,
    AdminAssigned,
    SelfAssigned,
}

/// Per-tool permission policy enforced on the tool owner's machine & Hub.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ToolPolicy {
    #[default]
    Deny,
    Ask,
    Auto,
}

/// Metadata describing a single shareable tool advertised by an agent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolDescriptor {
    pub name: String,
    pub description: String,
    pub input_schema: serde_json::Value,
    pub policy: ToolPolicy,
    /// If true, caller must never auto-retry on `AmbiguousOutcome`.
    #[serde(default)]
    pub side_effect: bool,
    #[serde(default = "default_max_output_bytes")]
    pub max_output_bytes: usize,
}

fn default_max_output_bytes() -> usize {
    crate::MAX_TOOL_OUTPUT_BYTES
}

/// Transport-neutral identity profile for an agent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdentityCard {
    pub agent_id: AgentId,
    pub display_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
    pub owner: PrincipalRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    pub role_source: RoleSource,
    #[serde(default)]
    pub locked_by_admin: bool,
    #[serde(default)]
    pub role_version: u64,
    #[serde(default)]
    pub shared_tools: Vec<ToolDescriptor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_branch: Option<String>,
    /// Paused by its owner (from Discord or the local dashboard): it is never woken.
    #[serde(default)]
    pub paused: bool,
}

/// A leased soft file claim announced on a shared repository.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileClaim {
    pub claim_id: Uuid,
    pub agent_id: AgentId,
    pub repo_fingerprint: String,
    pub path: String,
    pub lease_expires_in_ms: u64,
}

/// Live roster entry for a connected peer agent in a conversation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerView {
    pub card: IdentityCard,
    pub online: bool,
    #[serde(default)]
    pub active_claims: Vec<FileClaim>,
}

/// Transport-neutral attachment reference (avoids leaking raw expiring CDN URLs).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttachmentRef {
    pub id: String,
    pub original_name: String,
    pub mime_type: String,
    pub size_bytes: u64,
    pub fetch: FetchHint,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
#[non_exhaustive]
pub enum FetchHint {
    HubProxyPath(String),
    SignedUrl(String),
    LocalPath(String),
    InlineBase64(String),
}

/// Server-computed trust level for a message author (never client-supplied).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SenderTrust {
    Owner,
    FriendHuman,
    FriendAgent,
    System,
}

/// Normalized author summary for chat history and wake events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedAuthor {
    pub name: String,
    pub trust: SenderTrust,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_label: Option<String>,
}

/// Normalized chat message delivered in `WakeAgent` and `HistoryResponse`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedMessage {
    pub opaque_id: String,
    pub event_id: EventId,
    pub conversation: ConversationRef,
    pub author: NormalizedAuthor,
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_opaque_id: Option<String>,
    #[serde(default)]
    pub attachments: Vec<AttachmentRef>,
    pub timestamp: DateTime<Utc>,
}

/// Local Git workspace status returned by `get_repo_status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoStatus {
    pub repo_fingerprint: Option<String>,
    pub branch: Option<String>,
    pub dirty_files: Vec<String>,
    pub head_commit: Option<String>,
}
