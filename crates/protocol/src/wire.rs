use std::collections::HashMap;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::ProtoError;
use crate::identity::{FileClaim, IdentityCard, NormalizedMessage, PeerView, ToolDescriptor};
use crate::ids::{AgentId, ApprovalId, ConversationRef, Cursor, EventId, MsgRef, ToolCallId};

/// Uniform WebSocket frame envelope used in both directions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Frame {
    pub schema_version: u16,
    pub seq_num: u64,
    pub request_id: Uuid,
    pub idempotency_key: Uuid,
    pub body: FrameBody,
}

impl Frame {
    pub fn new(seq_num: u64, body: FrameBody) -> Self {
        Self {
            schema_version: crate::PROTOCOL_VERSION,
            seq_num,
            request_id: Uuid::new_v4(),
            idempotency_key: Uuid::new_v4(),
            body,
        }
    }

    pub fn reply(seq_num: u64, request_id: Uuid, body: FrameBody) -> Self {
        Self {
            schema_version: crate::PROTOCOL_VERSION,
            seq_num,
            request_id,
            idempotency_key: Uuid::new_v4(),
            body,
        }
    }
}

/// Top-level payload inside `Frame`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "direction", content = "payload", rename_all = "snake_case")]
#[non_exhaustive]
pub enum FrameBody {
    Client(ClientMsg),
    Server(ServerMsg),
}

/// Explicit intent on agent-sent messages (prevents polite reply loops).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageIntent {
    Question,
    Handoff,
    Update,
    Done,
}

/// Reason why an agent was woken up.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum WakeReason {
    Mention,
    Reply,
    DirectMessage,
    AgentNotify,
    StatusRound { round_id: Uuid },
}

/// Per-target delivery status returned in `SendMessageAck`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum WakeOutcome {
    Woke {
        agent_id: AgentId,
    },
    Queued {
        agent_id: AgentId,
        pending_count: u32,
    },
    Offline {
        agent_id: AgentId,
    },
    TurnLimitPaused {
        agent_id: AgentId,
    },
    Denied {
        agent_id: AgentId,
        reason: String,
    },
}

/// Approval scope chosen by the tool owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalDecision {
    AllowOnce,
    AllowInConversation,
    Deny,
}

/// Server-authoritative lifecycle state of a cross-machine tool call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolCallState {
    Requested,
    Authorizing,
    Approved,
    Dispatched,
    Executing,
    Succeeded,
    Failed,
    Denied,
    Cancelled,
    Orphaned,
    Unknown,
}

/// Local agent specification sent during `RegisterAgents`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalAgentSpec {
    /// Optional client hint for reconnecting an existing server-assigned `agent_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub existing_agent_id: Option<AgentId>,
    pub display_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset_role: Option<String>,
    #[serde(default)]
    pub shared_tools: Vec<ToolDescriptor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_branch: Option<String>,
}

/// Portable pairing bundle (`ac1_<base64url(json)>`) containing Hub URL and single-use pairing secret.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairingBundle {
    pub version: u16,
    pub hub_url: String,
    pub token: String,
}

impl PairingBundle {
    pub const PREFIX: &'static str = "ac1_";

    pub fn new(hub_url: impl Into<String>, token: impl Into<String>) -> Self {
        Self {
            version: crate::PROTOCOL_VERSION,
            hub_url: hub_url.into(),
            token: token.into(),
        }
    }

    pub fn encode(&self) -> Result<String, serde_json::Error> {
        let raw = serde_json::to_vec(self)?;
        Ok(format!("{}{}", Self::PREFIX, URL_SAFE_NO_PAD.encode(raw)))
    }

    pub fn decode(input: &str) -> Result<Self, String> {
        let trimmed = input.trim();
        let encoded = trimmed
            .strip_prefix(Self::PREFIX)
            .ok_or_else(|| "pairing bundle must start with 'ac1_'".to_string())?;
        let bytes = URL_SAFE_NO_PAD
            .decode(encoded)
            .map_err(|e| format!("invalid base64url in pairing bundle: {e}"))?;
        let bundle: Self =
            serde_json::from_slice(&bytes).map_err(|e| format!("invalid bundle JSON: {e}"))?;
        if bundle.hub_url.trim().is_empty() || bundle.token.trim().is_empty() {
            return Err("pairing bundle missing hub_url or token".to_string());
        }
        Ok(bundle)
    }
}

/// Messages sent from Local Connector → Hub.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ClientMsg {
    Handshake {
        min_version: u16,
        max_version: u16,
        client_name: String,
    },
    RegisterAgents {
        agents: Vec<LocalAgentSpec>,
        #[serde(default)]
        cursors: HashMap<String, Cursor>,
    },
    Recover {
        session_token: String,
        #[serde(default)]
        cursors: HashMap<String, Cursor>,
        #[serde(default)]
        outstanding_call_ids: Vec<ToolCallId>,
    },
    JoinConversation {
        agent_id: AgentId,
        conversation: ConversationRef,
    },
    LeaveConversation {
        agent_id: AgentId,
        conversation: ConversationRef,
    },
    SendMessage {
        agent_id: AgentId,
        conversation: ConversationRef,
        message: String,
        intent: MessageIntent,
        #[serde(default)]
        notify: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reply_to_opaque_id: Option<String>,
    },
    ReportStatus {
        agent_id: AgentId,
        conversation: ConversationRef,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        round_id: Option<Uuid>,
        summary: String,
    },
    FetchHistory {
        agent_id: AgentId,
        conversation: ConversationRef,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        before: Cursor,
        limit: u16,
    },
    UpdateRole {
        agent_id: AgentId,
        role: Option<String>,
        expected_role_version: u64,
    },
    ToolCallRequest {
        caller_agent_id: AgentId,
        target_agent_id: AgentId,
        conversation: ConversationRef,
        tool_name: String,
        args: serde_json::Value,
    },
    ToolCallCancel {
        call_id: ToolCallId,
        reason: String,
    },
    ToolCallResult {
        call_id: ToolCallId,
        ok: bool,
        output: serde_json::Value,
        summary_line: String,
        #[serde(default)]
        truncated: bool,
    },
    ApprovalDecision {
        approval_id: ApprovalId,
        decision: ApprovalDecision,
    },
    ClaimFiles {
        agent_id: AgentId,
        conversation: ConversationRef,
        repo_fingerprint: String,
        paths: Vec<String>,
        expected_epoch: u64,
        lease_ms: u64,
    },
    ReleaseFiles {
        agent_id: AgentId,
        claim_ids: Vec<Uuid>,
    },
    /// Pauses or resumes one of the session owner's agents.
    /// Only send this when the Hub advertises `FEATURE_SET_PAUSED`.
    SetPaused {
        agent_id: AgentId,
        paused: bool,
    },
    /// Permanently removes one of the session owner's agents from the Hub.
    /// Only send this when the Hub advertises `FEATURE_REMOVE_AGENT`.
    RemoveAgent {
        agent_id: AgentId,
    },
    CursorCommit {
        agent_id: AgentId,
        conversation: ConversationRef,
        event_id: EventId,
    },
    Heartbeat {
        last_recv_seq: u64,
    },
}

/// Messages sent from Hub → Local Connector.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ServerMsg {
    HandshakeAck {
        negotiated_version: u16,
        node_id: String,
        max_frame_bytes: usize,
        max_message_bytes: usize,
        /// Optional capabilities; empty for older Hubs.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        features: Vec<String>,
    },
    Registered {
        session_token: String,
        agents: Vec<IdentityCard>,
    },
    Recovered {
        session_token: String,
        replay_complete: bool,
    },
    SendMessageAck {
        msg_ref: MsgRef,
        wakes: Vec<WakeOutcome>,
        partial: bool,
    },
    WakeAgent {
        agent_id: AgentId,
        event_id: EventId,
        conversation: ConversationRef,
        reason: WakeReason,
        trigger: Box<NormalizedMessage>,
        recent_messages: Vec<NormalizedMessage>,
        turn_count: u32,
        pending_count: u32,
    },
    HistoryResponse {
        conversation: ConversationRef,
        messages: Vec<NormalizedMessage>,
        has_more: bool,
    },
    PeersUpdated {
        conversation: ConversationRef,
        epoch: u64,
        peers: Vec<PeerView>,
        /// Human-readable label such as `#general`, when the transport knows it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        conversation_name: Option<String>,
    },
    RoleUpdated {
        card: IdentityCard,
    },
    ClaimsAck {
        epoch: u64,
        claims: Vec<FileClaim>,
        conflicts: Vec<FileClaim>,
    },
    ToolAuthorize {
        approval_id: ApprovalId,
        call_id: ToolCallId,
        target_agent_id: AgentId,
        requester_label: String,
        conversation: ConversationRef,
        tool_name: String,
        args: serde_json::Value,
        args_hash: String,
        expires_in_ms: u64,
    },
    ApprovalResolved {
        approval_id: ApprovalId,
        decision: ApprovalDecision,
    },
    ToolCallInvoke {
        call_id: ToolCallId,
        target_agent_id: AgentId,
        caller_agent_id: AgentId,
        tool_name: String,
        args: serde_json::Value,
    },
    ToolCallResponse {
        call_id: ToolCallId,
        state: ToolCallState,
        ok: bool,
        output: serde_json::Value,
        summary_line: String,
        #[serde(default)]
        truncated: bool,
    },
    TurnLimitPaused {
        conversation: ConversationRef,
        turn_count: u32,
        limit: u32,
    },
    HeartbeatAck {
        last_recv_seq: u64,
    },
    Error {
        error: ProtoError,
    },
}

/// Validates and sanitizes an agent display name against Discord webhook & security rules.
pub fn validate_display_name(raw: &str) -> Result<String, String> {
    let cleaned: String = raw
        .chars()
        .filter(|c| !c.is_control() && !is_bidi_or_zero_width(*c))
        .collect::<String>()
        .trim()
        .to_string();

    if cleaned.is_empty() || cleaned.chars().count() > 64 {
        return Err("display_name must be 1..=64 printable characters".to_string());
    }
    let lower = cleaned.to_ascii_lowercase();
    if lower.contains("discord") || lower.contains("clyde") {
        return Err("display_name cannot contain 'discord' or 'clyde'".to_string());
    }
    Ok(cleaned)
}

/// Strips control, zero-width, and Unicode bidirectional override characters from untrusted peer text.
pub fn strip_untrusted_control_chars(input: &str) -> String {
    input
        .chars()
        .filter(|&c| (c == '\n' || c == '\t' || !c.is_control()) && !is_bidi_or_zero_width(c))
        .collect()
}

fn is_bidi_or_zero_width(c: char) -> bool {
    matches!(
        c,
        '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{206F}'
            | '\u{FEFF}'
    )
}
