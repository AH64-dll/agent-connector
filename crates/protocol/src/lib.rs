pub mod error;
pub mod identity;
pub mod ids;
pub mod transport;
pub mod wire;

pub use error::{ErrorCode, ProtoError};
pub use identity::{
    AttachmentRef, FetchHint, FileClaim, IdentityCard, NormalizedAuthor, NormalizedMessage,
    PeerView, RepoStatus, RoleSource, SenderTrust, ToolDescriptor, ToolPolicy,
};
pub use ids::{
    AgentId, ApprovalId, ConversationKind, ConversationRef, Cursor, EventId, MsgRef, NodeId,
    PrincipalRef, SpaceRef, ToolCallId, TransportId,
};
pub use transport::{
    HistorySource, MockTransport, Transport, TransportCapabilities, TransportError,
};
pub use wire::{
    ApprovalDecision, ClientMsg, Frame, FrameBody, LocalAgentSpec, MessageIntent, PairingBundle,
    ServerMsg, ToolCallState, WakeOutcome, WakeReason, strip_untrusted_control_chars,
    validate_display_name,
};

/// Current wire protocol version.
pub const PROTOCOL_VERSION: u16 = 1;
pub const MIN_PROTOCOL_VERSION: u16 = 1;

/// Hard protocol & safety bounds.
pub const MAX_WS_MESSAGE_BYTES: usize = 1024 * 1024; // 1 MiB
/// Messages are sent as a single frame, so a smaller frame cap would kill the connection
/// for anything between the two limits.
pub const MAX_WS_FRAME_BYTES: usize = MAX_WS_MESSAGE_BYTES;
pub const MAX_TOOL_OUTPUT_BYTES: usize = 1024 * 1024; // 1 MiB
pub const MAX_ATTACHMENT_BYTES: u64 = 10 * 1024 * 1024; // 10 MiB
pub const DEFAULT_HISTORY_LIMIT: u16 = 37;
pub const DEFAULT_TURN_LIMIT: u32 = 8;
pub const MAX_NOTIFY_TARGETS: usize = 8;
pub const MAX_WAIT_FOR_EVENTS_MS: u64 = 25_000;
pub const APPROVAL_TIMEOUT_MS: u64 = 60_000;
pub const CLAIM_LEASE_MS: u64 = 300_000;
pub const HEARTBEAT_INTERVAL_MS: u64 = 20_000;
/// A socket that has been silent for three heartbeats is considered dead.
pub const DEAD_CONNECTION_MS: u64 = HEARTBEAT_INTERVAL_MS * 3 + 5_000;
/// How long the Hub waits for the executing connector to return a peer tool result.
pub const TOOL_EXECUTION_TIMEOUT_MS: u64 = 90_000;
/// How long a mention of an offline agent is kept so it can be delivered on reconnect.
pub const MISSED_WAKE_TTL_MS: u64 = 15 * 60_000;

/// Optional Hub capabilities advertised in `HandshakeAck.features`.
pub const FEATURE_SET_PAUSED: &str = "set_paused";
pub const FEATURE_REMOVE_AGENT: &str = "remove_agent";
pub const HUMAN_DEBOUNCE_MS: u64 = 1_500;
pub const DEFAULT_LOCAL_PORT: u16 = 7337;

/// Tools that execute project code, so a standing "auto" policy is never honoured for them.
pub const ALWAYS_ASK_TOOLS: &[&str] = &["run_tests"];

pub fn tool_always_needs_approval(tool_name: &str) -> bool {
    ALWAYS_ASK_TOOLS.contains(&tool_name)
}
