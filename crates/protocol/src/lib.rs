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
pub const MAX_WS_FRAME_BYTES: usize = 64 * 1024; // 64 KiB
pub const MAX_TOOL_OUTPUT_BYTES: usize = 1024 * 1024; // 1 MiB
pub const MAX_ATTACHMENT_BYTES: u64 = 10 * 1024 * 1024; // 10 MiB
pub const DEFAULT_HISTORY_LIMIT: u16 = 37;
pub const DEFAULT_TURN_LIMIT: u32 = 8;
pub const MAX_NOTIFY_TARGETS: usize = 8;
pub const MAX_WAIT_FOR_EVENTS_MS: u64 = 25_000;
pub const APPROVAL_TIMEOUT_MS: u64 = 60_000;
pub const CLAIM_LEASE_MS: u64 = 300_000;
pub const HEARTBEAT_INTERVAL_MS: u64 = 20_000;
pub const HUMAN_DEBOUNCE_MS: u64 = 1_500;
pub const DEFAULT_LOCAL_PORT: u16 = 7337;
