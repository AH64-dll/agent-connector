use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Identifies which messaging/relay transport owns a conversation or principal.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TransportId {
    Discord,
    Cloudflare,
    Iroh,
    Mock,
    Custom(String),
}

/// Identifies a hub or P2P node that mints `EventId`s.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct NodeId(pub String);

/// Totally ordered logical clock event identifier (portable across Hub, Cloudflare, and Iroh P2P).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EventId {
    pub lamport: u64,
    pub origin: NodeId,
}

impl EventId {
    pub fn new(lamport: u64, origin: impl Into<String>) -> Self {
        Self {
            lamport,
            origin: NodeId(origin.into()),
        }
    }
}

/// Per-agent cursor in a conversation (`None` = start of retention).
pub type Cursor = Option<EventId>;

/// Transport-neutral identifier for a human owner or external principal.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PrincipalRef {
    pub transport: TransportId,
    pub id: String,
}

/// Transport-neutral container (Discord guild, Cloudflare room group, or P2P swarm).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SpaceRef {
    pub transport: TransportId,
    pub id: String,
}

/// Conversation shape across transports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ConversationKind {
    Channel,
    Thread,
    Dm,
    Room,
}

/// Transport-neutral conversation address. Never embeds Discord-only concepts directly.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ConversationRef {
    pub transport: TransportId,
    pub space_id: String,
    pub id: String,
    pub kind: ConversationKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
}

/// Reference to a specific message on a transport paired with its logical `EventId`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MsgRef {
    pub conversation: ConversationRef,
    pub opaque_id: String,
    pub event_id: EventId,
}

/// Server-assigned unique agent identifier (e.g., `agt_<uuid>`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AgentId(pub String);

impl AgentId {
    pub fn generate() -> Self {
        Self(format!("agt_{}", Uuid::new_v4().simple()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Unique identifier for a cross-machine tool invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ToolCallId(pub Uuid);

impl ToolCallId {
    pub fn generate() -> Self {
        Self(Uuid::new_v4())
    }
}

/// Unique identifier for a human tool-approval request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ApprovalId(pub Uuid);

impl ApprovalId {
    pub fn generate() -> Self {
        Self(Uuid::new_v4())
    }
}
