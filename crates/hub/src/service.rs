use async_trait::async_trait;
use protocol::{AgentId, ConversationRef, IdentityCard, PeerView, ProtoError};
use serde::{Deserialize, Serialize};

/// Pairing bundle info returned when `/agent connect` creates a single-use pairing secret.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairingBundleInfo {
    pub bundle: String,
    pub expires_in_secs: u64,
    pub hub_url: String,
}

/// Target selector for pause/stop/resume commands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AgentTarget {
    One(String),
    AllOwned,
}

/// Core Hub service boundary used by Discord slash commands, embeds, and tests.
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
        target: AgentTarget,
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
        limit: Option<u32>,
    ) -> Result<(), ProtoError>;
}
