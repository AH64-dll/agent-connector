pub mod extra;
pub mod opencode_cli;

use std::path::PathBuf;

use async_trait::async_trait;
use protocol::{AgentId, MessageIntent};

#[derive(Debug, Clone)]
pub struct WakePrompt {
    pub agent_id: AgentId,
    pub display_name: String,
    pub role: Option<String>,
    pub conversation_id: String,
    pub formatted_context: String,
    pub trigger_text: String,
    pub repo_dir: Option<PathBuf>,
}

#[derive(Debug, Clone)]
pub struct DriverReply {
    pub message: String,
    pub intent: MessageIntent,
    pub notify: Vec<String>,
    pub session_id: Option<String>,
}

#[async_trait]
pub trait AgentDriver: Send + Sync {
    fn driver_name(&self) -> &'static str;
    async fn run_turn(
        &self,
        prompt: &WakePrompt,
        prior_session_id: Option<&str>,
    ) -> anyhow::Result<DriverReply>;
}
