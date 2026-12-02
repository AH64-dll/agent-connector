pub mod configurators;

use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpEndpointConfig {
    pub server_name: String,
    pub binary_path: PathBuf,
    pub agent_name: String,
    pub http_url: String,
    pub bearer_token_env: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigPatch {
    pub ide_name: String,
    pub config_path: PathBuf,
    pub existed: bool,
    pub patched_json: String,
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
