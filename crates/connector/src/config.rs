//! Persistent multi-Hub configuration (`config.toml`) for the local connector.
//!
//! The file lives next to the daemon lock/state files (see
//! [`crate::daemon_lock::default_state_dir`]) and contains the locally cached
//! Hub pairings plus the agent profiles that can be registered with them.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

/// Serde/default value for [`ConnectorConfig::default_port`].
fn default_local_port() -> u16 {
    protocol::DEFAULT_LOCAL_PORT
}

/// A Hub the user has paired with, including its locally cached credentials.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HubProfile {
    pub hub_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub space_id: Option<String>,
}

/// A locally configured agent that may be registered with a Hub.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentProfileConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    pub display_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset_role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_dir: Option<PathBuf>,
    #[serde(default)]
    pub share_repo_fingerprint: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver_model: Option<String>,
    /// Lets the driver change files and run commands when the owner asks it to.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub full_access: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paused: bool,
    /// Paused or resumed while offline; the Hub still has to be told.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pause_unsynced: bool,
    #[serde(default)]
    pub tool_policies: BTreeMap<String, protocol::ToolPolicy>,
}

/// Root table of `config.toml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectorConfig {
    #[serde(default = "default_local_port")]
    pub default_port: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_hub: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub hubs: BTreeMap<String, HubProfile>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agents: Vec<AgentProfileConfig>,
}

// Implemented by hand (rather than derived) so `default_port` is the protocol
// default (7337) instead of zero.
impl Default for ConnectorConfig {
    fn default() -> Self {
        Self {
            default_port: default_local_port(),
            active_hub: None,
            hubs: BTreeMap::new(),
            agents: Vec::new(),
        }
    }
}

/// Canonical location of the connector configuration file.
pub fn default_config_path() -> PathBuf {
    config_path_in(&crate::daemon_lock::default_state_dir())
}

/// Returns `<state_dir>/config.toml`.
pub fn config_path_in(state_dir: &Path) -> PathBuf {
    state_dir.join("config.toml")
}

/// Loads a config file. A missing file is not an error: it yields the defaults.
pub fn load_config(path: &Path) -> Result<ConnectorConfig> {
    let raw = match std::fs::read_to_string(path) {
        Ok(raw) => raw,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ConnectorConfig::default());
        }
        Err(e) => {
            return Err(e).with_context(|| format!("failed to read config {}", path.display()));
        }
    };
    toml::from_str(&raw).with_context(|| format!("invalid config TOML at {}", path.display()))
}

/// Writes the config via a same-directory temp file followed by an atomic
/// rename/replace. Permissions are restricted to the current user on Unix.
pub fn save_config_atomic(path: &Path, cfg: &ConnectorConfig) -> Result<()> {
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => PathBuf::from("."),
    };
    std::fs::create_dir_all(&parent)
        .with_context(|| format!("failed to create config dir {}", parent.display()))?;

    let contents = toml::to_string_pretty(cfg).context("failed to serialize config as TOML")?;
    let mut tmp = tempfile::Builder::new()
        .prefix(".config.toml.")
        .suffix(".tmp")
        .tempfile_in(&parent)
        .with_context(|| format!("failed to create temp config in {}", parent.display()))?;
    tmp.write_all(contents.as_bytes())
        .context("failed to write temp config")?;
    tmp.flush().context("failed to flush temp config")?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o600))
            .context("failed to restrict config permissions")?;
    }

    tmp.persist(path)
        .map_err(|e| e.error)
        .with_context(|| format!("failed to atomically replace {}", path.display()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_config_loads_defaults() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("nested").join("config.toml");
        let cfg = load_config(&path)?;
        assert_eq!(cfg, ConnectorConfig::default());
        assert_eq!(cfg.default_port, protocol::DEFAULT_LOCAL_PORT);
        assert_eq!(cfg.default_port, 7337);
        assert!(cfg.active_hub.is_none());
        assert!(cfg.hubs.is_empty());
        assert!(cfg.agents.is_empty());
        Ok(())
    }

    #[test]
    fn save_then_load_round_trips() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("deep").join("dir").join("config.toml");

        let mut hubs = BTreeMap::new();
        hubs.insert(
            "default".to_string(),
            HubProfile {
                hub_url: "wss://hub.example.test/ws".to_string(),
                session_token: Some("tok_secret".to_string()),
                space_id: Some("space-1".to_string()),
            },
        );
        hubs.insert(
            "backup".to_string(),
            HubProfile {
                hub_url: "wss://backup.example.test/ws".to_string(),
                session_token: None,
                space_id: None,
            },
        );

        let mut tool_policies = BTreeMap::new();
        tool_policies.insert("shell".to_string(), protocol::ToolPolicy::Ask);
        tool_policies.insert("read_file".to_string(), protocol::ToolPolicy::Auto);

        let cfg = ConnectorConfig {
            default_port: 7444,
            active_hub: Some("default".to_string()),
            hubs,
            agents: vec![AgentProfileConfig {
                agent_id: Some("agt_test_1".to_string()),
                display_name: "Atlas".to_string(),
                preset_role: Some("Backend".to_string()),
                repo_dir: Some(PathBuf::from("D:/work/project")),
                share_repo_fingerprint: true,
                driver: Some("opencode".to_string()),
                driver_model: Some("opencode/hy4-flash-free".to_string()),
                tool_policies,
                full_access: true,
                paused: true,
                pause_unsynced: false,
            }],
        };

        save_config_atomic(&path, &cfg)?;
        let loaded = load_config(&path)?;
        assert_eq!(loaded, cfg);

        // Saving again must atomically replace the existing file.
        save_config_atomic(&path, &cfg)?;
        assert_eq!(load_config(&path)?, cfg);
        Ok(())
    }

    #[test]
    fn partial_toml_uses_field_defaults() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("config.toml");
        std::fs::write(&path, "active_hub = \"default\"\n")?;
        let cfg = load_config(&path)?;
        assert_eq!(cfg.default_port, protocol::DEFAULT_LOCAL_PORT);
        assert_eq!(cfg.active_hub.as_deref(), Some("default"));
        assert!(cfg.hubs.is_empty());
        assert!(cfg.agents.is_empty());
        Ok(())
    }
}
