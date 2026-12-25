use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use clap::Parser;
use connector::cli::{Cli, Commands};
use connector::config::{
    AgentProfileConfig, HubProfile, config_path_in, load_config, save_config_atomic,
};
use connector::daemon::run_daemon;
use connector::daemon_lock::{default_state_dir, read_daemon_state};
use connector::ide::McpEndpointConfig;
use connector::ide::configurators::{apply_patch_with_backup, detect_installed_ides};
use connector::mcp_stdio::{daemon_answers, run_mcp_stdio_shim};
use protocol::PairingBundle;

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let state_dir = cli.state_dir.unwrap_or_else(default_state_dir);

    // NEVER write logs to stdout! MCP JSON-RPC owns stdout.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    match cli.command {
        Commands::Daemon { repo } => {
            let repo_root = repo.or_else(|| std::env::current_dir().ok());
            // Reusing the last port keeps bookmarks and IDE configs valid.
            let port = cli.port.unwrap_or_else(|| {
                load_config(&config_path_in(&state_dir))
                    .map(|c| c.default_port)
                    .unwrap_or(protocol::DEFAULT_LOCAL_PORT)
            });
            run_daemon(port, state_dir, repo_root).await?;
        }
        Commands::Mcp { agent } => {
            run_mcp_stdio_shim(&state_dir, cli.port, agent.as_deref()).await?;
        }
        Commands::Login { bundle, profile } => {
            let decoded = PairingBundle::decode(&bundle)
                .map_err(|e| anyhow::anyhow!("invalid pairing bundle: {e}"))?;
            let cfg_path = config_path_in(&state_dir);

            // A running daemon pairs and connects by itself; a code works only once, so do not
            // try a second way if that fails.
            let mut paired_live = false;
            if let Some(daemon) = LiveDaemon::find(&state_dir).await {
                daemon
                    .post(
                        "/api/pair",
                        &serde_json::json!({ "bundle": bundle, "profile": profile }),
                    )
                    .await?;
                paired_live = true;
            }

            if !paired_live {
                // Exchange directly with the Hub so `agent-connector daemon` auto-connects on boot.
                let base_ws = connector::daemon::normalize_hub_base_url(&decoded.hub_url);
                let http_base = base_ws
                    .replace("wss://", "https://")
                    .replace("ws://", "http://");
                let client = reqwest::Client::new();
                let resp = client
                    .post(format!("{http_base}/api/pair/exchange"))
                    .json(&serde_json::json!({ "token": decoded.token }))
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    anyhow::bail!(
                        "the Hub refused this pairing code (HTTP {}). Codes work once and for 5 minutes; run /agent connect in Discord for a new one",
                        resp.status()
                    );
                }
                let json: serde_json::Value = resp.json().await?;
                let session_token = json
                    .get("session_token")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
                let space_id = json
                    .get("space_id")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());

                let mut cfg = load_config(&cfg_path)?;
                cfg.active_hub = Some(profile.clone());
                cfg.hubs.insert(
                    profile.clone(),
                    HubProfile {
                        hub_url: decoded.hub_url.clone(),
                        session_token,
                        space_id,
                    },
                );
                save_config_atomic(&cfg_path, &cfg)?;
            }

            eprintln!(
                "Paired Hub profile '{}' ({}) — config stored at {}",
                profile,
                decoded.hub_url,
                cfg_path.display()
            );
        }
        Commands::Init {
            name,
            role,
            repo,
            driver,
            model,
            share_repo,
        } => {
            let cfg_path = config_path_in(&state_dir);
            let mut cfg = load_config(&cfg_path)?;
            let display_name = name.unwrap_or_else(|| "Atlas".to_string());
            let validated =
                protocol::validate_display_name(&display_name).map_err(|e| anyhow::anyhow!(e))?;
            if let Some(id) = &driver {
                connector::drivers::validate_driver(id, model.as_deref())
                    .map_err(|e| anyhow::anyhow!(e))?;
            }
            let repo_dir = match repo {
                Some(dir) => Some(
                    std::path::absolute(&dir)
                        .with_context(|| format!("invalid folder {}", dir.display()))?,
                ),
                None => std::env::current_dir().ok(),
            };

            // A running daemon owns the config file and would overwrite changes made behind it.
            if let Some(daemon) = LiveDaemon::find(&state_dir).await {
                daemon
                    .post(
                        "/api/agents",
                        &serde_json::json!({
                            "display_name": validated,
                            "preset_role": role,
                            "driver": driver,
                            "driver_model": model,
                            "share_repo_fingerprint": share_repo,
                            "repo_dir": repo_dir,
                        }),
                    )
                    .await?;
                eprintln!(
                    "Added '{validated}' to the running daemon ({}).",
                    daemon.url
                );
                return Ok(());
            }
            let previous = cfg
                .agents
                .iter()
                .find(|a| a.display_name.eq_ignore_ascii_case(&validated))
                .cloned()
                .unwrap_or_default();
            cfg.agents
                .retain(|a| !a.display_name.eq_ignore_ascii_case(&validated));
            cfg.agents.push(AgentProfileConfig {
                display_name: validated.clone(),
                preset_role: role.clone(),
                repo_dir,
                share_repo_fingerprint: share_repo,
                driver: driver.clone(),
                driver_model: model.clone(),
                // Setting up an agent again keeps its identity and permissions.
                ..previous
            });
            save_config_atomic(&cfg_path, &cfg)?;
            eprintln!(
                "Initialized local agent '{}' (role: {:?}, driver: {:?}) in {}",
                validated,
                role,
                driver.as_deref().unwrap_or("mcp"),
                cfg_path.display()
            );
            eprintln!("Next steps:");
            eprintln!("  1. Start the local daemon: agent-connector daemon");
            eprintln!("  2. Configure your IDE:     agent-connector setup-ide --apply");
            eprintln!("  3. Restart your IDE once to load Agent Connector MCP tools.");
        }
        Commands::SetupIde { ide, agent, apply } => {
            let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("agent-connector"));
            let agent_name = match agent {
                Some(name) => name,
                None => {
                    let cfg = load_config(&config_path_in(&state_dir))?;
                    match cfg.agents.as_slice() {
                        [] => "Atlas".to_string(),
                        [one] => one.display_name.clone(),
                        many => anyhow::bail!(
                            "you have several agents; add --agent with one of: {}",
                            many.iter()
                                .map(|a| a.display_name.as_str())
                                .collect::<Vec<_>>()
                                .join(", ")
                        ),
                    }
                }
            };
            let mcp = McpEndpointConfig {
                server_name: "agent-connector".to_string(),
                binary_path: exe,
                agent_name: agent_name.clone(),
                http_url: format!(
                    "http://127.0.0.1:{}/mcp?agent={agent_name}",
                    cli.port.unwrap_or(protocol::DEFAULT_LOCAL_PORT)
                ),
                bearer_token_env: "AGENT_CONNECTOR_TOKEN".to_string(),
            };
            let mut patches = detect_installed_ides(&mcp);
            if let Some(filter) = ide {
                patches.retain(|p| p.ide_name.eq_ignore_ascii_case(&filter));
            }
            if patches.is_empty() {
                eprintln!(
                    "No supported IDE found. Add this command as an MCP server in your IDE:\n  {} mcp --agent {agent_name}",
                    mcp.binary_path.display()
                );
                return Ok(());
            }
            for patch in patches {
                eprintln!(
                    "Detected {} at {}",
                    patch.ide_name,
                    patch.config_path.display()
                );
                if apply {
                    let bak = apply_patch_with_backup(&patch)?;
                    eprintln!(
                        "  Applied! Backup: {:?}. Restart {} to load tools.",
                        bak, patch.ide_name
                    );
                } else {
                    eprintln!(
                        "  (Dry-run preview; pass --apply to write):\n{}",
                        patch.patched_json
                    );
                }
            }
        }
        Commands::Status => match LiveDaemon::find(&state_dir).await {
            Some(daemon) => print_status(&daemon).await?,
            None => {
                eprintln!("The connector is not running. Start it with: agent-connector daemon");
                std::process::exit(1);
            }
        },
    }

    Ok(())
}

/// The daemon that is running right now, if any.
struct LiveDaemon {
    url: String,
    client: reqwest::Client,
}

impl LiveDaemon {
    async fn find(state_dir: &Path) -> Option<Self> {
        let st = read_daemon_state(state_dir).ok()?;
        // The state file outlives a crashed daemon, and another program may use its port now.
        daemon_answers(&st).await.then(|| Self {
            url: format!("http://127.0.0.1:{}", st.port),
            client: reqwest::Client::new(),
        })
    }

    async fn get(&self, path: &str) -> Result<serde_json::Value> {
        let resp = self
            .client
            .get(format!("{}{path}", self.url))
            .send()
            .await?;
        Ok(resp.error_for_status()?.json().await?)
    }

    async fn post(&self, path: &str, body: &serde_json::Value) -> Result<()> {
        let csrf = self.get("/api/csrf").await?;
        let resp = self
            .client
            .post(format!("{}{path}", self.url))
            .header("X-CSRF-Token", csrf["csrf_token"].as_str().unwrap_or(""))
            .json(body)
            .send()
            .await?;
        if resp.status().is_success() {
            return Ok(());
        }
        let status = resp.status();
        let reply: serde_json::Value = resp.json().await.unwrap_or_default();
        match reply["error"].as_str() {
            Some(message) => anyhow::bail!("{message}"),
            None => anyhow::bail!("the daemon answered HTTP {status}"),
        }
    }
}

async fn print_status(daemon: &LiveDaemon) -> Result<()> {
    let state = daemon.get("/api/state").await?;
    let text = |v: &serde_json::Value| v.as_str().unwrap_or("").to_string();
    eprintln!("Dashboard: {}", daemon.url);
    let hub = text(&state["hub_url"]);
    match state["status"].as_str().unwrap_or("") {
        "connected" => eprintln!("Hub:       connected to {hub}"),
        "not_paired" => eprintln!("Hub:       not paired yet (run /agent connect in Discord)"),
        _ => eprintln!(
            "Hub:       not connected. {}",
            text(&state["status_detail"])
        ),
    }
    let agents = state["agents"].as_array().cloned().unwrap_or_default();
    if agents.is_empty() {
        eprintln!("Agents:    none yet");
    }
    for agent in agents {
        let answers = agent["driver"]
            .as_str()
            .map_or("answers from your IDE".to_string(), |d| {
                format!("answers with {d}")
            });
        let paused = if agent["paused"] == true {
            ", paused"
        } else {
            ""
        };
        let channels = agent["conversations"].as_array().map_or(0, Vec::len);
        eprintln!(
            "Agent:     {} ({answers}{paused}), in {channels} channel(s)",
            text(&agent["display_name"])
        );
    }
    Ok(())
}
