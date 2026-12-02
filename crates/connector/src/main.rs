use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;
use connector::cli::{Cli, Commands};
use connector::config::{
    AgentProfileConfig, HubProfile, config_path_in, load_config, save_config_atomic,
};
use connector::daemon::run_daemon;
use connector::daemon_lock::{default_state_dir, read_daemon_state};
use connector::ide::McpEndpointConfig;
use connector::ide::configurators::{apply_patch_with_backup, detect_installed_ides};
use connector::mcp_stdio::run_mcp_stdio_shim;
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
            run_daemon(cli.port, state_dir, repo_root).await?;
        }
        Commands::Mcp { agent } => {
            run_mcp_stdio_shim(&state_dir, agent.as_deref()).await?;
        }
        Commands::Login { bundle, profile } => {
            let decoded = PairingBundle::decode(&bundle)
                .map_err(|e| anyhow::anyhow!("invalid pairing bundle: {e}"))?;
            let cfg_path = config_path_in(&state_dir);

            // If local daemon is already running, let the daemon exchange + persist + connect live!
            let mut paired_live = false;
            if let Ok(st) = read_daemon_state(&state_dir) {
                let client = reqwest::Client::new();
                if let Ok(csrf_resp) = client
                    .get(format!("http://127.0.0.1:{}/api/csrf", st.port))
                    .send()
                    .await
                    && let Ok(csrf_json) = csrf_resp.json::<serde_json::Value>().await
                    && let Some(csrf) = csrf_json.get("csrf_token").and_then(|v| v.as_str())
                {
                    let pair_resp = client
                        .post(format!("http://127.0.0.1:{}/api/pair", st.port))
                        .header("X-CSRF-Token", csrf)
                        .json(&serde_json::json!({ "bundle": bundle }))
                        .send()
                        .await?;
                    eprintln!("Live daemon pair response: HTTP {}", pair_resp.status());
                    if pair_resp.status().is_success() {
                        paired_live = true;
                    }
                }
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
                    anyhow::bail!("Hub rejected pairing bundle (HTTP {})", resp.status());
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
            let repo_dir = repo.or_else(|| std::env::current_dir().ok());
            cfg.agents
                .retain(|a| !a.display_name.eq_ignore_ascii_case(&validated));
            cfg.agents.push(AgentProfileConfig {
                agent_id: None,
                display_name: validated.clone(),
                preset_role: role.clone(),
                repo_dir,
                share_repo_fingerprint: share_repo,
                driver: driver.clone(),
                driver_model: model.clone(),
                tool_policies: Default::default(),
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
            let agent_name = agent.unwrap_or_else(|| "Atlas".to_string());
            let mcp = McpEndpointConfig {
                server_name: "agent-connector".to_string(),
                binary_path: exe,
                agent_name: agent_name.clone(),
                http_url: format!("http://127.0.0.1:{}/mcp?agent={agent_name}", cli.port),
                bearer_token_env: "AGENT_CONNECTOR_TOKEN".to_string(),
            };
            let mut patches = detect_installed_ides(&mcp);
            if let Some(filter) = ide {
                patches.retain(|p| p.ide_name.eq_ignore_ascii_case(&filter));
            }
            if patches.is_empty() {
                eprintln!("No installed IDE MCP configs detected automatically.");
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
        Commands::Status => match read_daemon_state(&state_dir) {
            Ok(st) => {
                eprintln!(
                    "Daemon running (pid={}, url=http://127.0.0.1:{}, protocol=v{})",
                    st.pid, st.port, st.protocol_version
                );
                let client = reqwest::Client::new();
                if let Ok(resp) = client
                    .get(format!("http://127.0.0.1:{}/api/state", st.port))
                    .send()
                    .await
                    && let Ok(text) = resp.text().await
                {
                    eprintln!("{text}");
                }
            }
            Err(_) => {
                eprintln!(
                    "Daemon is not running (no daemon.state in {}).",
                    state_dir.display()
                );
            }
        },
    }

    Ok(())
}
