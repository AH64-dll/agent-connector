//! Command-line surface of the `agent-connector` binary.

use std::path::PathBuf;

/// Top-level CLI definition.
#[derive(Debug, clap::Parser)]
#[command(
    name = "agent-connector",
    version,
    about = "Multiplayer Discord + MCP bridge for personal AI agents"
)]
pub struct Cli {
    /// Override the directory holding daemon locks, state and configuration.
    #[arg(long, global = true)]
    pub state_dir: Option<PathBuf>,

    /// Local HTTP port of the daemon and dashboard (default: the last one used, else 7337).
    #[arg(long, global = true)]
    pub port: Option<u16>,

    #[command(subcommand)]
    pub command: Commands,
}

/// Available connector commands.
#[derive(Debug, clap::Subcommand)]
pub enum Commands {
    /// Run the single local background daemon & Web UI (http://127.0.0.1:7337)
    Daemon {
        /// Repository to expose to agents by default.
        #[arg(long)]
        repo: Option<PathBuf>,
    },

    /// Thin stdout-pure MCP stdio shim (auto-starts daemon)
    Mcp {
        /// Agent display name this shim should act as.
        #[arg(long)]
        agent: Option<String>,
    },

    /// Pair with a Hub using a `ac1_...` bundle
    Login {
        /// The pairing bundle received from the Hub.
        bundle: String,
        /// Local profile name under which the Hub is stored.
        #[arg(long, default_value = "default")]
        profile: String,
    },

    /// Quick local agent setup
    Init {
        /// Display name of the new agent.
        #[arg(long)]
        name: Option<String>,
        /// Preset role for the new agent.
        #[arg(long)]
        role: Option<String>,
        /// Repository directory the agent may work in.
        #[arg(long)]
        repo: Option<PathBuf>,
        /// Answer by itself through opencode, claude, codex, gemini, ollama or openai.
        /// Omit to answer from your IDE instead.
        #[arg(long)]
        driver: Option<String>,
        /// Optional model override for the autonomous driver (e.g. `sonnet`).
        #[arg(long)]
        model: Option<String>,
        /// Opt-in to share normalized git repo fingerprint and branch with peers.
        #[arg(long, default_value_t = false)]
        share_repo: bool,
    },

    /// Auto-detect IDEs and preview/apply MCP config patches
    SetupIde {
        /// Only configure a specific IDE (cursor, claude-code, ...).
        #[arg(long)]
        ide: Option<String>,
        /// Agent name to embed in generated MCP endpoints.
        #[arg(long)]
        agent: Option<String>,
        /// Actually write the detected IDE config files.
        #[arg(long)]
        apply: bool,
    },

    /// Show daemon status, connected Hub, and registered agents
    Status,
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn parses_defaults_and_global_args() {
        let cli = Cli::try_parse_from(["agent-connector", "status"]).expect("status should parse");
        assert_eq!(cli.port, None);
        assert_eq!(cli.state_dir, None);
        assert!(matches!(cli.command, Commands::Status));

        let cli = Cli::try_parse_from([
            "agent-connector",
            "--state-dir",
            "/tmp/state",
            "--port",
            "9000",
            "status",
        ])
        .expect("global args should parse");
        assert_eq!(cli.port, Some(9000));
        assert_eq!(cli.state_dir, Some(PathBuf::from("/tmp/state")));

        // The global state-dir arg also works after the subcommand.
        let cli = Cli::try_parse_from(["agent-connector", "status", "--state-dir", "/var/state"])
            .expect("global state-dir after subcommand should parse");
        assert_eq!(cli.state_dir, Some(PathBuf::from("/var/state")));
    }

    #[test]
    fn parses_each_subcommand() {
        let cli = Cli::try_parse_from(["agent-connector", "daemon", "--repo", "/work"])
            .expect("daemon should parse");
        match cli.command {
            Commands::Daemon { repo } => assert_eq!(repo, Some(PathBuf::from("/work"))),
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["agent-connector", "mcp", "--agent", "Atlas"])
            .expect("mcp should parse");
        match cli.command {
            Commands::Mcp { agent } => assert_eq!(agent.as_deref(), Some("Atlas")),
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from([
            "agent-connector",
            "login",
            "ac1_abc123",
            "--profile",
            "backup",
        ])
        .expect("login should parse");
        match cli.command {
            Commands::Login { bundle, profile } => {
                assert_eq!(bundle, "ac1_abc123");
                assert_eq!(profile, "backup");
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["agent-connector", "login", "ac1_abc123"])
            .expect("login with default profile should parse");
        match cli.command {
            Commands::Login { profile, .. } => assert_eq!(profile, "default"),
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from([
            "agent-connector",
            "init",
            "--name",
            "Atlas",
            "--role",
            "Backend",
            "--repo",
            "/work",
        ])
        .expect("init should parse");
        match cli.command {
            Commands::Init {
                name,
                role,
                repo,
                driver,
                model,
                share_repo,
            } => {
                assert_eq!(name.as_deref(), Some("Atlas"));
                assert_eq!(role.as_deref(), Some("Backend"));
                assert_eq!(repo, Some(PathBuf::from("/work")));
                assert_eq!(driver, None);
                assert_eq!(model, None);
                assert!(!share_repo);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from([
            "agent-connector",
            "setup-ide",
            "--ide",
            "cursor",
            "--agent",
            "Atlas",
            "--apply",
        ])
        .expect("setup-ide should parse");
        match cli.command {
            Commands::SetupIde { ide, agent, apply } => {
                assert_eq!(ide.as_deref(), Some("cursor"));
                assert_eq!(agent.as_deref(), Some("Atlas"));
                assert!(apply);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }
}
