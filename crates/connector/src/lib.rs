//! Agent Connector — Local Daemon, MCP Server, Security Sandbox & Embedded Web UI.

pub mod api;
pub mod attachments;
pub mod cli;
pub mod config;
pub mod daemon;
pub mod daemon_lock;
pub mod drivers;
pub mod events;
pub mod git;
pub mod http_guard;
pub mod ide;
pub mod mcp_http;
pub mod mcp_stdio;
pub mod security;
pub mod tools;

use rust_embed::Embed;

#[derive(Embed)]
#[folder = "web/"]
pub struct WebAssets;

pub fn crate_ready() -> bool {
    WebAssets::get("index.html").is_some()
}
