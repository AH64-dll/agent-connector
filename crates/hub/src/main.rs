use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use hub::db::HubDb;
use hub::discord::bot::run_discord_bot;
use hub::discord::webhooks::DiscordOutbound;
use hub::state::{HubState, OutboundSink, RecordingOutbound};
use hub::ws::build_router;
use serenity::all::Http;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let bind_addr: SocketAddr = std::env::var("HUB_BIND_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:8080".to_string())
        .parse()?;
    let public_url =
        std::env::var("HUB_PUBLIC_URL").unwrap_or_else(|_| format!("ws://{bind_addr}"));
    let db_path = std::env::var("HUB_DB_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("hub_state.sqlite"));
    let node_id = std::env::var("HUB_NODE_ID").unwrap_or_else(|_| "hub-1".to_string());

    let db = HubDb::open_file(&db_path)?;
    let bot_token = std::env::var("DISCORD_BOT_TOKEN")
        .ok()
        .filter(|s| !s.trim().is_empty());

    let (outbound, discord_handle): (Arc<dyn OutboundSink>, Option<Arc<DiscordOutbound>>) =
        if let Some(ref token) = bot_token {
            let http = Arc::new(Http::new(token));
            let d = DiscordOutbound::new(http, db.clone());
            (d.clone(), Some(d))
        } else {
            tracing::warn!("DISCORD_BOT_TOKEN not set — running Hub in WS-only / local relay mode");
            (Arc::new(RecordingOutbound::default()), None)
        };

    let state = HubState::new(node_id, public_url.clone(), db, outbound);
    let router = build_router(Arc::clone(&state));
    let listener = TcpListener::bind(bind_addr).await?;

    tracing::info!(
        %bind_addr,
        %public_url,
        protocol_version = protocol::PROTOCOL_VERSION,
        "agent-connector-hub listening"
    );

    let ws_task = tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, router).await {
            tracing::error!(error = %e, "Hub HTTP/WS server failed");
        }
    });

    if let (Some(token), Some(d_out)) = (bot_token, discord_handle) {
        tokio::select! {
            res = run_discord_bot(token, state, d_out) => {
                if let Err(e) = res {
                    tracing::error!(error = %e, "Discord bot exited with error");
                }
            }
            _ = tokio::signal::ctrl_c() => {
                tracing::info!("Shutting down agent-connector-hub...");
            }
        }
    } else {
        tokio::signal::ctrl_c().await?;
        tracing::info!("Shutting down agent-connector-hub...");
    }

    ws_task.abort();
    Ok(())
}
