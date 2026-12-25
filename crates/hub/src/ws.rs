use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use protocol::{
    AgentId, ClientMsg, DEAD_CONNECTION_MS, Frame, FrameBody, HEARTBEAT_INTERVAL_MS,
    MAX_WS_FRAME_BYTES, MAX_WS_MESSAGE_BYTES, ServerMsg,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, mpsc};

use crate::db::SessionRecord;
use crate::state::HubState;

/// Agent posts waiting for Discord on one connection.
const MAX_QUEUED_POSTS: usize = 64;
/// Tool calls and history reads in flight on one connection.
const MAX_CONCURRENT_SLOW_FRAMES: usize = 16;

#[derive(Debug, Deserialize)]
pub struct PairExchangeRequest {
    pub token: String,
}

#[derive(Debug, Serialize)]
pub struct PairExchangeResponse {
    pub session_token: String,
    pub space_id: String,
    pub owner_id: String,
}

/// Builds the Axum HTTP/WebSocket router for the Hub.
pub fn build_router(state: Arc<HubState>) -> Router {
    Router::new()
        .route("/health", get(health_handler))
        .route("/api/pair/exchange", post(pair_exchange_handler))
        .route("/ws", get(ws_upgrade_handler))
        .with_state(state)
}

async fn health_handler() -> &'static str {
    "ok"
}

async fn pair_exchange_handler(
    State(state): State<Arc<HubState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Json(req): Json<PairExchangeRequest>,
) -> Response {
    // Per address, so one noisy client cannot lock everyone else out of pairing.
    if !state
        .safety
        .allow_rate(&format!("pair_exchange:{}", peer.ip()))
    {
        return (StatusCode::TOO_MANY_REQUESTS, "rate limited").into_response();
    }
    match state.db.exchange_pairing(req.token).await {
        Ok((session_token, rec)) => Json(PairExchangeResponse {
            session_token,
            space_id: rec.space_id,
            owner_id: rec.owner_id,
        })
        .into_response(),
        Err(err) => (StatusCode::UNAUTHORIZED, Json(err)).into_response(),
    }
}

/// Authenticates `Authorization: Bearer <session_token>` BEFORE upgrading to WebSocket!
async fn ws_upgrade_handler(
    State(state): State<Arc<HubState>>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let Some(token) = extract_bearer(&headers) else {
        return (StatusCode::UNAUTHORIZED, "missing bearer token").into_response();
    };
    let session = match state.db.verify_session(token).await {
        Ok(s) => s,
        Err(err) => return (StatusCode::UNAUTHORIZED, Json(err)).into_response(),
    };

    ws.max_message_size(MAX_WS_MESSAGE_BYTES)
        .max_frame_size(MAX_WS_FRAME_BYTES)
        .on_upgrade(move |socket| handle_socket(state, session, socket))
}

async fn handle_socket(state: Arc<HubState>, session: SessionRecord, socket: WebSocket) {
    let (mut ws_sink, mut ws_stream) = socket.split();
    let (tx, mut rx) = mpsc::channel::<Frame>(128);

    state.register_owner_sender(&session.owner_id, tx.clone());

    // Dedicated bounded writer task so slow sockets never block routing.
    let writer_handle = tokio::spawn(async move {
        let mut ping_interval = tokio::time::interval(Duration::from_millis(HEARTBEAT_INTERVAL_MS));
        loop {
            tokio::select! {
                maybe_frame = rx.recv() => {
                    let Some(frame) = maybe_frame else { break; };
                    if let Ok(text) = serde_json::to_string(&frame)
                        && ws_sink.send(Message::Text(text.into())).await.is_err()
                    {
                        break;
                    }
                }
                _ = ping_interval.tick() => {
                    if ws_sink.send(Message::Ping(Vec::new().into())).await.is_err() {
                        break;
                    }
                }
            }
        }
    });

    // Frames that wait on Discord run off the read loop, so a slow post or an approval that
    // takes a minute can never stop this socket from delivering the approval itself.
    // Posts share one queue because their order matters; the rest run side by side.
    let (post_tx, mut post_rx) = mpsc::channel::<Frame>(MAX_QUEUED_POSTS);
    let post_worker = {
        let (state, session, tx) = (Arc::clone(&state), session.clone(), tx.clone());
        tokio::spawn(async move {
            while let Some(frame) = post_rx.recv().await {
                let reply = state
                    .handle_client_frame(&session, frame, &tx, &mut Vec::new())
                    .await;
                if tx.send(reply).await.is_err() {
                    break;
                }
            }
        })
    };
    let slow_slots = Arc::new(Semaphore::new(MAX_CONCURRENT_SLOW_FRAMES));

    let mut registered_on_conn: Vec<AgentId> = Vec::new();
    let idle_limit = Duration::from_millis(DEAD_CONNECTION_MS);

    // We ping every heartbeat, so a live peer is never silent for this long.
    while let Ok(Some(Ok(msg))) = tokio::time::timeout(idle_limit, ws_stream.next()).await {
        let text = match msg {
            Message::Text(text) => text,
            Message::Close(_) => break,
            Message::Ping(_) | Message::Pong(_) | Message::Binary(_) => continue,
        };
        let frame = match serde_json::from_str::<Frame>(&text) {
            Ok(frame) => frame,
            Err(e) => {
                tracing::warn!(error = %e, "invalid frame json from client");
                // Answer when possible, so a newer client is not left waiting for a timeout.
                if let Some(reply) = state.unreadable_frame_reply(&text)
                    && tx.send(reply).await.is_err()
                {
                    break;
                }
                continue;
            }
        };

        match &frame.body {
            FrameBody::Client(ClientMsg::SendMessage { .. } | ClientMsg::ReportStatus { .. }) => {
                if let Err(e) = post_tx.try_send(frame) {
                    let reply = state.busy_reply(e.into_inner().request_id);
                    if tx.send(reply).await.is_err() {
                        break;
                    }
                }
            }
            FrameBody::Client(
                ClientMsg::ToolCallRequest { .. } | ClientMsg::FetchHistory { .. },
            ) => {
                let Ok(slot) = Arc::clone(&slow_slots).try_acquire_owned() else {
                    if tx.send(state.busy_reply(frame.request_id)).await.is_err() {
                        break;
                    }
                    continue;
                };
                let (state, session, tx) = (Arc::clone(&state), session.clone(), tx.clone());
                tokio::spawn(async move {
                    let reply = state
                        .handle_client_frame(&session, frame, &tx, &mut Vec::new())
                        .await;
                    let _ = tx.send(reply).await;
                    drop(slot);
                });
            }
            _ => {
                let reply = state
                    .handle_client_frame(&session, frame, &tx, &mut registered_on_conn)
                    .await;
                let registered = match &reply.body {
                    FrameBody::Server(ServerMsg::Registered { agents, .. }) => Some(agents.clone()),
                    _ => None,
                };
                if tx.send(reply).await.is_err() {
                    break;
                }
                if let Some(cards) = registered {
                    state.agents_came_online(&session, &cards).await;
                }
            }
        }
    }

    // Other tasks may still hold clones of `tx`, so stop the workers instead of waiting for them.
    writer_handle.abort();
    post_worker.abort();
    state
        .connection_closed(&session, &registered_on_conn, &tx)
        .await;
}

fn extract_bearer(headers: &HeaderMap) -> Option<String> {
    let val = headers
        .get(axum::http::header::AUTHORIZATION)?
        .to_str()
        .ok()?;
    let tok = val.strip_prefix("Bearer ")?.trim();
    if tok.is_empty() {
        None
    } else {
        Some(tok.to_string())
    }
}
