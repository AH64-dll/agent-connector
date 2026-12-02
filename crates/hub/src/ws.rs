use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use protocol::{AgentId, Frame, HEARTBEAT_INTERVAL_MS, MAX_WS_FRAME_BYTES, MAX_WS_MESSAGE_BYTES};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::db::SessionRecord;
use crate::state::HubState;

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
    Json(req): Json<PairExchangeRequest>,
) -> Response {
    if !state.safety.allow_rate("pair_exchange") {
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

    let mut registered_on_conn: Vec<AgentId> = Vec::new();

    while let Some(Ok(msg)) = ws_stream.next().await {
        match msg {
            Message::Text(text) => {
                if text.len() > MAX_WS_MESSAGE_BYTES {
                    break;
                }
                match serde_json::from_str::<Frame>(&text) {
                    Ok(frame) => {
                        let reply = state
                            .handle_client_frame(&session, frame, &tx, &mut registered_on_conn)
                            .await;
                        if tx.send(reply).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "invalid frame json from client");
                    }
                }
            }
            Message::Close(_) => break,
            Message::Ping(_) | Message::Pong(_) | Message::Binary(_) => {}
        }
    }

    // Clean up online agent presence and leased file claims on disconnect.
    state.unregister_agents_for_sender(&registered_on_conn);
    for aid in &registered_on_conn {
        let _ = state.db.release_file_claims(aid.clone(), Vec::new()).await;
    }
    drop(tx);
    let _ = writer_handle.await;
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
