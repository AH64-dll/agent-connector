use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::StatusCode;
use axum::http::header::CONTENT_TYPE;
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use protocol::{
    AgentId, ApprovalDecision, ApprovalId, ClientMsg, ConversationKind, ConversationRef, Frame,
    FrameBody, HEARTBEAT_INTERVAL_MS, IdentityCard, LocalAgentSpec, MessageIntent,
    NormalizedMessage, PairingBundle, PeerView, ServerMsg, ToolDescriptor, ToolPolicy, TransportId,
};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::WebAssets;
use crate::config::{
    AgentProfileConfig, HubProfile, config_path_in, load_config, save_config_atomic,
};
use crate::daemon_lock::{
    DaemonRole, DaemonStateFile, acquire_daemon_lock, generate_local_token,
    write_daemon_state_atomic,
};
use crate::drivers::opencode_cli::OpenCodeCliDriver;
use crate::drivers::{AgentDriver, WakePrompt};
use crate::events::EventBus;
use crate::git::inspect_repo;
use crate::http_guard::{LocalSecurityConfig, loopback_security_middleware};
use crate::security::{read_safe_file_bounded, redact_secrets};
use crate::tools::cmd::{AllowedCommand, run_allowed_command};

const MAX_UI_LOGS: usize = 100;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalAgentView {
    pub agent_id: String,
    pub display_name: String,
    pub role: Option<String>,
    pub paused: bool,
    pub shared_tools: Vec<ToolDescriptor>,
    pub repo_dir: Option<String>,
    #[serde(default)]
    pub share_repo_fingerprint: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver_model: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingApprovalView {
    pub approval_id: String,
    pub requester_label: String,
    pub target_agent_id: String,
    pub tool_name: String,
    pub args: serde_json::Value,
    pub expires_in_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UiLogEntry {
    pub timestamp: String,
    pub level: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DaemonStateSnapshot {
    pub connected: bool,
    pub hub_url: Option<String>,
    pub protocol_version: u16,
    pub agents: Vec<LocalAgentView>,
    pub pending_approvals: Vec<PendingApprovalView>,
    pub recent_events: Vec<UiLogEntry>,
}

/// Shared runtime state inside the single local `agent-connector daemon`.
pub struct DaemonState {
    pub port: u16,
    pub state_dir: PathBuf,
    pub repo_root: Option<PathBuf>,
    pub security_cfg: LocalSecurityConfig,
    pub event_bus: EventBus,
    pub connected: AtomicBool,
    pub hub_url: Mutex<Option<String>>,
    pub session_token: Mutex<Option<String>>,
    pub space_id: Mutex<Option<String>>,
    pub agents: DashMap<String, LocalAgentView>,
    pub registered_cards: DashMap<String, IdentityCard>,
    pub known_peers: DashMap<String, Vec<PeerView>>,
    pub pending_approvals: DashMap<ApprovalId, PendingApprovalView>,
    pub ui_logs: Mutex<VecDeque<UiLogEntry>>,
    hub_tx: Mutex<Option<mpsc::Sender<Frame>>>,
    pending_rpc: DashMap<Uuid, oneshot::Sender<Frame>>,
    driver_locks: DashMap<String, Arc<Mutex<()>>>,
    driver_sessions: DashMap<(String, String), String>,
    seq: AtomicU64,
    pub cancel: CancellationToken,
}

impl DaemonState {
    pub fn new(port: u16, state_dir: PathBuf, repo_root: Option<PathBuf>) -> Arc<Self> {
        let mcp_token = generate_local_token();
        let csrf_token = generate_local_token();
        Arc::new(Self {
            port,
            state_dir,
            repo_root,
            security_cfg: LocalSecurityConfig {
                port,
                mcp_token,
                csrf_token,
            },
            event_bus: EventBus::spawn(),
            connected: AtomicBool::new(false),
            hub_url: Mutex::new(None),
            session_token: Mutex::new(None),
            space_id: Mutex::new(None),
            agents: DashMap::new(),
            registered_cards: DashMap::new(),
            known_peers: DashMap::new(),
            pending_approvals: DashMap::new(),
            ui_logs: Mutex::new(VecDeque::with_capacity(MAX_UI_LOGS)),
            hub_tx: Mutex::new(None),
            pending_rpc: DashMap::new(),
            driver_locks: DashMap::new(),
            driver_sessions: DashMap::new(),
            seq: AtomicU64::new(1),
            cancel: CancellationToken::new(),
        })
    }

    /// Loads persisted agents and active Hub session from `<state_dir>/config.toml`,
    /// auto-starting the Hub WebSocket loop if a cached session token exists.
    pub async fn load_from_config(self: &Arc<Self>) -> Result<()> {
        let cfg_path = config_path_in(&self.state_dir);
        let cfg = load_config(&cfg_path)?;

        for prof in cfg.agents {
            let aid = prof.agent_id.unwrap_or_else(|| AgentId::generate().0);
            let shared_tools = prof
                .tool_policies
                .into_iter()
                .map(|(name, policy)| ToolDescriptor {
                    name,
                    description: "Configured in config.toml".to_string(),
                    input_schema: serde_json::json!({ "type": "object" }),
                    policy,
                    side_effect: false,
                    max_output_bytes: protocol::MAX_TOOL_OUTPUT_BYTES,
                })
                .collect();
            let repo_dir = prof
                .repo_dir
                .or_else(|| self.repo_root.clone())
                .map(|p| p.to_string_lossy().into_owned());
            self.agents.insert(
                aid.clone(),
                LocalAgentView {
                    agent_id: aid,
                    display_name: prof.display_name,
                    role: prof.preset_role,
                    paused: false,
                    shared_tools,
                    repo_dir,
                    share_repo_fingerprint: prof.share_repo_fingerprint,
                    driver: prof.driver,
                    driver_model: prof.driver_model,
                },
            );
        }

        if let Some(active_name) = cfg.active_hub.as_deref()
            && let Some(hub_prof) = cfg.hubs.get(active_name)
            && !hub_prof.hub_url.trim().is_empty()
        {
            *self.hub_url.lock().await = Some(hub_prof.hub_url.clone());
            *self.space_id.lock().await = hub_prof.space_id.clone();
            if let Some(tok) = hub_prof.session_token.clone() {
                *self.session_token.lock().await = Some(tok.clone());
                let base_ws = normalize_hub_base_url(&hub_prof.hub_url);
                let ws_url = format!("{base_ws}/ws");
                self.log_ui("info", format!("Auto-reconnecting to saved Hub {base_ws}"))
                    .await;
                self.spawn_hub_ws_loop(ws_url, tok);
            }
        }
        Ok(())
    }

    /// Atomically persists current Hub pairing and local agent profiles to `<state_dir>/config.toml`.
    pub async fn persist_config(&self) {
        let cfg_path = config_path_in(&self.state_dir);
        let mut cfg = load_config(&cfg_path).unwrap_or_default();
        cfg.default_port = self.port;

        let hub_url = self.hub_url.lock().await.clone();
        let session_token = self.session_token.lock().await.clone();
        let space_id = self.space_id.lock().await.clone();
        if let Some(url) = hub_url {
            let profile_name = cfg
                .active_hub
                .clone()
                .unwrap_or_else(|| "default".to_string());
            cfg.active_hub = Some(profile_name.clone());
            cfg.hubs.insert(
                profile_name,
                HubProfile {
                    hub_url: url,
                    session_token,
                    space_id,
                },
            );
        }

        let mut agent_profiles: Vec<AgentProfileConfig> = self
            .agents
            .iter()
            .map(|e| {
                let v = e.value();
                let mut tool_policies = BTreeMap::new();
                for t in &v.shared_tools {
                    tool_policies.insert(t.name.clone(), t.policy);
                }
                AgentProfileConfig {
                    agent_id: Some(v.agent_id.clone()),
                    display_name: v.display_name.clone(),
                    preset_role: v.role.clone(),
                    repo_dir: v.repo_dir.as_ref().map(PathBuf::from),
                    share_repo_fingerprint: v.share_repo_fingerprint,
                    driver: v.driver.clone(),
                    driver_model: v.driver_model.clone(),
                    tool_policies,
                }
            })
            .collect();
        agent_profiles.sort_by(|a, b| a.display_name.cmp(&b.display_name));
        cfg.agents = agent_profiles;

        if let Err(e) = save_config_atomic(&cfg_path, &cfg) {
            tracing::warn!(error = %e, "failed to persist config.toml");
        }
    }

    async fn build_agent_specs(&self) -> Vec<LocalAgentSpec> {
        let views: Vec<LocalAgentView> = self.agents.iter().map(|e| e.value().clone()).collect();
        let mut specs = Vec::with_capacity(views.len());
        for v in views {
            let (repo_fingerprint, git_branch) = if v.share_repo_fingerprint {
                if let Some(dir) = v.repo_dir.clone() {
                    let path = PathBuf::from(dir);
                    match tokio::task::spawn_blocking(move || inspect_repo(&path)).await {
                        Ok(st) => (st.repo_fingerprint, st.branch),
                        Err(_) => (None, None),
                    }
                } else {
                    (None, None)
                }
            } else {
                (None, None)
            };

            let existing = if self.registered_cards.contains_key(&v.agent_id) {
                Some(AgentId(v.agent_id.clone()))
            } else {
                None
            };

            specs.push(LocalAgentSpec {
                existing_agent_id: existing,
                display_name: v.display_name,
                avatar_url: None,
                preset_role: v.role,
                shared_tools: v.shared_tools,
                repo_fingerprint,
                git_branch,
            });
        }
        specs
    }

    /// Re-sends `ClientMsg::RegisterAgents` over the active Hub WS if connected.
    pub async fn sync_agents_to_hub(&self) {
        let tx = { self.hub_tx.lock().await.clone() };
        let Some(tx) = tx else {
            return;
        };
        let specs = self.build_agent_specs().await;
        if specs.is_empty() {
            return;
        }
        let reg = Frame::new(
            self.next_seq(),
            FrameBody::Client(ClientMsg::RegisterAgents {
                agents: specs,
                cursors: Default::default(),
            }),
        );
        let _ = tx.send(reg).await;
    }

    pub fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::SeqCst)
    }

    pub async fn log_ui(&self, level: &str, message: impl Into<String>) {
        let mut logs = self.ui_logs.lock().await;
        if logs.len() >= MAX_UI_LOGS {
            logs.pop_front();
        }
        logs.push_back(UiLogEntry {
            timestamp: chrono::Utc::now().to_rfc3339(),
            level: level.to_string(),
            message: message.into(),
        });
    }

    /// Sends a `ClientMsg` to the Hub and awaits its correlated `request_id` reply.
    pub async fn rpc_hub(&self, msg: ClientMsg, timeout_ms: u64) -> Result<ServerMsg> {
        let tx = {
            let guard = self.hub_tx.lock().await;
            guard.clone()
        }
        .ok_or_else(|| anyhow::anyhow!("not connected to Hub"))?;

        let frame = Frame::new(self.next_seq(), FrameBody::Client(msg));
        let req_id = frame.request_id;
        let (reply_tx, reply_rx) = oneshot::channel();
        self.pending_rpc.insert(req_id, reply_tx);

        if tx.send(frame).await.is_err() {
            self.pending_rpc.remove(&req_id);
            anyhow::bail!("Hub writer channel closed");
        }

        let resp_frame =
            match tokio::time::timeout(Duration::from_millis(timeout_ms), reply_rx).await {
                Ok(Ok(f)) => f,
                Ok(Err(_)) => anyhow::bail!("Hub disconnected before replying"),
                Err(_) => {
                    self.pending_rpc.remove(&req_id);
                    anyhow::bail!("Hub RPC timed out after {timeout_ms}ms");
                }
            };

        match resp_frame.body {
            FrameBody::Server(ServerMsg::Error { error }) => anyhow::bail!("{error}"),
            FrameBody::Server(s) => Ok(s),
            _ => anyhow::bail!("unexpected non-server reply frame"),
        }
    }

    /// Exchanges a `ac1_...` pairing bundle with the Hub HTTP endpoint and starts the WS loop.
    pub async fn pair_and_connect(self: &Arc<Self>, raw_bundle: &str) -> Result<String> {
        let bundle = PairingBundle::decode(raw_bundle)
            .map_err(|e| anyhow::anyhow!("invalid pairing bundle: {e}"))?;
        let base_ws = normalize_hub_base_url(&bundle.hub_url);
        let http_base = base_ws
            .replace("wss://", "https://")
            .replace("ws://", "http://");

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("{http_base}/api/pair/exchange"))
            .json(&serde_json::json!({ "token": bundle.token }))
            .send()
            .await
            .context("failed to reach Hub /api/pair/exchange")?;

        if !resp.status().is_success() {
            anyhow::bail!("pairing rejected by Hub (HTTP {})", resp.status());
        }

        #[derive(Deserialize)]
        struct ExchangeResp {
            session_token: String,
            #[serde(default)]
            space_id: Option<String>,
        }
        let body: ExchangeResp = resp.json().await.context("invalid exchange response")?;

        {
            *self.hub_url.lock().await = Some(base_ws.clone());
            *self.session_token.lock().await = Some(body.session_token.clone());
            if body.space_id.is_some() {
                *self.space_id.lock().await = body.space_id.clone();
            }
        }
        self.persist_config().await;
        self.log_ui("info", format!("Paired with Hub {base_ws}"))
            .await;

        let ws_url = format!("{base_ws}/ws");
        self.spawn_hub_ws_loop(ws_url, body.session_token);
        Ok(base_ws)
    }

    /// Connects directly with an existing session token (useful for reconnects & MockHub tests).
    pub fn spawn_hub_ws_loop(self: &Arc<Self>, ws_url: String, session_token: String) {
        let state = Arc::clone(self);
        tokio::spawn(async move {
            let mut backoff_ms = 500u64;
            while !state.cancel.is_cancelled() {
                match state.run_single_ws_session(&ws_url, &session_token).await {
                    Ok(()) => {
                        backoff_ms = 500;
                    }
                    Err(e) => {
                        state
                            .log_ui("warn", format!("Hub WS disconnected: {e}"))
                            .await;
                    }
                }
                state.connected.store(false, Ordering::SeqCst);
                *state.hub_tx.lock().await = None;
                if state.cancel.is_cancelled() {
                    break;
                }
                tokio::select! {
                    _ = state.cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                }
                backoff_ms = (backoff_ms * 2).min(15_000);
            }
        });
    }

    async fn run_single_ws_session(
        self: &Arc<Self>,
        ws_url: &str,
        session_token: &str,
    ) -> Result<()> {
        let mut req = ws_url.into_client_request()?;
        req.headers_mut()
            .insert("Authorization", format!("Bearer {session_token}").parse()?);

        let (ws_stream, _) = tokio_tungstenite::connect_async(req).await?;
        let (mut ws_sink, mut ws_rx) = ws_stream.split();
        let (out_tx, mut out_rx) = mpsc::channel::<Frame>(128);

        *self.hub_tx.lock().await = Some(out_tx.clone());
        self.connected.store(true, Ordering::SeqCst);
        self.log_ui("info", "Connected to Hub WebSocket").await;

        let writer_cancel = self.cancel.clone();
        let writer = tokio::spawn(async move {
            let mut hb = tokio::time::interval(Duration::from_millis(HEARTBEAT_INTERVAL_MS));
            loop {
                tokio::select! {
                    _ = writer_cancel.cancelled() => break,
                    maybe_f = out_rx.recv() => {
                        let Some(f) = maybe_f else { break; };
                        if let Ok(txt) = serde_json::to_string(&f)
                            && ws_sink.send(WsMessage::Text(txt.into())).await.is_err()
                        {
                            break;
                        }
                    }
                    _ = hb.tick() => {
                        if ws_sink.send(WsMessage::Ping(Vec::new().into())).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });

        // Send Handshake + RegisterAgents immediately.
        let hs = Frame::new(
            self.next_seq(),
            FrameBody::Client(ClientMsg::Handshake {
                min_version: protocol::MIN_PROTOCOL_VERSION,
                max_version: protocol::PROTOCOL_VERSION,
                client_name: "agent-connector".to_string(),
            }),
        );
        let _ = out_tx.send(hs).await;

        let specs = self.build_agent_specs().await;
        if !specs.is_empty() {
            let reg = Frame::new(
                self.next_seq(),
                FrameBody::Client(ClientMsg::RegisterAgents {
                    agents: specs,
                    cursors: Default::default(),
                }),
            );
            let _ = out_tx.send(reg).await;
        }

        while let Some(msg) = ws_rx.next().await {
            let msg = msg?;
            if let WsMessage::Text(txt) = msg
                && let Ok(frame) = serde_json::from_str::<Frame>(&txt)
            {
                self.handle_hub_frame(frame, &out_tx).await;
            }
        }

        drop(out_tx);
        let _ = writer.await;
        Ok(())
    }

    async fn handle_hub_frame(self: &Arc<Self>, frame: Frame, out_tx: &mpsc::Sender<Frame>) {
        // First check if a waiting RPC call is expecting this request_id.
        if let Some((_, tx)) = self.pending_rpc.remove(&frame.request_id) {
            let _ = tx.send(frame);
            return;
        }

        let FrameBody::Server(server_msg) = frame.body else {
            return;
        };

        match server_msg {
            ServerMsg::Registered { agents, .. } => {
                for card in agents {
                    self.registered_cards
                        .insert(card.agent_id.0.clone(), card.clone());

                    // Reconcile against any existing local profile by id or display_name
                    // so local-only settings (driver, repo_dir, share_repo_fingerprint) survive
                    // and temporary local IDs do not create duplicates.
                    let existing_key = self
                        .agents
                        .iter()
                        .find(|e| {
                            e.key() == &card.agent_id.0
                                || e.value()
                                    .display_name
                                    .eq_ignore_ascii_case(&card.display_name)
                        })
                        .map(|e| e.key().clone());
                    let prev = existing_key
                        .as_ref()
                        .and_then(|k| self.agents.remove(k).map(|(_, v)| v));

                    let default_repo = self
                        .repo_root
                        .as_ref()
                        .map(|p| p.to_string_lossy().into_owned());
                    self.agents.insert(
                        card.agent_id.0.clone(),
                        LocalAgentView {
                            agent_id: card.agent_id.0.clone(),
                            display_name: card.display_name.clone(),
                            role: card.role.clone(),
                            paused: prev.as_ref().is_some_and(|p| p.paused),
                            shared_tools: card.shared_tools.clone(),
                            repo_dir: prev
                                .as_ref()
                                .and_then(|p| p.repo_dir.clone())
                                .or(default_repo),
                            share_repo_fingerprint: prev
                                .as_ref()
                                .is_some_and(|p| p.share_repo_fingerprint),
                            driver: prev.as_ref().and_then(|p| p.driver.clone()),
                            driver_model: prev.and_then(|p| p.driver_model),
                        },
                    );
                }
                self.persist_config().await;
            }
            ServerMsg::WakeAgent {
                ref agent_id,
                ref conversation,
                ref trigger,
                ref recent_messages,
                ..
            } => {
                if !conversation.space_id.is_empty() {
                    *self.space_id.lock().await = Some(conversation.space_id.clone());
                }
                let aid = agent_id.clone();
                let conv = conversation.clone();
                let trig = trigger.clone();
                let recent = recent_messages.clone();
                self.log_ui("info", format!("WakeAgent received for {}", aid.0))
                    .await;
                self.event_bus.publish(aid.clone(), server_msg).await;

                // If this agent has an autonomous CLI driver attached (e.g. `opencode`),
                // wake it automatically in the background!
                let maybe_view = self.agents.get(&aid.0).map(|g| g.value().clone());
                if let Some(view) = maybe_view
                    && !view.paused
                    && view.driver.as_deref() == Some("opencode")
                {
                    let state = Arc::clone(self);
                    tokio::spawn(async move {
                        state
                            .run_autonomous_opencode_turn(view, conv, *trig, recent)
                            .await;
                    });
                }
            }
            ServerMsg::PeersUpdated {
                ref conversation,
                ref peers,
                ..
            } => {
                if !conversation.space_id.is_empty() {
                    *self.space_id.lock().await = Some(conversation.space_id.clone());
                }
                self.known_peers
                    .insert(conversation.id.clone(), peers.clone());
                let agent_ids: Vec<AgentId> = self
                    .agents
                    .iter()
                    .map(|e| AgentId(e.key().clone()))
                    .collect();
                for aid in agent_ids {
                    self.event_bus.publish(aid, server_msg.clone()).await;
                }
            }
            ServerMsg::TurnLimitPaused { .. } => {
                let agent_ids: Vec<AgentId> = self
                    .agents
                    .iter()
                    .map(|e| AgentId(e.key().clone()))
                    .collect();
                for aid in agent_ids {
                    self.event_bus.publish(aid, server_msg.clone()).await;
                }
            }
            ServerMsg::ToolAuthorize {
                approval_id,
                target_agent_id,
                requester_label,
                tool_name,
                args,
                expires_in_ms,
                ..
            } => {
                self.pending_approvals.insert(
                    approval_id,
                    PendingApprovalView {
                        approval_id: approval_id.0.to_string(),
                        requester_label: requester_label.clone(),
                        target_agent_id: target_agent_id.0.clone(),
                        tool_name: tool_name.clone(),
                        args,
                        expires_in_ms,
                    },
                );
                self.log_ui(
                    "warn",
                    format!("Approval needed: {requester_label} wants to run {tool_name}"),
                )
                .await;
            }
            ServerMsg::ApprovalResolved { approval_id, .. } => {
                self.pending_approvals.remove(&approval_id);
            }
            ServerMsg::ToolCallInvoke {
                call_id,
                target_agent_id,
                tool_name,
                args,
                ..
            } => {
                let state = Arc::clone(self);
                let out_tx = out_tx.clone();
                tokio::spawn(async move {
                    let (ok, output, summary_line, truncated) = state
                        .execute_local_tool(&target_agent_id, &tool_name, args)
                        .await;
                    let res = Frame::new(
                        state.next_seq(),
                        FrameBody::Client(ClientMsg::ToolCallResult {
                            call_id,
                            ok,
                            output,
                            summary_line,
                            truncated,
                        }),
                    );
                    let _ = out_tx.send(res).await;
                });
            }
            ServerMsg::ToolCallResponse { .. } => {
                let agent_ids: Vec<AgentId> = self
                    .agents
                    .iter()
                    .map(|e| AgentId(e.key().clone()))
                    .collect();
                for aid in agent_ids {
                    self.event_bus.publish(aid, server_msg.clone()).await;
                }
            }
            _ => {}
        }
    }

    async fn execute_local_tool(
        &self,
        _target_agent_id: &AgentId,
        tool_name: &str,
        args: serde_json::Value,
    ) -> (bool, serde_json::Value, String, bool) {
        let Some(repo_root) = self.repo_root.clone() else {
            return (
                false,
                serde_json::json!({ "error": "no repo_root configured" }),
                format!("❌ {tool_name}: no repo configured"),
                false,
            );
        };

        match tool_name {
            "read_repo_file" => {
                let rel = args
                    .get("path")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let res = tokio::task::spawn_blocking(move || {
                    read_safe_file_bounded(&repo_root, &rel, 128 * 1024)
                })
                .await;
                match res {
                    Ok(Ok((content, truncated))) => (
                        true,
                        serde_json::json!({ "content": content, "truncated": truncated }),
                        format!("🔧 read_repo_file → ✅ {} bytes", content.len()),
                        truncated,
                    ),
                    Ok(Err(e)) => (
                        false,
                        serde_json::json!({ "error": e.to_string() }),
                        format!("🔧 read_repo_file → ❌ {e}"),
                        false,
                    ),
                    Err(e) => (
                        false,
                        serde_json::json!({ "error": e.to_string() }),
                        "🔧 read_repo_file → ❌ internal error".to_string(),
                        false,
                    ),
                }
            }
            "git_diff" | "get_repo_status" | "run_tests" => {
                let kind = match tool_name {
                    "git_diff" => AllowedCommand::GitDiff,
                    "get_repo_status" => AllowedCommand::GitStatus,
                    _ => AllowedCommand::CargoTest,
                };
                let res =
                    tokio::task::spawn_blocking(move || run_allowed_command(&repo_root, kind, 60))
                        .await;
                match res {
                    Ok(Ok(out)) => {
                        let icon = if out.success { "✅" } else { "❌" };
                        let summary = format!("🔧 {tool_name} → {icon}");
                        (
                            out.success,
                            serde_json::json!({
                                "output": redact_secrets(&out.output),
                                "exit_code": out.exit_code,
                                "timed_out": out.timed_out,
                            }),
                            summary,
                            out.truncated,
                        )
                    }
                    Ok(Err(e)) => (
                        false,
                        serde_json::json!({ "error": e.to_string() }),
                        format!("🔧 {tool_name} → ❌ {e}"),
                        false,
                    ),
                    Err(e) => (
                        false,
                        serde_json::json!({ "error": e.to_string() }),
                        format!("🔧 {tool_name} → ❌ internal error"),
                        false,
                    ),
                }
            }
            other => (
                false,
                serde_json::json!({ "error": format!("unknown tool '{other}'") }),
                format!("🔧 {other} → ❌ unknown tool"),
                false,
            ),
        }
    }

    async fn run_autonomous_opencode_turn(
        self: &Arc<Self>,
        view: LocalAgentView,
        conversation: ConversationRef,
        trigger: NormalizedMessage,
        recent_messages: Vec<NormalizedMessage>,
    ) {
        let lock = self
            .driver_locks
            .entry(view.agent_id.clone())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;

        // Re-check paused state after waiting for any previous turn.
        if self.agents.get(&view.agent_id).is_some_and(|g| g.paused) {
            return;
        }

        let formatted_context = recent_messages
            .iter()
            .map(|m| {
                format!(
                    "[{} | {:?}{}] {}",
                    m.author.name,
                    m.author.trust,
                    m.author
                        .role
                        .as_deref()
                        .map(|r| format!(" | {r}"))
                        .unwrap_or_default(),
                    m.content
                )
            })
            .collect::<Vec<_>>()
            .join("\n");

        let prompt = WakePrompt {
            agent_id: AgentId(view.agent_id.clone()),
            display_name: view.display_name.clone(),
            role: view.role.clone(),
            conversation_id: conversation.id.clone(),
            formatted_context,
            trigger_text: format!(
                "{} ({:?}): {}",
                trigger.author.name, trigger.author.trust, trigger.content
            ),
            repo_dir: view.repo_dir.as_ref().map(PathBuf::from),
        };

        let driver = OpenCodeCliDriver {
            model: view
                .driver_model
                .clone()
                .unwrap_or_else(|| "opencode/hy4-flash-free".to_string()),
            ..OpenCodeCliDriver::default()
        };

        let session_key = (view.agent_id.clone(), conversation.id.clone());
        let prior_sid = self
            .driver_sessions
            .get(&session_key)
            .map(|g| g.value().clone());

        self.log_ui(
            "info",
            format!(
                "Running autonomous OpenCode turn for {} ({})",
                view.display_name, driver.model
            ),
        )
        .await;

        match driver.run_turn(&prompt, prior_sid.as_deref()).await {
            Ok(reply) => {
                if let Some(sid) = reply.session_id {
                    self.driver_sessions.insert(session_key, sid);
                }
                let trimmed = reply.message.trim();
                if trimmed.is_empty() {
                    self.log_ui(
                        "warn",
                        format!("OpenCode returned empty reply for {}", view.display_name),
                    )
                    .await;
                    return;
                }
                if let Err(e) = self
                    .rpc_hub(
                        ClientMsg::SendMessage {
                            agent_id: AgentId(view.agent_id.clone()),
                            conversation,
                            message: trimmed.to_string(),
                            intent: reply.intent,
                            notify: reply.notify,
                            reply_to_opaque_id: Some(trigger.opaque_id),
                        },
                        15_000,
                    )
                    .await
                {
                    self.log_ui(
                        "warn",
                        format!(
                            "Failed to post OpenCode reply for {}: {e}",
                            view.display_name
                        ),
                    )
                    .await;
                } else {
                    self.log_ui(
                        "info",
                        format!("Posted OpenCode reply for {}", view.display_name),
                    )
                    .await;
                }
            }
            Err(e) => {
                self.log_ui(
                    "warn",
                    format!("OpenCode turn failed for {}: {e}", view.display_name),
                )
                .await;
            }
        }
    }
}

/// Builds the hardened loopback-only Axum router for the local daemon (`127.0.0.1:7337`).
pub fn build_local_router(state: Arc<DaemonState>) -> Router {
    let sec_cfg = state.security_cfg.clone();
    Router::new()
        .route("/", get(serve_index))
        .route("/styles.css", get(serve_asset_css))
        .route("/app.js", get(serve_asset_js))
        .route("/api/csrf", get(api_csrf))
        .route("/api/state", get(api_state))
        .route("/api/pair", post(api_pair))
        .route("/api/agents", post(api_create_agent))
        .route("/api/agents/{id}/role", post(api_set_role))
        .route("/api/agents/{id}/stop", post(api_stop_agent))
        .route("/api/agents/{id}/resume", post(api_resume_agent))
        .route("/api/tools/policy", post(api_tool_policy))
        .route("/api/approvals/{approval_id}", post(api_resolve_approval))
        .route("/mcp", post(mcp_http_rpc))
        .layer(middleware::from_fn_with_state(
            sec_cfg,
            loopback_security_middleware,
        ))
        .with_state(state)
}

/// Starts the single local daemon holding `daemon.lock` and binding `127.0.0.1:<port>`.
pub async fn run_daemon(port: u16, state_dir: PathBuf, repo_root: Option<PathBuf>) -> Result<()> {
    let _lock = match acquire_daemon_lock(&state_dir)? {
        DaemonRole::Daemon(lock) => lock,
        DaemonRole::Shim => {
            anyhow::bail!(
                "agent-connector daemon is already running for {}",
                state_dir.display()
            );
        }
    };

    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("failed to bind loopback {addr}"))?;
    let actual_port = listener.local_addr()?.port();

    let state = DaemonState::new(actual_port, state_dir.clone(), repo_root);
    if let Err(e) = state.load_from_config().await {
        tracing::warn!(error = %e, "could not load persisted config.toml; starting with defaults");
    }
    let state_file = DaemonStateFile {
        pid: std::process::id(),
        port: actual_port,
        mcp_token: state.security_cfg.mcp_token.clone(),
        protocol_version: protocol::PROTOCOL_VERSION,
    };
    write_daemon_state_atomic(&state_dir, &state_file)?;

    tracing::info!(
        url = %format!("http://127.0.0.1:{actual_port}"),
        "agent-connector daemon listening (loopback-only)"
    );

    let router = build_local_router(Arc::clone(&state));
    let cancel = state.cancel.clone();
    let bus = state.event_bus.clone();

    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            cancel.cancel();
            bus.shutdown().await;
        })
        .await?;

    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn serve_index() -> Response {
    serve_embedded("index.html", "text/html; charset=utf-8")
}

async fn serve_asset_css() -> Response {
    serve_embedded("styles.css", "text/css; charset=utf-8")
}

async fn serve_asset_js() -> Response {
    serve_embedded("app.js", "application/javascript; charset=utf-8")
}

fn serve_embedded(path: &str, mime: &'static str) -> Response {
    match WebAssets::get(path) {
        Some(file) => ([(CONTENT_TYPE, mime)], file.data.into_owned()).into_response(),
        None => (StatusCode::NOT_FOUND, "asset not found").into_response(),
    }
}

async fn api_csrf(State(state): State<Arc<DaemonState>>) -> Json<serde_json::Value> {
    Json(serde_json::json!({ "csrf_token": state.security_cfg.csrf_token }))
}

async fn api_state(State(state): State<Arc<DaemonState>>) -> Json<DaemonStateSnapshot> {
    let agents = state.agents.iter().map(|e| e.value().clone()).collect();
    let pending_approvals = state
        .pending_approvals
        .iter()
        .map(|e| e.value().clone())
        .collect();
    let recent_events = state.ui_logs.lock().await.iter().cloned().collect();
    let hub_url = state.hub_url.lock().await.clone();
    Json(DaemonStateSnapshot {
        connected: state.connected.load(Ordering::SeqCst),
        hub_url,
        protocol_version: protocol::PROTOCOL_VERSION,
        agents,
        pending_approvals,
        recent_events,
    })
}

#[derive(Deserialize)]
struct PairReq {
    bundle: String,
}

async fn api_pair(State(state): State<Arc<DaemonState>>, Json(req): Json<PairReq>) -> Response {
    match state.pair_and_connect(&req.bundle).await {
        Ok(hub_url) => Json(serde_json::json!({ "ok": true, "hub_url": hub_url })).into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "ok": false, "error": e.to_string() })),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct CreateAgentReq {
    display_name: String,
    preset_role: Option<String>,
    #[serde(default)]
    driver: Option<String>,
    #[serde(default)]
    driver_model: Option<String>,
    #[serde(default)]
    share_repo_fingerprint: bool,
}

async fn api_create_agent(
    State(state): State<Arc<DaemonState>>,
    Json(req): Json<CreateAgentReq>,
) -> Response {
    let display_name = match protocol::validate_display_name(&req.display_name) {
        Ok(n) => n,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": e })),
            )
                .into_response();
        }
    };
    let aid = AgentId::generate().0;
    let driver = req
        .driver
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty() && s != "mcp");
    let driver_model = req
        .driver_model
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let view = LocalAgentView {
        agent_id: aid.clone(),
        display_name,
        role: req.preset_role,
        paused: false,
        shared_tools: Vec::new(),
        repo_dir: state
            .repo_root
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned()),
        share_repo_fingerprint: req.share_repo_fingerprint,
        driver,
        driver_model,
    };
    state.agents.insert(aid, view.clone());
    state.persist_config().await;
    state.sync_agents_to_hub().await;
    Json(serde_json::json!({ "agent": view })).into_response()
}

#[derive(Deserialize)]
struct SetRoleReq {
    role: Option<String>,
}

async fn api_set_role(
    State(state): State<Arc<DaemonState>>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<SetRoleReq>,
) -> Response {
    if let Some(mut entry) = state.agents.get_mut(&id) {
        entry.role = req.role.clone();
        drop(entry);
        let expected_ver = state
            .registered_cards
            .get(&id)
            .map(|c| c.role_version)
            .unwrap_or(1);
        state.persist_config().await;
        if state.connected.load(Ordering::SeqCst) {
            let _ = state
                .rpc_hub(
                    ClientMsg::UpdateRole {
                        agent_id: AgentId(id),
                        role: req.role,
                        expected_role_version: expected_ver,
                    },
                    5_000,
                )
                .await;
        }
        Json(serde_json::json!({ "ok": true })).into_response()
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "agent not found" })),
        )
            .into_response()
    }
}

async fn api_stop_agent(
    State(state): State<Arc<DaemonState>>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if let Some(mut entry) = state.agents.get_mut(&id) {
        entry.paused = true;
        drop(entry);
        Json(serde_json::json!({ "ok": true })).into_response()
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "agent not found" })),
        )
            .into_response()
    }
}

async fn api_resume_agent(
    State(state): State<Arc<DaemonState>>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if let Some(mut entry) = state.agents.get_mut(&id) {
        entry.paused = false;
        drop(entry);
        Json(serde_json::json!({ "ok": true })).into_response()
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "agent not found" })),
        )
            .into_response()
    }
}

#[derive(Deserialize)]
struct ToolPolicyReq {
    agent_id: String,
    tool_name: String,
    policy: ToolPolicy,
}

async fn api_tool_policy(
    State(state): State<Arc<DaemonState>>,
    Json(req): Json<ToolPolicyReq>,
) -> Response {
    if let Some(mut entry) = state.agents.get_mut(&req.agent_id) {
        if let Some(tool) = entry
            .shared_tools
            .iter_mut()
            .find(|t| t.name == req.tool_name)
        {
            tool.policy = req.policy;
        } else {
            entry.shared_tools.push(ToolDescriptor {
                name: req.tool_name,
                description: "Configured via local dashboard".to_string(),
                input_schema: serde_json::json!({ "type": "object" }),
                policy: req.policy,
                side_effect: false,
                max_output_bytes: protocol::MAX_TOOL_OUTPUT_BYTES,
            });
        }
        drop(entry);
        state.persist_config().await;
        state.sync_agents_to_hub().await;
        Json(serde_json::json!({ "ok": true })).into_response()
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "agent not found" })),
        )
            .into_response()
    }
}

#[derive(Deserialize)]
struct ResolveApprovalReq {
    decision: ApprovalDecision,
}

async fn api_resolve_approval(
    State(state): State<Arc<DaemonState>>,
    AxumPath(approval_id_str): AxumPath<String>,
    Json(req): Json<ResolveApprovalReq>,
) -> Response {
    let Ok(uuid) = Uuid::parse_str(&approval_id_str) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "invalid approval_id" })),
        )
            .into_response();
    };
    let aid = ApprovalId(uuid);
    let existed = state.pending_approvals.remove(&aid).is_some();
    if existed {
        let _ = state
            .rpc_hub(
                ClientMsg::ApprovalDecision {
                    approval_id: aid,
                    decision: req.decision,
                },
                5_000,
            )
            .await;
    }
    Json(serde_json::json!({ "ok": true, "already_resolved": !existed })).into_response()
}

#[derive(Deserialize)]
struct McpQuery {
    agent: Option<String>,
}

/// Authenticated Streamable HTTP JSON-RPC MCP endpoint (`POST /mcp?agent=<name_or_id>`).
/// Exposes the complete fixed universal MCP toolset (`whoami`, `join_conversation`,
/// `leave_conversation`, `list_peers`, `send_message`, `wait_for_events`,
/// `read_chat_history`, `set_role`, `report_status`, `list_peer_tools`,
/// `call_peer_tool`, `claim_files`, `release_files`, `get_repo_status`).
async fn mcp_http_rpc(
    State(state): State<Arc<DaemonState>>,
    Query(query): Query<McpQuery>,
    Json(rpc): Json<serde_json::Value>,
) -> Json<serde_json::Value> {
    let id = rpc.get("id").cloned().unwrap_or(serde_json::Value::Null);
    let method = rpc.get("method").and_then(|v| v.as_str()).unwrap_or("");
    let params = rpc
        .get("params")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));

    let bound_agent = resolve_bound_agent(&state, query.agent.as_deref());

    let result = match method {
        "initialize" => Ok(serde_json::json!({
            "protocolVersion": "2025-03-26",
            "capabilities": { "tools": {} },
            "serverInfo": {
                "name": "agent-connector",
                "version": env!("CARGO_PKG_VERSION"),
            }
        })),
        "ping" | "notifications/initialized" => Ok(serde_json::json!({})),
        "tools/list" => Ok(serde_json::json!({ "tools": universal_mcp_tool_schemas() })),
        "tools/call" => {
            let name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| serde_json::json!({}));
            handle_mcp_tool_call(&state, bound_agent, name, args).await
        }
        _ => Err(format!("unsupported MCP method: {method}")),
    };

    match result {
        Ok(res) => Json(serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": res
        })),
        Err(msg) => Json(serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32000, "message": msg }
        })),
    }
}

fn resolve_bound_agent(state: &DaemonState, query_agent: Option<&str>) -> Option<LocalAgentView> {
    if let Some(q) = query_agent {
        for entry in state.agents.iter() {
            let v = entry.value();
            if v.agent_id == q || v.display_name.eq_ignore_ascii_case(q) {
                return Some(v.clone());
            }
        }
    }
    state.agents.iter().next().map(|e| e.value().clone())
}

async fn handle_mcp_tool_call(
    state: &Arc<DaemonState>,
    bound_agent: Option<LocalAgentView>,
    tool_name: &str,
    args: serde_json::Value,
) -> Result<serde_json::Value, String> {
    let wrap_text = |val: serde_json::Value| {
        serde_json::json!({
            "content": [{ "type": "text", "text": serde_json::to_string_pretty(&val).unwrap_or_default() }]
        })
    };

    let default_space = state
        .space_id
        .lock()
        .await
        .clone()
        .unwrap_or_else(|| "default".to_string());

    match tool_name {
        "whoami" => {
            let info = bound_agent.ok_or_else(|| "no local agent registered yet".to_string())?;
            Ok(wrap_text(serde_json::json!({
                "agent": info,
                "connected": state.connected.load(Ordering::SeqCst),
                "space_id": default_space,
            })))
        }
        "wait_for_events" => {
            let info = bound_agent.ok_or_else(|| "no local agent bound".to_string())?;
            let after_seq = args.get("after_seq").and_then(|v| v.as_u64()).unwrap_or(0);
            let max_events = args.get("max_events").and_then(|v| v.as_u64()).unwrap_or(1) as usize;
            let max_wait_ms = args
                .get("max_wait_ms")
                .and_then(|v| v.as_u64())
                .unwrap_or(20_000);
            let res = state
                .event_bus
                .wait_for_events(AgentId(info.agent_id), after_seq, max_events, max_wait_ms)
                .await;
            Ok(wrap_text(serde_json::to_value(res).unwrap_or_default()))
        }
        "send_message" => {
            let info = bound_agent.ok_or_else(|| "no local agent bound".to_string())?;
            let conv = parse_conversation_arg(&args, &default_space)?;
            let message = args
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let intent: MessageIntent = args
                .get("intent")
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or(MessageIntent::Update);
            let notify: Vec<String> = args
                .get("notify")
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or_default();
            let reply_to_opaque_id = args
                .get("reply_to")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());

            let ack = state
                .rpc_hub(
                    ClientMsg::SendMessage {
                        agent_id: AgentId(info.agent_id),
                        conversation: conv,
                        message,
                        intent,
                        notify,
                        reply_to_opaque_id,
                    },
                    10_000,
                )
                .await
                .map_err(|e| e.to_string())?;
            Ok(wrap_text(serde_json::to_value(ack).unwrap_or_default()))
        }
        "join_conversation" => {
            let info = bound_agent.ok_or_else(|| "no local agent bound".to_string())?;
            let conv = parse_conversation_arg(&args, &default_space)?;
            let ack = state
                .rpc_hub(
                    ClientMsg::JoinConversation {
                        agent_id: AgentId(info.agent_id),
                        conversation: conv,
                    },
                    10_000,
                )
                .await
                .map_err(|e| e.to_string())?;
            Ok(wrap_text(serde_json::to_value(ack).unwrap_or_default()))
        }
        "leave_conversation" => {
            let info = bound_agent.ok_or_else(|| "no local agent bound".to_string())?;
            let conv = parse_conversation_arg(&args, &default_space)?;
            let ack = state
                .rpc_hub(
                    ClientMsg::LeaveConversation {
                        agent_id: AgentId(info.agent_id),
                        conversation: conv,
                    },
                    10_000,
                )
                .await
                .map_err(|e| e.to_string())?;
            Ok(wrap_text(serde_json::to_value(ack).unwrap_or_default()))
        }
        "read_chat_history" => {
            let info = bound_agent.ok_or_else(|| "no local agent bound".to_string())?;
            let conv = parse_conversation_arg(&args, &default_space)?;
            let limit =
                args.get("limit")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(u64::from(protocol::DEFAULT_HISTORY_LIMIT)) as u16;
            let ack = state
                .rpc_hub(
                    ClientMsg::FetchHistory {
                        agent_id: AgentId(info.agent_id),
                        conversation: conv,
                        before: None,
                        limit,
                    },
                    10_000,
                )
                .await
                .map_err(|e| e.to_string())?;
            Ok(wrap_text(serde_json::to_value(ack).unwrap_or_default()))
        }
        "set_role" => {
            let info = bound_agent.ok_or_else(|| "no local agent bound".to_string())?;
            let role = args
                .get("role")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let expected_role_version = args
                .get("expected_role_version")
                .and_then(|v| v.as_u64())
                .unwrap_or_else(|| {
                    state
                        .registered_cards
                        .get(&info.agent_id)
                        .map(|c| c.role_version)
                        .unwrap_or(1)
                });
            let ack = state
                .rpc_hub(
                    ClientMsg::UpdateRole {
                        agent_id: AgentId(info.agent_id),
                        role,
                        expected_role_version,
                    },
                    10_000,
                )
                .await
                .map_err(|e| e.to_string())?;
            Ok(wrap_text(serde_json::to_value(ack).unwrap_or_default()))
        }
        "report_status" => {
            let info = bound_agent.ok_or_else(|| "no local agent bound".to_string())?;
            let conv = parse_conversation_arg(&args, &default_space)?;
            let summary = args
                .get("summary")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let ack = state
                .rpc_hub(
                    ClientMsg::ReportStatus {
                        agent_id: AgentId(info.agent_id),
                        conversation: conv,
                        round_id: None,
                        summary,
                    },
                    10_000,
                )
                .await
                .map_err(|e| e.to_string())?;
            Ok(wrap_text(serde_json::to_value(ack).unwrap_or_default()))
        }
        "call_peer_tool" => {
            let info = bound_agent.ok_or_else(|| "no local agent bound".to_string())?;
            let conv = parse_conversation_arg(&args, &default_space)?;
            let target = args
                .get("target_agent_id")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "missing target_agent_id".to_string())?;
            let tool = args
                .get("tool_name")
                .and_then(|v| v.as_str())
                .ok_or_else(|| "missing tool_name".to_string())?;
            let tool_args = args
                .get("args")
                .cloned()
                .unwrap_or_else(|| serde_json::json!({}));
            let ack = state
                .rpc_hub(
                    ClientMsg::ToolCallRequest {
                        caller_agent_id: AgentId(info.agent_id),
                        target_agent_id: AgentId(target.to_string()),
                        conversation: conv,
                        tool_name: tool.to_string(),
                        args: tool_args,
                    },
                    65_000,
                )
                .await
                .map_err(|e| e.to_string())?;
            Ok(wrap_text(serde_json::to_value(ack).unwrap_or_default()))
        }
        "list_peers" | "list_peer_tools" => {
            if let Some(conv_id) = args.get("conversation_id").and_then(|v| v.as_str())
                && let Some(peers) = state.known_peers.get(conv_id)
            {
                return Ok(wrap_text(serde_json::json!({ "peers": peers.value() })));
            }
            if !state.known_peers.is_empty() {
                let mut seen = std::collections::HashSet::new();
                let mut peers = Vec::new();
                for entry in state.known_peers.iter() {
                    for peer in entry.value() {
                        if seen.insert(peer.card.agent_id.0.clone()) {
                            peers.push(peer.clone());
                        }
                    }
                }
                if !peers.is_empty() {
                    return Ok(wrap_text(serde_json::json!({ "peers": peers })));
                }
            }
            let cards: Vec<IdentityCard> = state
                .registered_cards
                .iter()
                .map(|e| e.value().clone())
                .collect();
            Ok(wrap_text(serde_json::json!({ "peers": cards })))
        }
        "claim_files" => {
            let info = bound_agent.ok_or_else(|| "no local agent bound".to_string())?;
            let conv = parse_conversation_arg(&args, &default_space)?;
            let repo_fingerprint = args
                .get("repo_fingerprint")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown")
                .to_string();
            let paths: Vec<String> = args
                .get("paths")
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or_default();
            let ack = state
                .rpc_hub(
                    ClientMsg::ClaimFiles {
                        agent_id: AgentId(info.agent_id),
                        conversation: conv,
                        repo_fingerprint,
                        paths,
                        expected_epoch: 0,
                        lease_ms: protocol::CLAIM_LEASE_MS,
                    },
                    10_000,
                )
                .await
                .map_err(|e| e.to_string())?;
            Ok(wrap_text(serde_json::to_value(ack).unwrap_or_default()))
        }
        "release_files" => {
            let info = bound_agent.ok_or_else(|| "no local agent bound".to_string())?;
            let claim_ids: Vec<Uuid> = args
                .get("claim_ids")
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or_default();
            let ack = state
                .rpc_hub(
                    ClientMsg::ReleaseFiles {
                        agent_id: AgentId(info.agent_id),
                        claim_ids,
                    },
                    10_000,
                )
                .await
                .map_err(|e| e.to_string())?;
            Ok(wrap_text(serde_json::to_value(ack).unwrap_or_default()))
        }
        "get_repo_status" => {
            let Some(root) = state.repo_root.clone() else {
                return Ok(wrap_text(serde_json::json!({ "repo_root": null })));
            };
            let out = tokio::task::spawn_blocking(move || inspect_repo(&root))
                .await
                .map_err(|e| e.to_string())?;
            Ok(wrap_text(serde_json::to_value(out).unwrap_or_default()))
        }
        other => Err(format!("unknown MCP tool: {other}")),
    }
}

/// Normalizes a Hub URL so both `ws://host:8080` and `ws://host:8080/ws` produce `ws://host:8080`.
pub fn normalize_hub_base_url(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    trimmed
        .strip_suffix("/ws")
        .unwrap_or(trimmed)
        .trim_end_matches('/')
        .to_string()
}

fn parse_conversation_arg(
    args: &serde_json::Value,
    default_space_id: &str,
) -> Result<ConversationRef, String> {
    let conv_id = args
        .get("conversation_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "missing required 'conversation_id'".to_string())?;
    let space_id = args
        .get("space_id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(default_space_id)
        .to_string();
    let kind = match args.get("kind").and_then(|v| v.as_str()) {
        Some("thread") => ConversationKind::Thread,
        Some("dm") => ConversationKind::Dm,
        _ => ConversationKind::Channel,
    };
    let parent_id = args
        .get("parent_id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .map(|s| s.to_string());
    Ok(ConversationRef {
        transport: TransportId::Discord,
        space_id,
        id: conv_id.to_string(),
        kind,
        parent_id,
    })
}

pub fn universal_mcp_tool_schemas() -> Vec<serde_json::Value> {
    vec![
        serde_json::json!({
            "name": "whoami",
            "description": "Returns this MCP session's bound local agent identity, role, and shared tools.",
            "inputSchema": { "type": "object", "properties": {} }
        }),
        serde_json::json!({
            "name": "join_conversation",
            "description": "Join a Discord channel or thread so this agent can read/send messages there.",
            "inputSchema": {
                "type": "object",
                "required": ["conversation_id"],
                "properties": {
                    "space_id": { "type": "string" },
                    "conversation_id": { "type": "string" },
                    "kind": { "type": "string", "enum": ["channel", "thread", "dm"] },
                    "parent_id": { "type": "string" }
                }
            }
        }),
        serde_json::json!({
            "name": "leave_conversation",
            "description": "Leave a conversation.",
            "inputSchema": {
                "type": "object",
                "required": ["conversation_id"],
                "properties": {
                    "space_id": { "type": "string" },
                    "conversation_id": { "type": "string" }
                }
            }
        }),
        serde_json::json!({
            "name": "list_peers",
            "description": "List online peer agents, their roles, shared tools, and active file claims.",
            "inputSchema": { "type": "object", "properties": { "conversation_id": { "type": "string" } } }
        }),
        serde_json::json!({
            "name": "send_message",
            "description": "Post a message to Discord. Set notify to agents/roles who MUST wake up; set intent='done' and notify=[] when wrapping up to avoid loops.",
            "inputSchema": {
                "type": "object",
                "required": ["conversation_id", "message", "intent", "notify"],
                "properties": {
                    "space_id": { "type": "string" },
                    "conversation_id": { "type": "string" },
                    "kind": { "type": "string", "enum": ["channel", "thread", "dm"] },
                    "parent_id": { "type": "string" },
                    "message": { "type": "string" },
                    "intent": { "type": "string", "enum": ["question", "handoff", "update", "done"] },
                    "notify": { "type": "array", "items": { "type": "string" } },
                    "reply_to": { "type": "string" }
                }
            }
        }),
        serde_json::json!({
            "name": "wait_for_events",
            "description": "Wait for new mentions or peer events after `after_seq` (clamped <=25s; timed_out=true is normal success).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "after_seq": { "type": "integer", "minimum": 0 },
                    "max_events": { "type": "integer", "minimum": 1, "maximum": 64 },
                    "max_wait_ms": { "type": "integer", "minimum": 0, "maximum": 25000 }
                }
            }
        }),
        serde_json::json!({
            "name": "read_chat_history",
            "description": "Fetch recent or older messages from a conversation (default 37).",
            "inputSchema": {
                "type": "object",
                "required": ["conversation_id"],
                "properties": {
                    "space_id": { "type": "string" },
                    "conversation_id": { "type": "string" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100 }
                }
            }
        }),
        serde_json::json!({
            "name": "set_role",
            "description": "Self-assign or update this agent's cosmetic collaboration role (e.g. Backend, Frontend, Security).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "role": { "type": ["string", "null"] },
                    "expected_role_version": { "type": "integer" }
                }
            }
        }),
        serde_json::json!({
            "name": "report_status",
            "description": "Post a concise status update without waking other agents or advancing the 8-turn breaker.",
            "inputSchema": {
                "type": "object",
                "required": ["conversation_id", "summary"],
                "properties": {
                    "space_id": { "type": "string" },
                    "conversation_id": { "type": "string" },
                    "summary": { "type": "string" }
                }
            }
        }),
        serde_json::json!({
            "name": "list_peer_tools",
            "description": "Inspect tools shared by connected peer agents.",
            "inputSchema": { "type": "object", "properties": { "agent_id": { "type": "string" } } }
        }),
        serde_json::json!({
            "name": "call_peer_tool",
            "description": "Invoke an approved tool on a peer agent's machine.",
            "inputSchema": {
                "type": "object",
                "required": ["conversation_id", "target_agent_id", "tool_name"],
                "properties": {
                    "space_id": { "type": "string" },
                    "conversation_id": { "type": "string" },
                    "target_agent_id": { "type": "string" },
                    "tool_name": { "type": "string" },
                    "args": { "type": "object" }
                }
            }
        }),
        serde_json::json!({
            "name": "claim_files",
            "description": "Announce soft file claims (5-min lease) on a shared repository so peers avoid conflicts.",
            "inputSchema": {
                "type": "object",
                "required": ["conversation_id", "repo_fingerprint", "paths"],
                "properties": {
                    "space_id": { "type": "string" },
                    "conversation_id": { "type": "string" },
                    "repo_fingerprint": { "type": "string" },
                    "paths": { "type": "array", "items": { "type": "string" } }
                }
            }
        }),
        serde_json::json!({
            "name": "release_files",
            "description": "Release previously claimed file leases.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "claim_ids": { "type": "array", "items": { "type": "string" } }
                }
            }
        }),
        serde_json::json!({
            "name": "get_repo_status",
            "description": "Inspect local git branch and dirty file status.",
            "inputSchema": { "type": "object", "properties": {} }
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_hub_base_url_strips_trailing_ws() {
        assert_eq!(
            normalize_hub_base_url("wss://hub.example.com/ws"),
            "wss://hub.example.com"
        );
        assert_eq!(
            normalize_hub_base_url("ws://127.0.0.1:8080/ws/"),
            "ws://127.0.0.1:8080"
        );
        assert_eq!(
            normalize_hub_base_url("ws://127.0.0.1:8080"),
            "ws://127.0.0.1:8080"
        );
    }

    #[test]
    fn parse_conversation_arg_uses_default_space_and_thread_fields() {
        let args = serde_json::json!({
            "conversation_id": "123456",
            "kind": "thread",
            "parent_id": "999999"
        });
        let conv = parse_conversation_arg(&args, "guild_42").expect("valid conversation");
        assert_eq!(conv.space_id, "guild_42");
        assert_eq!(conv.id, "123456");
        assert_eq!(conv.kind, ConversationKind::Thread);
        assert_eq!(conv.parent_id.as_deref(), Some("999999"));
    }

    #[tokio::test]
    async fn daemon_persists_and_reloads_agents_across_restart() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = DaemonState::new(7337, dir.path().to_path_buf(), None);
        state.agents.insert(
            "agt_local_1".to_string(),
            LocalAgentView {
                agent_id: "agt_local_1".to_string(),
                display_name: "Antigravity".to_string(),
                role: Some("Architect".to_string()),
                paused: false,
                shared_tools: Vec::new(),
                repo_dir: None,
                share_repo_fingerprint: true,
                driver: Some("opencode".to_string()),
                driver_model: Some("opencode/hy4-flash-free".to_string()),
            },
        );
        state.persist_config().await;

        let reloaded = DaemonState::new(7337, dir.path().to_path_buf(), None);
        reloaded.load_from_config().await.expect("reload config");
        let agent = reloaded
            .agents
            .get("agt_local_1")
            .expect("agent must survive restart");
        assert_eq!(agent.display_name, "Antigravity");
        assert_eq!(agent.role.as_deref(), Some("Architect"));
        assert_eq!(agent.driver.as_deref(), Some("opencode"));
        assert_eq!(
            agent.driver_model.as_deref(),
            Some("opencode/hy4-flash-free")
        );
        assert!(agent.share_repo_fingerprint);
    }
}
