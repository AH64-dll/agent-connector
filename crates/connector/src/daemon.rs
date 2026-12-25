use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use protocol::{
    AgentId, ApprovalId, ClientMsg, ConversationRef, Frame, FrameBody, HEARTBEAT_INTERVAL_MS,
    IdentityCard, LocalAgentSpec, MessageIntent, NormalizedMessage, PairingBundle, PeerView,
    SenderTrust, ServerMsg, ToolDescriptor, ToolPolicy,
};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::{Error as WsError, Message as WsMessage};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub use crate::api::build_local_router;
use crate::config::{
    AgentProfileConfig, HubProfile, config_path_in, load_config, save_config_atomic,
};
use crate::daemon_lock::{
    DaemonRole, DaemonStateFile, acquire_daemon_lock, generate_local_token,
    write_daemon_state_atomic,
};
use crate::drivers::{DriverReply, WakePrompt, build_driver};
use crate::events::EventBus;
use crate::git::inspect_repo;
use crate::http_guard::LocalSecurityConfig;
use crate::security::{read_safe_file_bounded, redact_secrets};
use crate::tools::cmd::{AllowedCommand, run_allowed_command};

const MAX_UI_LOGS: usize = 100;
const MIN_BACKOFF_MS: u64 = 500;
const MAX_BACKOFF_MS: u64 = 15_000;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_TOOL_RESULT_CHARS: usize = 200 * 1024;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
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
    /// Lets the driver change files and run commands, but only when the owner asks.
    #[serde(default)]
    pub full_access: bool,
    /// Paused or resumed while offline; sent to the Hub on the next connection.
    #[serde(default)]
    pub pause_unsynced: bool,
}

/// State of the link to the Hub, in terms the dashboard can explain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LinkStatus {
    NotPaired,
    Connecting,
    Connected,
    /// Lost the Hub and trying again by itself.
    Retrying,
    /// The Hub no longer accepts this session; only pairing again helps.
    NeedsPairing,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LinkInfo {
    pub status: LinkStatus,
    pub detail: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingApprovalView {
    pub approval_id: String,
    pub requester_label: String,
    pub target_agent_id: String,
    pub tool_name: String,
    pub args: serde_json::Value,
    pub expires_in_ms: u64,
    /// Unix time in milliseconds, so the dashboard can count down.
    pub expires_at_ms: i64,
    pub conversation: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UiLogEntry {
    pub timestamp: String,
    pub level: String,
    pub message: String,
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
    /// Conversations seen so far, so tools only need an id to address a thread or DM.
    pub conversations: DashMap<String, ConversationRef>,
    pub conversation_names: DashMap<String, String>,
    /// Agents whose driver is writing an answer right now.
    pub working: DashMap<String, ()>,
    /// Last event each agent received, for `wait_for_events` calls without a cursor.
    pub delivered_seq: DashMap<String, u64>,
    link: StdMutex<LinkInfo>,
    hub_loop: StdMutex<Option<(CancellationToken, JoinHandle<()>)>>,
    hub_features: StdMutex<Vec<String>>,
    hub_frame_limit: AtomicUsize,
    hub_profile: Mutex<Option<String>>,
    save_lock: Mutex<()>,
    changes: watch::Sender<u64>,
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
            event_bus: EventBus::spawn_from(chrono::Utc::now().timestamp_millis().max(1) as u64),
            connected: AtomicBool::new(false),
            hub_url: Mutex::new(None),
            session_token: Mutex::new(None),
            space_id: Mutex::new(None),
            agents: DashMap::new(),
            registered_cards: DashMap::new(),
            known_peers: DashMap::new(),
            conversations: DashMap::new(),
            conversation_names: DashMap::new(),
            working: DashMap::new(),
            delivered_seq: DashMap::new(),
            link: StdMutex::new(LinkInfo {
                status: LinkStatus::NotPaired,
                detail: None,
            }),
            hub_loop: StdMutex::new(None),
            hub_features: StdMutex::new(Vec::new()),
            hub_frame_limit: AtomicUsize::new(protocol::MAX_WS_FRAME_BYTES),
            hub_profile: Mutex::new(None),
            save_lock: Mutex::new(()),
            changes: watch::Sender::new(0),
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
        let cfg = match load_config(&cfg_path) {
            Ok(cfg) => cfg,
            Err(e) => {
                // The next save would overwrite it, so keep what the user had.
                let _ = std::fs::copy(&cfg_path, cfg_path.with_extension("toml.invalid"));
                return Err(e);
            }
        };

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
                    paused: prof.paused,
                    shared_tools,
                    repo_dir,
                    share_repo_fingerprint: prof.share_repo_fingerprint,
                    driver: prof.driver,
                    driver_model: prof.driver_model,
                    full_access: prof.full_access,
                    pause_unsynced: prof.pause_unsynced,
                },
            );
        }

        if let Some(active_name) = cfg.active_hub.as_deref()
            && let Some(hub_prof) = cfg.hubs.get(active_name)
            && !hub_prof.hub_url.trim().is_empty()
        {
            *self.hub_url.lock().await = Some(hub_prof.hub_url.clone());
            *self.space_id.lock().await = hub_prof.space_id.clone();
            *self.hub_profile.lock().await = Some(active_name.to_string());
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
        let _saving = self.save_lock.lock().await;
        let cfg_path = config_path_in(&self.state_dir);
        let mut cfg = load_config(&cfg_path).unwrap_or_default();
        cfg.default_port = self.port;

        let hub_url = self.hub_url.lock().await.clone();
        let session_token = self.session_token.lock().await.clone();
        let space_id = self.space_id.lock().await.clone();
        let chosen_profile = self.hub_profile.lock().await.clone();
        if let Some(url) = hub_url {
            let profile_name = chosen_profile
                .or_else(|| cfg.active_hub.clone())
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
                    full_access: v.full_access,
                    paused: v.paused,
                    pause_unsynced: v.pause_unsynced,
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

            specs.push(LocalAgentSpec {
                // Always send the remembered id: the Hub checks who owns it, and it is what keeps
                // the agent's channels across a restart. An id it does not know is ignored.
                existing_agent_id: Some(AgentId(v.agent_id)),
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
        drop(logs);
        self.touch();
    }

    /// Tells open dashboards that something changed.
    pub fn touch(&self) {
        self.changes.send_modify(|n| *n = n.wrapping_add(1));
    }

    pub fn subscribe_changes(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }

    pub fn link(&self) -> LinkInfo {
        lock(&self.link).clone()
    }

    fn set_link(&self, status: LinkStatus, detail: Option<String>) {
        self.connected
            .store(status == LinkStatus::Connected, Ordering::SeqCst);
        *lock(&self.link) = LinkInfo { status, detail };
        self.touch();
    }

    pub fn hub_supports(&self, feature: &str) -> bool {
        lock(&self.hub_features).iter().any(|f| f == feature)
    }

    /// Takes over what the Hub says about one of our agents. The Hub owns roles, and pauses
    /// too unless one was made here while offline.
    fn apply_card(&self, card: &IdentityCard) {
        if let Some(mut view) = self.agents.get_mut(&card.agent_id.0) {
            view.role = card.role.clone();
            if !view.pause_unsynced && self.hub_supports(protocol::FEATURE_SET_PAUSED) {
                view.paused = card.paused;
            }
            self.registered_cards
                .insert(card.agent_id.0.clone(), card.clone());
        }
        self.touch();
    }

    /// Pauses or resumes an agent here and on the Hub.
    pub async fn set_agent_paused(&self, id: &str, paused: bool) -> Result<bool> {
        {
            let Some(mut view) = self.agents.get_mut(id) else {
                return Ok(false);
            };
            view.paused = paused;
            view.pause_unsynced = true;
        }
        self.persist_config().await;
        self.sync_pause(id).await?;
        self.touch();
        Ok(true)
    }

    async fn sync_pause(&self, id: &str) -> Result<()> {
        if !self.connected.load(Ordering::SeqCst)
            || !self.hub_supports(protocol::FEATURE_SET_PAUSED)
        {
            return Ok(());
        }
        let Some(paused) = self.agents.get(id).map(|v| v.paused) else {
            return Ok(());
        };
        self.rpc_hub(
            ClientMsg::SetPaused {
                agent_id: AgentId(id.to_string()),
                paused,
            },
            5_000,
        )
        .await?;
        if let Some(mut view) = self.agents.get_mut(id) {
            view.pause_unsynced = false;
        }
        self.persist_config().await;
        Ok(())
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
            // Kept typed so callers can tell the reasons apart.
            FrameBody::Server(ServerMsg::Error { error }) => Err(error.into()),
            FrameBody::Server(s) => {
                match &s {
                    // Without this the next role change would be based on a stale version.
                    ServerMsg::RoleUpdated { card } => {
                        self.apply_card(card);
                        self.persist_config().await;
                    }
                    ServerMsg::PeersUpdated { .. } => {
                        self.record_peers(&s);
                    }
                    _ => {}
                }
                Ok(s)
            }
            _ => anyhow::bail!("unexpected non-server reply frame"),
        }
    }

    /// Exchanges a `ac1_...` pairing bundle with the Hub HTTP endpoint and starts the WS loop.
    pub async fn pair_and_connect(
        self: &Arc<Self>,
        raw_bundle: &str,
        profile: Option<String>,
    ) -> Result<String> {
        let bundle = PairingBundle::decode(raw_bundle)
            .map_err(|e| anyhow::anyhow!("invalid pairing bundle: {e}"))?;
        let base_ws = normalize_hub_base_url(&bundle.hub_url);
        let http_base = base_ws
            .replace("wss://", "https://")
            .replace("ws://", "http://");

        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()?;
        let resp = client
            .post(format!("{http_base}/api/pair/exchange"))
            .json(&serde_json::json!({ "token": bundle.token }))
            .send()
            .await
            .map_err(|e| {
                tracing::warn!(error = %e, "pairing request failed");
                anyhow::anyhow!(
                    "the Hub at {http_base} cannot be reached. Is it running, and is its public address right?"
                )
            })?;

        match resp.status().as_u16() {
            200..=299 => {}
            401 => anyhow::bail!(
                "this pairing code has expired or was already used. Run /agent connect in Discord to get a new one"
            ),
            429 => anyhow::bail!("too many attempts, wait a few seconds and try again"),
            other => anyhow::bail!("the Hub refused to pair (HTTP {other})"),
        }

        #[derive(Deserialize)]
        struct ExchangeResp {
            session_token: String,
            #[serde(default)]
            space_id: Option<String>,
        }
        let body: ExchangeResp = resp.json().await.context("invalid exchange response")?;

        self.stop_hub_loop().await;
        self.registered_cards.clear();
        self.pending_approvals.clear();
        {
            if profile.is_some() {
                *self.hub_profile.lock().await = profile;
            }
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

    /// Forgets the Hub session. Agents stay configured on this computer.
    pub async fn disconnect_hub(self: &Arc<Self>) {
        self.stop_hub_loop().await;
        *self.session_token.lock().await = None;
        self.registered_cards.clear();
        self.known_peers.clear();
        self.pending_approvals.clear();
        self.set_link(LinkStatus::NotPaired, None);
        self.persist_config().await;
        self.log_ui("info", "Disconnected from the Hub").await;
    }

    async fn stop_hub_loop(&self) {
        let previous = lock(&self.hub_loop).take();
        if let Some((cancel, handle)) = previous {
            cancel.cancel();
            let _ = handle.await;
        }
    }

    /// Keeps one connection to the Hub alive, replacing any loop that was running before.
    pub fn spawn_hub_ws_loop(self: &Arc<Self>, ws_url: String, session_token: String) {
        let state = Arc::clone(self);
        let cancel = self.cancel.child_token();
        let mut slot = lock(&self.hub_loop);
        let previous = slot.take();
        if let Some((old, _)) = &previous {
            old.cancel();
        }
        let token = cancel.clone();
        let handle = tokio::spawn(async move {
            if let Some((_, old)) = previous {
                let _ = old.await;
            }
            state.run_hub_loop(&ws_url, &session_token, &token).await;
        });
        *slot = Some((cancel, handle));
    }

    async fn run_hub_loop(
        self: &Arc<Self>,
        ws_url: &str,
        session_token: &str,
        cancel: &CancellationToken,
    ) {
        let mut backoff_ms = MIN_BACKOFF_MS;
        self.set_link(LinkStatus::Connecting, None);
        while !cancel.is_cancelled() {
            let started = Instant::now();
            let result = tokio::select! {
                _ = cancel.cancelled() => Ok(()),
                res = self.run_single_ws_session(ws_url, session_token) => res,
            };
            // Whoever is waiting for an answer from this connection will not get one.
            *self.hub_tx.lock().await = None;
            self.pending_rpc.clear();
            if cancel.is_cancelled() {
                self.connected.store(false, Ordering::SeqCst);
                return;
            }

            let reason = match result {
                Ok(()) => "the Hub closed the connection".to_string(),
                Err(e) if is_unauthorized(&e) => {
                    let text = "The Hub no longer recognises this computer. Run /agent connect in Discord and pair again.";
                    self.set_link(LinkStatus::NeedsPairing, Some(text.to_string()));
                    self.log_ui("error", text).await;
                    return;
                }
                Err(e) => format!("{e:#}"),
            };
            if started.elapsed() > Duration::from_secs(60) {
                backoff_ms = MIN_BACKOFF_MS;
            }
            // Say it once per outage instead of on every attempt.
            if self.link().status != LinkStatus::Retrying {
                self.log_ui("warn", format!("Lost the Hub, reconnecting: {reason}"))
                    .await;
            }
            self.set_link(LinkStatus::Retrying, Some(reason));

            // Jitter keeps many connectors from returning in the same instant.
            let wait = backoff_ms / 2 + rand::random_range(0..=backoff_ms / 2);
            tokio::select! {
                _ = cancel.cancelled() => return,
                _ = tokio::time::sleep(Duration::from_millis(wait)) => {}
            }
            backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
        }
    }

    async fn run_single_ws_session(
        self: &Arc<Self>,
        ws_url: &str,
        session_token: &str,
    ) -> Result<()> {
        let mut req = ws_url.into_client_request()?;
        req.headers_mut()
            .insert("Authorization", format!("Bearer {session_token}").parse()?);

        let (ws_stream, _) =
            tokio::time::timeout(CONNECT_TIMEOUT, tokio_tungstenite::connect_async(req))
                .await
                .context("the Hub did not answer in time")??;
        let (mut ws_sink, mut ws_rx) = ws_stream.split();

        // Only a completed handshake counts as connected.
        let hello = Frame::new(
            self.next_seq(),
            FrameBody::Client(ClientMsg::Handshake {
                min_version: protocol::MIN_PROTOCOL_VERSION,
                max_version: protocol::PROTOCOL_VERSION,
                client_name: "agent-connector".to_string(),
            }),
        );
        ws_sink
            .send(WsMessage::Text(serde_json::to_string(&hello)?.into()))
            .await?;
        let (features, frame_limit) =
            tokio::time::timeout(CONNECT_TIMEOUT, wait_for_handshake(&mut ws_rx))
                .await
                .context("the Hub did not complete the handshake")??;
        *lock(&self.hub_features) = features;
        self.hub_frame_limit.store(frame_limit, Ordering::SeqCst);
        self.known_peers.clear();

        let (out_tx, mut out_rx) = mpsc::channel::<Frame>(128);
        let writer = AbortOnDrop(tokio::spawn(async move {
            let mut hb = tokio::time::interval(Duration::from_millis(HEARTBEAT_INTERVAL_MS));
            loop {
                let msg = tokio::select! {
                    maybe_f = out_rx.recv() => {
                        let Some(f) = maybe_f else { break; };
                        match serde_json::to_string(&f) {
                            Ok(txt) => WsMessage::Text(txt.into()),
                            Err(_) => continue,
                        }
                    }
                    _ = hb.tick() => WsMessage::Ping(Vec::new().into()),
                };
                if ws_sink.send(msg).await.is_err() {
                    break;
                }
            }
        }));

        *self.hub_tx.lock().await = Some(out_tx.clone());
        self.set_link(LinkStatus::Connected, None);
        self.log_ui("info", "Connected to the Hub").await;
        self.sync_agents_to_hub().await;

        // The Hub pings every heartbeat, so a longer silence means the connection is dead even
        // if the operating system has not noticed (sleep, network change).
        let idle_limit = Duration::from_millis(protocol::DEAD_CONNECTION_MS);
        loop {
            let msg = match tokio::time::timeout(idle_limit, ws_rx.next()).await {
                Ok(Some(msg)) => msg?,
                Ok(None) => break,
                Err(_) => anyhow::bail!("the Hub stopped responding"),
            };
            if let WsMessage::Text(txt) = msg
                && let Ok(frame) = serde_json::from_str::<Frame>(&txt)
            {
                self.handle_hub_frame(frame, &out_tx).await;
            }
        }
        drop(writer);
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
                for card in &agents {
                    self.adopt_registered_card(card);
                }
                self.persist_config().await;
                self.touch();

                let unsynced: Vec<String> = self
                    .agents
                    .iter()
                    .filter(|e| e.value().pause_unsynced)
                    .map(|e| e.key().clone())
                    .collect();
                if !unsynced.is_empty() {
                    let state = Arc::clone(self);
                    tokio::spawn(async move {
                        for id in unsynced {
                            if let Err(e) = state.sync_pause(&id).await {
                                tracing::warn!(error = %e, "could not sync a pause to the Hub");
                            }
                        }
                    });
                }
            }
            ServerMsg::RoleUpdated { card } => {
                self.apply_card(&card);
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
                self.conversations
                    .insert(conversation.id.clone(), conversation.clone());
                let aid = agent_id.clone();
                let conv = conversation.clone();
                let trig = trigger.clone();
                let recent = recent_messages.clone();
                let maybe_view = self.agents.get(&aid.0).map(|g| g.value().clone());
                let agent_name = maybe_view
                    .as_ref()
                    .map_or_else(|| aid.0.clone(), |v| v.display_name.clone());
                self.log_ui(
                    "info",
                    format!("{} asked {agent_name} something", trigger.author.name),
                )
                .await;
                self.event_bus.publish(aid.clone(), server_msg).await;

                // An agent with a driver answers by itself; the others are answered by an IDE.
                if let Some(view) = maybe_view
                    && !view.paused
                    && let Some(driver) = view.driver.clone()
                {
                    let state = Arc::clone(self);
                    tokio::spawn(async move {
                        state
                            .run_driver_turn(view, driver, conv, *trig, recent)
                            .await;
                    });
                }
            }
            ServerMsg::PeersUpdated { .. } => {
                // Someone going on- or offline is not worth waking an agent for.
                for aid in self.record_peers(&server_msg) {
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
                conversation,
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
                        expires_at_ms: chrono::Utc::now().timestamp_millis() + expires_in_ms as i64,
                        conversation: self
                            .conversation_names
                            .get(&conversation.id)
                            .map(|n| n.value().clone()),
                    },
                );
                // The Hub announces timeouts, but it may be unreachable by then.
                let state = Arc::clone(self);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(expires_in_ms)).await;
                    if state.pending_approvals.remove(&approval_id).is_some() {
                        state.touch();
                    }
                });
                self.log_ui(
                    "warn",
                    format!("Approval needed: {requester_label} wants to run {tool_name}"),
                )
                .await;
            }
            ServerMsg::ApprovalResolved { approval_id, .. } => {
                self.pending_approvals.remove(&approval_id);
                self.touch();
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
                    let (ok, output, summary_line, clipped) = state
                        .execute_local_tool(&target_agent_id, &tool_name, args)
                        .await;
                    let (output, shortened) =
                        clip_output(output, state.hub_frame_limit.load(Ordering::SeqCst));
                    let truncated = clipped || shortened;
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
        target_agent_id: &AgentId,
        tool_name: &str,
        args: serde_json::Value,
    ) -> (bool, serde_json::Value, String, bool) {
        let refuse = |why: &str| {
            (
                false,
                serde_json::json!({ "error": why }),
                format!("🔧 {tool_name} → ❌ {why}"),
                false,
            )
        };
        // The Hub has checked all this already, but the owner's own computer has the last word.
        let Some(view) = self
            .agents
            .get(&target_agent_id.0)
            .map(|v| v.value().clone())
        else {
            return refuse("this agent does not live here");
        };
        if view.paused {
            return refuse("the agent is paused");
        }
        let shared = view
            .shared_tools
            .iter()
            .any(|t| t.name == tool_name && t.policy != ToolPolicy::Deny);
        if !shared {
            return refuse("the owner does not share this tool");
        }
        let Some(repo_root) = view
            .repo_dir
            .map(PathBuf::from)
            .or_else(|| self.repo_root.clone())
        else {
            return refuse("the agent has no project folder");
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

    /// Merges one registered card into the local agent it belongs to, by id or (right after
    /// creation, when the Hub assigns the real id) by name.
    fn adopt_registered_card(&self, card: &IdentityCard) {
        let id = card.agent_id.0.clone();
        let old_key = if self.agents.contains_key(&id) {
            Some(id.clone())
        } else {
            self.agents
                .iter()
                .find(|e| {
                    e.value()
                        .display_name
                        .eq_ignore_ascii_case(&card.display_name)
                })
                .map(|e| e.key().clone())
        };
        let mut view = old_key
            .and_then(|k| self.agents.remove(&k))
            .map(|(_, v)| v)
            .unwrap_or_else(|| LocalAgentView {
                repo_dir: self
                    .repo_root
                    .as_ref()
                    .map(|p| p.to_string_lossy().into_owned()),
                ..Default::default()
            });
        view.agent_id = id.clone();
        view.display_name = card.display_name.clone();
        view.shared_tools = card.shared_tools.clone();
        self.agents.insert(id, view);
        self.apply_card(card);
    }

    /// Stores a roster and returns our agents that should hear about it: those taking part,
    /// if members, roles or file claims changed.
    fn record_peers(&self, msg: &ServerMsg) -> Vec<AgentId> {
        let ServerMsg::PeersUpdated {
            conversation,
            peers,
            conversation_name,
            ..
        } = msg
        else {
            return Vec::new();
        };
        self.conversations
            .insert(conversation.id.clone(), conversation.clone());
        if let Some(name) = conversation_name {
            self.conversation_names
                .insert(conversation.id.clone(), name.clone());
        }
        let digest = |peers: &[PeerView]| -> Vec<String> {
            let mut lines: Vec<String> = peers
                .iter()
                .map(|p| {
                    let claims: Vec<&str> =
                        p.active_claims.iter().map(|c| c.path.as_str()).collect();
                    format!("{} {:?} {claims:?}", p.card.agent_id.0, p.card.role)
                })
                .collect();
            lines.sort();
            lines
        };
        let previous = self
            .known_peers
            .insert(conversation.id.clone(), peers.clone());
        self.touch();
        if previous.is_none_or(|old| digest(&old) == digest(peers)) {
            return Vec::new();
        }
        peers
            .iter()
            .map(|p| p.card.agent_id.clone())
            .filter(|id| self.agents.contains_key(&id.0))
            .collect()
    }

    /// Answers one mention with the agent's own driver and posts the result.
    async fn run_driver_turn(
        self: &Arc<Self>,
        view: LocalAgentView,
        driver_id: String,
        conversation: ConversationRef,
        trigger: NormalizedMessage,
        recent_messages: Vec<NormalizedMessage>,
    ) {
        // One turn at a time per agent; later mentions wait their turn.
        let turn_lock = self
            .driver_locks
            .entry(view.agent_id.clone())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone();
        let _guard = turn_lock.lock().await;

        // It may have been paused, edited or removed while waiting.
        let Some(view) = self
            .agents
            .get(&view.agent_id)
            .map(|v| v.value().clone())
            .filter(|v| !v.paused)
        else {
            return;
        };
        self.working.insert(view.agent_id.clone(), ());
        self.touch();
        let result = self
            .driver_reply(&view, &driver_id, &conversation, &trigger, &recent_messages)
            .await;
        self.working.remove(&view.agent_id);

        let (message, intent, notify) = match result {
            Ok(reply) => (redact_secrets(&reply.message), reply.intent, reply.notify),
            Err(e) => {
                self.log_ui(
                    "error",
                    format!("{} could not answer: {e:#}", view.display_name),
                )
                .await;
                // Whoever asked should not be left waiting. Details stay on this computer.
                (
                    "⚠️ I ran into a problem and could not answer. My owner can see the details in the Agent Connector dashboard."
                        .to_string(),
                    MessageIntent::Done,
                    Vec::new(),
                )
            }
        };
        let sent = self
            .rpc_hub(
                ClientMsg::SendMessage {
                    agent_id: AgentId(view.agent_id.clone()),
                    conversation,
                    message,
                    intent,
                    notify,
                    reply_to_opaque_id: Some(trigger.opaque_id),
                },
                30_000,
            )
            .await;
        match sent {
            Ok(_) => {
                self.log_ui("info", format!("{} answered", view.display_name))
                    .await;
            }
            Err(e) => {
                self.log_ui(
                    "error",
                    format!("{}'s answer could not be posted: {e:#}", view.display_name),
                )
                .await;
            }
        }
    }

    async fn driver_reply(
        &self,
        view: &LocalAgentView,
        driver_id: &str,
        conversation: &ConversationRef,
        trigger: &NormalizedMessage,
        recent_messages: &[NormalizedMessage],
    ) -> Result<DriverReply> {
        let formatted_context = recent_messages
            .iter()
            .map(|m| {
                let role = m
                    .author
                    .role
                    .as_deref()
                    .map(|r| format!(" | {r}"))
                    .unwrap_or_default();
                format!(
                    "[{} | {:?}{role}] {}{}",
                    m.author.name,
                    m.author.trust,
                    m.content,
                    attachment_note(m)
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        let peers = self
            .known_peers
            .get(&conversation.id)
            .map(|peers| {
                peers
                    .iter()
                    .filter(|p| p.card.agent_id.0 != view.agent_id)
                    .map(|p| p.card.display_name.clone())
                    .collect()
            })
            .unwrap_or_default();

        let prompt = WakePrompt {
            agent_id: AgentId(view.agent_id.clone()),
            display_name: view.display_name.clone(),
            role: view.role.clone(),
            conversation_id: conversation.id.clone(),
            formatted_context,
            trigger_text: format!(
                "{} ({:?}): {}{}",
                trigger.author.name,
                trigger.author.trust,
                trigger.content,
                attachment_note(trigger)
            ),
            repo_dir: view
                .repo_dir
                .as_ref()
                .map(PathBuf::from)
                .or_else(|| self.repo_root.clone()),
            peers,
            // The trust level comes from the Hub, so nobody else can claim to be the owner.
            full_access: view.full_access && trigger.author.trust == SenderTrust::Owner,
        };
        let driver =
            build_driver(driver_id, view.driver_model.clone()).map_err(|e| anyhow::anyhow!(e))?;

        let session_key = (view.agent_id.clone(), conversation.id.clone());
        let prior = self.driver_sessions.get(&session_key).map(|g| g.clone());
        let mut result = driver.run_turn(&prompt, prior.as_deref()).await;
        if result.is_err() && prior.is_some() {
            // The remembered session may be gone; the history in the prompt is enough to go on.
            self.driver_sessions.remove(&session_key);
            result = driver.run_turn(&prompt, None).await;
        }
        let reply = result?;
        if let Some(sid) = reply.session_id.clone() {
            self.driver_sessions.insert(session_key, sid);
        }
        if reply.message.trim().is_empty() {
            anyhow::bail!("{driver_id} returned an empty answer");
        }
        Ok(reply)
    }
}

fn attachment_note(message: &NormalizedMessage) -> String {
    if message.attachments.is_empty() {
        return String::new();
    }
    let names: Vec<&str> = message
        .attachments
        .iter()
        .map(|a| a.original_name.as_str())
        .collect();
    format!(" [attached: {}]", names.join(", "))
}

/// Stops a task when it goes out of scope.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// These locks only guard plain values, so a panic elsewhere cannot leave them half-updated.
fn lock<T>(mutex: &StdMutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn is_unauthorized(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<WsError>(),
        Some(WsError::Http(resp)) if resp.status().as_u16() == 401
    )
}

/// Reads until the Hub accepts the handshake; returns its features and frame size limit.
async fn wait_for_handshake(
    ws_rx: &mut (impl StreamExt<Item = Result<WsMessage, WsError>> + Unpin),
) -> Result<(Vec<String>, usize)> {
    while let Some(msg) = ws_rx.next().await {
        let WsMessage::Text(txt) = msg? else {
            continue;
        };
        match serde_json::from_str::<Frame>(&txt).map(|f| f.body) {
            Ok(FrameBody::Server(ServerMsg::HandshakeAck {
                features,
                max_frame_bytes,
                ..
            })) => return Ok((features, max_frame_bytes)),
            Ok(FrameBody::Server(ServerMsg::Error { error })) => return Err(error.into()),
            _ => {}
        }
    }
    anyhow::bail!("the Hub closed the connection during the handshake")
}

/// Shortens long text in a tool result so the frame is accepted by the Hub and stays useful to
/// a model. Keeps the start and the end, because test failures are usually summed up last.
fn clip_output(mut output: serde_json::Value, frame_limit: usize) -> (serde_json::Value, bool) {
    // JSON escaping can double the size of typical text.
    let max = MAX_TOOL_RESULT_CHARS.min(frame_limit.saturating_sub(4096) / 2);
    let mut clipped = false;
    if let Some(map) = output.as_object_mut() {
        for value in map.values_mut() {
            let Some(text) = value.as_str() else { continue };
            let clean = protocol::strip_untrusted_control_chars(text);
            if clean.len() <= max {
                *value = clean.into();
                continue;
            }
            clipped = true;
            let half = max / 2;
            let head = clean.floor_char_boundary(half);
            let tail = clean.ceil_char_boundary(clean.len() - half);
            *value = format!(
                "{}\n...[{} bytes left out]...\n{}",
                &clean[..head],
                tail - head,
                &clean[tail..]
            )
            .into();
        }
    }
    (output, clipped)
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

/// Normalizes a Hub URL so both `ws://host:8080` and `ws://host:8080/ws` produce `ws://host:8080`.
pub fn normalize_hub_base_url(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    trimmed
        .strip_suffix("/ws")
        .unwrap_or(trimmed)
        .trim_end_matches('/')
        .to_string()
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
    fn long_tool_output_keeps_both_ends_and_fits_the_frame() {
        let text = format!("START{}END", "é\n".repeat(300_000));
        let (out, clipped) = clip_output(serde_json::json!({ "output": text }), 64 * 1024);
        let frame = serde_json::to_string(&out).unwrap();
        assert!(clipped && frame.len() < 64 * 1024);
        assert!(frame.contains("START") && frame.contains("END"));
        let (same, clipped) = clip_output(serde_json::json!({ "output": "short" }), 64 * 1024);
        assert!(!clipped && same["output"] == "short");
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
                full_access: false,
                pause_unsynced: false,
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
