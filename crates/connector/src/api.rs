//! REST API and embedded assets behind the local dashboard. Every route sits behind
//! [`loopback_security_middleware`].

use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::extract::{Path as UrlPath, State};
use axum::http::StatusCode;
use axum::http::header::CONTENT_TYPE;
use axum::middleware;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::Stream;
use protocol::{
    AgentId, ApprovalDecision, ApprovalId, ClientMsg, ErrorCode, ProtoError, ToolDescriptor,
    ToolPolicy,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::WebAssets;
use crate::daemon::{DaemonState, LinkStatus, LocalAgentView, PendingApprovalView, UiLogEntry};
use crate::drivers::{DriverInfo, list_drivers, validate_driver};
use crate::http_guard::loopback_security_middleware;
use crate::ide::McpEndpointConfig;
use crate::ide::configurators::{IdeStatus, configure_ide, detect_ides};
use crate::mcp_http::mcp_http_rpc;

/// Tools an agent can share, in the order the dashboard lists them.
pub const SHAREABLE_TOOLS: [(&str, &str); 4] = [
    ("get_repo_status", "See the branch and which files changed"),
    ("git_diff", "Read uncommitted changes"),
    ("read_repo_file", "Read files in the project"),
    ("run_tests", "Run the project's tests"),
];

/// Builds the hardened loopback-only Axum router for the local daemon (`127.0.0.1:7337`).
pub fn build_local_router(state: Arc<DaemonState>) -> Router {
    let sec_cfg = state.security_cfg.clone();
    Router::new()
        .route("/", get(|| asset("index.html", "text/html; charset=utf-8")))
        .route(
            "/styles.css",
            get(|| asset("styles.css", "text/css; charset=utf-8")),
        )
        .route(
            "/app.js",
            get(|| asset("app.js", "application/javascript; charset=utf-8")),
        )
        .route("/api/csrf", get(api_csrf))
        .route("/api/state", get(api_state))
        .route("/api/events", get(api_events))
        .route("/api/setup", get(api_setup))
        .route("/api/ide", post(api_configure_ide))
        .route("/api/pair", post(api_pair))
        .route("/api/disconnect", post(api_disconnect))
        .route("/api/agents", post(api_create_agent))
        .route(
            "/api/agents/{id}",
            post(api_update_agent).delete(api_remove_agent),
        )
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

async fn asset(path: &'static str, mime: &'static str) -> Response {
    match WebAssets::get(path) {
        Some(file) => ([(CONTENT_TYPE, mime)], file.data.into_owned()).into_response(),
        None => (StatusCode::NOT_FOUND, "asset not found").into_response(),
    }
}

// ---------------------------------------------------------------- errors

struct ApiError(StatusCode, String);

impl ApiError {
    fn bad(message: impl Into<String>) -> Self {
        Self(StatusCode::BAD_REQUEST, message.into())
    }

    fn no_agent() -> Self {
        Self(StatusCode::NOT_FOUND, "agent not found".to_string())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "ok": false, "error": self.1 }))).into_response()
    }
}

/// Hub errors are shown to people here, so drop the machine-readable code prefix.
impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        let message = match e.downcast_ref::<ProtoError>() {
            Some(p) => p.message.clone(),
            None => e.to_string(),
        };
        Self(StatusCode::BAD_GATEWAY, message)
    }
}

type ApiResult = Result<Json<serde_json::Value>, ApiError>;

fn ok() -> ApiResult {
    Ok(Json(json!({ "ok": true })))
}

// ---------------------------------------------------------------- state

#[derive(Serialize)]
struct Conversation {
    id: String,
    name: Option<String>,
}

#[derive(Serialize)]
struct AgentSnapshot {
    #[serde(flatten)]
    view: LocalAgentView,
    /// The Hub knows this agent, so it can be added to channels.
    registered: bool,
    role_locked: bool,
    working: bool,
    conversations: Vec<Conversation>,
}

#[derive(Serialize)]
struct StateSnapshot {
    connected: bool,
    status: LinkStatus,
    status_detail: Option<String>,
    hub_url: Option<String>,
    protocol_version: u16,
    agents: Vec<AgentSnapshot>,
    pending_approvals: Vec<PendingApprovalView>,
    recent_events: Vec<UiLogEntry>,
}

async fn api_csrf(State(state): State<Arc<DaemonState>>) -> Json<serde_json::Value> {
    Json(json!({ "csrf_token": state.security_cfg.csrf_token }))
}

async fn api_state(State(state): State<Arc<DaemonState>>) -> Json<StateSnapshot> {
    let mut agents: Vec<AgentSnapshot> = state
        .agents
        .iter()
        .map(|e| {
            let view = e.value().clone();
            let card = state.registered_cards.get(&view.agent_id);
            let mut conversations = conversations_of(&state, &view.agent_id);
            conversations.sort_by(|a, b| a.name.cmp(&b.name).then(a.id.cmp(&b.id)));
            AgentSnapshot {
                registered: card.is_some(),
                role_locked: card.is_some_and(|c| c.locked_by_admin),
                working: state.working.contains_key(&view.agent_id),
                conversations,
                view,
            }
        })
        .collect();
    agents.sort_by_key(|a| (a.view.display_name.to_lowercase(), a.view.agent_id.clone()));
    let mut pending_approvals: Vec<PendingApprovalView> = state
        .pending_approvals
        .iter()
        .map(|e| e.value().clone())
        .collect();
    pending_approvals.sort_by_key(|a| a.expires_at_ms);
    let link = state.link();
    Json(StateSnapshot {
        connected: state.connected.load(Ordering::SeqCst),
        status: link.status,
        status_detail: link.detail,
        hub_url: state.hub_url.lock().await.clone(),
        protocol_version: protocol::PROTOCOL_VERSION,
        agents,
        pending_approvals,
        recent_events: state.ui_logs.lock().await.iter().cloned().collect(),
    })
}

fn conversations_of(state: &DaemonState, agent_id: &str) -> Vec<Conversation> {
    state
        .known_peers
        .iter()
        .filter(|e| e.value().iter().any(|p| p.card.agent_id.0 == agent_id))
        .map(|e| Conversation {
            id: e.key().clone(),
            name: state
                .conversation_names
                .get(e.key())
                .map(|n| n.value().clone()),
        })
        .collect()
}

/// Pushes a `changed` event whenever `/api/state` would answer differently.
async fn api_events(
    State(state): State<Arc<DaemonState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let mut changes = state.subscribe_changes();
    changes.mark_changed();
    let cancel = state.cancel.clone();
    let stream =
        futures_util::stream::unfold((changes, cancel), |(mut changes, cancel)| async move {
            tokio::select! {
                // Ending the stream lets the daemon shut down while a dashboard is open.
                _ = cancel.cancelled() => return None,
                res = changes.changed() => res.ok()?,
            }
            // Several changes usually come together; one refresh is enough for all of them.
            tokio::time::sleep(Duration::from_millis(60)).await;
            changes.mark_unchanged();
            Some((
                Ok(Event::default().event("changed").data("1")),
                (changes, cancel),
            ))
        });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

// ---------------------------------------------------------------- setup

#[derive(Serialize)]
struct ToolInfo {
    name: &'static str,
    label: &'static str,
    /// Always asks first, even if the owner would like it not to.
    always_asks: bool,
}

#[derive(Serialize)]
struct SetupInfo {
    drivers: Vec<DriverInfo>,
    ides: Vec<IdeStatus>,
    tools: Vec<ToolInfo>,
    default_repo: Option<String>,
    binary: String,
}

fn mcp_endpoint(port: u16, agent_name: &str) -> McpEndpointConfig {
    McpEndpointConfig {
        server_name: "agent-connector".to_string(),
        binary_path: std::env::current_exe().unwrap_or_else(|_| PathBuf::from("agent-connector")),
        agent_name: agent_name.to_string(),
        http_url: format!("http://127.0.0.1:{port}/mcp"),
        bearer_token_env: "AGENT_CONNECTOR_TOKEN".to_string(),
    }
}

async fn api_setup(State(state): State<Arc<DaemonState>>) -> Json<SetupInfo> {
    let mcp = mcp_endpoint(state.port, "");
    let binary = mcp.binary_path.to_string_lossy().into_owned();
    let (drivers, ides) = tokio::task::spawn_blocking(move || (list_drivers(), detect_ides(&mcp)))
        .await
        .unwrap_or_default();
    Json(SetupInfo {
        drivers,
        ides,
        tools: SHAREABLE_TOOLS
            .iter()
            .map(|(name, label)| ToolInfo {
                name,
                label,
                always_asks: protocol::tool_always_needs_approval(name),
            })
            .collect(),
        default_repo: state
            .repo_root
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned()),
        binary,
    })
}

#[derive(Deserialize)]
struct ConfigureIdeReq {
    ide: String,
    agent_id: String,
}

async fn api_configure_ide(
    State(state): State<Arc<DaemonState>>,
    Json(req): Json<ConfigureIdeReq>,
) -> ApiResult {
    let name = state
        .agents
        .get(&req.agent_id)
        .map(|a| a.display_name.clone())
        .ok_or_else(ApiError::no_agent)?;
    let mcp = mcp_endpoint(state.port, &name);
    let ide = req.ide.clone();
    let paths = tokio::task::spawn_blocking(move || configure_ide(&ide, &mcp))
        .await
        .map_err(|e| ApiError::bad(e.to_string()))?
        .map_err(|e| ApiError::bad(format!("{e:#}")))?;
    state
        .log_ui("info", format!("{} now connects as {name}", req.ide))
        .await;
    Ok(Json(json!({ "ok": true, "paths": paths })))
}

// ---------------------------------------------------------------- pairing

#[derive(Deserialize)]
struct PairReq {
    bundle: String,
    #[serde(default)]
    profile: Option<String>,
}

async fn api_pair(State(state): State<Arc<DaemonState>>, Json(req): Json<PairReq>) -> ApiResult {
    let hub_url = state
        .pair_and_connect(&req.bundle, req.profile)
        .await
        .map_err(|e| ApiError::bad(e.to_string()))?;
    Ok(Json(json!({ "ok": true, "hub_url": hub_url })))
}

async fn api_disconnect(State(state): State<Arc<DaemonState>>) -> ApiResult {
    state.disconnect_hub().await;
    ok()
}

// ---------------------------------------------------------------- agents

/// Turns form fields into what is stored: trimmed, with empty meaning "not set".
fn tidy(value: Option<String>) -> Option<String> {
    value
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn check_name(state: &DaemonState, raw: &str, own_id: Option<&str>) -> Result<String, ApiError> {
    let name = protocol::validate_display_name(raw).map_err(ApiError::bad)?;
    let taken = state.agents.iter().any(|e| {
        Some(e.key().as_str()) != own_id && e.value().display_name.eq_ignore_ascii_case(&name)
    });
    if taken {
        return Err(ApiError(
            StatusCode::CONFLICT,
            format!("you already have an agent called {name}"),
        ));
    }
    Ok(name)
}

fn check_driver(
    driver: Option<String>,
    model: Option<String>,
) -> Result<(Option<String>, Option<String>), ApiError> {
    let driver = tidy(driver).filter(|d| d != "mcp");
    let model = tidy(model).filter(|_| driver.is_some());
    if let Some(id) = &driver {
        validate_driver(id, model.as_deref()).map_err(ApiError::bad)?;
    }
    Ok((driver, model))
}

fn check_repo_dir(dir: Option<String>) -> Result<Option<String>, ApiError> {
    let dir = tidy(dir);
    if let Some(d) = &dir
        && !(Path::new(d).is_absolute() && Path::new(d).is_dir())
    {
        return Err(ApiError::bad(format!(
            "{d} is not a folder on this computer (use its full path)"
        )));
    }
    Ok(dir)
}

#[derive(Deserialize)]
struct CreateAgentReq {
    display_name: String,
    #[serde(default)]
    preset_role: Option<String>,
    #[serde(default)]
    driver: Option<String>,
    #[serde(default)]
    driver_model: Option<String>,
    #[serde(default)]
    share_repo_fingerprint: bool,
    #[serde(default)]
    repo_dir: Option<String>,
    #[serde(default)]
    full_access: bool,
}

async fn api_create_agent(
    State(state): State<Arc<DaemonState>>,
    Json(req): Json<CreateAgentReq>,
) -> ApiResult {
    let display_name = check_name(&state, &req.display_name, None)?;
    let (driver, driver_model) = check_driver(req.driver, req.driver_model)?;
    let repo_dir = check_repo_dir(req.repo_dir)?.or_else(|| {
        state
            .repo_root
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned())
    });
    let view = LocalAgentView {
        agent_id: AgentId::generate().0,
        display_name,
        role: tidy(req.preset_role),
        repo_dir,
        share_repo_fingerprint: req.share_repo_fingerprint,
        full_access: req.full_access && driver.is_some(),
        driver,
        driver_model,
        ..Default::default()
    };
    state.agents.insert(view.agent_id.clone(), view.clone());
    state.persist_config().await;
    state
        .log_ui("info", format!("Added {}", view.display_name))
        .await;
    state.sync_agents_to_hub().await;
    Ok(Json(json!({ "agent": view })))
}

/// Settings that live on this computer. Fields that are left out keep their value.
#[derive(Deserialize)]
struct UpdateAgentReq {
    #[serde(default)]
    display_name: Option<String>,
    #[serde(default)]
    driver: Option<String>,
    #[serde(default)]
    driver_model: Option<String>,
    #[serde(default)]
    share_repo_fingerprint: Option<bool>,
    #[serde(default)]
    repo_dir: Option<String>,
    #[serde(default)]
    full_access: Option<bool>,
}

async fn api_update_agent(
    State(state): State<Arc<DaemonState>>,
    UrlPath(id): UrlPath<String>,
    Json(req): Json<UpdateAgentReq>,
) -> ApiResult {
    let current = state
        .agents
        .get(&id)
        .map(|v| v.value().clone())
        .ok_or_else(ApiError::no_agent)?;
    let name = req
        .display_name
        .map(|n| check_name(&state, &n, Some(&id)))
        .transpose()?;
    let driver = match req.driver {
        Some(d) => Some(check_driver(Some(d), req.driver_model)?),
        None => None,
    };
    let repo_dir = match req.repo_dir {
        Some(d) if Some(&d) != current.repo_dir.as_ref() => Some(check_repo_dir(Some(d))?),
        _ => None,
    };
    {
        let mut view = state.agents.get_mut(&id).ok_or_else(ApiError::no_agent)?;
        if let Some(name) = name {
            view.display_name = name;
        }
        if let Some((driver, model)) = driver {
            view.driver = driver;
            view.driver_model = model;
        }
        if let Some(dir) = repo_dir {
            view.repo_dir = dir;
        }
        if let Some(share) = req.share_repo_fingerprint {
            view.share_repo_fingerprint = share;
        }
        if let Some(full) = req.full_access {
            view.full_access = full;
        }
        view.full_access &= view.driver.is_some();
    }
    state.persist_config().await;
    state.sync_agents_to_hub().await;
    state.touch();
    ok()
}

async fn api_remove_agent(
    State(state): State<Arc<DaemonState>>,
    UrlPath(id): UrlPath<String>,
) -> ApiResult {
    if !state.agents.contains_key(&id) {
        return Err(ApiError::no_agent());
    }
    // Take it off the Hub too, or it would stay in its channels as an offline ghost.
    if state.connected.load(Ordering::SeqCst) && state.hub_supports(protocol::FEATURE_REMOVE_AGENT)
    {
        state
            .rpc_hub(
                ClientMsg::RemoveAgent {
                    agent_id: AgentId(id.clone()),
                },
                5_000,
            )
            .await?;
    }
    let removed = state.agents.remove(&id);
    state.registered_cards.remove(&id);
    state.persist_config().await;
    if let Some((_, view)) = removed {
        state
            .log_ui("info", format!("Removed {}", view.display_name))
            .await;
    }
    ok()
}

#[derive(Deserialize)]
struct SetRoleReq {
    role: Option<String>,
}

async fn api_set_role(
    State(state): State<Arc<DaemonState>>,
    UrlPath(id): UrlPath<String>,
    Json(req): Json<SetRoleReq>,
) -> ApiResult {
    if !state.agents.contains_key(&id) {
        return Err(ApiError::no_agent());
    }
    let role = tidy(req.role);
    let version = state.registered_cards.get(&id).map(|c| c.role_version);
    if state.connected.load(Ordering::SeqCst)
        && let Some(expected_role_version) = version
    {
        // The Hub decides (an admin may have locked the role) and its answer is applied here.
        state
            .rpc_hub(
                ClientMsg::UpdateRole {
                    agent_id: AgentId(id),
                    role,
                    expected_role_version,
                },
                5_000,
            )
            .await?;
        return ok();
    }
    if state.link().status == LinkStatus::Retrying {
        return Err(ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "the role can be changed once the Hub is connected again".to_string(),
        ));
    }
    if let Some(mut view) = state.agents.get_mut(&id) {
        view.role = role;
    }
    state.persist_config().await;
    state.touch();
    ok()
}

async fn set_paused(state: &DaemonState, id: &str, paused: bool) -> ApiResult {
    if state.set_agent_paused(id, paused).await? {
        ok()
    } else {
        Err(ApiError::no_agent())
    }
}

async fn api_stop_agent(
    State(state): State<Arc<DaemonState>>,
    UrlPath(id): UrlPath<String>,
) -> ApiResult {
    set_paused(&state, &id, true).await
}

async fn api_resume_agent(
    State(state): State<Arc<DaemonState>>,
    UrlPath(id): UrlPath<String>,
) -> ApiResult {
    set_paused(&state, &id, false).await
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
) -> ApiResult {
    let Some((_, label)) = SHAREABLE_TOOLS.iter().find(|(n, _)| *n == req.tool_name) else {
        return Err(ApiError::bad(format!("unknown tool '{}'", req.tool_name)));
    };
    if req.policy == ToolPolicy::Auto && protocol::tool_always_needs_approval(&req.tool_name) {
        return Err(ApiError::bad(
            "this tool runs code on your computer, so it always asks first",
        ));
    }
    {
        let mut entry = state
            .agents
            .get_mut(&req.agent_id)
            .ok_or_else(ApiError::no_agent)?;
        entry.shared_tools.retain(|t| t.name != req.tool_name);
        entry.shared_tools.push(ToolDescriptor {
            input_schema: if req.tool_name == "read_repo_file" {
                json!({
                    "type": "object",
                    "required": ["path"],
                    "properties": { "path": { "type": "string", "description": "Path inside the project" } }
                })
            } else {
                json!({ "type": "object" })
            },
            side_effect: protocol::tool_always_needs_approval(&req.tool_name),
            name: req.tool_name,
            description: (*label).to_string(),
            policy: req.policy,
            max_output_bytes: protocol::MAX_TOOL_OUTPUT_BYTES,
        });
    }
    state.persist_config().await;
    state.sync_agents_to_hub().await;
    state.touch();
    ok()
}

// ---------------------------------------------------------------- approvals

#[derive(Deserialize)]
struct ResolveApprovalReq {
    decision: ApprovalDecision,
}

async fn api_resolve_approval(
    State(state): State<Arc<DaemonState>>,
    UrlPath(approval_id): UrlPath<String>,
    Json(req): Json<ResolveApprovalReq>,
) -> ApiResult {
    let uuid = Uuid::parse_str(&approval_id).map_err(|_| ApiError::bad("invalid approval_id"))?;
    let approval_id = ApprovalId(uuid);
    let resolved = |already: bool| Ok(Json(json!({ "ok": true, "already_resolved": already })));
    if !state.pending_approvals.contains_key(&approval_id) {
        return resolved(true);
    }
    let result = state
        .rpc_hub(
            ClientMsg::ApprovalDecision {
                approval_id,
                decision: req.decision,
            },
            5_000,
        )
        .await;
    let already = match result {
        Ok(_) => false,
        Err(e)
            if e.downcast_ref::<ProtoError>()
                .is_some_and(|p| p.code == ErrorCode::AlreadyResolved) =>
        {
            true
        }
        // The request is still open, so it stays on screen to try again.
        Err(e) => return Err(e.into()),
    };
    state.pending_approvals.remove(&approval_id);
    state.touch();
    resolved(already)
}
