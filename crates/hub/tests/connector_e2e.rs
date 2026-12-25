//! The real connector daemon against the real Hub, over real sockets.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use connector::daemon::{DaemonState, LinkStatus, build_local_router};
use hub::mock::MockHub;
use hub::service::{AgentTarget, HubService};
use hub::state::HumanMessage;
use protocol::{ConversationKind, ConversationRef, SenderTrust, TransportId};
use serde_json::{Value, json};

const SPACE: &str = "space";

/// A connector as the user runs it: state directory, HTTP API and Hub link.
struct Connector {
    state: Arc<DaemonState>,
    url: String,
    http: reqwest::Client,
}

impl Connector {
    async fn start(dir: &Path, repo: Option<&Path>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = DaemonState::new(port, dir.to_path_buf(), repo.map(Path::to_path_buf));
        state.load_from_config().await.unwrap();
        let router = build_local_router(Arc::clone(&state));
        let cancel = state.cancel.clone();
        tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(cancel.cancelled_owned())
                .await
        });
        Self {
            state,
            url: format!("http://127.0.0.1:{port}"),
            http: reqwest::Client::new(),
        }
    }

    async fn request(&self, method: reqwest::Method, path: &str, body: Value) -> (u16, Value) {
        let resp = self
            .http
            .request(method, format!("{}{path}", self.url))
            .header("X-CSRF-Token", &self.state.security_cfg.csrf_token)
            .json(&body)
            .send()
            .await
            .unwrap();
        (
            resp.status().as_u16(),
            resp.json().await.unwrap_or_default(),
        )
    }

    async fn post(&self, path: &str, body: Value) -> Value {
        let (status, reply) = self.request(reqwest::Method::POST, path, body).await;
        assert_eq!(status, 200, "{path}: {reply}");
        reply
    }

    async fn snapshot(&self) -> Value {
        let resp = self.http.get(format!("{}/api/state", self.url)).send();
        resp.await.unwrap().json().await.unwrap()
    }

    async fn pair(&self, hub: &MockHub, owner: &str) {
        let info = hub.state.create_pairing_bundle(SPACE, owner).await.unwrap();
        self.post("/api/pair", json!({ "bundle": info.bundle }))
            .await;
        until("connected", async || {
            self.state.link().status == LinkStatus::Connected
        })
        .await;
    }

    /// Adds an agent and returns the id the Hub gave it.
    async fn add_agent(&self, name: &str) -> String {
        self.post("/api/agents", json!({ "display_name": name }))
            .await;
        until("registered", async || {
            self.agent(name).await["registered"] == true
        })
        .await;
        self.agent(name).await["agent_id"]
            .as_str()
            .unwrap()
            .to_string()
    }

    async fn agent(&self, name: &str) -> Value {
        self.snapshot().await["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["display_name"] == name)
            .cloned()
            .unwrap_or_default()
    }

    /// Calls an MCP tool the way an IDE does and returns (is_error, payload).
    async fn mcp(&self, agent: &str, tool: &str, args: Value) -> (bool, Value) {
        let resp: Value = self
            .http
            .post(format!("{}/mcp?agent={agent}", self.url))
            .bearer_auth(&self.state.security_cfg.mcp_token)
            .json(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": { "name": tool, "arguments": args }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let result = &resp["result"];
        let text = result["content"][0]["text"].as_str().unwrap_or_default();
        (
            result["isError"] == true,
            serde_json::from_str(text).unwrap_or(json!(text)),
        )
    }

    fn stop(self) {
        self.state.cancel.cancel();
    }
}

async fn until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    for _ in 0..250 {
        if done().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for: {what}");
}

fn channel() -> ConversationRef {
    ConversationRef {
        transport: TransportId::Discord,
        space_id: SPACE.to_string(),
        id: "42".to_string(),
        kind: ConversationKind::Channel,
        parent_id: None,
    }
}

fn human(author: &str, id: &str, content: &str) -> HumanMessage {
    HumanMessage {
        author_id: author.to_string(),
        author_name: author.to_string(),
        conversation: channel(),
        message_id: id.to_string(),
        content: content.to_string(),
        reply_to_agent: None,
        reply_to_message_id: None,
        attachments: Vec::new(),
    }
}

async fn owned(hub: &MockHub, owner: &str) -> usize {
    let agents = hub.state.db.list_owned_agents(owner.into(), None).await;
    agents.unwrap().len()
}

#[tokio::test]
async fn restarting_the_daemon_keeps_the_agent_and_its_channels() {
    let hub = MockHub::start().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let c = Connector::start(dir.path(), None).await;
    c.pair(&hub, "alice").await;
    let id = c.add_agent("Atlas").await;
    hub.state
        .join_agent_to_conversation(SPACE, "alice", "Atlas", channel())
        .await
        .unwrap();
    until("the dashboard shows the channel", async || {
        c.agent("Atlas").await["conversations"][0]["id"] == "42"
    })
    .await;
    // Leaving from Discord shows up as well, and joining again works.
    hub.state
        .leave_conversation(SPACE, "alice", "Atlas", &channel())
        .await
        .unwrap();
    until("the channel is gone", async || {
        c.agent("Atlas").await["conversations"] == json!([])
    })
    .await;
    hub.state
        .join_agent_to_conversation(SPACE, "alice", "Atlas", channel())
        .await
        .unwrap();
    c.stop();

    let c = Connector::start(dir.path(), None).await;
    until("back in its channel", async || {
        let atlas = c.agent("Atlas").await;
        atlas["agent_id"] == id.as_str() && atlas["conversations"][0]["id"] == "42"
    })
    .await;
    assert_eq!(owned(&hub, "alice").await, 1);
}

#[tokio::test]
async fn roles_can_change_repeatedly_and_an_admin_lock_is_reported() {
    let hub = MockHub::start().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let c = Connector::start(dir.path(), None).await;
    c.pair(&hub, "alice").await;
    let id = c.add_agent("Atlas").await;
    let path = format!("/api/agents/{id}/role");
    for role in ["Backend", "Frontend", "Security"] {
        c.post(&path, json!({ "role": role })).await;
        assert_eq!(c.agent("Atlas").await["role"], role);
    }
    hub.state
        .set_agent_role_admin(SPACE, "Atlas", Some("Reviewer".into()), true)
        .await
        .unwrap();
    until("the admin's role arrives", async || {
        let atlas = c.agent("Atlas").await;
        atlas["role"] == "Reviewer" && atlas["role_locked"] == true
    })
    .await;
    let (status, reply) = c
        .request(reqwest::Method::POST, &path, json!({ "role": "Backend" }))
        .await;
    assert_eq!(status, 502);
    assert!(reply["error"].as_str().unwrap().contains("locked"));
    assert_eq!(c.agent("Atlas").await["role"], "Reviewer");
}

#[tokio::test]
async fn pausing_works_in_both_directions_and_survives_being_offline() {
    let hub = MockHub::start().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let c = Connector::start(dir.path(), None).await;
    c.pair(&hub, "alice").await;
    let id = c.add_agent("Atlas").await;
    let paused_on_hub = async || {
        let agents = hub.state.db.list_owned_agents("alice".into(), None).await;
        agents.unwrap()[0].1.paused
    };

    c.post(&format!("/api/agents/{id}/stop"), json!({})).await;
    assert!(paused_on_hub().await);
    hub.state
        .resume_agents(SPACE, "alice", AgentTarget::AllOwned)
        .await
        .unwrap();
    until("resumed from Discord", async || {
        c.agent("Atlas").await["paused"] == false
    })
    .await;
    c.stop();

    // Paused before the connection is back: the Hub learns about it on connecting.
    let offline = tempfile::tempdir().unwrap();
    std::fs::copy(
        dir.path().join("config.toml"),
        offline.path().join("config.toml"),
    )
    .unwrap();
    let text = std::fs::read_to_string(offline.path().join("config.toml")).unwrap();
    let text = text.replacen(
        "[[agents]]",
        "[[agents]]\npaused = true\npause_unsynced = true",
        1,
    );
    std::fs::write(offline.path().join("config.toml"), text).unwrap();
    let c = Connector::start(offline.path(), None).await;
    until("the Hub hears about the pause", paused_on_hub).await;
    assert_eq!(c.agent("Atlas").await["paused"], true);
}

#[tokio::test]
async fn pairing_again_replaces_the_old_connection() {
    let (first, second) = (
        MockHub::start().await.unwrap(),
        MockHub::start().await.unwrap(),
    );
    let dir = tempfile::tempdir().unwrap();
    let c = Connector::start(dir.path(), None).await;
    c.pair(&first, "alice").await;
    c.add_agent("Atlas").await;
    let old = first
        .state
        .db
        .list_owned_agents("alice".into(), None)
        .await
        .unwrap()[0]
        .1
        .agent_id
        .clone();
    assert!(first.state.is_online(&old));

    c.pair(&second, "alice").await;
    until("the agent moves", async || {
        owned(&second, "alice").await == 1
    })
    .await;
    until("the old link is gone", async || {
        !first.state.is_online(&old)
    })
    .await;
    // The abandoned loop must not come back and fight over the connection.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert!(!first.state.is_online(&old));
    assert_eq!(c.state.link().status, LinkStatus::Connected);

    c.post("/api/disconnect", json!({})).await;
    assert_eq!(c.snapshot().await["status"], "not_paired");
    until("disconnected", async || {
        let agents = second
            .state
            .db
            .list_owned_agents("alice".into(), None)
            .await;
        !second.state.is_online(&agents.unwrap()[0].1.agent_id)
    })
    .await;
}

#[tokio::test]
async fn a_refused_session_asks_to_pair_again_instead_of_retrying() {
    let hub = MockHub::start().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let c = Connector::start(dir.path(), None).await;
    c.state
        .spawn_hub_ws_loop(hub.ws_url(), "not-a-session".to_string());
    until("needs pairing", async || {
        c.state.link().status == LinkStatus::NeedsPairing
    })
    .await;
    let (status, reply) = c
        .request(
            reqwest::Method::POST,
            "/api/pair",
            json!({ "bundle": "ac1_nonsense" }),
        )
        .await;
    assert_eq!(status, 400);
    assert!(reply["error"].as_str().unwrap().contains("pairing"));
}

#[tokio::test]
async fn the_connector_reconnects_after_the_hub_comes_back() {
    let hub = MockHub::start().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    // Nothing listens here yet.
    let spare = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = spare.local_addr().unwrap();
    drop(spare);
    let info = hub
        .state
        .create_pairing_bundle(SPACE, "alice")
        .await
        .unwrap();
    let token = protocol::PairingBundle::decode(&info.bundle).unwrap().token;
    let (session, _) = hub.state.db.exchange_pairing(token).await.unwrap();
    let c = Connector::start(dir.path(), None).await;
    c.state
        .spawn_hub_ws_loop(format!("ws://{addr}/ws"), session);
    until("retrying", async || {
        c.state.link().status == LinkStatus::Retrying
    })
    .await;
    assert_eq!(c.snapshot().await["connected"], false);

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    let router = hub::ws::build_router(Arc::clone(&hub.state));
    tokio::spawn(async move {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await
    });
    until("connected again", async || {
        c.state.link().status == LinkStatus::Connected
    })
    .await;
}

#[tokio::test]
async fn a_peer_tool_runs_in_the_right_project_after_approval_in_the_dashboard() {
    let hub = MockHub::start().await.unwrap();
    let (dir_a, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let project = tempfile::tempdir().unwrap();
    std::fs::write(project.path().join("notes.txt"), "from bob's project").unwrap();
    let elsewhere = tempfile::tempdir().unwrap();

    let alice = Connector::start(dir_a.path(), None).await;
    let bob = Connector::start(dir_b.path(), Some(elsewhere.path())).await;
    alice.pair(&hub, "alice").await;
    bob.pair(&hub, "bob").await;
    alice.add_agent("Atlas").await;
    let nova = bob.add_agent("Nova").await;
    bob.post(
        &format!("/api/agents/{nova}"),
        json!({ "repo_dir": project.path() }),
    )
    .await;
    for (owner, name) in [("alice", "Atlas"), ("bob", "Nova")] {
        hub.state
            .join_agent_to_conversation(SPACE, owner, name, channel())
            .await
            .unwrap();
    }
    let call = json!({
        "conversation_id": "42", "target_agent_id": "Nova",
        "tool_name": "read_repo_file", "args": { "path": "notes.txt" }
    });

    // Nothing is shared until the owner says so.
    let (is_error, text) = alice.mcp("Atlas", "call_peer_tool", call.clone()).await;
    assert!(
        is_error && text.as_str().unwrap().contains("not shared"),
        "{text}"
    );

    let policy =
        |tool: &str, policy: &str| json!({ "agent_id": nova, "tool_name": tool, "policy": policy });
    bob.post("/api/tools/policy", policy("read_repo_file", "ask"))
        .await;
    let (status, _) = bob
        .request(
            reqwest::Method::POST,
            "/api/tools/policy",
            policy("run_tests", "auto"),
        )
        .await;
    assert_eq!(status, 400, "running tests must always ask");
    until("the Hub knows the tool is shared", async || {
        let agents = hub.state.db.list_owned_agents("bob".into(), None).await;
        !agents.unwrap()[0].1.shared_tools.is_empty()
    })
    .await;

    let approve = async {
        until("approval shown", async || {
            bob.snapshot().await["pending_approvals"][0].is_object()
        })
        .await;
        let shown = bob.snapshot().await["pending_approvals"][0].clone();
        assert_eq!(shown["requester_label"], "Atlas");
        let path = format!("/api/approvals/{}", shown["approval_id"].as_str().unwrap());
        bob.post(&path, json!({ "decision": "allow_once" })).await;
        assert_eq!(bob.snapshot().await["pending_approvals"], json!([]));
    };
    let ((is_error, reply), ()) = tokio::join!(alice.mcp("Atlas", "call_peer_tool", call), approve);
    assert!(!is_error);
    assert_eq!(reply["output"]["content"], "from bob's project");
}

#[tokio::test]
async fn an_ide_learns_its_channels_and_can_follow_events_without_a_cursor() {
    let hub = MockHub::start().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let c = Connector::start(dir.path(), None).await;
    c.pair(&hub, "alice").await;
    c.add_agent("Atlas").await;
    hub.state
        .join_agent_to_conversation(SPACE, "alice", "Atlas", channel())
        .await
        .unwrap();
    until("channel known", async || {
        let (_, me) = c.mcp("Atlas", "whoami", json!({})).await;
        me["conversations"][0]["conversation_id"] == "42"
    })
    .await;

    for (id, text) in [("m1", "@Atlas one"), ("m2", "@Atlas two")] {
        hub.state
            .handle_human_message(human("alice", id, text))
            .await
            .unwrap();
        let (_, got) = c.mcp("Atlas", "wait_for_events", json!({})).await;
        let trigger = &got["events"][0]["event"]["trigger"];
        assert_eq!(trigger["content"], text);
        assert_eq!(
            trigger["author"]["trust"],
            json!(SenderTrust::Owner),
            "alice owns Atlas"
        );
    }
    let (is_error, text) = c.mcp("Nobody", "whoami", json!({})).await;
    assert!(is_error && text.as_str().unwrap().contains("Atlas"));
}

#[tokio::test]
async fn removing_an_agent_also_removes_it_from_the_hub() {
    let hub = MockHub::start().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let c = Connector::start(dir.path(), None).await;
    c.pair(&hub, "alice").await;
    let id = c.add_agent("Atlas").await;
    let (status, _) = c
        .request(
            reqwest::Method::POST,
            "/api/agents",
            json!({ "display_name": "atlas" }),
        )
        .await;
    assert_eq!(status, 409, "names are how people address agents");
    let (status, _) = c
        .request(
            reqwest::Method::DELETE,
            &format!("/api/agents/{id}"),
            json!({}),
        )
        .await;
    assert_eq!(status, 200);
    assert_eq!(owned(&hub, "alice").await, 0);
    assert_eq!(c.snapshot().await["agents"], json!([]));
}
