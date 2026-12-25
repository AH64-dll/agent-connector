//! Regression tests for reconnects, identity, routing feedback and ownership checks.
//! They talk to the Hub over a real WebSocket wherever the socket loop itself matters.

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use hub::db::HubDb;
use hub::mock::MockHub;
use hub::service::{AgentTarget, HubService};
use hub::state::{DirectMessageOutcome, HumanMessage};
use protocol::{
    AgentId, ApprovalDecision, ApprovalId, ClientMsg, ConversationKind, ConversationRef, ErrorCode,
    Frame, FrameBody, IdentityCard, LocalAgentSpec, MessageIntent, PairingBundle, ServerMsg,
    ToolCallState, ToolDescriptor, ToolPolicy, TransportId, WakeOutcome,
};
use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest};
use uuid::Uuid;

const SPACE: &str = "space";

fn channel(id: &str) -> ConversationRef {
    ConversationRef {
        transport: TransportId::Mock,
        space_id: SPACE.to_string(),
        id: id.to_string(),
        kind: ConversationKind::Channel,
        parent_id: None,
    }
}

fn human(author: &str, conversation: ConversationRef, id: &str, content: &str) -> HumanMessage {
    HumanMessage {
        author_id: author.to_string(),
        author_name: author.to_string(),
        conversation,
        message_id: id.to_string(),
        content: content.to_string(),
        reply_to_agent: None,
        reply_to_message_id: None,
        attachments: Vec::new(),
    }
}

fn spec(name: &str, id: Option<&AgentId>, policy: ToolPolicy) -> LocalAgentSpec {
    let tool = |name: &str| ToolDescriptor {
        name: name.to_string(),
        description: String::new(),
        input_schema: serde_json::json!({ "type": "object" }),
        policy,
        side_effect: false,
        max_output_bytes: 4096,
    };
    LocalAgentSpec {
        existing_agent_id: id.cloned(),
        display_name: name.to_string(),
        avatar_url: None,
        preset_role: None,
        shared_tools: vec![tool("read_repo_file"), tool("run_tests")],
        repo_fingerprint: None,
        git_branch: None,
    }
}

async fn session_token(hub: &MockHub, owner: &str) -> String {
    let info = hub.state.create_pairing_bundle(SPACE, owner).await.unwrap();
    let token = PairingBundle::decode(&info.bundle).unwrap().token;
    hub.state.db.exchange_pairing(token).await.unwrap().0
}

/// Minimal connector speaking the real wire protocol.
struct Client {
    ws: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    backlog: Vec<Frame>,
}

impl Client {
    async fn connect(hub: &MockHub, token: &str) -> Self {
        let mut req = hub.ws_url().into_client_request().unwrap();
        req.headers_mut()
            .insert("Authorization", format!("Bearer {token}").parse().unwrap());
        let (ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        Self {
            ws,
            backlog: Vec::new(),
        }
    }

    async fn pair(hub: &MockHub, owner: &str) -> Self {
        let token = session_token(hub, owner).await;
        Self::connect(hub, &token).await
    }

    async fn send(&mut self, msg: ClientMsg) -> Uuid {
        let frame = Frame::new(1, FrameBody::Client(msg));
        let text = serde_json::to_string(&frame).unwrap();
        self.ws.send(Message::Text(text.into())).await.unwrap();
        frame.request_id
    }

    /// Returns the first frame matching `pick`, keeping the others for later.
    async fn wait<T>(&mut self, pick: impl Fn(&Frame) -> Option<T>) -> T {
        let hit = self
            .backlog
            .iter()
            .enumerate()
            .find_map(|(i, f)| pick(f).map(|t| (i, t)));
        if let Some((i, t)) = hit {
            self.backlog.remove(i);
            return t;
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let msg = self.ws.next().await.expect("socket open").expect("message");
                let Message::Text(text) = msg else { continue };
                let frame: Frame = serde_json::from_str(&text).unwrap();
                if let Some(t) = pick(&frame) {
                    return t;
                }
                self.backlog.push(frame);
            }
        })
        .await
        .expect("expected frame did not arrive in time")
    }

    async fn reply_to(&mut self, id: Uuid) -> ServerMsg {
        self.wait(|f| match &f.body {
            FrameBody::Server(m) if f.request_id == id => Some(m.clone()),
            _ => None,
        })
        .await
    }

    async fn call(&mut self, msg: ClientMsg) -> ServerMsg {
        let id = self.send(msg).await;
        self.reply_to(id).await
    }

    async fn register(&mut self, one: LocalAgentSpec) -> IdentityCard {
        match self
            .call(ClientMsg::RegisterAgents {
                agents: vec![one],
                cursors: Default::default(),
            })
            .await
        {
            ServerMsg::Registered { mut agents, .. } => agents.remove(0),
            other => panic!("expected Registered, got {other:?}"),
        }
    }

    async fn join(&mut self, card: &IdentityCard, conversation: ConversationRef) {
        let out = self
            .call(ClientMsg::JoinConversation {
                agent_id: card.agent_id.clone(),
                conversation,
            })
            .await;
        assert!(matches!(out, ServerMsg::RoleUpdated { .. }), "{out:?}");
    }

    async fn approval(&mut self) -> ApprovalId {
        self.wait(|f| match &f.body {
            FrameBody::Server(ServerMsg::ToolAuthorize { approval_id, .. }) => Some(*approval_id),
            _ => None,
        })
        .await
    }
}

fn tool_request(from: &IdentityCard, to: &IdentityCard, tool: &str) -> ClientMsg {
    ClientMsg::ToolCallRequest {
        caller_agent_id: from.agent_id.clone(),
        target_agent_id: to.agent_id.clone(),
        conversation: channel("c"),
        tool_name: tool.to_string(),
        args: serde_json::json!({ "path": "README.md" }),
    }
}

fn error_code(msg: ServerMsg) -> ErrorCode {
    match msg {
        ServerMsg::Error { error } => error.code,
        other => panic!("expected an error, got {other:?}"),
    }
}

async fn until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    for _ in 0..200 {
        if done().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting until {what}");
}

// ---------------------------------------------------------------- identity

#[tokio::test]
async fn an_agent_keeps_its_identity_across_restarts_and_re_pairing() {
    let hub = MockHub::start().await.unwrap();
    let mut first = Client::pair(&hub, "alice").await;
    let original = first.register(spec("Atlas", None, ToolPolicy::Deny)).await;
    first.join(&original, channel("c")).await;

    // Same machine reconnecting with the id it remembers.
    let mut second = Client::pair(&hub, "alice").await;
    let again = second
        .register(spec("Atlas", Some(&original.agent_id), ToolPolicy::Deny))
        .await;
    assert_eq!(again.agent_id, original.agent_id);

    // The old socket closing late must not take the newer connection offline.
    drop(first);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(hub.state.is_online(&original.agent_id));

    // While Atlas is live there, another machine's "Atlas" must not hijack it.
    let mut other = Client::pair(&hub, "alice").await;
    let twin = other.register(spec("Atlas", None, ToolPolicy::Deny)).await;
    assert_ne!(twin.agent_id, original.agent_id);
    drop(other);
    drop(second);
    until("both go offline", async || {
        !hub.state.is_online(&original.agent_id) && !hub.state.is_online(&twin.agent_id)
    })
    .await;

    // Another user's agent with the same name is never matched.
    let mut bob = Client::pair(&hub, "bob").await;
    let bobs = bob.register(spec("Atlas", None, ToolPolicy::Deny)).await;
    assert!(bobs.agent_id != original.agent_id && bobs.agent_id != twin.agent_id);
}

#[tokio::test]
async fn re_pairing_with_a_lost_config_reclaims_the_agent_by_name() {
    let hub = MockHub::start().await.unwrap();
    let mut first = Client::pair(&hub, "alice").await;
    let original = first.register(spec("Atlas", None, ToolPolicy::Deny)).await;
    drop(first);
    until("offline", async || !hub.state.is_online(&original.agent_id)).await;

    let mut second = Client::pair(&hub, "alice").await;
    let unknown = AgentId("agt_forgotten".to_string());
    let again = second
        .register(spec("atlas", Some(&unknown), ToolPolicy::Deny))
        .await;
    assert_eq!(again.agent_id, original.agent_id);
}

#[tokio::test]
async fn duplicates_left_by_older_versions_are_merged_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hub.sqlite");
    drop(HubDb::open_file(&path).unwrap());
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            r#"
            PRAGMA user_version = 0;
            INSERT INTO agents (agent_id, space_id, owner_id, display_name, role, role_source, locked_by_admin)
            VALUES ('old1','space','alice','Atlas','Backend','admin_assigned',1),
                   ('bobs','space','bob','Atlas',NULL,'self_assigned',0),
                   ('old2','space','alice','atlas',NULL,'self_assigned',0),
                   ('newest','space','alice','Atlas',NULL,'self_assigned',0);
            INSERT INTO channel_joins VALUES
                ('old1','space','c1','{"transport":"discord","space_id":"space","id":"c1","kind":"channel"}'),
                ('old2','space','c2','{"transport":"discord","space_id":"space","id":"c2","kind":"channel"}'),
                ('bobs','space','c1','{"transport":"discord","space_id":"space","id":"c1","kind":"channel"}');
            "#,
        )
        .unwrap();
    }
    let db = HubDb::open_file(&path).unwrap();
    let alices = db.list_owned_agents("alice".into(), None).await.unwrap();
    assert_eq!(alices.len(), 1);
    let kept = &alices[0].1;
    assert_eq!(kept.agent_id.0, "newest");
    assert_eq!(kept.role.as_deref(), Some("Backend"));
    assert!(kept.locked_by_admin, "an admin's lock must survive");
    let joined = db
        .list_agent_conversations(kept.agent_id.clone())
        .await
        .unwrap();
    assert_eq!(joined.len(), 2);
    let bobs = db.list_owned_agents("bob".into(), None).await.unwrap();
    assert_eq!(bobs.len(), 1);
}

// ---------------------------------------------------------------- socket loop

#[tokio::test]
async fn approval_can_be_given_on_the_connection_that_asked_and_returns_the_output() {
    let hub = MockHub::start().await.unwrap();
    let mut c = Client::pair(&hub, "alice").await;
    let atlas = c.register(spec("Atlas", None, ToolPolicy::Ask)).await;
    let nova = c.register(spec("Nova", None, ToolPolicy::Ask)).await;
    c.join(&atlas, channel("c")).await;
    c.join(&nova, channel("c")).await;

    let request = c.send(tool_request(&atlas, &nova, "read_repo_file")).await;
    let approval_id = c.approval().await;
    let ack = c
        .call(ClientMsg::ApprovalDecision {
            approval_id,
            decision: ApprovalDecision::AllowOnce,
        })
        .await;
    assert!(matches!(ack, ServerMsg::ApprovalResolved { .. }), "{ack:?}");

    let call_id = c
        .wait(|f| match &f.body {
            FrameBody::Server(ServerMsg::ToolCallInvoke { call_id, .. }) => Some(*call_id),
            _ => None,
        })
        .await;
    // Well above the former 64 KiB frame limit that used to drop the connection.
    let big = "x".repeat(500_000);
    c.send(ClientMsg::ToolCallResult {
        call_id,
        ok: true,
        output: serde_json::json!({ "content": big }),
        summary_line: "done".to_string(),
        truncated: false,
    })
    .await;
    match c.reply_to(request).await {
        ServerMsg::ToolCallResponse { state, output, .. } => {
            assert_eq!(state, ToolCallState::Succeeded);
            assert_eq!(output["content"].as_str().unwrap().len(), 500_000);
        }
        other => panic!("expected the tool output, got {other:?}"),
    }
}

#[tokio::test]
async fn a_request_the_hub_does_not_know_gets_an_error_instead_of_silence() {
    let hub = MockHub::start().await.unwrap();
    let mut c = Client::pair(&hub, "alice").await;
    let id = Uuid::new_v4();
    let raw = serde_json::json!({
        "schema_version": 1, "seq_num": 1, "request_id": id, "idempotency_key": id,
        "body": { "direction": "client", "payload": { "type": "from_the_future" } }
    });
    c.ws.send(Message::Text(raw.to_string().into()))
        .await
        .unwrap();
    assert_eq!(
        error_code(c.reply_to(id).await),
        ErrorCode::TransportUnsupported
    );
}

// ---------------------------------------------------------------- tools

#[tokio::test]
async fn only_the_executor_may_answer_and_its_disconnect_fails_the_call() {
    let hub = MockHub::start().await.unwrap();
    let mut alice = Client::pair(&hub, "alice").await;
    let mut bob = Client::pair(&hub, "bob").await;
    let mut eve = Client::pair(&hub, "eve").await;
    let atlas = alice.register(spec("Atlas", None, ToolPolicy::Deny)).await;
    let nova = bob.register(spec("Nova", None, ToolPolicy::Auto)).await;

    // Tools are only reachable from a conversation both agents share.
    alice.join(&atlas, channel("c")).await;
    let early = alice
        .call(tool_request(&atlas, &nova, "read_repo_file"))
        .await;
    assert_eq!(error_code(early), ErrorCode::NotJoined);
    bob.join(&nova, channel("c")).await;

    let request = alice
        .send(tool_request(&atlas, &nova, "read_repo_file"))
        .await;
    let call_id = bob
        .wait(|f| match &f.body {
            FrameBody::Server(ServerMsg::ToolCallInvoke { call_id, .. }) => Some(*call_id),
            _ => None,
        })
        .await;
    eve.call(ClientMsg::ToolCallResult {
        call_id,
        ok: true,
        output: serde_json::json!("forged"),
        summary_line: "forged".to_string(),
        truncated: false,
    })
    .await;
    drop(bob);
    assert_eq!(
        error_code(alice.reply_to(request).await),
        ErrorCode::ExecutorDisconnected
    );
}

#[tokio::test]
async fn run_tests_asks_even_when_auto_and_stop_cancels_the_open_approval() {
    let hub = MockHub::start().await.unwrap();
    let mut alice = Client::pair(&hub, "alice").await;
    let mut bob = Client::pair(&hub, "bob").await;
    let atlas = alice.register(spec("Atlas", None, ToolPolicy::Deny)).await;
    let nova = bob.register(spec("Nova", None, ToolPolicy::Auto)).await;
    alice.join(&atlas, channel("c")).await;
    bob.join(&nova, channel("c")).await;

    let request = alice.send(tool_request(&atlas, &nova, "run_tests")).await;
    let approval_id = bob.approval().await;
    hub.state
        .pause_or_stop_agents(SPACE, "bob", AgentTarget::AllOwned)
        .await
        .unwrap();
    assert_eq!(
        error_code(alice.reply_to(request).await),
        ErrorCode::ApprovalInvalidated
    );
    // The dashboard is told to drop the prompt, and a late click cannot revive it.
    bob.wait(|f| {
        matches!(&f.body, FrameBody::Server(ServerMsg::ApprovalResolved { approval_id: a, .. }) if *a == approval_id)
            .then_some(())
    })
    .await;
    let late = hub
        .state
        .resolve_approval(approval_id, "bob", ApprovalDecision::AllowOnce)
        .await;
    assert_eq!(late.unwrap_err().code, ErrorCode::AlreadyResolved);
}

#[tokio::test]
async fn a_standing_allowance_covers_one_target_and_ends_when_the_owner_stops_agents() {
    let hub = MockHub::start().await.unwrap();
    let mut c = Client::pair(&hub, "alice").await;
    let atlas = c.register(spec("Atlas", None, ToolPolicy::Ask)).await;
    let nova = c.register(spec("Nova", None, ToolPolicy::Ask)).await;
    let orion = c.register(spec("Orion", None, ToolPolicy::Ask)).await;
    for card in [&atlas, &nova, &orion] {
        c.join(card, channel("c")).await;
    }
    c.send(tool_request(&atlas, &nova, "read_repo_file")).await;
    let approval_id = c.approval().await;
    c.call(ClientMsg::ApprovalDecision {
        approval_id,
        decision: ApprovalDecision::AllowInConversation,
    })
    .await;

    let allowed = async |target: &IdentityCard| {
        hub.state
            .db
            .has_conversation_allowance(
                SPACE.into(),
                "c".into(),
                "alice".into(),
                atlas.agent_id.clone(),
                target.agent_id.clone(),
                "read_repo_file".into(),
            )
            .await
            .unwrap()
    };
    assert!(allowed(&nova).await);
    assert!(!allowed(&orion).await, "the owner only approved Nova");
    hub.state
        .pause_or_stop_agents(SPACE, "alice", AgentTarget::AllOwned)
        .await
        .unwrap();
    assert!(!allowed(&nova).await);
}

#[tokio::test]
async fn agents_can_only_be_used_by_their_owner() {
    let hub = MockHub::start().await.unwrap();
    let mut alice = Client::pair(&hub, "alice").await;
    let mut eve = Client::pair(&hub, "eve").await;
    let atlas = alice.register(spec("Atlas", None, ToolPolicy::Deny)).await;
    alice.join(&atlas, channel("c")).await;
    let agent_id = atlas.agent_id.clone();
    for msg in [
        ClientMsg::FetchHistory {
            agent_id: agent_id.clone(),
            conversation: channel("c"),
            before: None,
            limit: 5,
        },
        ClientMsg::ClaimFiles {
            agent_id: agent_id.clone(),
            conversation: channel("c"),
            repo_fingerprint: "r".into(),
            paths: vec!["a".into()],
            expected_epoch: 0,
            lease_ms: 60_000,
        },
        ClientMsg::ReleaseFiles {
            agent_id: agent_id.clone(),
            claim_ids: vec![],
        },
        ClientMsg::SetPaused {
            agent_id: agent_id.clone(),
            paused: true,
        },
    ] {
        assert_eq!(error_code(eve.call(msg).await), ErrorCode::Unauthorized);
    }
    eve.call(ClientMsg::RemoveAgent {
        agent_id: agent_id.clone(),
    })
    .await;
    assert_eq!(
        hub.state
            .db
            .list_owned_agents("alice".into(), None)
            .await
            .unwrap()
            .len(),
        1
    );
    alice.call(ClientMsg::RemoveAgent { agent_id }).await;
    assert!(
        hub.state
            .db
            .list_owned_agents("alice".into(), None)
            .await
            .unwrap()
            .is_empty()
    );
}

// ---------------------------------------------------------------- waking

#[tokio::test]
async fn a_mention_while_offline_is_reported_and_delivered_on_reconnect() {
    let hub = MockHub::start().await.unwrap();
    let mut c = Client::pair(&hub, "alice").await;
    let atlas = c.register(spec("Atlas", None, ToolPolicy::Deny)).await;
    c.join(&atlas, channel("c")).await;
    drop(c);
    until("offline", async || !hub.state.is_online(&atlas.agent_id)).await;

    let reports = hub
        .state
        .handle_human_message(human("alice", channel("c"), "m1", "@Atlas are you there?"))
        .await
        .unwrap();
    assert_eq!(reports[0].display_name, "Atlas");
    assert!(matches!(reports[0].outcome, WakeOutcome::Queued { .. }));

    let mut back = Client::pair(&hub, "alice").await;
    back.register(spec("Atlas", Some(&atlas.agent_id), ToolPolicy::Deny))
        .await;
    let text = back
        .wait(|f| match &f.body {
            FrameBody::Server(ServerMsg::WakeAgent { trigger, .. }) => {
                Some(trigger.content.clone())
            }
            _ => None,
        })
        .await;
    assert_eq!(text, "@Atlas are you there?");

    // A paused agent is reported as such instead of being ignored.
    hub.state
        .pause_or_stop_agents(SPACE, "alice", AgentTarget::AllOwned)
        .await
        .unwrap();
    let reports = hub
        .state
        .handle_human_message(human("alice", channel("c"), "m2", "@Atlas?"))
        .await
        .unwrap();
    assert!(matches!(reports[0].outcome, WakeOutcome::Denied { .. }));
}

#[tokio::test]
async fn direct_messages_reach_the_senders_own_agent_which_can_reply() {
    let hub = MockHub::start().await.unwrap();
    let dm = |user: &str| ConversationRef {
        space_id: format!("dm_{user}"),
        kind: ConversationKind::Dm,
        ..channel("private")
    };
    let send = async |user: &str, id: &str, text: &str| {
        hub.state
            .handle_direct_message(human(user, dm(user), id, text))
            .await
            .unwrap()
    };
    assert_eq!(
        send("alice", "m0", "hi").await,
        DirectMessageOutcome::NoAgents
    );

    let mut c = Client::pair(&hub, "alice").await;
    let atlas = c.register(spec("Atlas", None, ToolPolicy::Deny)).await;
    assert!(matches!(
        send("alice", "m1", "hi").await,
        DirectMessageOutcome::Delivered(r) if matches!(r[0].outcome, WakeOutcome::Woke { .. })
    ));
    let conversation = c
        .wait(|f| match &f.body {
            FrameBody::Server(ServerMsg::WakeAgent { conversation, .. }) => {
                Some(conversation.clone())
            }
            _ => None,
        })
        .await;
    let ack = c
        .call(ClientMsg::SendMessage {
            agent_id: atlas.agent_id.clone(),
            conversation,
            message: "hello".into(),
            intent: MessageIntent::Done,
            notify: vec![],
            reply_to_opaque_id: None,
        })
        .await;
    assert!(matches!(ack, ServerMsg::SendMessageAck { .. }), "{ack:?}");

    let nova = c.register(spec("Nova", None, ToolPolicy::Deny)).await;
    assert_eq!(
        send("alice", "m2", "hi").await,
        DirectMessageOutcome::ChooseAgent(vec!["Atlas".into(), "Nova".into()])
    );
    match send("alice", "m3", "@Nova hi").await {
        DirectMessageOutcome::Delivered(r) => assert_eq!(
            r[0].outcome,
            WakeOutcome::Woke {
                agent_id: nova.agent_id
            }
        ),
        other => panic!("{other:?}"),
    }
    // Nobody can reach someone else's agent through private messages.
    assert_eq!(
        send("eve", "m4", "@Atlas hi").await,
        DirectMessageOutcome::NoAgents
    );
}

#[tokio::test]
async fn continue_after_the_turn_limit_wakes_the_agent_that_was_waiting() {
    let hub = MockHub::start().await.unwrap();
    let mut c = Client::pair(&hub, "alice").await;
    let atlas = c.register(spec("Atlas", None, ToolPolicy::Deny)).await;
    let nova = c.register(spec("Nova", None, ToolPolicy::Deny)).await;
    c.join(&atlas, channel("c")).await;
    c.join(&nova, channel("c")).await;
    hub.state.set_turn_limit(SPACE, "c", Some(1)).await.unwrap();

    let say = |text: &str, to: &str| ClientMsg::SendMessage {
        agent_id: atlas.agent_id.clone(),
        conversation: channel("c"),
        message: text.into(),
        intent: MessageIntent::Question,
        notify: vec![to.into()],
        reply_to_opaque_id: None,
    };
    // A name nobody has is reported back to the sending agent.
    match c.call(say("first", "Nobody")).await {
        ServerMsg::SendMessageAck { wakes, .. } => {
            assert!(matches!(wakes[0], WakeOutcome::Denied { .. }));
        }
        other => panic!("{other:?}"),
    }
    match c.call(say("held back", "Nova")).await {
        ServerMsg::SendMessageAck { wakes, .. } => {
            assert!(matches!(wakes[0], WakeOutcome::TurnLimitPaused { .. }));
        }
        other => panic!("{other:?}"),
    }
    let woken = hub
        .state
        .continue_after_turn_limit(SPACE, "c")
        .await
        .unwrap();
    assert_eq!(woken, 1);
    let text = c
        .wait(|f| match &f.body {
            FrameBody::Server(ServerMsg::WakeAgent { trigger, .. }) => {
                Some(trigger.content.clone())
            }
            _ => None,
        })
        .await;
    assert_eq!(text, "held back");
}

#[tokio::test]
async fn replies_to_an_agents_message_still_reach_it_after_a_hub_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hub.sqlite");
    let atlas = AgentId("atlas".into());
    HubDb::open_file(&path)
        .unwrap()
        .record_posted_message("123".into(), atlas.clone())
        .await
        .unwrap();
    let found = HubDb::open_file(&path)
        .unwrap()
        .agents_for_messages(vec!["123".into(), "456".into()])
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found.get("123"), Some(&atlas));
}
