//! End-to-end integration tests for `MockHub`.
//!
//! These exercise the exact production auth, SQLite, safety and routing paths by
//! driving `HubState` directly with `tokio::sync::mpsc` channels — no HTTP or
//! WebSocket client crate is needed, so the whole suite runs in milliseconds.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use hub::db::SessionRecord;
use hub::mock::MockHub;
use hub::service::HubService;
use hub::state::{HubState, HumanMessage};
use protocol::{
    AgentId, ApprovalDecision, ClientMsg, ConversationKind, ConversationRef, ErrorCode, Frame,
    IdentityCard, LocalAgentSpec, MessageIntent, NormalizedMessage, PairingBundle, SenderTrust,
    ServerMsg, ToolCallState, ToolDescriptor, ToolPolicy, TransportId, WakeOutcome, WakeReason,
};
use tokio::sync::mpsc;

const SPACE_1: &str = "space_1";
const CONV_1: &str = "conv_1";
const REPO_FP: &str = "repo-fingerprint-1";

type Tx = mpsc::Sender<Frame>;
type Rx = mpsc::Receiver<Frame>;

// ---------------------------------------------------------------------------
// Small test helpers
// ---------------------------------------------------------------------------

fn conv(space_id: &str, id: &str) -> ConversationRef {
    ConversationRef {
        transport: TransportId::Mock,
        space_id: space_id.to_string(),
        id: id.to_string(),
        kind: ConversationKind::Channel,
        parent_id: None,
    }
}

fn spec(name: &str, role: Option<&str>, tools: Vec<ToolDescriptor>) -> LocalAgentSpec {
    LocalAgentSpec {
        existing_agent_id: None,
        display_name: name.to_string(),
        avatar_url: None,
        preset_role: role.map(str::to_string),
        shared_tools: tools,
        repo_fingerprint: None,
        git_branch: None,
    }
}

fn read_file_tool(policy: ToolPolicy) -> ToolDescriptor {
    ToolDescriptor {
        name: "read_repo_file".to_string(),
        description: "reads a repository file".to_string(),
        input_schema: serde_json::json!({ "type": "object" }),
        policy,
        side_effect: false,
        max_output_bytes: 4096,
    }
}

fn human(author: &str, conversation: &ConversationRef, id: &str, content: &str) -> HumanMessage {
    HumanMessage {
        author_id: author.to_string(),
        author_name: author.to_string(),
        conversation: conversation.clone(),
        message_id: id.to_string(),
        content: content.to_string(),
        reply_to_agent: None,
        reply_to_message_id: None,
        attachments: Vec::new(),
    }
}

/// Create -> decode -> exchange a real pairing bundle and return the verified session.
async fn exchange(hub: &MockHub, space_id: &str, owner_id: &str) -> SessionRecord {
    let info = hub
        .state
        .create_pairing_bundle(space_id, owner_id)
        .await
        .expect("create pairing bundle");
    let bundle = PairingBundle::decode(&info.bundle).expect("decode pairing bundle");
    let (token, session) = hub
        .state
        .db
        .exchange_pairing(bundle.token)
        .await
        .expect("exchange pairing");
    assert_eq!(
        hub.state.db.verify_session(token).await.unwrap().session_id,
        session.session_id
    );
    session
}

/// Drive one client frame through the production router and unwrap the reply.
async fn reply(
    state: &Arc<HubState>,
    session: &SessionRecord,
    tx: &Tx,
    registered: &mut Vec<AgentId>,
    msg: ClientMsg,
) -> ServerMsg {
    let frame = protocol::Frame::new(1, protocol::FrameBody::Client(msg));
    let out = state
        .handle_client_frame(session, frame, tx, registered)
        .await;
    match out.body {
        protocol::FrameBody::Server(server) => server,
        other => panic!("expected a ServerMsg reply, got {other:?}"),
    }
}

async fn register(
    state: &Arc<HubState>,
    session: &SessionRecord,
    tx: &Tx,
    registered: &mut Vec<AgentId>,
    specs: Vec<LocalAgentSpec>,
) -> Vec<IdentityCard> {
    match reply(
        state,
        session,
        tx,
        registered,
        ClientMsg::RegisterAgents {
            agents: specs,
            cursors: HashMap::new(),
        },
    )
    .await
    {
        ServerMsg::Registered { agents, .. } => agents,
        other => panic!("expected Registered, got {other:?}"),
    }
}

async fn register_one(
    state: &Arc<HubState>,
    session: &SessionRecord,
    tx: &Tx,
    registered: &mut Vec<AgentId>,
    one: LocalAgentSpec,
) -> IdentityCard {
    register(state, session, tx, registered, vec![one])
        .await
        .remove(0)
}

async fn join(
    state: &Arc<HubState>,
    session: &SessionRecord,
    tx: &Tx,
    registered: &mut Vec<AgentId>,
    agent_id: &AgentId,
    conversation: ConversationRef,
) {
    let out = reply(
        state,
        session,
        tx,
        registered,
        ClientMsg::JoinConversation {
            agent_id: agent_id.clone(),
            conversation,
        },
    )
    .await;
    assert!(
        matches!(out, ServerMsg::RoleUpdated { .. }),
        "join failed: {out:?}"
    );
}

async fn drain(rx: &mut Rx) -> Vec<protocol::Frame> {
    let mut frames = Vec::new();
    while let Ok(frame) = rx.try_recv() {
        frames.push(frame);
    }
    frames
}

fn wakes_in(frames: &[protocol::Frame]) -> Vec<&ServerMsg> {
    frames
        .iter()
        .filter_map(|f| match &f.body {
            protocol::FrameBody::Server(msg @ ServerMsg::WakeAgent { .. }) => Some(msg),
            _ => None,
        })
        .collect()
}

fn wake_for<'a>(frames: &'a [protocol::Frame], agent_id: &AgentId) -> Option<&'a ServerMsg> {
    frames.iter().find_map(|f| match &f.body {
        protocol::FrameBody::Server(msg @ ServerMsg::WakeAgent { agent_id: aid, .. })
            if aid == agent_id =>
        {
            Some(msg)
        }
        _ => None,
    })
}

fn send_message(
    agent_id: AgentId,
    conversation: ConversationRef,
    intent: MessageIntent,
    notify: Vec<String>,
) -> ClientMsg {
    ClientMsg::SendMessage {
        agent_id,
        conversation,
        message: "routing test".to_string(),
        intent,
        notify,
        reply_to_opaque_id: None,
    }
}

/// Fixture used by the wake-up and circuit-breaker tests: Atlas (alice, Backend)
/// and Nova (bob, Frontend) registered with independent connectors in `space_1`,
/// both joined to `conv_1`. Join-induced `PeersUpdated` frames are drained.
struct TwoAgents {
    hub: MockHub,
    alice_session: SessionRecord,
    atlas: IdentityCard,
    nova: IdentityCard,
    atlas_tx: Tx,
    atlas_rx: Rx,
    nova_rx: Rx,
    atlas_registered: Vec<AgentId>,
}

impl TwoAgents {
    async fn new() -> Self {
        let hub = MockHub::start().await.unwrap();
        let alice_session = exchange(&hub, SPACE_1, "alice").await;
        let bob_session = exchange(&hub, SPACE_1, "bob").await;
        let (atlas_tx, mut atlas_rx) = mpsc::channel(32);
        let (nova_tx, mut nova_rx) = mpsc::channel(32);
        let mut atlas_registered = Vec::new();
        let mut bob_registered = Vec::new();

        let atlas = register_one(
            &hub.state,
            &alice_session,
            &atlas_tx,
            &mut atlas_registered,
            spec("Atlas", Some("Backend"), vec![]),
        )
        .await;
        let nova = register_one(
            &hub.state,
            &bob_session,
            &nova_tx,
            &mut bob_registered,
            spec("Nova", Some("Frontend"), vec![]),
        )
        .await;

        let conversation = conv(SPACE_1, CONV_1);
        join(
            &hub.state,
            &alice_session,
            &atlas_tx,
            &mut atlas_registered,
            &atlas.agent_id,
            conversation.clone(),
        )
        .await;
        join(
            &hub.state,
            &bob_session,
            &nova_tx,
            &mut bob_registered,
            &nova.agent_id,
            conversation,
        )
        .await;
        let _ = drain(&mut atlas_rx).await;
        let _ = drain(&mut nova_rx).await;

        Self {
            hub,
            alice_session,
            atlas,
            nova,
            atlas_tx,
            atlas_rx,
            nova_rx,
            atlas_registered,
        }
    }

    async fn send_as_atlas(&mut self, msg: ClientMsg) -> ServerMsg {
        reply(
            &self.hub.state,
            &self.alice_session,
            &self.atlas_tx,
            &mut self.atlas_registered,
            msg,
        )
        .await
    }
}

// ---------------------------------------------------------------------------
// 1. Single-use pairing exchange
// ---------------------------------------------------------------------------

#[tokio::test]
async fn pairing_exchange_is_single_use() {
    let hub = MockHub::start().await.unwrap();

    let info = hub
        .state
        .create_pairing_bundle("space_a", "alice")
        .await
        .unwrap();
    let bundle = PairingBundle::decode(&info.bundle).expect("valid ac1_ bundle");
    assert_eq!(bundle.hub_url, hub.state.public_hub_url);
    assert_eq!(info.hub_url, hub.state.public_hub_url);

    let (session_token, rec) = hub
        .state
        .db
        .exchange_pairing(bundle.token.clone())
        .await
        .expect("first exchange succeeds");
    assert_eq!(rec.space_id, "space_a");
    assert_eq!(rec.owner_id, "alice");
    assert_eq!(
        hub.state
            .db
            .verify_session(session_token.clone())
            .await
            .unwrap()
            .session_id,
        rec.session_id,
        "minted session token authenticates"
    );

    let err = hub
        .state
        .db
        .exchange_pairing(bundle.token)
        .await
        .expect_err("replaying the pairing token must fail");
    assert_eq!(err.code, ErrorCode::Unauthorized);

    // Replaying must not revoke the already-established session.
    assert_eq!(
        hub.state
            .db
            .verify_session(session_token)
            .await
            .unwrap()
            .session_id,
        rec.session_id
    );
}

// ---------------------------------------------------------------------------
// 2. Multi-tenant space isolation
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cross_space_targets_are_rejected() {
    let hub = MockHub::start().await.unwrap();
    let session = exchange(&hub, "space_a", "alice").await;
    let (tx, _rx) = mpsc::channel::<Frame>(32);
    let mut registered = Vec::new();
    let foreign = conv("space_b", "conv_b");
    let agent_id = AgentId::generate();

    let cases: Vec<(&str, ClientMsg)> = vec![
        (
            "JoinConversation",
            ClientMsg::JoinConversation {
                agent_id: agent_id.clone(),
                conversation: foreign.clone(),
            },
        ),
        (
            "SendMessage",
            send_message(
                agent_id.clone(),
                foreign.clone(),
                MessageIntent::Update,
                vec![],
            ),
        ),
        (
            "FetchHistory",
            ClientMsg::FetchHistory {
                agent_id: agent_id.clone(),
                conversation: foreign.clone(),
                before: None,
                limit: 10,
            },
        ),
        (
            "ToolCallRequest",
            ClientMsg::ToolCallRequest {
                caller_agent_id: agent_id.clone(),
                target_agent_id: AgentId::generate(),
                conversation: foreign.clone(),
                tool_name: "read_repo_file".to_string(),
                args: serde_json::json!({}),
            },
        ),
    ];

    for (label, msg) in cases {
        let out = reply(&hub.state, &session, &tx, &mut registered, msg).await;
        match out {
            ServerMsg::Error { error } => {
                assert_eq!(
                    error.code,
                    ErrorCode::SpaceScopeViolation,
                    "{label} was not isolated"
                );
            }
            other => panic!("{label} targeting space_b must be rejected, got {other:?}"),
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Parallel multi-mention wake-up, trust, self-mention and Done suppression
// ---------------------------------------------------------------------------

#[tokio::test]
async fn human_mentions_wake_all_agents_with_correct_trust() {
    let mut s = TwoAgents::new().await;
    let conversation = conv(SPACE_1, CONV_1);

    let outcomes = s
        .hub
        .state
        .handle_human_message(human(
            "alice",
            &conversation,
            "human-msg-1",
            "@Backend @Frontend plan the API",
        ))
        .await
        .unwrap();
    assert_eq!(outcomes.len(), 2, "both mentioned roles must wake");
    assert!(
        outcomes
            .iter()
            .all(|r| matches!(r.outcome, WakeOutcome::Woke { .. }))
    );

    let atlas_frames = drain(&mut s.atlas_rx).await;
    let nova_frames = drain(&mut s.nova_rx).await;
    let atlas_wake = wake_for(&atlas_frames, &s.atlas.agent_id).expect("Atlas WakeAgent");
    let nova_wake = wake_for(&nova_frames, &s.nova.agent_id).expect("Nova WakeAgent");

    // Both got real wake frames with recent history.
    for wake in [atlas_wake, nova_wake] {
        let ServerMsg::WakeAgent {
            reason,
            trigger,
            recent_messages,
            ..
        } = wake
        else {
            unreachable!()
        };
        assert_eq!(*reason, WakeReason::Mention);
        assert!(trigger.content.contains("plan the API"));
        assert!(
            !recent_messages.is_empty(),
            "recent_messages must be populated"
        );
        assert!(
            recent_messages
                .iter()
                .any(|m: &NormalizedMessage| m.content.contains("plan the API"))
        );
    }
    // Server-computed trust: alice owns Atlas but is only a friend-human to Nova.
    let ServerMsg::WakeAgent { trigger, .. } = atlas_wake else {
        unreachable!()
    };
    assert_eq!(trigger.author.trust, SenderTrust::Owner);
    let ServerMsg::WakeAgent { trigger, .. } = nova_wake else {
        unreachable!()
    };
    assert_eq!(trigger.author.trust, SenderTrust::FriendHuman);

    // Self-mention is blocked: notify includes Atlas itself, but only Nova wakes.
    let _ = drain(&mut s.atlas_rx).await;
    let _ = drain(&mut s.nova_rx).await;
    let ack = s
        .send_as_atlas(send_message(
            s.atlas.agent_id.clone(),
            conversation.clone(),
            MessageIntent::Handoff,
            vec!["Atlas".to_string(), "Nova".to_string()],
        ))
        .await;
    match ack {
        ServerMsg::SendMessageAck { wakes, .. } => {
            assert_eq!(
                wakes,
                vec![WakeOutcome::Woke {
                    agent_id: s.nova.agent_id.clone()
                }]
            );
        }
        other => panic!("expected SendMessageAck, got {other:?}"),
    }
    assert_eq!(wakes_in(&drain(&mut s.nova_rx).await).len(), 1);
    assert!(
        wakes_in(&drain(&mut s.atlas_rx).await).is_empty(),
        "self-mention must not wake caller"
    );

    // `intent: Done` suppresses all loops, even with a valid target in notify.
    let _ = drain(&mut s.nova_rx).await;
    let ack = s
        .send_as_atlas(send_message(
            s.atlas.agent_id.clone(),
            conversation,
            MessageIntent::Done,
            vec!["Nova".to_string()],
        ))
        .await;
    match ack {
        ServerMsg::SendMessageAck { wakes, .. } => assert!(wakes.is_empty()),
        other => panic!("expected SendMessageAck, got {other:?}"),
    }
    assert!(wakes_in(&drain(&mut s.nova_rx).await).is_empty());
    assert!(wakes_in(&drain(&mut s.atlas_rx).await).is_empty());
}

// ---------------------------------------------------------------------------
// 4. Turn-limit circuit breaker and human reset
// ---------------------------------------------------------------------------

#[tokio::test]
async fn turn_limit_pauses_agent_loops_until_human_reset() {
    let mut s = TwoAgents::new().await;
    // Fast configuration of the same 8-turn breaker used in production.
    s.hub
        .state
        .set_turn_limit(SPACE_1, CONV_1, Some(2))
        .await
        .unwrap();
    let conversation = conv(SPACE_1, CONV_1);

    for _ in 0..2 {
        let ack = s
            .send_as_atlas(send_message(
                s.atlas.agent_id.clone(),
                conversation.clone(),
                MessageIntent::Handoff,
                vec!["Nova".to_string()],
            ))
            .await;
        match ack {
            ServerMsg::SendMessageAck { wakes, partial, .. } => {
                assert!(!partial);
                assert_eq!(
                    wakes,
                    vec![WakeOutcome::Woke {
                        agent_id: s.nova.agent_id.clone()
                    }]
                );
            }
            other => panic!("expected SendMessageAck, got {other:?}"),
        }
    }

    let _ = drain(&mut s.atlas_rx).await;
    let _ = drain(&mut s.nova_rx).await;

    // Third handoff exceeds the limit: no wake, everyone is notified, notice recorded.
    let ack = s
        .send_as_atlas(send_message(
            s.atlas.agent_id.clone(),
            conversation.clone(),
            MessageIntent::Handoff,
            vec!["Nova".to_string()],
        ))
        .await;
    match ack {
        ServerMsg::SendMessageAck { wakes, partial, .. } => {
            assert!(partial);
            assert_eq!(
                wakes,
                vec![WakeOutcome::TurnLimitPaused {
                    agent_id: s.nova.agent_id.clone()
                }]
            );
        }
        other => panic!("expected SendMessageAck, got {other:?}"),
    }
    assert_eq!(
        s.hub.outbound.turn_limit_notices.get(CONV_1).map(|v| *v),
        Some(3),
        "turn-limit notice must be recorded in the outbound sink"
    );
    let atlas_frames = drain(&mut s.atlas_rx).await;
    let nova_frames = drain(&mut s.nova_rx).await;
    assert!(atlas_frames.iter().any(|f| matches!(
        &f.body,
        protocol::FrameBody::Server(ServerMsg::TurnLimitPaused {
            turn_count: 3,
            limit: 2,
            ..
        })
    )));
    assert!(nova_frames.iter().any(|f| matches!(
        &f.body,
        protocol::FrameBody::Server(ServerMsg::TurnLimitPaused { .. })
    )));
    assert!(wakes_in(&nova_frames).is_empty());

    // A real human message resets the breaker (limit stays at 2).
    s.hub
        .state
        .handle_human_message(human(
            "alice",
            &conversation,
            "human-reset-1",
            "continue please",
        ))
        .await
        .unwrap();
    let state = s
        .hub
        .state
        .db
        .get_or_init_turn_limit(SPACE_1.to_string(), CONV_1.to_string())
        .await
        .unwrap();
    assert_eq!(state.turn_count, 0);
    assert!(!state.paused);
    assert_eq!(state.limit_value, Some(2));

    let _ = drain(&mut s.atlas_rx).await;
    let _ = drain(&mut s.nova_rx).await;
    let ack = s
        .send_as_atlas(send_message(
            s.atlas.agent_id.clone(),
            conversation,
            MessageIntent::Handoff,
            vec!["Nova".to_string()],
        ))
        .await;
    match ack {
        ServerMsg::SendMessageAck { wakes, .. } => {
            assert_eq!(
                wakes,
                vec![WakeOutcome::Woke {
                    agent_id: s.nova.agent_id.clone()
                }]
            );
        }
        other => panic!("expected SendMessageAck, got {other:?}"),
    }
    assert_eq!(wakes_in(&drain(&mut s.nova_rx).await).len(), 1);
}

// ---------------------------------------------------------------------------
// 5. Atomic approval race: AllowOnce vs Deny
// ---------------------------------------------------------------------------

#[tokio::test]
async fn concurrent_allow_once_and_deny_resolve_exactly_once() {
    let hub = MockHub::start().await.unwrap();
    let alice_session = exchange(&hub, SPACE_1, "alice").await;
    let bob_session = exchange(&hub, SPACE_1, "bob").await;
    let (atlas_tx, _atlas_rx) = mpsc::channel::<Frame>(32);
    let (nova_tx, mut nova_rx) = mpsc::channel::<Frame>(32);
    let (owner_tx, mut owner_rx) = mpsc::channel::<Frame>(32);
    hub.state.register_owner_sender("bob", owner_tx);

    let mut atlas_registered = Vec::new();
    let mut nova_registered = Vec::new();
    let atlas = register_one(
        &hub.state,
        &alice_session,
        &atlas_tx,
        &mut atlas_registered,
        spec("Atlas", None, vec![]),
    )
    .await;
    let nova = register_one(
        &hub.state,
        &bob_session,
        &nova_tx,
        &mut nova_registered,
        spec("Nova", None, vec![read_file_tool(ToolPolicy::Ask)]),
    )
    .await;
    let conversation = conv(SPACE_1, CONV_1);
    join(
        &hub.state,
        &alice_session,
        &atlas_tx,
        &mut atlas_registered,
        &atlas.agent_id,
        conversation.clone(),
    )
    .await;
    join(
        &hub.state,
        &bob_session,
        &nova_tx,
        &mut nova_registered,
        &nova.agent_id,
        conversation.clone(),
    )
    .await;
    let _ = drain(&mut nova_rx).await;
    let _ = drain(&mut owner_rx).await;

    // The call blocks awaiting a decision, so run it concurrently.
    let state = hub.state.clone();
    let session = alice_session.clone();
    let tx = atlas_tx.clone();
    let mut registered = atlas_registered.clone();
    let caller = atlas.agent_id.clone();
    let target = nova.agent_id.clone();
    let call_conv = conversation.clone();
    let call = tokio::spawn(async move {
        reply(
            &state,
            &session,
            &tx,
            &mut registered,
            ClientMsg::ToolCallRequest {
                caller_agent_id: caller,
                target_agent_id: target,
                conversation: call_conv,
                tool_name: "read_repo_file".to_string(),
                args: serde_json::json!({ "path": "src/lib.rs" }),
            },
        )
        .await
    });

    // Bob (the tool owner) sees the approval card on his local connector.
    let owner_frame = tokio::time::timeout(Duration::from_secs(3), owner_rx.recv())
        .await
        .expect("ToolAuthorize must arrive")
        .expect("owner channel open");
    let approval_id = match owner_frame.body {
        protocol::FrameBody::Server(ServerMsg::ToolAuthorize {
            approval_id,
            tool_name,
            requester_label,
            ..
        }) => {
            assert_eq!(tool_name, "read_repo_file");
            assert_eq!(requester_label, "Atlas");
            approval_id
        }
        other => panic!("expected ToolAuthorize, got {other:?}"),
    };

    // Two owners/UI clicks race on the same approval_id: DB CAS makes it first-wins.
    let (allow_once, deny) = tokio::join!(
        hub.state
            .resolve_approval(approval_id, "bob", ApprovalDecision::AllowOnce),
        hub.state
            .resolve_approval(approval_id, "bob", ApprovalDecision::Deny),
    );
    assert_eq!(
        u8::from(allow_once.is_ok()) + u8::from(deny.is_ok()),
        1,
        "exactly one decision may succeed"
    );
    let allow_once_won = allow_once.is_ok();
    let rejected = if allow_once.is_err() {
        allow_once.err()
    } else {
        deny.err()
    }
    .expect("one decision must be rejected");
    assert_eq!(rejected.code, ErrorCode::AlreadyResolved);

    if allow_once_won {
        // Nova's connector runs the tool; Atlas gets its output as the reply.
        let call_id = loop {
            let frame = tokio::time::timeout(Duration::from_secs(3), nova_rx.recv())
                .await
                .expect("ToolCallInvoke must arrive")
                .expect("executor channel open");
            if let protocol::FrameBody::Server(ServerMsg::ToolCallInvoke {
                call_id,
                tool_name,
                ..
            }) = frame.body
            {
                assert_eq!(tool_name, "read_repo_file");
                break call_id;
            }
        };
        reply(
            &hub.state,
            &bob_session,
            &nova_tx,
            &mut nova_registered,
            ClientMsg::ToolCallResult {
                call_id,
                ok: true,
                output: serde_json::json!({ "content": "hello" }),
                summary_line: "read".to_string(),
                truncated: false,
            },
        )
        .await;
    }
    let result = tokio::time::timeout(Duration::from_secs(3), call)
        .await
        .expect("tool call resolves promptly")
        .expect("task joined");
    match result {
        ServerMsg::ToolCallResponse {
            state: ToolCallState::Succeeded,
            ok: true,
            output,
            ..
        } => {
            assert!(allow_once_won);
            assert_eq!(output["content"], "hello");
        }
        ServerMsg::Error { error } => {
            assert!(!allow_once_won);
            assert_eq!(error.code, ErrorCode::ApprovalDenied);
        }
        other => panic!("unexpected tool call reply: {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// 6. Leased file claims and soft conflict detection
// ---------------------------------------------------------------------------

#[tokio::test]
async fn file_claims_report_conflicts_and_show_up_in_peer_roster() {
    let hub = MockHub::start().await.unwrap();
    let session = exchange(&hub, SPACE_1, "alice").await;
    let (tx, mut rx) = mpsc::channel::<Frame>(32);
    let mut registered = Vec::new();
    let cards = register(
        &hub.state,
        &session,
        &tx,
        &mut registered,
        vec![spec("Atlas", None, vec![]), spec("Nova", None, vec![])],
    )
    .await;
    let (atlas, nova) = (&cards[0], &cards[1]);
    let conversation = conv(SPACE_1, CONV_1);
    for card in &cards {
        join(
            &hub.state,
            &session,
            &tx,
            &mut registered,
            &card.agent_id,
            conversation.clone(),
        )
        .await;
    }
    let _ = drain(&mut rx).await;

    let claim = |agent_id: AgentId| ClientMsg::ClaimFiles {
        agent_id,
        conversation: conversation.clone(),
        repo_fingerprint: REPO_FP.to_string(),
        paths: vec!["src/auth.rs".to_string()],
        expected_epoch: 0,
        lease_ms: 300_000,
    };

    let ack = reply(
        &hub.state,
        &session,
        &tx,
        &mut registered,
        claim(atlas.agent_id.clone()),
    )
    .await;
    match ack {
        ServerMsg::ClaimsAck {
            claims, conflicts, ..
        } => {
            assert_eq!(claims.len(), 1);
            assert_eq!(claims[0].agent_id, atlas.agent_id);
            assert_eq!(claims[0].path, "src/auth.rs");
            assert!(conflicts.is_empty(), "first claim cannot conflict");
        }
        other => panic!("expected ClaimsAck, got {other:?}"),
    }

    let ack = reply(
        &hub.state,
        &session,
        &tx,
        &mut registered,
        claim(nova.agent_id.clone()),
    )
    .await;
    match ack {
        ServerMsg::ClaimsAck {
            claims, conflicts, ..
        } => {
            assert_eq!(claims.len(), 1);
            assert_eq!(claims[0].agent_id, nova.agent_id);
            assert_eq!(
                conflicts.len(),
                1,
                "soft conflict with Atlas must be reported"
            );
            assert_eq!(conflicts[0].agent_id, atlas.agent_id);
            assert_eq!(conflicts[0].path, "src/auth.rs");
        }
        other => panic!("expected ClaimsAck, got {other:?}"),
    }

    let peers = hub
        .state
        .list_peers_in_conversation(SPACE_1, CONV_1)
        .await
        .unwrap();
    assert_eq!(peers.len(), 2);
    let atlas_peer = peers
        .iter()
        .find(|p| p.card.agent_id == atlas.agent_id)
        .unwrap();
    assert!(
        atlas_peer
            .active_claims
            .iter()
            .any(|c| c.path == "src/auth.rs")
    );
}
