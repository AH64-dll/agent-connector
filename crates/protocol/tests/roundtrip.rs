//! Unit and serialization round-trip tests for the `protocol` crate.
//!
//! Every `ClientMsg` and `ServerMsg` variant is serialized into a `Frame`,
//! converted to JSON with `serde_json::to_string`, parsed back with
//! `serde_json::from_str`, and compared for exact equality.

use std::collections::HashMap;

use chrono::{TimeZone, Utc};
use serde_json::json;
use uuid::Uuid;

use protocol::{
    AgentId, ApprovalDecision, ApprovalId, AttachmentRef, ClientMsg, ConversationKind,
    ConversationRef, Cursor, ErrorCode, EventId, FetchHint, FileClaim, Frame, FrameBody,
    IdentityCard, LocalAgentSpec, MessageIntent, MsgRef, NormalizedAuthor, NormalizedMessage,
    PROTOCOL_VERSION, PairingBundle, PeerView, PrincipalRef, ProtoError, RoleSource, SenderTrust,
    ServerMsg, ToolCallId, ToolCallState, ToolDescriptor, ToolPolicy, TransportId, WakeOutcome,
    WakeReason,
};
use protocol::{MockTransport, Transport, TransportError};
use protocol::{strip_untrusted_control_chars, validate_display_name};

// ---------------------------------------------------------------------------
// Shared fixtures
// ---------------------------------------------------------------------------

fn aid(name: &str) -> AgentId {
    AgentId(format!("agt_{name}"))
}

fn conversation() -> ConversationRef {
    ConversationRef {
        transport: TransportId::Cloudflare,
        space_id: "space-1".to_string(),
        id: "conv-1".to_string(),
        kind: ConversationKind::Thread,
        parent_id: Some("root-1".to_string()),
    }
}

fn event(lamport: u64) -> EventId {
    EventId::new(lamport, "node-a")
}

fn tool_descriptor() -> ToolDescriptor {
    ToolDescriptor {
        name: "search".to_string(),
        description: "Search the web".to_string(),
        input_schema: json!({
            "type": "object",
            "properties": { "q": { "type": "string" } },
        }),
        policy: ToolPolicy::Ask,
        side_effect: false,
        max_output_bytes: 1024,
    }
}

fn identity_card() -> IdentityCard {
    IdentityCard {
        agent_id: aid("atlas"),
        display_name: "Atlas".to_string(),
        avatar_url: Some("https://example.com/avatar.png".to_string()),
        owner: PrincipalRef {
            transport: TransportId::Discord,
            id: "owner-1".to_string(),
        },
        role: Some("researcher".to_string()),
        role_source: RoleSource::AdminAssigned,
        locked_by_admin: true,
        role_version: 3,
        shared_tools: vec![tool_descriptor()],
        repo_fingerprint: Some("fp-abc".to_string()),
        git_branch: Some("main".to_string()),
        paused: false,
    }
}

fn local_agent_spec() -> LocalAgentSpec {
    LocalAgentSpec {
        existing_agent_id: Some(aid("atlas")),
        display_name: "Atlas".to_string(),
        avatar_url: Some("https://example.com/avatar.png".to_string()),
        preset_role: Some("researcher".to_string()),
        shared_tools: vec![tool_descriptor()],
        repo_fingerprint: Some("fp-abc".to_string()),
        git_branch: Some("main".to_string()),
    }
}

fn file_claim() -> FileClaim {
    FileClaim {
        claim_id: Uuid::from_u128(0x1234),
        agent_id: aid("atlas"),
        repo_fingerprint: "fp-abc".to_string(),
        path: "src/lib.rs".to_string(),
        lease_expires_in_ms: 300_000,
    }
}

fn peer_view() -> PeerView {
    PeerView {
        card: identity_card(),
        online: true,
        active_claims: vec![file_claim()],
    }
}

fn msg_ref() -> MsgRef {
    MsgRef {
        conversation: conversation(),
        opaque_id: "msg-1".to_string(),
        event_id: event(10),
    }
}

fn normalized_message() -> NormalizedMessage {
    NormalizedMessage {
        opaque_id: "msg-1".to_string(),
        event_id: event(10),
        conversation: conversation(),
        author: NormalizedAuthor {
            name: "Atlas".to_string(),
            trust: SenderTrust::FriendAgent,
            agent_id: Some(aid("atlas")),
            role: Some("researcher".to_string()),
            owner_label: Some("Owner".to_string()),
        },
        content: "Hello from Atlas 🚀".to_string(),
        reply_to_opaque_id: Some("msg-0".to_string()),
        attachments: vec![AttachmentRef {
            id: "att-1".to_string(),
            original_name: "notes.txt".to_string(),
            mime_type: "text/plain".to_string(),
            size_bytes: 12,
            fetch: FetchHint::HubProxyPath("/proxy/att-1".to_string()),
        }],
        timestamp: Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
    }
}

fn cursors() -> HashMap<String, Cursor> {
    let mut cursors = HashMap::new();
    cursors.insert("atlas".to_string(), Some(event(5)));
    cursors.insert("nova".to_string(), None);
    cursors
}

/// Serialize a `Frame` to JSON, parse it back, and require exact equality.
fn assert_frame_roundtrip(body: FrameBody, label: &str, direction: &str) {
    let frame = Frame::new(123, body);
    let json =
        serde_json::to_string(&frame).unwrap_or_else(|e| panic!("{label}: serialize failed: {e}"));
    let expected_tag = format!("\"direction\":\"{direction}\"");
    assert!(
        json.contains(expected_tag.as_str()),
        "{label}: wrong direction tag in {json}"
    );
    let decoded: Frame = serde_json::from_str(&json)
        .unwrap_or_else(|e| panic!("{label}: deserialize failed: {e}: {json}"));
    assert_eq!(decoded, frame, "{label}: round-trip mismatch");
    assert_eq!(
        decoded.schema_version, PROTOCOL_VERSION,
        "{label}: wrong schema version"
    );
}

// ---------------------------------------------------------------------------
// 1. JSON round-trip for every ClientMsg variant (wrapped in a Frame)
// ---------------------------------------------------------------------------

#[test]
fn every_client_msg_variant_roundtrips_in_frame() {
    let call_id = ToolCallId::generate();
    let approval_id = ApprovalId::generate();

    let bodies: Vec<(&str, FrameBody)> = vec![
        (
            "handshake",
            FrameBody::Client(ClientMsg::Handshake {
                min_version: 1,
                max_version: 2,
                client_name: "connector".to_string(),
            }),
        ),
        (
            "register_agents",
            FrameBody::Client(ClientMsg::RegisterAgents {
                agents: vec![local_agent_spec()],
                cursors: cursors(),
            }),
        ),
        (
            "recover",
            FrameBody::Client(ClientMsg::Recover {
                session_token: "session-token".to_string(),
                cursors: cursors(),
                outstanding_call_ids: vec![call_id],
            }),
        ),
        (
            "join_conversation",
            FrameBody::Client(ClientMsg::JoinConversation {
                agent_id: aid("atlas"),
                conversation: conversation(),
            }),
        ),
        (
            "leave_conversation",
            FrameBody::Client(ClientMsg::LeaveConversation {
                agent_id: aid("atlas"),
                conversation: conversation(),
            }),
        ),
        (
            "send_message",
            FrameBody::Client(ClientMsg::SendMessage {
                agent_id: aid("atlas"),
                conversation: conversation(),
                message: "Hello 🚀".to_string(),
                intent: MessageIntent::Question,
                notify: vec!["nova".to_string()],
                reply_to_opaque_id: Some("msg-0".to_string()),
            }),
        ),
        (
            "report_status",
            FrameBody::Client(ClientMsg::ReportStatus {
                agent_id: aid("atlas"),
                conversation: conversation(),
                round_id: Some(Uuid::from_u128(0x55)),
                summary: "working on it".to_string(),
            }),
        ),
        (
            "fetch_history",
            FrameBody::Client(ClientMsg::FetchHistory {
                agent_id: aid("atlas"),
                conversation: conversation(),
                before: Some(event(9)),
                limit: 37,
            }),
        ),
        (
            "update_role",
            FrameBody::Client(ClientMsg::UpdateRole {
                agent_id: aid("atlas"),
                role: Some("lead".to_string()),
                expected_role_version: 3,
            }),
        ),
        (
            "tool_call_request",
            FrameBody::Client(ClientMsg::ToolCallRequest {
                caller_agent_id: aid("nova"),
                target_agent_id: aid("atlas"),
                conversation: conversation(),
                tool_name: "search".to_string(),
                args: json!({ "q": "rust" }),
            }),
        ),
        (
            "tool_call_cancel",
            FrameBody::Client(ClientMsg::ToolCallCancel {
                call_id,
                reason: "user cancelled".to_string(),
            }),
        ),
        (
            "tool_call_result",
            FrameBody::Client(ClientMsg::ToolCallResult {
                call_id,
                ok: true,
                output: json!({ "answer": 42 }),
                summary_line: "done".to_string(),
                truncated: false,
            }),
        ),
        (
            "approval_decision",
            FrameBody::Client(ClientMsg::ApprovalDecision {
                approval_id,
                decision: ApprovalDecision::AllowOnce,
            }),
        ),
        (
            "claim_files",
            FrameBody::Client(ClientMsg::ClaimFiles {
                agent_id: aid("atlas"),
                conversation: conversation(),
                repo_fingerprint: "fp-abc".to_string(),
                paths: vec!["src/lib.rs".to_string()],
                expected_epoch: 4,
                lease_ms: 300_000,
            }),
        ),
        (
            "release_files",
            FrameBody::Client(ClientMsg::ReleaseFiles {
                agent_id: aid("atlas"),
                claim_ids: vec![Uuid::from_u128(0x1234)],
            }),
        ),
        (
            "cursor_commit",
            FrameBody::Client(ClientMsg::CursorCommit {
                agent_id: aid("atlas"),
                conversation: conversation(),
                event_id: event(12),
            }),
        ),
        (
            "heartbeat",
            FrameBody::Client(ClientMsg::Heartbeat { last_recv_seq: 99 }),
        ),
    ];

    for (label, body) in bodies {
        assert_frame_roundtrip(body, label, "client");
    }
}

// ---------------------------------------------------------------------------
// 2. JSON round-trip for every ServerMsg variant (wrapped in a Frame)
// ---------------------------------------------------------------------------

#[test]
fn every_server_msg_variant_roundtrips_in_frame() {
    let call_id = ToolCallId::generate();
    let approval_id = ApprovalId::generate();

    let bodies: Vec<(&str, FrameBody)> = vec![
        (
            "handshake_ack",
            FrameBody::Server(ServerMsg::HandshakeAck {
                negotiated_version: 1,
                node_id: "node-a".to_string(),
                max_frame_bytes: 65_536,
                max_message_bytes: 1_048_576,
                features: vec!["set_paused".to_string()],
            }),
        ),
        (
            "registered",
            FrameBody::Server(ServerMsg::Registered {
                session_token: "session-token".to_string(),
                agents: vec![identity_card()],
            }),
        ),
        (
            "recovered",
            FrameBody::Server(ServerMsg::Recovered {
                session_token: "session-token".to_string(),
                replay_complete: true,
            }),
        ),
        (
            "send_message_ack",
            FrameBody::Server(ServerMsg::SendMessageAck {
                msg_ref: msg_ref(),
                wakes: vec![
                    WakeOutcome::Woke {
                        agent_id: aid("nova"),
                    },
                    WakeOutcome::Queued {
                        agent_id: aid("atlas"),
                        pending_count: 2,
                    },
                    WakeOutcome::Offline {
                        agent_id: aid("nova"),
                    },
                    WakeOutcome::TurnLimitPaused {
                        agent_id: aid("atlas"),
                    },
                    WakeOutcome::Denied {
                        agent_id: aid("atlas"),
                        reason: "policy".to_string(),
                    },
                ],
                partial: false,
            }),
        ),
        (
            "wake_agent",
            FrameBody::Server(ServerMsg::WakeAgent {
                agent_id: aid("atlas"),
                event_id: event(20),
                conversation: conversation(),
                reason: WakeReason::StatusRound {
                    round_id: Uuid::from_u128(0x77),
                },
                trigger: Box::new(normalized_message()),
                recent_messages: vec![normalized_message()],
                turn_count: 1,
                pending_count: 2,
            }),
        ),
        (
            "history_response",
            FrameBody::Server(ServerMsg::HistoryResponse {
                conversation: conversation(),
                messages: vec![normalized_message()],
                has_more: true,
            }),
        ),
        (
            "peers_updated",
            FrameBody::Server(ServerMsg::PeersUpdated {
                conversation: conversation(),
                epoch: 7,
                peers: vec![peer_view()],
                conversation_name: Some("#general".to_string()),
            }),
        ),
        (
            "role_updated",
            FrameBody::Server(ServerMsg::RoleUpdated {
                card: identity_card(),
            }),
        ),
        (
            "claims_ack",
            FrameBody::Server(ServerMsg::ClaimsAck {
                epoch: 7,
                claims: vec![file_claim()],
                conflicts: vec![file_claim()],
            }),
        ),
        (
            "tool_authorize",
            FrameBody::Server(ServerMsg::ToolAuthorize {
                approval_id,
                call_id,
                target_agent_id: aid("atlas"),
                requester_label: "Atlas".to_string(),
                conversation: conversation(),
                tool_name: "search".to_string(),
                args: json!({ "q": "rust" }),
                args_hash: "deadbeef".to_string(),
                expires_in_ms: 60_000,
            }),
        ),
        (
            "approval_resolved",
            FrameBody::Server(ServerMsg::ApprovalResolved {
                approval_id,
                decision: ApprovalDecision::Deny,
            }),
        ),
        (
            "tool_call_invoke",
            FrameBody::Server(ServerMsg::ToolCallInvoke {
                call_id,
                target_agent_id: aid("atlas"),
                caller_agent_id: aid("nova"),
                tool_name: "search".to_string(),
                args: json!({ "q": "rust" }),
            }),
        ),
        (
            "tool_call_response",
            FrameBody::Server(ServerMsg::ToolCallResponse {
                call_id,
                state: ToolCallState::Executing,
                ok: false,
                output: json!({ "error": "boom" }),
                summary_line: "failed".to_string(),
                truncated: true,
            }),
        ),
        (
            "turn_limit_paused",
            FrameBody::Server(ServerMsg::TurnLimitPaused {
                conversation: conversation(),
                turn_count: 8,
                limit: 8,
            }),
        ),
        (
            "heartbeat_ack",
            FrameBody::Server(ServerMsg::HeartbeatAck { last_recv_seq: 99 }),
        ),
        (
            "error",
            FrameBody::Server(ServerMsg::Error {
                error: ProtoError::new(ErrorCode::InternalError, "oops", false),
            }),
        ),
    ];

    for (label, body) in bodies {
        assert_frame_roundtrip(body, label, "server");
    }
}

#[test]
fn optional_and_defaulted_fields_deserialize() {
    let from_client = json!({
        "schema_version": 1,
        "seq_num": 9,
        "request_id": Uuid::new_v4().to_string(),
        "idempotency_key": Uuid::new_v4().to_string(),
        "body": {
            "direction": "client",
            "payload": {
                "type": "send_message",
                "agent_id": "agt_atlas",
                "conversation": {
                    "transport": "cloudflare",
                    "space_id": "space-1",
                    "id": "conv-1",
                    "kind": "thread"
                },
                "message": "hi",
                "intent": "update"
            }
        }
    });
    let frame: Frame = serde_json::from_value(from_client).expect("send_message with defaults");
    match frame.body {
        FrameBody::Client(ClientMsg::SendMessage {
            notify,
            reply_to_opaque_id,
            ..
        }) => {
            assert!(notify.is_empty());
            assert!(reply_to_opaque_id.is_none());
        }
        other => panic!("unexpected frame body: {other:?}"),
    }

    let from_server = json!({
        "schema_version": 1,
        "seq_num": 10,
        "request_id": Uuid::new_v4().to_string(),
        "idempotency_key": Uuid::new_v4().to_string(),
        "body": {
            "direction": "server",
            "payload": {
                "type": "error",
                "error": {
                    "code": "unauthorized",
                    "message": "not allowed",
                    "retryable": false
                }
            }
        }
    });
    let frame: Frame = serde_json::from_value(from_server).expect("error with defaults");
    match frame.body {
        FrameBody::Server(ServerMsg::Error { error }) => {
            assert_eq!(error.code, ErrorCode::Unauthorized);
            assert_eq!(error.retry_after_ms, None);
            assert_eq!(error.details, serde_json::Value::Null);
        }
        other => panic!("unexpected frame body: {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// 3. Frame::new / Frame::reply version and request_id correlation
// ---------------------------------------------------------------------------

#[test]
fn frame_new_sets_protocol_version_and_fresh_ids() {
    let body = FrameBody::Client(ClientMsg::Heartbeat { last_recv_seq: 1 });
    let frame = Frame::new(7, body);

    assert_eq!(frame.schema_version, PROTOCOL_VERSION);
    assert_eq!(frame.seq_num, 7);
    assert_ne!(frame.request_id, Uuid::nil());
    assert_ne!(frame.idempotency_key, Uuid::nil());
    assert_ne!(frame.request_id, frame.idempotency_key);
}

#[test]
fn frame_reply_preserves_request_id_and_version() {
    let body = FrameBody::Server(ServerMsg::HeartbeatAck { last_recv_seq: 1 });
    let request_id = Uuid::new_v4();
    let original = Frame::new(
        10,
        FrameBody::Client(ClientMsg::Heartbeat { last_recv_seq: 1 }),
    );

    let reply = Frame::reply(11, request_id, body.clone());
    assert_eq!(reply.schema_version, PROTOCOL_VERSION);
    assert_eq!(reply.seq_num, 11);
    assert_eq!(reply.request_id, request_id);
    assert_ne!(reply.request_id, original.request_id);

    // A second reply to the same request keeps the correlation id but gets a
    // distinct idempotency key.
    let second_reply = Frame::reply(12, request_id, body);
    assert_eq!(second_reply.request_id, reply.request_id);
    assert_ne!(second_reply.idempotency_key, reply.idempotency_key);
}

// ---------------------------------------------------------------------------
// 4. EventId strict lexicographical ordering (lamport primary, origin tie-break)
// ---------------------------------------------------------------------------

#[test]
fn event_id_ordering_is_lamport_primary_then_origin() {
    // Origin breaks ties when lamport values are equal.
    assert!(EventId::new(1, "alpha") < EventId::new(1, "beta"));
    assert!(EventId::new(2, "beta") > EventId::new(2, "alpha"));
    assert_eq!(EventId::new(2, "alpha"), EventId::new(2, "alpha"));

    // Lamport dominates the origin completely.
    assert!(EventId::new(1, "zzzz") < EventId::new(2, "aaaa"));
    assert!(EventId::new(9, "aaaa") > EventId::new(8, "zzzz"));
    assert!(EventId::new(0, "z") < EventId::new(u64::MAX, "a"));

    // Derived Ord is consistent with PartialOrd, so BTreeSet/ sort behave lexicographically.
    let mut ids = vec![
        EventId::new(2, "beta"),
        EventId::new(1, "zeta"),
        EventId::new(2, "alpha"),
        EventId::new(1, "alpha"),
    ];
    ids.sort();
    assert_eq!(
        ids,
        vec![
            EventId::new(1, "alpha"),
            EventId::new(1, "zeta"),
            EventId::new(2, "alpha"),
            EventId::new(2, "beta"),
        ]
    );
}

// ---------------------------------------------------------------------------
// 5. PairingBundle encode / decode
// ---------------------------------------------------------------------------

#[test]
fn pairing_bundle_encode_decode_roundtrip() {
    let bundle = PairingBundle::new("wss://hub.example.com/ws", "single-use-token");
    assert_eq!(bundle.version, PROTOCOL_VERSION);

    let encoded = bundle.encode().expect("encode pairing bundle");
    assert!(encoded.starts_with(PairingBundle::PREFIX));

    let decoded = PairingBundle::decode(&encoded).expect("decode pairing bundle");
    assert_eq!(decoded, bundle);
    assert_eq!(decoded.version, PROTOCOL_VERSION);
    assert_eq!(decoded.hub_url, "wss://hub.example.com/ws");
    assert_eq!(decoded.token, "single-use-token");
}

#[test]
fn pairing_bundle_decode_trims_whitespace() {
    let bundle = PairingBundle::new("wss://hub.example.com/ws", "token");
    let encoded = bundle.encode().expect("encode");
    let padded = format!(" \t{encoded}\r\n ");

    assert_eq!(
        PairingBundle::decode(&padded).expect("trimmed decode"),
        bundle
    );
}

#[test]
fn pairing_bundle_decode_rejects_missing_prefix() {
    let encoded = PairingBundle::new("wss://hub.example.com/ws", "token")
        .encode()
        .expect("encode");
    let without_prefix = &encoded[PairingBundle::PREFIX.len()..];

    let err = PairingBundle::decode(without_prefix).expect_err("missing prefix must be rejected");
    assert!(err.contains("ac1_"), "unexpected error: {err}");
}

#[test]
fn pairing_bundle_decode_rejects_invalid_base64() {
    let input = format!("{}@@@@not-valid-base64@@@@", PairingBundle::PREFIX);
    let err = PairingBundle::decode(&input).expect_err("invalid base64 must be rejected");
    assert!(err.contains("invalid base64url"), "unexpected error: {err}");
}

#[test]
fn pairing_bundle_decode_rejects_empty_or_whitespace_fields() {
    let empty_hub = PairingBundle {
        version: PROTOCOL_VERSION,
        hub_url: String::new(),
        token: "token".to_string(),
    };
    let encoded = empty_hub.encode().expect("encode empty hub_url");
    let err = PairingBundle::decode(&encoded).expect_err("empty hub_url must be rejected");
    assert!(
        err.contains("missing hub_url or token"),
        "unexpected error: {err}"
    );

    let whitespace_hub = PairingBundle {
        version: PROTOCOL_VERSION,
        hub_url: "   ".to_string(),
        token: "token".to_string(),
    };
    let encoded = whitespace_hub.encode().expect("encode whitespace hub_url");
    assert!(PairingBundle::decode(&encoded).is_err());

    let empty_token = PairingBundle {
        version: PROTOCOL_VERSION,
        hub_url: "wss://hub.example.com/ws".to_string(),
        token: "\t\n".to_string(),
    };
    let encoded = empty_token.encode().expect("encode whitespace token");
    let err = PairingBundle::decode(&encoded).expect_err("empty token must be rejected");
    assert!(
        err.contains("missing hub_url or token"),
        "unexpected error: {err}"
    );
}

// ---------------------------------------------------------------------------
// 6. validate_display_name
// ---------------------------------------------------------------------------

#[test]
fn validate_display_name_accepts_valid_names() {
    assert_eq!(validate_display_name("Atlas").expect("Atlas"), "Atlas");
    assert_eq!(validate_display_name("Nova-2").expect("Nova-2"), "Nova-2");
    assert_eq!(
        validate_display_name("  Atlas  ").expect("trimmed Atlas"),
        "Atlas"
    );
    assert_eq!(
        validate_display_name(&"A".repeat(64)).expect("64 chars"),
        "A".repeat(64)
    );
}

#[test]
fn validate_display_name_rejects_invalid_names() {
    assert!(validate_display_name("").is_err());
    assert!(validate_display_name("   ").is_err());
    assert!(validate_display_name(&"A".repeat(65)).is_err());
    assert!(validate_display_name("Clyde").is_err());
    assert!(validate_display_name("MyDiscordBot").is_err());
    assert!(validate_display_name("DISCORD").is_err());
    assert!(validate_display_name("discord").is_err());
}

#[test]
fn validate_display_name_strips_control_and_bidi_characters() {
    let cleaned = validate_display_name("A\u{200B}t\u{202E}las\0").expect("sanitized name");
    assert_eq!(cleaned, "Atlas");

    let cleaned = validate_display_name("\u{2060}\n Nova-2 \u{FEFF}\t").expect("sanitized name");
    assert_eq!(cleaned, "Nova-2");

    // Stripping everything leaves an empty name, which must still be rejected.
    assert!(validate_display_name("\u{200B}\0\u{202E}").is_err());
}

// ---------------------------------------------------------------------------
// 7. strip_untrusted_control_chars
// ---------------------------------------------------------------------------

#[test]
fn strip_untrusted_control_chars_removes_unsafe_chars_but_preserves_text() {
    let input = "Hel\u{200B}lo\u{202E} W\0orld 🚀\n\t!";
    assert_eq!(strip_untrusted_control_chars(input), "Hello World 🚀\n\t!");
}

#[test]
fn strip_untrusted_control_chars_removes_all_bidi_and_zero_width_ranges() {
    let input = "a\u{200C}b\u{2060}c\u{FEFF}d\re";
    assert_eq!(strip_untrusted_control_chars(input), "abcde");
}

#[test]
fn strip_untrusted_control_chars_is_noop_for_clean_input() {
    let clean = "Atlas-2 🚀\nsecond line\tindent";
    assert_eq!(strip_untrusted_control_chars(clean), clean);
}

// ---------------------------------------------------------------------------
// 8. ProtoError serialization and builders
// ---------------------------------------------------------------------------

#[test]
fn proto_error_serializes_and_deserializes() {
    let error = ProtoError::new(ErrorCode::RateLimited, "slow down", true);
    let json = serde_json::to_string(&error).expect("serialize ProtoError");

    // Optional fields with default values are omitted on the wire.
    assert!(!json.contains("retry_after_ms"), "unexpected JSON: {json}");
    assert!(!json.contains("details"), "unexpected JSON: {json}");

    let decoded: ProtoError = serde_json::from_str(&json).expect("deserialize ProtoError");
    assert_eq!(decoded, error);
    assert_eq!(decoded.code, ErrorCode::RateLimited);
    assert_eq!(decoded.message, "slow down");
    assert!(decoded.retryable);

    // ErrorCode uses snake_case repr on the wire.
    assert_eq!(
        serde_json::to_string(&ErrorCode::VersionMismatch).expect("serialize code"),
        "\"version_mismatch\""
    );
}

#[test]
fn proto_error_builders_set_retry_after_and_details() {
    let base = ProtoError::new(ErrorCode::StaleCursor, "cursor is stale", true);
    let details = json!({ "expected": 4, "got": 2 });

    let built = base
        .clone()
        .with_retry_after(250)
        .with_details(details.clone());

    assert_eq!(built.retry_after_ms, Some(250));
    assert_eq!(built.details, details);
    assert_eq!(base.retry_after_ms, None);
    assert_eq!(base.details, serde_json::Value::Null);

    let json = serde_json::to_string(&built).expect("serialize built error");
    assert!(
        json.contains("\"retry_after_ms\":250"),
        "unexpected JSON: {json}"
    );
    assert!(json.contains("\"details\""), "unexpected JSON: {json}");
    let decoded: ProtoError = serde_json::from_str(&json).expect("deserialize built error");
    assert_eq!(decoded, built);
}

// ---------------------------------------------------------------------------
// 9. MockTransport::pair async bidirectional delivery
// ---------------------------------------------------------------------------

#[tokio::test]
async fn mock_transport_pair_delivers_frames_bidirectionally() {
    let (client, hub) = MockTransport::pair(8);

    assert_eq!(client.id(), TransportId::Mock);
    assert_eq!(hub.id(), TransportId::Mock);

    // client -> hub
    let to_hub = Frame::new(
        1,
        FrameBody::Client(ClientMsg::Heartbeat { last_recv_seq: 0 }),
    );
    client
        .send_frame(to_hub.clone())
        .await
        .expect("client send_frame");
    let received_on_hub = hub
        .recv_frame()
        .await
        .expect("hub recv_frame")
        .expect("a frame from the client");
    assert_eq!(received_on_hub, to_hub);

    // hub -> client
    let to_client = Frame::new(
        2,
        FrameBody::Server(ServerMsg::HeartbeatAck { last_recv_seq: 1 }),
    );
    hub.send_frame(to_client.clone())
        .await
        .expect("hub send_frame");
    let received_on_client = client
        .recv_frame()
        .await
        .expect("client recv_frame")
        .expect("a frame from the hub");
    assert_eq!(received_on_client, to_client);

    // Direct history fetch is intentionally unsupported on MockTransport.
    let result = client.fetch_history(&conversation(), None, 10).await;
    match result {
        Err(TransportError::Unsupported(_)) => {}
        other => panic!("expected Unsupported, got {other:?}"),
    }
}
