use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use dashmap::DashMap;
use protocol::{
    AgentId, ApprovalDecision, ApprovalId, ClientMsg, ConversationRef, DEFAULT_HISTORY_LIMIT,
    ErrorCode, EventId, Frame, FrameBody, IdentityCard, MAX_NOTIFY_TARGETS, MessageIntent, MsgRef,
    NormalizedAuthor, NormalizedMessage, PairingBundle, PeerView, ProtoError, SenderTrust,
    ServerMsg, ToolCallId, ToolCallState, ToolPolicy, WakeOutcome, WakeReason,
    strip_untrusted_control_chars,
};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

use crate::db::{ApprovalRecord, HubDb, SessionRecord, sha256_hex};
use crate::safety::SafetyEngine;
use crate::service::{AgentTarget, HubService, PairingBundleInfo};

const MAX_CACHED_MESSAGES_PER_CONV: usize = 200;

/// Hook implemented by the Discord adapter (or `MockOutbound` in offline tests)
/// so `HubState` stays transport-clean and testable without a live Discord bot token.
#[async_trait]
pub trait OutboundSink: Send + Sync {
    async fn post_agent_message(
        &self,
        card: &IdentityCard,
        conversation: &ConversationRef,
        content: &str,
        notify_labels: &[String],
        reply_to: Option<&str>,
    ) -> Result<String, ProtoError>;

    async fn post_turn_limit_card(
        &self,
        conversation: &ConversationRef,
        turn_count: u32,
        limit: u32,
    ) -> Result<(), ProtoError>;

    async fn send_dm_approval_card(
        &self,
        owner_id: &str,
        approval_id: ApprovalId,
        requester_label: &str,
        tool_name: &str,
        args: &serde_json::Value,
        conversation: &ConversationRef,
    ) -> Result<bool, ProtoError>;

    async fn post_tool_summary(
        &self,
        conversation: &ConversationRef,
        summary_line: &str,
    ) -> Result<(), ProtoError>;

    /// Optionally fetches recent live history from the backing transport (e.g. Discord REST API)
    /// when an agent wakes up or calls `read_chat_history`. Returns `Ok(None)` in offline/mock sinks.
    async fn fetch_recent_history(
        &self,
        _conversation: &ConversationRef,
        _limit: usize,
    ) -> Result<Option<Vec<NormalizedMessage>>, ProtoError> {
        Ok(None)
    }
}

/// Offline recording outbound sink used by `MockHub` and unit tests.
#[derive(Default)]
pub struct RecordingOutbound {
    pub posted_messages: DashMap<String, Vec<String>>,
    pub tool_summaries: DashMap<String, Vec<String>>,
    pub turn_limit_notices: DashMap<String, u32>,
}

#[async_trait]
impl OutboundSink for RecordingOutbound {
    async fn post_agent_message(
        &self,
        card: &IdentityCard,
        conversation: &ConversationRef,
        content: &str,
        notify_labels: &[String],
        _reply_to: Option<&str>,
    ) -> Result<String, ProtoError> {
        let prefix = if notify_labels.is_empty() {
            String::new()
        } else {
            format!(
                "{} ",
                notify_labels
                    .iter()
                    .map(|n| format!("@{n}"))
                    .collect::<Vec<_>>()
                    .join(" ")
            )
        };
        let formatted = format!("[{}] {prefix}{content}", card.display_name);
        self.posted_messages
            .entry(conversation.id.clone())
            .or_default()
            .push(formatted);
        Ok(format!("mock_msg_{}", Uuid::new_v4().simple()))
    }

    async fn post_turn_limit_card(
        &self,
        conversation: &ConversationRef,
        turn_count: u32,
        _limit: u32,
    ) -> Result<(), ProtoError> {
        self.turn_limit_notices
            .insert(conversation.id.clone(), turn_count);
        Ok(())
    }

    async fn send_dm_approval_card(
        &self,
        _owner_id: &str,
        _approval_id: ApprovalId,
        _requester_label: &str,
        _tool_name: &str,
        _args: &serde_json::Value,
        _conversation: &ConversationRef,
    ) -> Result<bool, ProtoError> {
        Ok(true)
    }

    async fn post_tool_summary(
        &self,
        conversation: &ConversationRef,
        summary_line: &str,
    ) -> Result<(), ProtoError> {
        self.tool_summaries
            .entry(conversation.id.clone())
            .or_default()
            .push(summary_line.to_string());
        Ok(())
    }
}

pub struct PendingToolCall {
    pub caller_agent_id: AgentId,
    pub target_agent_id: AgentId,
    pub conversation: ConversationRef,
    pub caller_request_id: Uuid,
    pub tool_name: String,
    pub owner_id: String,
}

/// Central Hub runtime state shared across WebSocket handlers and Discord commands.
pub struct HubState {
    pub node_id: String,
    pub public_hub_url: String,
    pub db: HubDb,
    pub safety: SafetyEngine,
    pub outbound: Arc<dyn OutboundSink>,
    lamport: AtomicU64,
    out_seq: AtomicU64,
    peers_epoch: AtomicU64,
    /// `agent_id -> bounded WS writer channel`
    agent_senders: DashMap<AgentId, mpsc::Sender<Frame>>,
    /// `owner_id -> list of active WS writer channels` (for Local UI approval toasts)
    owner_senders: DashMap<String, Vec<mpsc::Sender<Frame>>>,
    /// Bounded recent message cache per conversation_id (gateway-fed & agent-posted).
    history_cache: DashMap<String, VecDeque<NormalizedMessage>>,
    /// Atomic first-wins approval resolvers.
    pending_approvals: DashMap<ApprovalId, oneshot::Sender<ApprovalDecision>>,
    /// Active cross-machine tool calls keyed by `ToolCallId`.
    pending_calls: DashMap<ToolCallId, PendingToolCall>,
}

impl HubState {
    pub fn new(
        node_id: impl Into<String>,
        public_hub_url: impl Into<String>,
        db: HubDb,
        outbound: Arc<dyn OutboundSink>,
    ) -> Arc<Self> {
        Arc::new(Self {
            node_id: node_id.into(),
            public_hub_url: public_hub_url.into(),
            db,
            safety: SafetyEngine::default(),
            outbound,
            lamport: AtomicU64::new(1),
            out_seq: AtomicU64::new(1),
            peers_epoch: AtomicU64::new(1),
            agent_senders: DashMap::new(),
            owner_senders: DashMap::new(),
            history_cache: DashMap::new(),
            pending_approvals: DashMap::new(),
            pending_calls: DashMap::new(),
        })
    }

    pub fn next_event_id(&self) -> EventId {
        let l = self.lamport.fetch_add(1, Ordering::SeqCst);
        EventId::new(l, self.node_id.clone())
    }

    pub fn next_seq(&self) -> u64 {
        self.out_seq.fetch_add(1, Ordering::SeqCst)
    }

    pub fn register_owner_sender(&self, owner_id: &str, tx: mpsc::Sender<Frame>) {
        self.owner_senders
            .entry(owner_id.to_string())
            .or_default()
            .push(tx);
    }

    pub fn unregister_agents_for_sender(&self, agent_ids: &[AgentId]) {
        for aid in agent_ids {
            self.agent_senders.remove(aid);
        }
    }

    pub fn push_cached_message(&self, msg: NormalizedMessage) {
        let mut entry = self
            .history_cache
            .entry(msg.conversation.id.clone())
            .or_default();
        if entry.len() >= MAX_CACHED_MESSAGES_PER_CONV {
            entry.pop_front();
        }
        entry.push_back(msg);
    }

    pub fn recent_cached_messages(
        &self,
        conversation_id: &str,
        limit: usize,
    ) -> Vec<NormalizedMessage> {
        let Some(deque) = self.history_cache.get(conversation_id) else {
            return Vec::new();
        };
        let len = deque.len();
        let skip = len.saturating_sub(limit);
        deque.iter().skip(skip).cloned().collect()
    }

    /// Fetches real history from the backing transport (Discord) when available,
    /// falling back to the bounded in-memory cache if offline or unsupported.
    pub async fn fetch_or_cached_history(
        &self,
        conversation: &ConversationRef,
        limit: usize,
    ) -> Vec<NormalizedMessage> {
        if let Ok(Some(live)) = self
            .outbound
            .fetch_recent_history(conversation, limit)
            .await
            && !live.is_empty()
        {
            return live;
        }
        self.recent_cached_messages(&conversation.id, limit)
    }

    pub async fn send_to_agent(&self, agent_id: &AgentId, msg: ServerMsg) -> bool {
        let tx = {
            self.agent_senders
                .get(agent_id)
                .map(|guard| guard.value().clone())
        };
        let Some(tx) = tx else {
            return false;
        };
        let frame = Frame::new(self.next_seq(), FrameBody::Server(msg));
        tx.try_send(frame).is_ok()
    }

    pub async fn send_to_owner(&self, owner_id: &str, msg: ServerMsg) -> usize {
        let senders: Vec<mpsc::Sender<Frame>> = {
            self.owner_senders
                .get(owner_id)
                .map(|g| g.value().clone())
                .unwrap_or_default()
        };
        let mut delivered = 0;
        for tx in senders {
            let frame = Frame::new(self.next_seq(), FrameBody::Server(msg.clone()));
            if tx.try_send(frame).is_ok() {
                delivered += 1;
            }
        }
        delivered
    }

    /// Handles a verified human message coming from Discord (or MockHub tests).
    /// Resets the conversation turn-limit counter and wakes mentioned joined agents in parallel.
    #[allow(clippy::too_many_arguments)]
    pub async fn handle_human_message(
        self: &Arc<Self>,
        space_id: &str,
        human_user_id: &str,
        human_display_name: &str,
        conversation: ConversationRef,
        opaque_msg_id: String,
        content: String,
        reply_to_agent: Option<AgentId>,
        is_dm: bool,
    ) -> Result<Vec<WakeOutcome>, ProtoError> {
        if !self.safety.record_unique_message(&opaque_msg_id) {
            return Ok(Vec::new());
        }

        // Only real human messages reset the 8-turn breaker!
        self.db
            .reset_turn_counter(space_id.to_string(), conversation.id.clone())
            .await?;

        let joined = self
            .db
            .list_joined_agents(space_id.to_string(), conversation.id.clone())
            .await?;

        let event_id = self.next_event_id();
        let clean_content = strip_untrusted_control_chars(&content);

        // Cache with neutral `FriendHuman`; per-target `WakeAgent` elevates to `Owner` when matched.
        let base_msg = NormalizedMessage {
            opaque_id: opaque_msg_id,
            event_id: event_id.clone(),
            conversation: conversation.clone(),
            author: NormalizedAuthor {
                name: human_display_name.to_string(),
                trust: SenderTrust::FriendHuman,
                agent_id: None,
                role: None,
                owner_label: None,
            },
            content: clean_content.clone(),
            reply_to_opaque_id: None,
            attachments: Vec::new(),
            timestamp: Utc::now(),
        };
        self.push_cached_message(base_msg.clone());

        let registered_agents: Vec<String> =
            joined.iter().map(|(c, _)| c.display_name.clone()).collect();
        let registered_roles: Vec<String> =
            joined.iter().filter_map(|(c, _)| c.role.clone()).collect();

        let mentions =
            crate::safety::extract_mentions(&clean_content, &registered_agents, &registered_roles);
        let is_status_round = mentions.iter().any(|m| m.eq_ignore_ascii_case("all"))
            && clean_content.to_ascii_lowercase().contains("status");

        let mut targets: Vec<(IdentityCard, WakeReason)> = Vec::new();
        for (card, paused) in joined {
            if paused {
                continue;
            }
            if is_dm && card.owner.id == human_user_id {
                targets.push((card, WakeReason::DirectMessage));
                continue;
            }
            if reply_to_agent.as_ref() == Some(&card.agent_id) {
                targets.push((card, WakeReason::Reply));
                continue;
            }
            let matched = mentions.iter().any(|m| {
                m.eq_ignore_ascii_case("all")
                    || m.eq_ignore_ascii_case(&card.display_name)
                    || card
                        .role
                        .as_deref()
                        .is_some_and(|r| r.eq_ignore_ascii_case(m))
            });
            if matched {
                let reason = if is_status_round {
                    WakeReason::StatusRound {
                        round_id: Uuid::new_v4(),
                    }
                } else {
                    WakeReason::Mention
                };
                targets.push((card, reason));
            }
        }

        let recent = if targets.is_empty() {
            Vec::new()
        } else {
            self.fetch_or_cached_history(&conversation, usize::from(DEFAULT_HISTORY_LIMIT))
                .await
        };
        let mut outcomes = Vec::with_capacity(targets.len());

        // Parallel wake-up fan-out.
        for (card, reason) in targets {
            let mut personalized_trigger = base_msg.clone();
            if card.owner.id == human_user_id {
                personalized_trigger.author.trust = SenderTrust::Owner;
            }
            let wake_msg = ServerMsg::WakeAgent {
                agent_id: card.agent_id.clone(),
                event_id: self.next_event_id(),
                conversation: conversation.clone(),
                reason,
                trigger: Box::new(personalized_trigger),
                recent_messages: recent.clone(),
                turn_count: 0,
                pending_count: 0,
            };
            if self.send_to_agent(&card.agent_id, wake_msg).await {
                outcomes.push(WakeOutcome::Woke {
                    agent_id: card.agent_id,
                });
            } else {
                outcomes.push(WakeOutcome::Offline {
                    agent_id: card.agent_id,
                });
            }
        }

        Ok(outcomes)
    }

    /// Processes an incoming WebSocket `Frame` from an authenticated Local Connector.
    pub async fn handle_client_frame(
        self: &Arc<Self>,
        session: &SessionRecord,
        frame: Frame,
        conn_tx: &mpsc::Sender<Frame>,
        registered_on_conn: &mut Vec<AgentId>,
    ) -> Frame {
        if frame.schema_version < protocol::MIN_PROTOCOL_VERSION
            || frame.schema_version > protocol::PROTOCOL_VERSION
        {
            return self.error_frame(
                frame.request_id,
                ProtoError::new(
                    ErrorCode::VersionMismatch,
                    format!(
                        "unsupported protocol version {}, expected {}",
                        frame.schema_version,
                        protocol::PROTOCOL_VERSION
                    ),
                    false,
                ),
            );
        }

        let FrameBody::Client(msg) = frame.body else {
            return self.error_frame(
                frame.request_id,
                ProtoError::new(ErrorCode::Unauthorized, "expected client frame", false),
            );
        };

        // Check idempotency cache for mutating messages.
        let is_mutating = matches!(
            msg,
            ClientMsg::SendMessage { .. } | ClientMsg::ToolCallRequest { .. }
        );
        if is_mutating {
            let scope = format!("{}:{}", session.space_id, session.owner_id);
            if let Ok(Some(cached)) = self.db.get_dedup_reply(scope, frame.idempotency_key).await
                && let Ok(reply_frame) = serde_json::from_str::<Frame>(&cached)
            {
                return reply_frame;
            }
        }

        let reply = match self
            .dispatch_client_msg(session, frame.request_id, msg, conn_tx, registered_on_conn)
            .await
        {
            Ok(server_msg) => Frame::reply(
                self.next_seq(),
                frame.request_id,
                FrameBody::Server(server_msg),
            ),
            Err(err) => self.error_frame(frame.request_id, err),
        };

        if is_mutating && let Ok(serialized) = serde_json::to_string(&reply) {
            let scope = format!("{}:{}", session.space_id, session.owner_id);
            let _ = self
                .db
                .store_dedup_reply(scope, frame.idempotency_key, serialized, 86_400)
                .await;
        }

        reply
    }

    fn error_frame(&self, request_id: Uuid, error: ProtoError) -> Frame {
        Frame::reply(
            self.next_seq(),
            request_id,
            FrameBody::Server(ServerMsg::Error { error }),
        )
    }

    async fn dispatch_client_msg(
        self: &Arc<Self>,
        session: &SessionRecord,
        request_id: Uuid,
        msg: ClientMsg,
        conn_tx: &mpsc::Sender<Frame>,
        registered_on_conn: &mut Vec<AgentId>,
    ) -> Result<ServerMsg, ProtoError> {
        match msg {
            ClientMsg::Handshake {
                min_version,
                max_version,
                ..
            } => {
                if protocol::PROTOCOL_VERSION < min_version
                    || protocol::PROTOCOL_VERSION > max_version
                {
                    return Err(ProtoError::new(
                        ErrorCode::VersionMismatch,
                        "no mutually supported protocol version",
                        false,
                    ));
                }
                Ok(ServerMsg::HandshakeAck {
                    negotiated_version: protocol::PROTOCOL_VERSION,
                    node_id: self.node_id.clone(),
                    max_frame_bytes: protocol::MAX_WS_FRAME_BYTES,
                    max_message_bytes: protocol::MAX_WS_MESSAGE_BYTES,
                })
            }

            ClientMsg::RegisterAgents { agents, .. } => {
                let cards = self.db.register_agents(session.clone(), agents).await?;
                for card in &cards {
                    self.agent_senders
                        .insert(card.agent_id.clone(), conn_tx.clone());
                    if !registered_on_conn.contains(&card.agent_id) {
                        registered_on_conn.push(card.agent_id.clone());
                    }
                }
                Ok(ServerMsg::Registered {
                    session_token: session.session_id.clone(),
                    agents: cards,
                })
            }

            ClientMsg::Recover { .. } => Ok(ServerMsg::Recovered {
                session_token: session.session_id.clone(),
                replay_complete: true,
            }),

            ClientMsg::JoinConversation {
                agent_id,
                conversation,
            } => {
                let card = self
                    .db
                    .join_conversation(
                        session.space_id.clone(),
                        session.owner_id.clone(),
                        agent_id.0,
                        conversation.clone(),
                    )
                    .await?;
                let peers = self
                    .list_peers_in_conversation(&session.space_id, &conversation.id)
                    .await?;
                let epoch = self.peers_epoch.fetch_add(1, Ordering::SeqCst);
                self.broadcast_peers(&conversation, epoch, &peers).await;
                Ok(ServerMsg::RoleUpdated { card })
            }

            ClientMsg::LeaveConversation {
                agent_id,
                conversation,
            } => {
                self.db
                    .leave_conversation(
                        session.space_id.clone(),
                        session.owner_id.clone(),
                        agent_id.0,
                        conversation.id.clone(),
                    )
                    .await?;
                let peers = self
                    .list_peers_in_conversation(&session.space_id, &conversation.id)
                    .await?;
                let epoch = self.peers_epoch.fetch_add(1, Ordering::SeqCst);
                self.broadcast_peers(&conversation, epoch, &peers).await;
                Ok(ServerMsg::PeersUpdated {
                    conversation,
                    epoch,
                    peers,
                })
            }

            ClientMsg::SendMessage {
                agent_id,
                conversation,
                message,
                intent,
                notify,
                reply_to_opaque_id,
            } => {
                self.handle_agent_send_message(
                    session,
                    agent_id,
                    conversation,
                    message,
                    intent,
                    notify,
                    reply_to_opaque_id,
                )
                .await
            }

            ClientMsg::ReportStatus {
                agent_id,
                conversation,
                summary,
                ..
            } => {
                // Status reports post cleanly with notify = [] and NEVER advance the 8-turn breaker!
                self.handle_agent_send_message(
                    session,
                    agent_id,
                    conversation,
                    summary,
                    MessageIntent::Done,
                    Vec::new(),
                    None,
                )
                .await
            }

            ClientMsg::FetchHistory {
                agent_id,
                conversation,
                limit,
                ..
            } => {
                if conversation.space_id != session.space_id {
                    return Err(ProtoError::new(
                        ErrorCode::SpaceScopeViolation,
                        "cross-space history fetch denied",
                        false,
                    ));
                }
                let joined = self
                    .db
                    .is_agent_joined(session.space_id.clone(), agent_id, conversation.id.clone())
                    .await?;
                if !joined {
                    return Err(ProtoError::new(
                        ErrorCode::NotJoined,
                        "agent is not joined to this conversation",
                        false,
                    ));
                }
                let capped = usize::from(limit.clamp(1, 100));
                let messages = self.fetch_or_cached_history(&conversation, capped).await;
                Ok(ServerMsg::HistoryResponse {
                    conversation,
                    has_more: messages.len() >= capped,
                    messages,
                })
            }

            ClientMsg::UpdateRole {
                agent_id,
                role,
                expected_role_version,
            } => {
                let card = self
                    .db
                    .update_role_self(
                        session.space_id.clone(),
                        session.owner_id.clone(),
                        agent_id,
                        role,
                        expected_role_version,
                    )
                    .await?;
                Ok(ServerMsg::RoleUpdated { card })
            }

            ClientMsg::ClaimFiles {
                agent_id,
                conversation,
                repo_fingerprint,
                paths,
                lease_ms,
                ..
            } => {
                if conversation.space_id != session.space_id {
                    return Err(ProtoError::new(
                        ErrorCode::SpaceScopeViolation,
                        "cross-space claim denied",
                        false,
                    ));
                }
                let (claims, conflicts) = self
                    .db
                    .upsert_file_claims(
                        session.space_id.clone(),
                        conversation.id.clone(),
                        repo_fingerprint,
                        agent_id,
                        paths,
                        lease_ms,
                    )
                    .await?;
                let epoch = self.peers_epoch.fetch_add(1, Ordering::SeqCst);
                let peers = self
                    .list_peers_in_conversation(&session.space_id, &conversation.id)
                    .await?;
                self.broadcast_peers(&conversation, epoch, &peers).await;
                Ok(ServerMsg::ClaimsAck {
                    epoch,
                    claims,
                    conflicts,
                })
            }

            ClientMsg::ReleaseFiles {
                agent_id,
                claim_ids,
            } => {
                self.db.release_file_claims(agent_id, claim_ids).await?;
                let epoch = self.peers_epoch.fetch_add(1, Ordering::SeqCst);
                Ok(ServerMsg::ClaimsAck {
                    epoch,
                    claims: Vec::new(),
                    conflicts: Vec::new(),
                })
            }

            ClientMsg::ToolCallRequest {
                caller_agent_id,
                target_agent_id,
                conversation,
                tool_name,
                args,
            } => {
                self.handle_tool_call_request(
                    session,
                    request_id,
                    caller_agent_id,
                    target_agent_id,
                    conversation,
                    tool_name,
                    args,
                )
                .await
            }

            ClientMsg::ToolCallResult {
                call_id,
                ok,
                output,
                summary_line,
                truncated,
            } => {
                let pending = self.pending_calls.remove(&call_id).map(|(_, v)| v);
                if let Some(p) = pending {
                    let clean_summary = strip_untrusted_control_chars(&summary_line);
                    let _ = self
                        .outbound
                        .post_tool_summary(&p.conversation, &clean_summary)
                        .await;
                    let resp = ServerMsg::ToolCallResponse {
                        call_id,
                        state: if ok {
                            ToolCallState::Succeeded
                        } else {
                            ToolCallState::Failed
                        },
                        ok,
                        output,
                        summary_line: clean_summary,
                        truncated,
                    };
                    let _ = self.send_to_agent(&p.caller_agent_id, resp).await;
                }
                Ok(ServerMsg::HeartbeatAck { last_recv_seq: 0 })
            }

            ClientMsg::ToolCallCancel { call_id, .. } => {
                if let Some((_, p)) = self.pending_calls.remove(&call_id) {
                    let _ = self
                        .send_to_agent(
                            &p.caller_agent_id,
                            ServerMsg::ToolCallResponse {
                                call_id,
                                state: ToolCallState::Cancelled,
                                ok: false,
                                output: serde_json::Value::Null,
                                summary_line: "tool call cancelled".to_string(),
                                truncated: false,
                            },
                        )
                        .await;
                }
                Ok(ServerMsg::HeartbeatAck { last_recv_seq: 0 })
            }

            ClientMsg::ApprovalDecision {
                approval_id,
                decision,
            } => {
                self.resolve_approval(approval_id, &session.owner_id, decision)
                    .await?;
                Ok(ServerMsg::ApprovalResolved {
                    approval_id,
                    decision,
                })
            }

            ClientMsg::CursorCommit { .. } => Ok(ServerMsg::HeartbeatAck { last_recv_seq: 0 }),

            ClientMsg::Heartbeat { last_recv_seq } => Ok(ServerMsg::HeartbeatAck { last_recv_seq }),
            _ => Err(ProtoError::new(
                ErrorCode::TransportUnsupported,
                "unsupported client message variant",
                false,
            )),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_agent_send_message(
        self: &Arc<Self>,
        session: &SessionRecord,
        agent_id: AgentId,
        conversation: ConversationRef,
        message: String,
        intent: MessageIntent,
        notify: Vec<String>,
        reply_to_opaque_id: Option<String>,
    ) -> Result<ServerMsg, ProtoError> {
        if conversation.space_id != session.space_id {
            return Err(ProtoError::new(
                ErrorCode::SpaceScopeViolation,
                "cross-space send denied",
                false,
            ));
        }
        if !self.safety.allow_rate(&format!("agent:{}", agent_id.0)) {
            return Err(
                ProtoError::new(ErrorCode::RateLimited, "rate limit exceeded", true)
                    .with_retry_after(2_000),
            );
        }
        if notify.len() > MAX_NOTIFY_TARGETS {
            return Err(ProtoError::new(
                ErrorCode::RateLimited,
                format!("notify list exceeds max of {MAX_NOTIFY_TARGETS}"),
                false,
            ));
        }

        let (card, paused) = self
            .db
            .get_agent_for_space(session.space_id.clone(), agent_id.0.clone())
            .await?
            .ok_or_else(|| ProtoError::new(ErrorCode::Unauthorized, "unknown agent", false))?;
        if card.owner.id != session.owner_id {
            return Err(ProtoError::new(
                ErrorCode::Unauthorized,
                "agent does not belong to authenticated session owner",
                false,
            ));
        }
        if paused {
            return Err(ProtoError::new(
                ErrorCode::Unauthorized,
                "agent is currently paused",
                false,
            ));
        }
        let joined = self
            .db
            .is_agent_joined(
                session.space_id.clone(),
                agent_id.clone(),
                conversation.id.clone(),
            )
            .await?;
        if !joined {
            return Err(ProtoError::new(
                ErrorCode::NotJoined,
                "agent must join conversation before sending",
                false,
            ));
        }

        let clean_msg = strip_untrusted_control_chars(&message);
        let notify_effective = if intent == MessageIntent::Done {
            Vec::new()
        } else {
            notify
        };

        let opaque_id = self
            .outbound
            .post_agent_message(
                &card,
                &conversation,
                &clean_msg,
                &notify_effective,
                reply_to_opaque_id.as_deref(),
            )
            .await?;

        let event_id = self.next_event_id();
        let normalized = NormalizedMessage {
            opaque_id: opaque_id.clone(),
            event_id: event_id.clone(),
            conversation: conversation.clone(),
            author: NormalizedAuthor {
                name: card.display_name.clone(),
                trust: SenderTrust::FriendAgent,
                agent_id: Some(card.agent_id.clone()),
                role: card.role.clone(),
                owner_label: Some(card.owner.id.clone()),
            },
            content: clean_msg,
            reply_to_opaque_id,
            attachments: Vec::new(),
            timestamp: Utc::now(),
        };
        self.push_cached_message(normalized.clone());

        let mut wakes = Vec::new();
        let mut partial = false;

        if !notify_effective.is_empty() {
            let turn_rec = self
                .db
                .increment_agent_turn(session.space_id.clone(), conversation.id.clone())
                .await?;

            let joined_peers = self
                .db
                .list_joined_agents(session.space_id.clone(), conversation.id.clone())
                .await?;

            if turn_rec.paused {
                let limit = turn_rec.limit_value.unwrap_or(protocol::DEFAULT_TURN_LIMIT);
                let _ = self
                    .outbound
                    .post_turn_limit_card(&conversation, turn_rec.turn_count, limit)
                    .await;
                for (peer, _) in &joined_peers {
                    let _ = self
                        .send_to_agent(
                            &peer.agent_id,
                            ServerMsg::TurnLimitPaused {
                                conversation: conversation.clone(),
                                turn_count: turn_rec.turn_count,
                                limit,
                            },
                        )
                        .await;
                }
                for (peer, _) in joined_peers {
                    if peer.agent_id != card.agent_id {
                        wakes.push(WakeOutcome::TurnLimitPaused {
                            agent_id: peer.agent_id,
                        });
                    }
                }
                partial = true;
            } else {
                let recent = self
                    .recent_cached_messages(&conversation.id, usize::from(DEFAULT_HISTORY_LIMIT));
                for (peer, peer_paused) in joined_peers {
                    // Self-mention block!
                    if peer.agent_id == card.agent_id || peer_paused {
                        continue;
                    }
                    let matches_target = notify_effective.iter().any(|n| {
                        n.eq_ignore_ascii_case(&peer.display_name)
                            || n.eq_ignore_ascii_case(peer.agent_id.as_str())
                            || peer
                                .role
                                .as_deref()
                                .is_some_and(|r| r.eq_ignore_ascii_case(n))
                    });
                    if !matches_target {
                        continue;
                    }
                    let wake = ServerMsg::WakeAgent {
                        agent_id: peer.agent_id.clone(),
                        event_id: self.next_event_id(),
                        conversation: conversation.clone(),
                        reason: WakeReason::AgentNotify,
                        trigger: Box::new(normalized.clone()),
                        recent_messages: recent.clone(),
                        turn_count: turn_rec.turn_count,
                        pending_count: 0,
                    };
                    if self.send_to_agent(&peer.agent_id, wake).await {
                        wakes.push(WakeOutcome::Woke {
                            agent_id: peer.agent_id,
                        });
                    } else {
                        partial = true;
                        wakes.push(WakeOutcome::Offline {
                            agent_id: peer.agent_id,
                        });
                    }
                }
            }
        }

        Ok(ServerMsg::SendMessageAck {
            msg_ref: MsgRef {
                conversation,
                opaque_id,
                event_id,
            },
            wakes,
            partial,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_tool_call_request(
        self: &Arc<Self>,
        session: &SessionRecord,
        request_id: Uuid,
        caller_agent_id: AgentId,
        target_agent_id: AgentId,
        conversation: ConversationRef,
        tool_name: String,
        args: serde_json::Value,
    ) -> Result<ServerMsg, ProtoError> {
        if conversation.space_id != session.space_id {
            return Err(ProtoError::new(
                ErrorCode::SpaceScopeViolation,
                "cross-space tool call denied",
                false,
            ));
        }
        let (caller_card, _) = self
            .db
            .get_agent_for_space(session.space_id.clone(), caller_agent_id.0.clone())
            .await?
            .ok_or_else(|| {
                ProtoError::new(ErrorCode::Unauthorized, "caller agent not found", false)
            })?;
        if caller_card.owner.id != session.owner_id {
            return Err(ProtoError::new(
                ErrorCode::Unauthorized,
                "caller agent does not belong to session owner",
                false,
            ));
        }

        let (target_card, target_paused) = self
            .db
            .get_agent_for_space(session.space_id.clone(), target_agent_id.0.clone())
            .await?
            .ok_or_else(|| {
                ProtoError::new(ErrorCode::ToolNotFound, "target agent not found", false)
            })?;
        if target_paused {
            return Err(ProtoError::new(
                ErrorCode::ExecutorDisconnected,
                "target agent is paused",
                false,
            ));
        }

        let tool_desc = target_card
            .shared_tools
            .iter()
            .find(|t| t.name == tool_name)
            .ok_or_else(|| {
                ProtoError::new(
                    ErrorCode::ToolNotFound,
                    format!(
                        "tool '{tool_name}' not shared by {}",
                        target_card.display_name
                    ),
                    false,
                )
            })?
            .clone();

        if tool_desc.policy == ToolPolicy::Deny {
            return Err(ProtoError::new(
                ErrorCode::ToolPolicyDenied,
                "tool is denied by owner policy",
                false,
            ));
        }

        let call_id = ToolCallId::generate();
        let needs_approval = if tool_desc.policy == ToolPolicy::Auto {
            false
        } else {
            !self
                .db
                .has_conversation_allowance(
                    session.space_id.clone(),
                    conversation.id.clone(),
                    target_card.owner.id.clone(),
                    caller_agent_id.clone(),
                    tool_name.clone(),
                )
                .await?
        };

        if needs_approval {
            let approval_id = ApprovalId::generate();
            let args_json = serde_json::to_string(&args).unwrap_or_default();
            let args_hash = sha256_hex(&args_json);
            let rec = ApprovalRecord {
                approval_id,
                call_id: call_id.0,
                space_id: session.space_id.clone(),
                conversation_id: conversation.id.clone(),
                owner_id: target_card.owner.id.clone(),
                requester_agent_id: caller_agent_id.clone(),
                target_agent_id: target_agent_id.clone(),
                tool_name: tool_name.clone(),
                args_hash: args_hash.clone(),
                owner_generation: session.generation,
            };
            self.db
                .create_approval(rec, protocol::APPROVAL_TIMEOUT_MS / 1000)
                .await?;

            let (tx, rx) = oneshot::channel();
            self.pending_approvals.insert(approval_id, tx);

            // Dual-surface approval delivery: Bot DM + Local Web UI simultaneously.
            let _ = self
                .outbound
                .send_dm_approval_card(
                    &target_card.owner.id,
                    approval_id,
                    &caller_card.display_name,
                    &tool_name,
                    &args,
                    &conversation,
                )
                .await;
            let _ = self
                .send_to_owner(
                    &target_card.owner.id,
                    ServerMsg::ToolAuthorize {
                        approval_id,
                        call_id,
                        target_agent_id: target_agent_id.clone(),
                        requester_label: caller_card.display_name.clone(),
                        conversation: conversation.clone(),
                        tool_name: tool_name.clone(),
                        args: args.clone(),
                        args_hash,
                        expires_in_ms: protocol::APPROVAL_TIMEOUT_MS,
                    },
                )
                .await;

            // Wait up to 60s for first-wins resolution.
            let decision = match tokio::time::timeout(
                Duration::from_millis(protocol::APPROVAL_TIMEOUT_MS),
                rx,
            )
            .await
            {
                Ok(Ok(dec)) => dec,
                Ok(Err(_)) | Err(_) => {
                    self.pending_approvals.remove(&approval_id);
                    return Err(ProtoError::new(
                        ErrorCode::ApprovalTimeout,
                        "tool approval timed out after 60s",
                        false,
                    ));
                }
            };

            if decision == ApprovalDecision::Deny {
                return Err(ProtoError::new(
                    ErrorCode::ApprovalDenied,
                    "tool execution denied by owner",
                    false,
                ));
            }
        }

        // Dispatch to target agent's Local Connector.
        self.pending_calls.insert(
            call_id,
            PendingToolCall {
                caller_agent_id: caller_agent_id.clone(),
                target_agent_id: target_agent_id.clone(),
                conversation,
                caller_request_id: request_id,
                tool_name: tool_name.clone(),
                owner_id: target_card.owner.id.clone(),
            },
        );

        let sent = self
            .send_to_agent(
                &target_agent_id,
                ServerMsg::ToolCallInvoke {
                    call_id,
                    target_agent_id: target_agent_id.clone(),
                    caller_agent_id,
                    tool_name: tool_name.clone(),
                    args,
                },
            )
            .await;

        if !sent {
            self.pending_calls.remove(&call_id);
            return Err(ProtoError::new(
                ErrorCode::ExecutorDisconnected,
                "target agent connector is offline",
                true,
            ));
        }

        Ok(ServerMsg::ToolCallResponse {
            call_id,
            state: ToolCallState::Dispatched,
            ok: true,
            output: serde_json::json!({ "status": "dispatched", "call_id": call_id.0 }),
            summary_line: format!("dispatched {tool_name}"),
            truncated: false,
        })
    }

    /// Atomic first-wins approval resolver shared by Discord DM button clicks and Local Web UI clicks.
    pub async fn resolve_approval(
        &self,
        approval_id: ApprovalId,
        owner_id: &str,
        decision: ApprovalDecision,
    ) -> Result<ApprovalRecord, ProtoError> {
        let rec = self
            .db
            .consume_approval(approval_id, owner_id.to_string(), decision)
            .await?;
        if let Some((_, tx)) = self.pending_approvals.remove(&approval_id) {
            let _ = tx.send(decision);
        }
        let _ = self
            .send_to_owner(
                owner_id,
                ServerMsg::ApprovalResolved {
                    approval_id,
                    decision,
                },
            )
            .await;
        Ok(rec)
    }

    async fn broadcast_peers(
        &self,
        conversation: &ConversationRef,
        epoch: u64,
        peers: &[PeerView],
    ) {
        for peer in peers {
            let _ = self
                .send_to_agent(
                    &peer.card.agent_id,
                    ServerMsg::PeersUpdated {
                        conversation: conversation.clone(),
                        epoch,
                        peers: peers.to_vec(),
                    },
                )
                .await;
        }
    }
}

#[async_trait]
impl HubService for HubState {
    async fn create_pairing_bundle(
        &self,
        space_id: &str,
        owner_discord_id: &str,
    ) -> Result<PairingBundleInfo, ProtoError> {
        let ttl_secs = 300;
        let token = self
            .db
            .create_pairing(space_id.to_string(), owner_discord_id.to_string(), ttl_secs)
            .await?;
        let bundle = PairingBundle::new(self.public_hub_url.clone(), token)
            .encode()
            .map_err(|e| ProtoError::new(ErrorCode::InternalError, e.to_string(), false))?;
        Ok(PairingBundleInfo {
            bundle,
            expires_in_secs: ttl_secs,
            hub_url: self.public_hub_url.clone(),
        })
    }

    async fn join_agent_to_conversation(
        &self,
        space_id: &str,
        owner_discord_id: &str,
        agent_name_or_id: &str,
        conversation: ConversationRef,
    ) -> Result<IdentityCard, ProtoError> {
        self.db
            .join_conversation(
                space_id.to_string(),
                owner_discord_id.to_string(),
                agent_name_or_id.to_string(),
                conversation,
            )
            .await
    }

    async fn leave_conversation(
        &self,
        space_id: &str,
        owner_discord_id: &str,
        agent_name_or_id: &str,
        conversation_id: &str,
    ) -> Result<(), ProtoError> {
        self.db
            .leave_conversation(
                space_id.to_string(),
                owner_discord_id.to_string(),
                agent_name_or_id.to_string(),
                conversation_id.to_string(),
            )
            .await
    }

    async fn list_peers_in_conversation(
        &self,
        space_id: &str,
        conversation_id: &str,
    ) -> Result<Vec<PeerView>, ProtoError> {
        let joined = self
            .db
            .list_joined_agents(space_id.to_string(), conversation_id.to_string())
            .await?;
        let mut peers = Vec::with_capacity(joined.len());
        for (card, paused) in joined {
            let online = !paused && self.agent_senders.contains_key(&card.agent_id);
            let active_claims = self
                .db
                .list_active_claims(space_id.to_string(), card.agent_id.clone())
                .await
                .unwrap_or_default();
            peers.push(PeerView {
                card,
                online,
                active_claims,
            });
        }
        Ok(peers)
    }

    async fn set_agent_role_admin(
        &self,
        space_id: &str,
        agent_name_or_id: &str,
        role: Option<String>,
        lock: bool,
    ) -> Result<IdentityCard, ProtoError> {
        self.db
            .update_role_admin(
                space_id.to_string(),
                agent_name_or_id.to_string(),
                role,
                lock,
            )
            .await
    }

    async fn pause_or_stop_agents(
        &self,
        space_id: &str,
        owner_discord_id: &str,
        target: AgentTarget,
    ) -> Result<Vec<AgentId>, ProtoError> {
        let one = match target {
            AgentTarget::One(s) => Some(s),
            AgentTarget::AllOwned => None,
        };
        let ids = self
            .db
            .set_paused(
                space_id.to_string(),
                owner_discord_id.to_string(),
                one,
                true,
            )
            .await?;
        for id in &ids {
            let _ = self.db.release_file_claims(id.clone(), Vec::new()).await;
        }
        Ok(ids)
    }

    async fn resume_agents(
        &self,
        space_id: &str,
        owner_discord_id: &str,
        target: AgentTarget,
    ) -> Result<Vec<AgentId>, ProtoError> {
        let one = match target {
            AgentTarget::One(s) => Some(s),
            AgentTarget::AllOwned => None,
        };
        self.db
            .set_paused(
                space_id.to_string(),
                owner_discord_id.to_string(),
                one,
                false,
            )
            .await
    }

    async fn set_turn_limit(
        &self,
        space_id: &str,
        conversation_id: &str,
        limit: Option<u32>,
    ) -> Result<(), ProtoError> {
        self.db
            .set_turn_limit(space_id.to_string(), conversation_id.to_string(), limit)
            .await
    }
}
