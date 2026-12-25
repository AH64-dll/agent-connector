use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::Utc;
use dashmap::DashMap;
use protocol::{
    AgentId, ApprovalDecision, ApprovalId, AttachmentRef, ClientMsg, ConversationKind,
    ConversationRef, DEFAULT_HISTORY_LIMIT, ErrorCode, EventId, Frame, FrameBody, IdentityCard,
    MAX_NOTIFY_TARGETS, MessageIntent, MsgRef, NormalizedAuthor, NormalizedMessage, PairingBundle,
    PeerView, ProtoError, SenderTrust, ServerMsg, ToolCallId, ToolCallState, ToolPolicy,
    WakeOutcome, WakeReason, strip_untrusted_control_chars,
};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

use crate::db::{ApprovalRecord, HubDb, SessionRecord, sha256_hex};
use crate::safety::SafetyEngine;
use crate::service::{AgentTarget, HubService, PairingBundleInfo};

const MAX_CACHED_MESSAGES_PER_CONV: usize = 200;
const MAX_CACHED_CONVERSATIONS: usize = 2_000;
const MAX_MISSED_WAKES_PER_AGENT: usize = 5;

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

    /// Human-readable name for a conversation (e.g. `#general`), when known.
    async fn conversation_label(&self, _conversation: &ConversationRef) -> Option<String> {
        None
    }
}

/// A verified human chat message handed over by the transport adapter.
#[derive(Debug, Clone)]
pub struct HumanMessage {
    pub author_id: String,
    pub author_name: String,
    pub conversation: ConversationRef,
    pub message_id: String,
    pub content: String,
    /// Set when the human used "Reply" on a message posted by an agent.
    pub reply_to_agent: Option<AgentId>,
    pub reply_to_message_id: Option<String>,
    pub attachments: Vec<AttachmentRef>,
}

/// What happened to one agent a human tried to reach.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeReport {
    pub display_name: String,
    pub outcome: WakeOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DirectMessageOutcome {
    /// The sender has not paired any agent yet.
    NoAgents,
    /// Several agents could have been meant; ask the sender to name one.
    ChooseAgent(Vec<String>),
    Delivered(Vec<WakeReport>),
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

struct PendingToolCall {
    space_id: String,
    caller_owner_id: String,
    target_owner_id: String,
    target_agent_id: AgentId,
    conversation: ConversationRef,
    result_tx: oneshot::Sender<ServerMsg>,
}

struct PendingApproval {
    space_id: String,
    owner_id: String,
    decision_tx: oneshot::Sender<ApprovalDecision>,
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
    pending_approvals: DashMap<ApprovalId, PendingApproval>,
    /// Active cross-machine tool calls keyed by `ToolCallId`.
    pending_calls: DashMap<ToolCallId, PendingToolCall>,
    /// Wakes for offline agents, delivered when their connector comes back.
    missed_wakes: DashMap<AgentId, VecDeque<(Instant, ServerMsg)>>,
    /// Wakes held back by the turn limit, released by the "Continue" button.
    /// `conversation_id -> latest wake per agent`
    held_wakes: DashMap<String, Vec<(AgentId, ServerMsg)>>,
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
            missed_wakes: DashMap::new(),
            held_wakes: DashMap::new(),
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

    /// Tears down everything tied to one closed connection. Agents that have already
    /// re-registered on a newer connection are left alone. Returns the agents that went offline.
    pub async fn connection_closed(
        &self,
        session: &SessionRecord,
        agent_ids: &[AgentId],
        conn_tx: &mpsc::Sender<Frame>,
    ) -> Vec<AgentId> {
        if let Some(mut senders) = self.owner_senders.get_mut(&session.owner_id) {
            senders.retain(|tx| !tx.same_channel(conn_tx));
        }
        self.owner_senders
            .remove_if(&session.owner_id, |_, senders| senders.is_empty());

        let gone: Vec<AgentId> = agent_ids
            .iter()
            .filter(|aid| {
                self.agent_senders
                    .remove_if(aid, |_, tx| tx.same_channel(conn_tx))
                    .is_some()
            })
            .cloned()
            .collect();

        // Dropping the result sender fails the caller immediately instead of after a timeout.
        self.pending_calls
            .retain(|_, call| !gone.contains(&call.target_agent_id));

        for aid in &gone {
            let _ = self.db.release_file_claims(aid.clone(), Vec::new()).await;
        }
        self.refresh_rosters(&session.space_id, &gone).await;
        gone
    }

    /// Delivers wakes missed while offline and refreshes rosters. Called once the
    /// `Registered` reply is queued, so the connector already knows its agent ids.
    pub async fn agents_came_online(&self, session: &SessionRecord, cards: &[IdentityCard]) {
        let ids: Vec<AgentId> = cards.iter().map(|c| c.agent_id.clone()).collect();
        self.refresh_rosters(&session.space_id, &ids).await;

        let ttl = Duration::from_millis(protocol::MISSED_WAKE_TTL_MS);
        for card in cards.iter().filter(|c| !c.paused) {
            let Some((aid, queue)) = self.missed_wakes.remove(&card.agent_id) else {
                continue;
            };
            for (queued_at, wake) in queue {
                if queued_at.elapsed() > ttl {
                    continue;
                }
                let ServerMsg::WakeAgent { conversation, .. } = &wake else {
                    continue;
                };
                let still_joined = self
                    .db
                    .is_agent_joined(
                        session.space_id.clone(),
                        aid.clone(),
                        conversation.id.clone(),
                    )
                    .await
                    .unwrap_or(false);
                if still_joined {
                    let _ = self.send_to_agent(&aid, wake).await;
                }
            }
        }
    }

    fn queue_missed_wake(&self, agent_id: &AgentId, wake: ServerMsg) -> u32 {
        let ttl = Duration::from_millis(protocol::MISSED_WAKE_TTL_MS);
        let mut queue = self.missed_wakes.entry(agent_id.clone()).or_default();
        queue.retain(|(at, _)| at.elapsed() <= ttl);
        if queue.len() >= MAX_MISSED_WAKES_PER_AGENT {
            queue.pop_front();
        }
        queue.push_back((Instant::now(), wake));
        queue.len() as u32
    }

    /// Sends a wake now, or keeps it for when the agent reconnects.
    async fn wake_or_queue(&self, agent_id: AgentId, wake: ServerMsg) -> WakeOutcome {
        if self.send_to_agent(&agent_id, wake.clone()).await {
            WakeOutcome::Woke { agent_id }
        } else {
            let pending_count = self.queue_missed_wake(&agent_id, wake);
            WakeOutcome::Queued {
                agent_id,
                pending_count,
            }
        }
    }

    /// Re-broadcasts the roster of every conversation the given agents belong to.
    async fn refresh_rosters(&self, space_id: &str, agent_ids: &[AgentId]) {
        let mut seen = HashSet::new();
        for aid in agent_ids {
            let conversations = self
                .db
                .list_agent_conversations(aid.clone())
                .await
                .unwrap_or_default();
            for conv in conversations {
                if seen.insert(conv.id.clone()) {
                    self.refresh_roster(space_id, &conv).await;
                }
            }
        }
    }

    async fn refresh_roster(&self, space_id: &str, conversation: &ConversationRef) {
        if let Ok(peers) = self
            .list_peers_in_conversation(space_id, &conversation.id)
            .await
        {
            let epoch = self.peers_epoch.fetch_add(1, Ordering::SeqCst);
            self.broadcast_peers(conversation, epoch, &peers).await;
        }
    }

    /// Periodically drops expired database rows and stale queued wakes.
    pub fn spawn_maintenance(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let state = Arc::clone(self);
        tokio::spawn(async move {
            let ttl = Duration::from_millis(protocol::MISSED_WAKE_TTL_MS);
            let mut tick = tokio::time::interval(Duration::from_secs(600));
            loop {
                tick.tick().await;
                if let Err(e) = state.db.prune_expired().await {
                    tracing::warn!(error = %e, "database pruning failed");
                }
                state.missed_wakes.retain(|_, queue| {
                    queue.retain(|(at, _)| at.elapsed() <= ttl);
                    !queue.is_empty()
                });
                state.safety.prune();
            }
        })
    }

    pub fn push_cached_message(&self, msg: NormalizedMessage) {
        if self.history_cache.len() >= MAX_CACHED_CONVERSATIONS
            && !self.history_cache.contains_key(&msg.conversation.id)
        {
            // The cache is only a fallback for live history, so evicting is always safe.
            let victim = self.history_cache.iter().next().map(|e| e.key().clone());
            if let Some(key) = victim {
                self.history_cache.remove(&key);
            }
        }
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

    /// Handles a verified human message in a shared channel or thread.
    /// Resets the conversation turn-limit counter and wakes mentioned joined agents.
    pub async fn handle_human_message(
        self: &Arc<Self>,
        msg: HumanMessage,
    ) -> Result<Vec<WakeReport>, ProtoError> {
        if !self.safety.record_unique_message(&msg.message_id) {
            return Ok(Vec::new());
        }
        let space_id = msg.conversation.space_id.clone();
        let conv_id = msg.conversation.id.clone();

        // Only real human messages reset the turn breaker!
        self.db
            .reset_turn_counter(space_id.clone(), conv_id.clone())
            .await?;
        self.held_wakes.remove(&conv_id);
        let joined = self.db.list_joined_agents(space_id, conv_id).await?;

        let base_msg = self.normalize_human_message(&msg);
        self.push_cached_message(base_msg.clone());

        let names: Vec<String> = joined.iter().map(|(c, _)| c.display_name.clone()).collect();
        let roles: Vec<String> = joined.iter().filter_map(|(c, _)| c.role.clone()).collect();
        let mentions = crate::safety::extract_mentions(&base_msg.content, &names, &roles);
        let is_status_round = mentions.iter().any(|m| m.eq_ignore_ascii_case("all"))
            && base_msg.content.to_ascii_lowercase().contains("status");

        let mut targets: Vec<(IdentityCard, WakeReason)> = Vec::new();
        for (card, _) in joined {
            if msg.reply_to_agent.as_ref() == Some(&card.agent_id) {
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
        Ok(self.wake_for_human(&msg.author_id, base_msg, targets).await)
    }

    /// Handles a private message to the bot. Direct messages belong to no server, so the
    /// sender's own agents are looked up across every server they paired in, and the chosen
    /// one joins the private conversation automatically so that it can reply.
    pub async fn handle_direct_message(
        self: &Arc<Self>,
        msg: HumanMessage,
    ) -> Result<DirectMessageOutcome, ProtoError> {
        if !self.safety.record_unique_message(&msg.message_id) {
            return Ok(DirectMessageOutcome::Delivered(Vec::new()));
        }
        let owned = self
            .db
            .list_owned_agents(msg.author_id.clone(), None)
            .await?;
        if owned.is_empty() {
            return Ok(DirectMessageOutcome::NoAgents);
        }

        let base_msg = self.normalize_human_message(&msg);
        let names: Vec<String> = owned.iter().map(|(_, c)| c.display_name.clone()).collect();
        let mentions = crate::safety::extract_mentions(&base_msg.content, &names, &[]);
        let mut chosen: Vec<&(String, IdentityCard)> = owned
            .iter()
            .filter(|(_, c)| {
                msg.reply_to_agent.as_ref() == Some(&c.agent_id)
                    || mentions.iter().any(|m| {
                        m.eq_ignore_ascii_case("all") || m.eq_ignore_ascii_case(&c.display_name)
                    })
            })
            .collect();
        if chosen.is_empty() {
            let online: Vec<&(String, IdentityCard)> = owned
                .iter()
                .filter(|(_, c)| !c.paused && self.is_online(&c.agent_id))
                .collect();
            chosen = match (owned.len(), online.len()) {
                (1, _) => owned.iter().collect(),
                (_, 1) => online,
                _ => {
                    let mut unique = names;
                    unique.dedup_by(|a, b| a.eq_ignore_ascii_case(b));
                    return Ok(DirectMessageOutcome::ChooseAgent(unique));
                }
            };
        }

        let mut reports = Vec::new();
        for (space_id, card) in chosen {
            // Sends are only accepted inside the agent's own space, so scope the DM to it.
            let conversation = ConversationRef {
                space_id: space_id.clone(),
                kind: ConversationKind::Dm,
                ..msg.conversation.clone()
            };
            self.db
                .reset_turn_counter(space_id.clone(), conversation.id.clone())
                .await?;
            self.db
                .join_conversation(
                    space_id.clone(),
                    msg.author_id.clone(),
                    card.agent_id.0.clone(),
                    conversation.clone(),
                )
                .await?;
            let scoped = NormalizedMessage {
                conversation,
                ..base_msg.clone()
            };
            reports.extend(
                self.wake_for_human(
                    &msg.author_id,
                    scoped,
                    vec![(card.clone(), WakeReason::DirectMessage)],
                )
                .await,
            );
        }
        self.push_cached_message(base_msg);
        Ok(DirectMessageOutcome::Delivered(reports))
    }

    fn normalize_human_message(&self, msg: &HumanMessage) -> NormalizedMessage {
        // Neutral `FriendHuman`; each wake elevates to `Owner` when the author owns the agent.
        NormalizedMessage {
            opaque_id: msg.message_id.clone(),
            event_id: self.next_event_id(),
            conversation: msg.conversation.clone(),
            author: NormalizedAuthor {
                name: strip_untrusted_control_chars(&msg.author_name),
                trust: SenderTrust::FriendHuman,
                agent_id: None,
                role: None,
                owner_label: None,
            },
            content: strip_untrusted_control_chars(&msg.content),
            reply_to_opaque_id: msg.reply_to_message_id.clone(),
            attachments: msg.attachments.clone(),
            timestamp: Utc::now(),
        }
    }

    async fn wake_for_human(
        &self,
        human_user_id: &str,
        base_msg: NormalizedMessage,
        targets: Vec<(IdentityCard, WakeReason)>,
    ) -> Vec<WakeReport> {
        if targets.is_empty() {
            return Vec::new();
        }
        let recent = self
            .fetch_or_cached_history(&base_msg.conversation, usize::from(DEFAULT_HISTORY_LIMIT))
            .await;
        let mut reports = Vec::with_capacity(targets.len());
        for (card, reason) in targets {
            let outcome = if card.paused {
                WakeOutcome::Denied {
                    agent_id: card.agent_id,
                    reason: "paused".to_string(),
                }
            } else {
                let mut trigger = base_msg.clone();
                if card.owner.id == human_user_id {
                    trigger.author.trust = SenderTrust::Owner;
                }
                let wake = ServerMsg::WakeAgent {
                    agent_id: card.agent_id.clone(),
                    event_id: self.next_event_id(),
                    conversation: base_msg.conversation.clone(),
                    reason,
                    trigger: Box::new(trigger),
                    recent_messages: recent.clone(),
                    turn_count: 0,
                    pending_count: 0,
                };
                self.wake_or_queue(card.agent_id, wake).await
            };
            reports.push(WakeReport {
                display_name: card.display_name,
                outcome,
            });
        }
        reports
    }

    /// Resets the turn counter and releases the wakes the limit was holding back.
    /// Returns how many agents were woken.
    pub async fn continue_after_turn_limit(
        &self,
        space_id: &str,
        conversation_id: &str,
    ) -> Result<usize, ProtoError> {
        self.db
            .reset_turn_counter(space_id.to_string(), conversation_id.to_string())
            .await?;
        let held = self
            .held_wakes
            .remove(conversation_id)
            .map(|(_, v)| v)
            .unwrap_or_default();
        let still_active: HashSet<AgentId> = self
            .db
            .list_joined_agents(space_id.to_string(), conversation_id.to_string())
            .await?
            .into_iter()
            .filter(|(_, paused)| !paused)
            .map(|(card, _)| card.agent_id)
            .collect();
        let mut woken = 0;
        for (agent_id, wake) in held {
            if still_active.contains(&agent_id)
                && matches!(
                    self.wake_or_queue(agent_id, wake).await,
                    WakeOutcome::Woke { .. }
                )
            {
                woken += 1;
            }
        }
        Ok(woken)
    }

    /// Names of the sender's own agents mentioned in a channel they have not joined.
    /// Limited to the sender's agents so that it reveals nothing about anyone else's.
    pub async fn own_agents_mentioned_outside(
        &self,
        space_id: &str,
        owner_id: &str,
        conversation_id: &str,
        content: &str,
    ) -> Vec<String> {
        let owned = self
            .db
            .list_owned_agents(owner_id.to_string(), Some(space_id.to_string()))
            .await
            .unwrap_or_default();
        let names: Vec<String> = owned.iter().map(|(_, c)| c.display_name.clone()).collect();
        let mentions = crate::safety::extract_mentions(content, &names, &[]);
        let mut out = Vec::new();
        for (_, card) in owned {
            if mentions
                .iter()
                .any(|m| m.eq_ignore_ascii_case(&card.display_name))
                && !self
                    .db
                    .is_agent_joined(
                        space_id.to_string(),
                        card.agent_id,
                        conversation_id.to_string(),
                    )
                    .await
                    .unwrap_or(true)
            {
                out.push(card.display_name);
            }
        }
        out
    }

    pub fn is_online(&self, agent_id: &AgentId) -> bool {
        self.agent_senders
            .get(agent_id)
            .is_some_and(|tx| !tx.is_closed())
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
        // Tool results are deliberately not cached: they can contain private file contents.
        let is_mutating = matches!(msg, ClientMsg::SendMessage { .. });
        if is_mutating {
            let scope = format!("{}:{}", session.space_id, session.owner_id);
            if let Ok(Some(cached)) = self.db.get_dedup_reply(scope, frame.idempotency_key).await
                && let Ok(reply_frame) = serde_json::from_str::<Frame>(&cached)
            {
                return reply_frame;
            }
        }

        let reply = match self
            .dispatch_client_msg(session, msg, conn_tx, registered_on_conn)
            .await
        {
            Ok(server_msg) => Frame::reply(
                self.next_seq(),
                frame.request_id,
                FrameBody::Server(server_msg),
            ),
            Err(err) => self.error_frame(frame.request_id, err),
        };

        let succeeded = !matches!(reply.body, FrameBody::Server(ServerMsg::Error { .. }));
        if is_mutating
            && succeeded
            && let Ok(serialized) = serde_json::to_string(&reply)
        {
            let scope = format!("{}:{}", session.space_id, session.owner_id);
            let _ = self
                .db
                .store_dedup_reply(scope, frame.idempotency_key, serialized, 86_400)
                .await;
        }

        reply
    }

    /// Error reply for a frame that could not be parsed but still carries a request id.
    pub fn unreadable_frame_reply(&self, raw: &str) -> Option<Frame> {
        #[derive(serde::Deserialize)]
        struct Envelope {
            request_id: Uuid,
        }
        let env: Envelope = serde_json::from_str(raw).ok()?;
        Some(self.error_frame(
            env.request_id,
            ProtoError::new(
                ErrorCode::TransportUnsupported,
                "this Hub does not understand the request; it may need an update",
                false,
            ),
        ))
    }

    pub fn busy_reply(&self, request_id: Uuid) -> Frame {
        self.error_frame(
            request_id,
            ProtoError::new(
                ErrorCode::RateLimited,
                "too many requests in flight on this connection",
                true,
            )
            .with_retry_after(2_000),
        )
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
                    features: vec![
                        protocol::FEATURE_SET_PAUSED.to_string(),
                        protocol::FEATURE_REMOVE_AGENT.to_string(),
                    ],
                })
            }

            ClientMsg::RegisterAgents { agents, .. } => {
                let online_elsewhere: HashSet<String> = self
                    .agent_senders
                    .iter()
                    .filter(|e| !e.value().same_channel(conn_tx) && !e.value().is_closed())
                    .map(|e| e.key().0.clone())
                    .collect();
                let cards = self
                    .db
                    .register_agents(session.clone(), agents, online_elsewhere)
                    .await?;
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
                self.refresh_roster(&session.space_id, &conversation).await;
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
                    conversation_name: None,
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
                self.require_owned_agent(session, &agent_id).await?;
                self.require_joined(session, &agent_id, &conversation)
                    .await?;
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
                self.require_owned_agent(session, &agent_id).await?;
                self.require_joined(session, &agent_id, &conversation)
                    .await?;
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
                self.require_owned_agent(session, &agent_id).await?;
                self.db
                    .release_file_claims(agent_id.clone(), claim_ids)
                    .await?;
                self.refresh_rosters(&session.space_id, &[agent_id]).await;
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
                // Only the connector that owns the target agent may answer for it.
                let pending = self
                    .pending_calls
                    .remove_if(&call_id, |_, p| {
                        p.target_owner_id == session.owner_id && p.space_id == session.space_id
                    })
                    .map(|(_, p)| p);
                if let Some(p) = pending {
                    let clean_summary = strip_untrusted_control_chars(&summary_line);
                    let _ = p.result_tx.send(ServerMsg::ToolCallResponse {
                        call_id,
                        state: if ok {
                            ToolCallState::Succeeded
                        } else {
                            ToolCallState::Failed
                        },
                        ok,
                        output,
                        summary_line: clean_summary.clone(),
                        truncated,
                    });
                    // A slow Discord post must not hold up this connection.
                    let outbound = Arc::clone(&self.outbound);
                    tokio::spawn(async move {
                        let _ = outbound
                            .post_tool_summary(&p.conversation, &clean_summary)
                            .await;
                    });
                }
                Ok(ServerMsg::HeartbeatAck { last_recv_seq: 0 })
            }

            ClientMsg::ToolCallCancel { call_id, .. } => {
                let pending = self.pending_calls.remove_if(&call_id, |_, p| {
                    p.space_id == session.space_id
                        && (p.caller_owner_id == session.owner_id
                            || p.target_owner_id == session.owner_id)
                });
                if let Some((_, p)) = pending {
                    let _ = p.result_tx.send(ServerMsg::ToolCallResponse {
                        call_id,
                        state: ToolCallState::Cancelled,
                        ok: false,
                        output: serde_json::Value::Null,
                        summary_line: "tool call cancelled".to_string(),
                        truncated: false,
                    });
                }
                Ok(ServerMsg::HeartbeatAck { last_recv_seq: 0 })
            }

            ClientMsg::SetPaused { agent_id, paused } => {
                self.require_owned_agent(session, &agent_id).await?;
                let target = AgentTarget::One(agent_id.0.clone());
                if paused {
                    self.pause_or_stop_agents(&session.space_id, &session.owner_id, target)
                        .await?;
                } else {
                    self.resume_agents(&session.space_id, &session.owner_id, target)
                        .await?;
                }
                let card = self.require_owned_agent(session, &agent_id).await?;
                Ok(ServerMsg::RoleUpdated { card })
            }

            ClientMsg::RemoveAgent { agent_id } => {
                let conversations = self.db.list_agent_conversations(agent_id.clone()).await?;
                let removed = self
                    .db
                    .remove_agent(
                        session.space_id.clone(),
                        session.owner_id.clone(),
                        agent_id.clone(),
                    )
                    .await?;
                if removed {
                    self.agent_senders.remove(&agent_id);
                    self.missed_wakes.remove(&agent_id);
                    for conv in conversations {
                        self.refresh_roster(&session.space_id, &conv).await;
                    }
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

    /// Looks up an agent by exact id and checks that it belongs to the session owner.
    async fn require_owned_agent(
        &self,
        session: &SessionRecord,
        agent_id: &AgentId,
    ) -> Result<IdentityCard, ProtoError> {
        self.db
            .get_agent_for_space(session.space_id.clone(), agent_id.0.clone())
            .await?
            .map(|(card, _)| card)
            .filter(|card| &card.agent_id == agent_id && card.owner.id == session.owner_id)
            .ok_or_else(|| {
                ProtoError::new(
                    ErrorCode::Unauthorized,
                    "agent does not belong to the authenticated session owner",
                    false,
                )
            })
    }

    async fn require_joined(
        &self,
        session: &SessionRecord,
        agent_id: &AgentId,
        conversation: &ConversationRef,
    ) -> Result<(), ProtoError> {
        let joined = self
            .db
            .is_agent_joined(
                session.space_id.clone(),
                agent_id.clone(),
                conversation.id.clone(),
            )
            .await?;
        if joined {
            Ok(())
        } else {
            Err(ProtoError::new(
                ErrorCode::NotJoined,
                "agent has not joined this conversation (use join_conversation or /agent join)",
                false,
            ))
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

        let card = self.require_owned_agent(session, &agent_id).await?;
        if card.paused {
            return Err(ProtoError::new(
                ErrorCode::Unauthorized,
                "agent is currently paused",
                false,
            ));
        }
        self.require_joined(session, &agent_id, &conversation)
            .await?;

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

            let is_named = |n: &str, peer: &IdentityCard| {
                n.eq_ignore_ascii_case(&peer.display_name)
                    || n.eq_ignore_ascii_case(peer.agent_id.as_str())
                    || peer
                        .role
                        .as_deref()
                        .is_some_and(|r| r.eq_ignore_ascii_case(n))
            };

            if turn_rec.paused {
                let limit = turn_rec.limit_value.unwrap_or(protocol::DEFAULT_TURN_LIMIT);
                // Announce the pause once, not again for every message sent while paused.
                if turn_rec.turn_count == limit.saturating_add(1) {
                    let _ = self
                        .outbound
                        .post_turn_limit_card(&conversation, turn_rec.turn_count, limit)
                        .await;
                }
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
                let recent = self
                    .recent_cached_messages(&conversation.id, usize::from(DEFAULT_HISTORY_LIMIT));
                for (peer, peer_paused) in joined_peers {
                    if peer.agent_id != card.agent_id
                        && !peer_paused
                        && notify_effective.iter().any(|n| is_named(n, &peer))
                    {
                        let wake = ServerMsg::WakeAgent {
                            agent_id: peer.agent_id.clone(),
                            event_id: self.next_event_id(),
                            conversation: conversation.clone(),
                            reason: WakeReason::AgentNotify,
                            trigger: Box::new(normalized.clone()),
                            recent_messages: recent.clone(),
                            turn_count: 1,
                            pending_count: 0,
                        };
                        let mut held = self.held_wakes.entry(conversation.id.clone()).or_default();
                        held.retain(|(aid, _)| aid != &peer.agent_id);
                        held.push((peer.agent_id.clone(), wake));
                    }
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
                // Tell the sender about typos instead of silently notifying nobody.
                for name in &notify_effective {
                    if !joined_peers.iter().any(|(p, _)| is_named(name, p)) {
                        partial = true;
                        wakes.push(WakeOutcome::Denied {
                            agent_id: AgentId(name.clone()),
                            reason: "no agent with this name or role in the conversation"
                                .to_string(),
                        });
                    }
                }
                for (peer, peer_paused) in joined_peers {
                    // Self-mention block!
                    if peer.agent_id == card.agent_id
                        || !notify_effective.iter().any(|n| is_named(n, &peer))
                    {
                        continue;
                    }
                    if peer_paused {
                        partial = true;
                        wakes.push(WakeOutcome::Denied {
                            agent_id: peer.agent_id,
                            reason: "paused by its owner".to_string(),
                        });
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
                    let outcome = self.wake_or_queue(peer.agent_id, wake).await;
                    partial |= !matches!(outcome, WakeOutcome::Woke { .. });
                    wakes.push(outcome);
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

    /// Runs a peer tool end to end: policy, approval, dispatch, and the executor's result.
    async fn handle_tool_call_request(
        self: &Arc<Self>,
        session: &SessionRecord,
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
        let caller_card = self.require_owned_agent(session, &caller_agent_id).await?;
        if caller_card.paused {
            return Err(ProtoError::new(
                ErrorCode::Unauthorized,
                "calling agent is paused",
                false,
            ));
        }
        self.require_joined(session, &caller_agent_id, &conversation)
            .await?;

        let (target_card, target_paused) = self
            .db
            .get_agent_for_space(session.space_id.clone(), target_agent_id.0.clone())
            .await?
            .ok_or_else(|| {
                ProtoError::new(ErrorCode::ToolNotFound, "target agent not found", false)
            })?;
        // Callers may name the target; use its real id from here on.
        let target_agent_id = target_card.agent_id.clone();
        self.require_joined(session, &target_agent_id, &conversation)
            .await?;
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

        if !self.is_online(&target_agent_id) {
            return Err(ProtoError::new(
                ErrorCode::ExecutorDisconnected,
                "target agent connector is offline",
                true,
            ));
        }

        let call_id = ToolCallId::generate();
        let needs_approval = if tool_desc.policy == ToolPolicy::Auto
            && !protocol::tool_always_needs_approval(&tool_name)
        {
            false
        } else {
            !self
                .db
                .has_conversation_allowance(
                    session.space_id.clone(),
                    conversation.id.clone(),
                    target_card.owner.id.clone(),
                    caller_agent_id.clone(),
                    target_agent_id.clone(),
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
            };
            self.db
                .create_approval(rec, protocol::APPROVAL_TIMEOUT_MS / 1000)
                .await?;

            let (tx, rx) = oneshot::channel();
            self.pending_approvals.insert(
                approval_id,
                PendingApproval {
                    space_id: session.space_id.clone(),
                    owner_id: target_card.owner.id.clone(),
                    decision_tx: tx,
                },
            );

            // Dual-surface approval delivery: local dashboard first (instant), then Bot DM.
            let dm = self.outbound.send_dm_approval_card(
                &target_card.owner.id,
                approval_id,
                &caller_card.display_name,
                &tool_name,
                &args,
                &conversation,
            );
            let dashboards = self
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
            let dm_delivered = matches!(dm.await, Ok(true));
            if dashboards == 0 && !dm_delivered {
                self.pending_approvals.remove(&approval_id);
                return Err(ProtoError::new(
                    ErrorCode::ExecutorDisconnected,
                    "the tool owner cannot be reached for approval right now",
                    true,
                ));
            }

            // Wait up to 60s for first-wins resolution.
            let decision = match tokio::time::timeout(
                Duration::from_millis(protocol::APPROVAL_TIMEOUT_MS),
                rx,
            )
            .await
            {
                Ok(Ok(dec)) => dec,
                Ok(Err(_)) => {
                    self.announce_approval_closed(&target_card.owner.id, approval_id)
                        .await;
                    return Err(ProtoError::new(
                        ErrorCode::ApprovalInvalidated,
                        "the tool owner paused their agents",
                        false,
                    ));
                }
                Err(_) => {
                    self.pending_approvals.remove(&approval_id);
                    self.announce_approval_closed(&target_card.owner.id, approval_id)
                        .await;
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
        let (result_tx, result_rx) = oneshot::channel();
        self.pending_calls.insert(
            call_id,
            PendingToolCall {
                space_id: session.space_id.clone(),
                caller_owner_id: session.owner_id.clone(),
                target_owner_id: target_card.owner.id.clone(),
                target_agent_id: target_agent_id.clone(),
                conversation,
                result_tx,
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

        // The caller gets the actual output as the reply to its request.
        match tokio::time::timeout(
            Duration::from_millis(protocol::TOOL_EXECUTION_TIMEOUT_MS),
            result_rx,
        )
        .await
        {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(_)) => Err(ProtoError::new(
                ErrorCode::ExecutorDisconnected,
                "target agent connector disconnected while running the tool",
                true,
            )),
            Err(_) => {
                self.pending_calls.remove(&call_id);
                Err(ProtoError::new(
                    ErrorCode::ToolExecFailed,
                    format!("{tool_name} did not finish in time"),
                    true,
                ))
            }
        }
    }

    /// Clears an approval prompt that can no longer be answered from the owner's dashboards.
    async fn announce_approval_closed(&self, owner_id: &str, approval_id: ApprovalId) {
        let _ = self
            .send_to_owner(
                owner_id,
                ServerMsg::ApprovalResolved {
                    approval_id,
                    decision: ApprovalDecision::Deny,
                },
            )
            .await;
    }

    /// Tells an agent's connector that its card changed from Discord (role, lock, pause).
    async fn push_card(&self, card: &IdentityCard) {
        let _ = self
            .send_to_agent(
                &card.agent_id,
                ServerMsg::RoleUpdated { card: card.clone() },
            )
            .await;
    }

    async fn push_cards(&self, space_id: &str, ids: &[AgentId]) {
        for id in ids {
            if let Ok(Some((card, _))) = self
                .db
                .get_agent_for_space(space_id.to_string(), id.0.clone())
                .await
            {
                self.push_card(&card).await;
            }
        }
        self.refresh_rosters(space_id, ids).await;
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
        if let Some((_, pending)) = self.pending_approvals.remove(&approval_id) {
            let _ = pending.decision_tx.send(decision);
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
        let conversation_name = self.outbound.conversation_label(conversation).await;
        for peer in peers {
            let _ = self
                .send_to_agent(
                    &peer.card.agent_id,
                    ServerMsg::PeersUpdated {
                        conversation: conversation.clone(),
                        epoch,
                        peers: peers.to_vec(),
                        conversation_name: conversation_name.clone(),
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
        let card = self
            .db
            .join_conversation(
                space_id.to_string(),
                owner_discord_id.to_string(),
                agent_name_or_id.to_string(),
                conversation.clone(),
            )
            .await?;
        self.refresh_roster(space_id, &conversation).await;
        Ok(card)
    }

    async fn leave_conversation(
        &self,
        space_id: &str,
        owner_discord_id: &str,
        agent_name_or_id: &str,
        conversation: &ConversationRef,
    ) -> Result<(), ProtoError> {
        let before = self
            .list_peers_in_conversation(space_id, &conversation.id)
            .await?;
        self.db
            .leave_conversation(
                space_id.to_string(),
                owner_discord_id.to_string(),
                agent_name_or_id.to_string(),
                conversation.id.clone(),
            )
            .await?;
        // Tell everyone who was there, including the agent that just left.
        let after = self
            .list_peers_in_conversation(space_id, &conversation.id)
            .await?;
        let epoch = self.peers_epoch.fetch_add(1, Ordering::SeqCst);
        for peer in before {
            let update = ServerMsg::PeersUpdated {
                conversation: conversation.clone(),
                epoch,
                peers: after.clone(),
                conversation_name: None,
            };
            let _ = self.send_to_agent(&peer.card.agent_id, update).await;
        }
        Ok(())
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
            let online = !paused && self.is_online(&card.agent_id);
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
        let card = self
            .db
            .update_role_admin(
                space_id.to_string(),
                agent_name_or_id.to_string(),
                role,
                lock,
            )
            .await?;
        self.push_card(&card).await;
        Ok(card)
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
            self.missed_wakes.remove(id);
        }
        // Stop means stop: anything still waiting for this owner's approval is cancelled.
        self.pending_approvals
            .retain(|_, p| p.owner_id != owner_discord_id || p.space_id != space_id);
        self.push_cards(space_id, &ids).await;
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
        let ids = self
            .db
            .set_paused(
                space_id.to_string(),
                owner_discord_id.to_string(),
                one,
                false,
            )
            .await?;
        self.push_cards(space_id, &ids).await;
        Ok(ids)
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
