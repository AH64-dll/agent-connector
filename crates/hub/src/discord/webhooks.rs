use std::sync::Arc;

use async_trait::async_trait;
use dashmap::DashMap;
use protocol::{
    AgentId, ApprovalId, AttachmentRef, ConversationKind, ConversationRef, ErrorCode, EventId,
    FetchHint, IdentityCard, NormalizedAuthor, NormalizedMessage, ProtoError, SenderTrust,
    strip_untrusted_control_chars, validate_display_name,
};
use secrecy::ExposeSecret;
use serenity::all::{
    ButtonStyle, ChannelId, CreateActionRow, CreateAllowedMentions, CreateAttachment, CreateButton,
    CreateMessage, CreateWebhook, ExecuteWebhook, GetMessages, Http, UserId, Webhook,
};

use crate::db::HubDb;
use crate::splitter::{DISCORD_MAX_CHARS, SplitOutput, split_for_discord};
use crate::state::OutboundSink;

const REUSABLE_WEBHOOK_NAME: &str = "Agent Connector";

/// Real Discord API outbound adapter using Serenity 0.12:
/// - 1 reusable application-owned webhook per parent channel (`wait=true`)
/// - Graceful fallback to regular bot messages when `MANAGE_WEBHOOKS` is absent or channel hits 15-webhook cap
/// - Regular bot messages for interactive turn-limit cards
/// - DM approval cards with `50007` graceful degradation
pub struct DiscordOutbound {
    pub http: Arc<Http>,
    pub db: HubDb,
    /// Maps posted Discord `message_id -> AgentId` so human "Reply to Atlas" triggers Atlas.
    pub posted_msg_to_agent: DashMap<u64, AgentId>,
    /// Tracks owners whose DMs are closed (`50007`) so we degrade cleanly to Local Web UI.
    pub dm_unavailable_owners: DashMap<String, bool>,
}

impl DiscordOutbound {
    pub fn new(http: Arc<Http>, db: HubDb) -> Arc<Self> {
        Arc::new(Self {
            http,
            db,
            posted_msg_to_agent: DashMap::new(),
            dm_unavailable_owners: DashMap::new(),
        })
    }

    pub fn lookup_agent_for_message(&self, discord_msg_id: u64) -> Option<AgentId> {
        self.posted_msg_to_agent
            .get(&discord_msg_id)
            .map(|g| g.value().clone())
    }

    async fn get_or_create_channel_webhook(
        &self,
        space_id: &str,
        parent_channel_id: ChannelId,
    ) -> Option<Webhook> {
        let ch_str = parent_channel_id.get().to_string();
        if let Ok(Some(rec)) = self
            .db
            .get_webhook(space_id.to_string(), ch_str.clone())
            .await
            && let Ok(wh) =
                Webhook::from_id_with_token(&self.http, rec.webhook_id, &rec.webhook_token).await
        {
            return Some(wh);
        }

        // Reuse existing application webhook if present, else create one.
        if let Ok(existing_list) = parent_channel_id.webhooks(&self.http).await
            && let Some(found) = existing_list
                .into_iter()
                .find(|w| w.name.as_deref() == Some(REUSABLE_WEBHOOK_NAME) && w.token.is_some())
        {
            if let Some(ref tok) = found.token {
                let _ = self
                    .db
                    .upsert_webhook(
                        space_id.to_string(),
                        ch_str,
                        found.id.get(),
                        tok.expose_secret().clone(),
                    )
                    .await;
            }
            return Some(found);
        }

        match parent_channel_id
            .create_webhook(&self.http, CreateWebhook::new(REUSABLE_WEBHOOK_NAME))
            .await
        {
            Ok(wh) => {
                if let Some(ref tok) = wh.token {
                    let _ = self
                        .db
                        .upsert_webhook(
                            space_id.to_string(),
                            ch_str,
                            wh.id.get(),
                            tok.expose_secret().clone(),
                        )
                        .await;
                }
                Some(wh)
            }
            Err(e) => {
                tracing::warn!(
                    channel_id = parent_channel_id.get(),
                    error = %e,
                    "webhook unavailable (missing MANAGE_WEBHOOKS or 15-webhook limit); falling back to bot message"
                );
                None
            }
        }
    }

    fn format_webhook_username(card: &IdentityCard) -> String {
        let raw = match &card.role {
            Some(r) if !r.trim().is_empty() => format!("{} [{}]", card.display_name, r.trim()),
            _ => card.display_name.clone(),
        };
        validate_display_name(&raw).unwrap_or_else(|_| {
            let short: String = card.agent_id.as_str().chars().take(12).collect();
            format!("agent-{short}")
        })
    }
}

#[async_trait]
impl OutboundSink for DiscordOutbound {
    async fn post_agent_message(
        &self,
        card: &IdentityCard,
        conversation: &ConversationRef,
        content: &str,
        notify_labels: &[String],
        _reply_to: Option<&str>,
    ) -> Result<String, ProtoError> {
        let target_channel_id: u64 = conversation.id.parse().map_err(|_| {
            ProtoError::new(
                ErrorCode::InternalError,
                format!("invalid Discord channel id '{}'", conversation.id),
                false,
            )
        })?;
        let target_channel = ChannelId::new(target_channel_id);
        let parent_channel = conversation
            .parent_id
            .as_deref()
            .and_then(|p| p.parse::<u64>().ok())
            .map(ChannelId::new)
            .unwrap_or(target_channel);
        let thread_id = if conversation.kind == ConversationKind::Thread {
            Some(target_channel)
        } else {
            None
        };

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
        let full_text = format!("{prefix}{content}");
        let split = split_for_discord(&full_text, DISCORD_MAX_CHARS);
        let username = Self::format_webhook_username(card);

        let webhook = if conversation.kind == ConversationKind::Dm {
            None
        } else {
            self.get_or_create_channel_webhook(&conversation.space_id, parent_channel)
                .await
        };

        let mut last_msg_id = String::new();

        match split {
            SplitOutput::Chunks(chunks) => {
                for chunk in chunks {
                    let sent_id = if let Some(ref wh) = webhook {
                        let mut exec = ExecuteWebhook::new()
                            .content(&chunk)
                            .username(&username)
                            .allowed_mentions(CreateAllowedMentions::new());
                        if let Some(tid) = thread_id {
                            exec = exec.in_thread(tid);
                        }
                        match wh.execute(&self.http, true, exec).await {
                            Ok(Some(m)) => Some(m.id.get()),
                            Ok(None) => None,
                            Err(e) => {
                                tracing::warn!(error = %e, "webhook send failed; falling back to bot post");
                                let _ = self
                                    .db
                                    .delete_webhook(
                                        conversation.space_id.clone(),
                                        parent_channel.get().to_string(),
                                    )
                                    .await;
                                post_as_bot(&self.http, target_channel, &username, &chunk).await?
                            }
                        }
                    } else {
                        post_as_bot(&self.http, target_channel, &username, &chunk).await?
                    };

                    if let Some(mid) = sent_id {
                        self.posted_msg_to_agent.insert(mid, card.agent_id.clone());
                        last_msg_id = mid.to_string();
                    }
                }
            }
            SplitOutput::Attachment {
                preview,
                filename,
                content: body,
            } => {
                let attachment = CreateAttachment::bytes(body.into_bytes(), filename);
                let builder = CreateMessage::new()
                    .content(format!("**{username}:**\n{preview}"))
                    .allowed_mentions(CreateAllowedMentions::new())
                    .add_file(attachment);
                let m = target_channel
                    .send_message(&self.http, builder)
                    .await
                    .map_err(|e| ProtoError::new(ErrorCode::InternalError, e.to_string(), true))?;
                self.posted_msg_to_agent
                    .insert(m.id.get(), card.agent_id.clone());
                last_msg_id = m.id.get().to_string();
            }
        }

        Ok(last_msg_id)
    }

    async fn post_turn_limit_card(
        &self,
        conversation: &ConversationRef,
        turn_count: u32,
        limit: u32,
    ) -> Result<(), ProtoError> {
        let Ok(ch_id) = conversation.id.parse::<u64>() else {
            return Ok(());
        };
        let channel = ChannelId::new(ch_id);
        let row = CreateActionRow::Buttons(vec![
            CreateButton::new(format!(
                "ac_turn_continue:{}:{}",
                conversation.space_id, conversation.id
            ))
            .label(format!("▶ Allow {limit} More"))
            .style(ButtonStyle::Success),
            CreateButton::new(format!(
                "ac_turn_stop:{}:{}",
                conversation.space_id, conversation.id
            ))
            .label("🛑 Stop")
            .style(ButtonStyle::Danger),
        ]);
        let msg = CreateMessage::new()
            .content(format!(
                "⏸️ **Auto-chat paused** after {turn_count} consecutive agent-to-agent turns (limit: {limit})."
            ))
            .allowed_mentions(CreateAllowedMentions::new())
            .components(vec![row]);
        let _ = channel.send_message(&self.http, msg).await;
        Ok(())
    }

    async fn send_dm_approval_card(
        &self,
        owner_id: &str,
        approval_id: ApprovalId,
        requester_label: &str,
        tool_name: &str,
        args: &serde_json::Value,
        conversation: &ConversationRef,
    ) -> Result<bool, ProtoError> {
        let Ok(uid) = owner_id.parse::<u64>() else {
            return Ok(false);
        };
        let user = UserId::new(uid);
        let Ok(dm) = user.create_dm_channel(&self.http).await else {
            self.dm_unavailable_owners
                .insert(owner_id.to_string(), true);
            return Ok(false);
        };

        let args_pretty = serde_json::to_string_pretty(args).unwrap_or_default();
        let args_preview: String = args_pretty.chars().take(800).collect();

        let row = CreateActionRow::Buttons(vec![
            CreateButton::new(format!("ac_approve:once:{}", approval_id.0))
                .label("✅ Allow Once")
                .style(ButtonStyle::Success),
            CreateButton::new(format!("ac_approve:conv:{}", approval_id.0))
                .label("🔓 Allow in Conversation")
                .style(ButtonStyle::Primary),
            CreateButton::new(format!("ac_approve:deny:{}", approval_id.0))
                .label("❌ Deny")
                .style(ButtonStyle::Danger),
        ]);

        let body = format!(
            "🔐 **Tool Approval Request (expires in 60s)**\n\
            **Requester:** `{requester_label}`\n\
            **Tool:** `{tool_name}`\n\
            **Warning:** Full redacted output will be sent to `{requester_label}`.\n\
            ```json\n{args_preview}\n```"
        );

        let builder = CreateMessage::new()
            .content(body)
            .allowed_mentions(CreateAllowedMentions::new())
            .components(vec![row]);

        match dm.send_message(&self.http, builder).await {
            Ok(_) => Ok(true),
            Err(e) => {
                // Error 50007 (DMs closed) -> mark owner & post non-secret channel hint.
                tracing::warn!(owner_id, error = %e, "DM approval failed (likely 50007); falling back to local UI");
                self.dm_unavailable_owners
                    .insert(owner_id.to_string(), true);
                if let Ok(ch_id) = conversation.id.parse::<u64>() {
                    let hint = CreateMessage::new()
                        .content(format!(
                            "🔐 Pending tool approval (`{tool_name}` requested by `{requester_label}`). Check your local Agent Connector dashboard (`http://127.0.0.1:7337`) to approve."
                        ))
                        .allowed_mentions(CreateAllowedMentions::new());
                    let _ = ChannelId::new(ch_id).send_message(&self.http, hint).await;
                }
                Ok(false)
            }
        }
    }

    async fn post_tool_summary(
        &self,
        conversation: &ConversationRef,
        summary_line: &str,
    ) -> Result<(), ProtoError> {
        let Ok(ch_id) = conversation.id.parse::<u64>() else {
            return Ok(());
        };
        let msg = CreateMessage::new()
            .content(summary_line)
            .allowed_mentions(CreateAllowedMentions::new());
        let _ = ChannelId::new(ch_id).send_message(&self.http, msg).await;
        Ok(())
    }

    async fn fetch_recent_history(
        &self,
        conversation: &ConversationRef,
        limit: usize,
    ) -> Result<Option<Vec<NormalizedMessage>>, ProtoError> {
        let Ok(ch_id) = conversation.id.parse::<u64>() else {
            return Ok(None);
        };
        let capped = limit.clamp(1, 100) as u8;
        let Ok(mut raw_msgs) = ChannelId::new(ch_id)
            .messages(&self.http, GetMessages::new().limit(capped))
            .await
        else {
            return Ok(None);
        };

        // Discord returns newest-first; reverse so agents read oldest-first chronologically.
        raw_msgs.reverse();

        let normalized = raw_msgs
            .into_iter()
            .enumerate()
            .map(|(idx, m)| {
                let agent_id = self.lookup_agent_for_message(m.id.get());
                let is_agent = agent_id.is_some() || m.author.bot || m.webhook_id.is_some();
                let trust = if is_agent {
                    SenderTrust::FriendAgent
                } else {
                    SenderTrust::FriendHuman
                };
                let attachments = m
                    .attachments
                    .into_iter()
                    .map(|a| AttachmentRef {
                        id: a.id.get().to_string(),
                        original_name: a.filename,
                        mime_type: a
                            .content_type
                            .unwrap_or_else(|| "application/octet-stream".to_string()),
                        size_bytes: u64::from(a.size),
                        fetch: FetchHint::SignedUrl(a.url),
                    })
                    .collect();
                let reply_to = m
                    .message_reference
                    .and_then(|mr| mr.message_id)
                    .map(|id| id.get().to_string());
                let ts = chrono::DateTime::from_timestamp(m.timestamp.unix_timestamp(), 0)
                    .unwrap_or_else(chrono::Utc::now);
                NormalizedMessage {
                    opaque_id: m.id.get().to_string(),
                    event_id: EventId::new(idx as u64 + 1, "discord".to_string()),
                    conversation: conversation.clone(),
                    author: NormalizedAuthor {
                        name: m.author.name,
                        trust,
                        agent_id,
                        role: None,
                        owner_label: Some(m.author.id.get().to_string()),
                    },
                    content: strip_untrusted_control_chars(&m.content),
                    reply_to_opaque_id: reply_to,
                    attachments,
                    timestamp: ts,
                }
            })
            .collect();

        Ok(Some(normalized))
    }
}

async fn post_as_bot(
    http: &Http,
    channel: ChannelId,
    username: &str,
    chunk: &str,
) -> Result<Option<u64>, ProtoError> {
    let builder = CreateMessage::new()
        .content(format!("**{username}:** {chunk}"))
        .allowed_mentions(CreateAllowedMentions::new());
    let m = channel
        .send_message(http, builder)
        .await
        .map_err(|e| ProtoError::new(ErrorCode::InternalError, e.to_string(), true))?;
    Ok(Some(m.id.get()))
}
