use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use dashmap::DashMap;
use protocol::{
    AgentId, ApprovalId, AttachmentRef, ConversationKind, ConversationRef, ErrorCode, EventId,
    FetchHint, IdentityCard, NormalizedAuthor, NormalizedMessage, ProtoError, SenderTrust,
    strip_untrusted_control_chars, validate_display_name,
};
use secrecy::ExposeSecret;
use serenity::all::{
    ButtonStyle, Cache, Channel, ChannelId, CreateActionRow, CreateAllowedMentions,
    CreateAttachment, CreateButton, CreateMessage, CreateWebhook, ExecuteWebhook, GetMessages,
    GuildId, Http, MessageId, MessageReference, UserId, Webhook,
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
    /// Gateway cache, available once the bot is connected.
    pub cache: OnceLock<Arc<Cache>>,
    /// Resolved webhook per parent channel, so posting costs one request instead of two.
    webhooks: DashMap<ChannelId, Webhook>,
    labels: DashMap<String, String>,
}

impl DiscordOutbound {
    pub fn new(http: Arc<Http>, db: HubDb) -> Arc<Self> {
        Arc::new(Self {
            http,
            db,
            cache: OnceLock::new(),
            webhooks: DashMap::new(),
            labels: DashMap::new(),
        })
    }

    /// The agent that posted a message, if it was one of ours (survives Hub restarts).
    pub async fn lookup_agent_for_message(&self, message_id: MessageId) -> Option<AgentId> {
        self.db
            .agents_for_messages(vec![message_id.get().to_string()])
            .await
            .ok()?
            .into_values()
            .next()
    }

    async fn remember_post(&self, message_id: u64, card: &IdentityCard) -> String {
        let id = message_id.to_string();
        if let Err(e) = self
            .db
            .record_posted_message(id.clone(), card.agent_id.clone())
            .await
        {
            tracing::warn!(error = %e, "could not remember posted message");
        }
        id
    }

    async fn channel_webhook(&self, space_id: &str, channel: ChannelId) -> Option<Webhook> {
        if let Some(hit) = self.webhooks.get(&channel) {
            return Some(hit.value().clone());
        }
        let found = self
            .get_or_create_channel_webhook(space_id, channel)
            .await?;
        self.webhooks.insert(channel, found.clone());
        Some(found)
    }

    async fn forget_webhook(&self, space_id: &str, channel: ChannelId) {
        self.webhooks.remove(&channel);
        let _ = self
            .db
            .delete_webhook(space_id.to_string(), channel.get().to_string())
            .await;
    }

    /// Posts through the bot account when no webhook is available (always the case in DMs).
    /// The agent's name takes part of Discord's 2,000 characters, so the text is split to fit.
    async fn post_as_bot(
        &self,
        channel: ChannelId,
        card: &IdentityCard,
        username: &str,
        text: &str,
        reply_to: Option<u64>,
    ) -> Result<String, ProtoError> {
        let prefix = format!("**{username}:** ");
        let budget = DISCORD_MAX_CHARS - prefix.chars().count();
        let chunks = match split_for_discord(text, budget) {
            SplitOutput::Chunks(chunks) => chunks,
            SplitOutput::Attachment { preview, .. } => vec![preview],
        };
        let mut last = String::new();
        for (idx, chunk) in chunks.iter().enumerate() {
            let mut builder = CreateMessage::new()
                .content(format!("{prefix}{chunk}"))
                .allowed_mentions(CreateAllowedMentions::new());
            if let (0, Some(mid)) = (idx, reply_to) {
                builder = builder.reference_message(
                    MessageReference::from((channel, MessageId::new(mid)))
                        .fail_if_not_exists(false),
                );
            }
            let sent = channel
                .send_message(&self.http, builder)
                .await
                .map_err(discord_err)?;
            last = self.remember_post(sent.id.get(), card).await;
        }
        Ok(last)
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
        reply_to: Option<&str>,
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
        let username = Self::format_webhook_username(card);
        let reply_to = reply_to
            .and_then(|r| r.parse::<u64>().ok())
            .filter(|id| *id != 0);

        let webhook = if conversation.kind == ConversationKind::Dm {
            None
        } else {
            self.channel_webhook(&conversation.space_id, parent_channel)
                .await
        };

        let (chunks, file) = match split_for_discord(&full_text, DISCORD_MAX_CHARS) {
            SplitOutput::Chunks(chunks) => (chunks, None),
            SplitOutput::Attachment {
                preview,
                filename,
                content,
            } => (
                vec![preview],
                Some(CreateAttachment::bytes(content.into_bytes(), filename)),
            ),
        };

        let Some(webhook) = webhook else {
            if let Some(file) = file {
                let builder = CreateMessage::new()
                    .content(format!("**{username}:**\n{}", chunks.concat()))
                    .allowed_mentions(CreateAllowedMentions::new())
                    .add_file(file);
                let sent = target_channel
                    .send_message(&self.http, builder)
                    .await
                    .map_err(discord_err)?;
                return Ok(self.remember_post(sent.id.get(), card).await);
            }
            return self
                .post_as_bot(target_channel, card, &username, &full_text, reply_to)
                .await;
        };

        let mut last_msg_id = String::new();
        for (idx, chunk) in chunks.iter().enumerate() {
            let mut exec = ExecuteWebhook::new()
                .content(chunk)
                .username(&username)
                .allowed_mentions(CreateAllowedMentions::new());
            if let Some(tid) = thread_id {
                exec = exec.in_thread(tid);
            }
            if let Some(ref file) = file {
                exec = exec.add_file(file.clone());
            }
            match webhook.execute(&self.http, true, exec).await {
                Ok(Some(m)) => last_msg_id = self.remember_post(m.id.get(), card).await,
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!(error = %e, "webhook send failed; falling back to bot post");
                    self.forget_webhook(&conversation.space_id, parent_channel)
                        .await;
                    // Everything not yet delivered goes out through the bot account.
                    let rest = if file.is_some() {
                        &full_text
                    } else {
                        &chunks[idx..].join("\n")
                    };
                    return self
                        .post_as_bot(target_channel, card, &username, rest, reply_to)
                        .await;
                }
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
            .label(format!("Continue ({limit} more)"))
            .style(ButtonStyle::Success),
            CreateButton::new(format!(
                "ac_turn_stop:{}:{}",
                conversation.space_id, conversation.id
            ))
            .label("Stop my agents")
            .style(ButtonStyle::Danger),
        ]);
        let msg = CreateMessage::new()
            .content(format!(
                "⏸️ **Agents paused.** They have talked to each other for {} turns in a row without a human. \
                 Continue, or send a message to take over.",
                turn_count.saturating_sub(1)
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
            return Ok(false);
        };

        let args_pretty = serde_json::to_string_pretty(args).unwrap_or_default();
        // Backticks could close the code block and dress up arguments as our own text.
        let args_safe = strip_untrusted_control_chars(&args_pretty).replace('`', "'");
        let args_preview: String = args_safe.chars().take(800).collect();
        let cut_note = if args_safe.chars().count() > 800 {
            "\n⚠️ The arguments are longer than shown. Open your dashboard to read all of them."
        } else {
            ""
        };
        let requester = requester_label.replace('`', "'");

        let row = CreateActionRow::Buttons(vec![
            CreateButton::new(format!("ac_approve:once:{}", approval_id.0))
                .label("Allow once")
                .style(ButtonStyle::Success),
            CreateButton::new(format!("ac_approve:conv:{}", approval_id.0))
                .label("Allow here for 1 hour")
                .style(ButtonStyle::Primary),
            CreateButton::new(format!("ac_approve:deny:{}", approval_id.0))
                .label("Deny")
                .style(ButtonStyle::Danger),
        ]);

        let body = format!(
            "🔐 **{requester}** wants to run `{tool_name}` on your machine, in <#{}>.\n\
            ```json\n{args_preview}\n```{cut_note}\n\
            If you allow it, the output (with known secrets removed) goes to **{requester}**. \
            This request expires in 60 seconds.",
            conversation.id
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
                if let Ok(ch_id) = conversation.id.parse::<u64>() {
                    let hint = CreateMessage::new()
                        .content(format!(
                            "🔐 **{requester}** is waiting for approval to run `{tool_name}`. The tool's owner can answer in their local Agent Connector dashboard."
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

        let posted_by = self
            .db
            .agents_for_messages(raw_msgs.iter().map(|m| m.id.get().to_string()).collect())
            .await
            .unwrap_or_default();

        let normalized = raw_msgs
            .into_iter()
            .enumerate()
            .map(|(idx, m)| {
                let agent_id = posted_by.get(&m.id.get().to_string()).cloned();
                let is_agent = agent_id.is_some() || m.author.bot || m.webhook_id.is_some();
                let trust = if is_agent {
                    SenderTrust::FriendAgent
                } else {
                    SenderTrust::FriendHuman
                };
                let attachments = m.attachments.into_iter().map(attachment_ref).collect();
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
                        name: m.author.global_name.unwrap_or(m.author.name),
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

    async fn conversation_label(&self, conversation: &ConversationRef) -> Option<String> {
        if conversation.kind == ConversationKind::Dm {
            return Some("Direct messages".to_string());
        }
        let channel_id = ChannelId::new(conversation.id.parse::<u64>().ok().filter(|v| *v != 0)?);
        let cached = conversation
            .space_id
            .parse::<u64>()
            .ok()
            .filter(|v| *v != 0)
            .zip(self.cache.get())
            .and_then(|(gid, cache)| {
                let guild = cache.guild(GuildId::new(gid))?;
                guild
                    .channels
                    .get(&channel_id)
                    .or_else(|| guild.threads.iter().find(|t| t.id == channel_id))
                    .map(|c| format!("#{}", c.name))
            });
        if cached.is_some() {
            return cached;
        }
        if let Some(hit) = self.labels.get(&conversation.id) {
            return Some(hit.value().clone());
        }
        let Ok(Channel::Guild(channel)) = self.http.get_channel(channel_id).await else {
            return None;
        };
        let label = format!("#{}", channel.name);
        self.labels.insert(conversation.id.clone(), label.clone());
        Some(label)
    }
}

pub fn attachment_ref(a: serenity::all::Attachment) -> AttachmentRef {
    AttachmentRef {
        id: a.id.get().to_string(),
        original_name: a.filename,
        mime_type: a
            .content_type
            .unwrap_or_else(|| "application/octet-stream".to_string()),
        size_bytes: u64::from(a.size),
        fetch: FetchHint::SignedUrl(a.url),
    }
}

fn discord_err(e: serenity::Error) -> ProtoError {
    ProtoError::new(
        ErrorCode::InternalError,
        format!("Discord rejected the message: {e}"),
        true,
    )
}
