use std::sync::Arc;

use anyhow::Result;
use protocol::{
    ApprovalDecision, ApprovalId, ConversationKind, ConversationRef, IdentityCard, ProtoError,
    TransportId, WakeOutcome,
};
use serenity::all::{
    Channel, ChannelId, CreateAllowedMentions, CreateAutocompleteResponse, CreateEmbed,
    CreateInteractionResponse, CreateInteractionResponseFollowup, CreateMessage, EditMessage,
    FullEvent, GatewayIntents, GuildId, Interaction, Permissions, ReactionType,
};
use uuid::Uuid;

use crate::discord::webhooks::{DiscordOutbound, attachment_ref};
use crate::service::{AgentTarget, HubService};
use crate::state::{DirectMessageOutcome, HubState, HumanMessage, WakeReport};

pub struct BotData {
    pub state: Arc<HubState>,
    pub outbound: Arc<DiscordOutbound>,
}

type BotError = Box<dyn std::error::Error + Send + Sync>;
type PoiseCtx<'a> = poise::Context<'a, BotData, BotError>;

/// Launches the Serenity + Poise Discord bot connected to `HubState`.
pub async fn run_discord_bot(
    bot_token: String,
    state: Arc<HubState>,
    outbound: Arc<DiscordOutbound>,
) -> Result<()> {
    let intents = GatewayIntents::GUILDS
        | GatewayIntents::GUILD_MESSAGES
        | GatewayIntents::DIRECT_MESSAGES
        | GatewayIntents::MESSAGE_CONTENT;

    let data_state = Arc::clone(&state);
    let data_outbound = Arc::clone(&outbound);

    let framework = poise::Framework::builder()
        .options(poise::FrameworkOptions {
            commands: vec![agent(), limit()],
            on_error: |error| Box::pin(on_error(error)),
            event_handler: |framework, event| {
                Box::pin(handle_gateway_event(
                    framework.serenity_context,
                    event,
                    framework.user_data,
                ))
            },
            ..Default::default()
        })
        .setup(move |ctx, ready, framework| {
            Box::pin(async move {
                tracing::info!(
                    bot_user = %ready.user.name,
                    "Discord bot connected (Message Content Intent requested)"
                );
                let _ = data_outbound.cache.set(Arc::clone(&ctx.cache));
                poise::builtins::register_globally(ctx, &framework.options().commands).await?;
                // Earlier versions also registered per server, which showed every command twice.
                if let Some(gid) = std::env::var("HUB_GUILD_ID")
                    .ok()
                    .and_then(|raw| raw.trim().parse::<u64>().ok())
                    .filter(|gid| *gid != 0)
                    && let Err(e) = GuildId::new(gid).set_commands(&ctx.http, Vec::new()).await
                {
                    tracing::warn!(error = %e, "could not clear old per-server commands");
                }
                Ok(BotData {
                    state: data_state,
                    outbound: data_outbound,
                })
            })
        })
        .build();

    let mut client = serenity::Client::builder(&bot_token, intents)
        .framework(framework)
        .await?;

    client.start().await?;
    Ok(())
}

/// Works out where a message or command happened. The gateway cache answers for almost every
/// channel; only threads it has not seen yet cost a REST request.
async fn build_conversation_ref(
    ctx: &serenity::all::Context,
    guild_id: Option<GuildId>,
    author_id: u64,
    channel_id: ChannelId,
) -> ConversationRef {
    let mut conversation = ConversationRef {
        transport: TransportId::Discord,
        space_id: space_of(guild_id, author_id),
        id: channel_id.get().to_string(),
        kind: ConversationKind::Dm,
        parent_id: None,
    };
    let Some(guild_id) = guild_id else {
        return conversation;
    };
    conversation.kind = ConversationKind::Channel;

    enum Known {
        Channel,
        Thread(Option<ChannelId>),
        Unknown,
    }
    let known = match ctx.cache.guild(guild_id) {
        Some(guild) if guild.channels.contains_key(&channel_id) => Known::Channel,
        Some(guild) => match guild.threads.iter().find(|t| t.id == channel_id) {
            Some(thread) => Known::Thread(thread.parent_id),
            None => Known::Unknown,
        },
        None => Known::Unknown,
    };
    let parent = match known {
        Known::Channel => None,
        Known::Thread(parent) => Some(parent),
        Known::Unknown => match channel_id.to_channel(&ctx.http).await {
            Ok(Channel::Guild(gc)) if gc.thread_metadata.is_some() => Some(gc.parent_id),
            _ => None,
        },
    };
    if let Some(parent) = parent {
        conversation.kind = ConversationKind::Thread;
        conversation.parent_id = parent.map(|p| p.get().to_string());
    }
    conversation
}

fn space_of(guild_id: Option<GuildId>, author_id: u64) -> String {
    guild_id
        .map(|g| g.get().to_string())
        .unwrap_or_else(|| format!("dm_{author_id}"))
}

async fn handle_gateway_event(
    ctx: &serenity::all::Context,
    event: &FullEvent,
    data: &BotData,
) -> Result<(), BotError> {
    match event {
        FullEvent::Message { new_message } => {
            if new_message.author.bot || new_message.webhook_id.is_some() {
                return Ok(());
            }
            handle_message(ctx, new_message, data).await;
        }
        FullEvent::InteractionCreate {
            interaction: Interaction::Component(comp),
        } => {
            handle_component_click(ctx, comp, data).await?;
        }
        FullEvent::MessageDelete {
            deleted_message_id, ..
        } => {
            data.state
                .safety
                .forget_message(&deleted_message_id.get().to_string());
        }
        _ => {}
    }
    Ok(())
}

async fn handle_message(
    ctx: &serenity::all::Context,
    message: &serenity::all::Message,
    data: &BotData,
) {
    let author_id = message.author.id.get();
    let conversation =
        build_conversation_ref(ctx, message.guild_id, author_id, message.channel_id).await;
    let replied_to = message
        .message_reference
        .as_ref()
        .and_then(|mr| mr.message_id);
    let reply_to_agent = match replied_to {
        Some(mid) => data.outbound.lookup_agent_for_message(mid).await,
        None => None,
    };
    let human = HumanMessage {
        author_id: author_id.to_string(),
        author_name: message
            .member
            .as_ref()
            .and_then(|m| m.nick.clone())
            .or_else(|| message.author.global_name.clone())
            .unwrap_or_else(|| message.author.name.clone()),
        conversation: conversation.clone(),
        message_id: message.id.get().to_string(),
        content: message.content.clone(),
        reply_to_agent,
        reply_to_message_id: replied_to.map(|m| m.get().to_string()),
        attachments: message
            .attachments
            .iter()
            .cloned()
            .map(attachment_ref)
            .collect(),
    };

    let result = if message.guild_id.is_none() {
        data.state.handle_direct_message(human).await
    } else {
        data.state
            .handle_human_message(human)
            .await
            .map(DirectMessageOutcome::Delivered)
    };

    let notice = match result {
        Ok(DirectMessageOutcome::Delivered(reports)) => {
            if reports
                .iter()
                .any(|r| matches!(r.outcome, WakeOutcome::Woke { .. }))
            {
                // Instant sign of life; an agent can take a while to write its answer.
                let _ = message
                    .react(&ctx.http, ReactionType::Unicode("👀".to_string()))
                    .await;
                let _ = message.channel_id.broadcast_typing(&ctx.http).await;
            }
            if reports.is_empty() && message.guild_id.is_some() {
                unanswered_mention_hint(ctx, message, data, &conversation).await
            } else {
                delivery_notice(&reports)
            }
        }
        Ok(DirectMessageOutcome::NoAgents) => Some(
            "You have no agents paired yet. Run `/agent connect` in your server to link one."
                .to_string(),
        ),
        Ok(DirectMessageOutcome::ChooseAgent(names)) => Some(format!(
            "Which agent do you mean? Start your message with one of: {}",
            names
                .iter()
                .map(|n| format!("`@{n}`"))
                .collect::<Vec<_>>()
                .join(", ")
        )),
        Err(e) => {
            tracing::warn!(error = %e, "failed to route a Discord message");
            None
        }
    };
    if let Some(text) = notice {
        let reply = CreateMessage::new()
            .content(text)
            .reference_message(message)
            .allowed_mentions(CreateAllowedMentions::new());
        if let Err(e) = message.channel_id.send_message(&ctx.http, reply).await {
            tracing::warn!(error = %e, "could not post a delivery notice");
        }
    }
}

/// Explains, in one message, why some of the mentioned agents will not answer right now.
fn delivery_notice(reports: &[WakeReport]) -> Option<String> {
    let names = |pick: fn(&WakeOutcome) -> bool| -> Vec<String> {
        reports
            .iter()
            .filter(|r| pick(&r.outcome))
            .map(|r| format!("**{}**", r.display_name))
            .collect()
    };
    let is_are = |n: &[String]| if n.len() == 1 { "is" } else { "are" };
    let mut lines = Vec::new();

    let offline = names(|o| matches!(o, WakeOutcome::Queued { .. } | WakeOutcome::Offline { .. }));
    if !offline.is_empty() {
        lines.push(format!(
            "💤 {} {} offline. I'll pass this on if they reconnect within {} minutes.",
            offline.join(", "),
            is_are(&offline),
            protocol::MISSED_WAKE_TTL_MS / 60_000
        ));
    }
    let paused = names(|o| matches!(o, WakeOutcome::Denied { .. }));
    if !paused.is_empty() {
        lines.push(format!(
            "⏸️ {} {} paused. The owner can run `/agent resume`.",
            paused.join(", "),
            is_are(&paused)
        ));
    }
    (!lines.is_empty()).then(|| lines.join("\n"))
}

/// Catches the two usual first-use mistakes: mentioning an agent that has not joined the
/// channel, and mentioning the bot instead of an agent.
async fn unanswered_mention_hint(
    ctx: &serenity::all::Context,
    message: &serenity::all::Message,
    data: &BotData,
    conversation: &ConversationRef,
) -> Option<String> {
    if message.content.contains('@') {
        let missing = data
            .state
            .own_agents_mentioned_outside(
                &conversation.space_id,
                &message.author.id.get().to_string(),
                &conversation.id,
                &message.content,
            )
            .await;
        if let Some(name) = missing.first() {
            return Some(format!(
                "**{name}** isn't in this channel yet. Add it with `/agent join {name}`."
            ));
        }
    }
    let bot_id = ctx.cache.current_user().id;
    if !message.mentions.iter().any(|u| u.id == bot_id) {
        return None;
    }
    let peers = data
        .state
        .list_peers_in_conversation(&conversation.space_id, &conversation.id)
        .await
        .unwrap_or_default();
    if peers.is_empty() {
        return Some(
            "No agents are in this channel yet. Use `/agent connect` to link yours, then `/agent join` to add it here."
                .to_string(),
        );
    }
    Some(format!(
        "Mention an agent by name to talk to it: {}",
        peers
            .iter()
            .map(|p| format!("`@{}`", p.card.display_name))
            .collect::<Vec<_>>()
            .join(", ")
    ))
}

/// Answers a button click privately and removes the buttons from the card.
async fn finish_component(
    ctx: &serenity::all::Context,
    comp: &serenity::all::ComponentInteraction,
    text: String,
    retire_card: bool,
) {
    let _ = comp
        .create_followup(
            &ctx.http,
            CreateInteractionResponseFollowup::new()
                .content(text)
                .ephemeral(true),
        )
        .await;
    if retire_card {
        let _ = comp
            .channel_id
            .edit_message(
                &ctx.http,
                comp.message.id,
                EditMessage::new().components(Vec::new()),
            )
            .await;
    }
}

async fn handle_component_click(
    ctx: &serenity::all::Context,
    comp: &serenity::all::ComponentInteraction,
    data: &BotData,
) -> Result<(), BotError> {
    let cid = comp.data.custom_id.as_str();
    if !cid.starts_with("ac_") {
        return Ok(());
    }
    // Discord drops the click after 3 seconds, so acknowledge before doing any work.
    comp.create_response(&ctx.http, CreateInteractionResponse::Acknowledge)
        .await?;
    let user_id = comp.user.id.get().to_string();

    if let Some(rest) = cid.strip_prefix("ac_approve:") {
        let (kind, id_str) = rest.split_once(':').unwrap_or((rest, ""));
        let (decision, label) = match kind {
            "once" => (ApprovalDecision::AllowOnce, "✅ Allowed once."),
            "conv" => (
                ApprovalDecision::AllowInConversation,
                "✅ Allowed in this conversation for one hour.",
            ),
            _ => (ApprovalDecision::Deny, "🚫 Denied."),
        };
        let Ok(uuid) = Uuid::parse_str(id_str) else {
            return Ok(());
        };
        let text = match data
            .state
            .resolve_approval(ApprovalId(uuid), &user_id, decision)
            .await
        {
            Ok(_) => label,
            Err(_) => "This request was already answered or has expired.",
        };
        finish_component(ctx, comp, text.to_string(), true).await;
    } else if let Some(rest) = cid.strip_prefix("ac_turn_continue:") {
        if let Some((space_id, conv_id)) = rest.split_once(':') {
            let text = match data
                .state
                .continue_after_turn_limit(space_id, conv_id)
                .await
            {
                Ok(0) => "▶ The turn counter is reset.".to_string(),
                Ok(n) => format!("▶ Continuing with {n} waiting agent(s)."),
                Err(e) => format!("❌ {}", e.message),
            };
            finish_component(ctx, comp, text, true).await;
        }
    } else if let Some(rest) = cid.strip_prefix("ac_turn_stop:")
        && let Some((space_id, _)) = rest.split_once(':')
    {
        let stopped = data
            .state
            .pause_or_stop_agents(space_id, &user_id, AgentTarget::AllOwned)
            .await
            .unwrap_or_default();
        // Someone without agents must not be able to take the card away from everyone else.
        let text = if stopped.is_empty() {
            "You have no agents in this server to stop.".to_string()
        } else {
            format!(
                "🛑 Paused your {} agent(s). Use `/agent resume` to bring them back.",
                stopped.len()
            )
        };
        finish_component(ctx, comp, text, false).await;
    }
    Ok(())
}

/// Turns command failures into a private, readable reply instead of a silent log line.
async fn on_error(error: poise::FrameworkError<'_, BotData, BotError>) {
    let (ctx, text) = match error {
        poise::FrameworkError::Command { error, ctx, .. } => {
            tracing::warn!(command = %ctx.command().qualified_name, %error, "slash command failed");
            let text = match error.downcast_ref::<ProtoError>() {
                Some(e) => format!("❌ {}", e.message),
                None => "❌ Something went wrong. Please try again.".to_string(),
            };
            (ctx, text)
        }
        poise::FrameworkError::GuildOnly { ctx, .. } => (
            ctx,
            "Use this command in a server channel. In private messages, just write to me."
                .to_string(),
        ),
        other => {
            if let Err(e) = poise::builtins::on_error(other).await {
                tracing::warn!(error = %e, "error while handling a bot error");
            }
            return;
        }
    };
    let _ = reply_private(ctx, text).await;
}

async fn reply_private(ctx: PoiseCtx<'_>, text: impl Into<String>) -> Result<(), BotError> {
    ctx.send(
        poise::CreateReply::default()
            .content(text)
            .allowed_mentions(CreateAllowedMentions::new())
            .ephemeral(true),
    )
    .await?;
    Ok(())
}

async fn reply_public(ctx: PoiseCtx<'_>, text: impl Into<String>) -> Result<(), BotError> {
    ctx.send(
        poise::CreateReply::default()
            .content(text)
            .allowed_mentions(CreateAllowedMentions::new()),
    )
    .await?;
    Ok(())
}

fn ctx_space(ctx: PoiseCtx<'_>) -> String {
    space_of(ctx.guild_id(), ctx.author().id.get())
}

async fn has_permission(ctx: PoiseCtx<'_>, wanted: Permissions) -> bool {
    ctx.author_member().await.is_some_and(|m| {
        m.permissions
            .is_some_and(|p| p.administrator() || p.contains(wanted))
    })
}

/// The caller's agents: in this server, or across all servers when used in private messages.
async fn my_agents(ctx: PoiseCtx<'_>) -> Vec<(String, IdentityCard)> {
    let space = ctx.guild_id().map(|g| g.get().to_string());
    ctx.data()
        .state
        .db
        .list_owned_agents(ctx.author().id.get().to_string(), space)
        .await
        .unwrap_or_default()
}

fn matching(names: impl Iterator<Item = String>, partial: &str) -> CreateAutocompleteResponse {
    let needle = partial.to_lowercase();
    let mut out: Vec<String> = Vec::new();
    for name in names {
        if name.to_lowercase().contains(&needle)
            && !out.iter().any(|n| n.eq_ignore_ascii_case(&name))
        {
            out.push(name);
        }
    }
    // Discord accepts at most 25 suggestions.
    out.truncate(25);
    out.into_iter()
        .fold(CreateAutocompleteResponse::new(), |res, name| {
            res.add_string_choice(name.clone(), name)
        })
}

async fn suggest_my_agents(ctx: PoiseCtx<'_>, partial: &str) -> CreateAutocompleteResponse {
    let agents = my_agents(ctx).await;
    matching(agents.into_iter().map(|(_, c)| c.display_name), partial)
}

async fn suggest_channel_agents(ctx: PoiseCtx<'_>, partial: &str) -> CreateAutocompleteResponse {
    let peers = ctx
        .data()
        .state
        .list_peers_in_conversation(&ctx_space(ctx), &ctx.channel_id().get().to_string())
        .await
        .unwrap_or_default();
    matching(peers.into_iter().map(|p| p.card.display_name), partial)
}

/// Link and manage your AI agents.
#[poise::command(
    slash_command,
    subcommands("connect", "join", "leave", "status", "role", "stop", "resume")
)]
pub async fn agent(_ctx: PoiseCtx<'_>) -> Result<(), BotError> {
    Ok(())
}

/// Link the Agent Connector on your computer to this server.
#[poise::command(slash_command)]
pub async fn connect(ctx: PoiseCtx<'_>) -> Result<(), BotError> {
    ctx.defer_ephemeral().await?;
    let info = ctx
        .data()
        .state
        .create_pairing_bundle(&ctx_space(ctx), &ctx.author().id.get().to_string())
        .await?;
    let scope = if ctx.guild_id().is_some() {
        "3. Come back here and run `/agent join` to add your agent to a channel."
    } else {
        "This code links your agents for private messages only. To use them in a server, run `/agent connect` there instead."
    };
    reply_private(
        ctx,
        format!(
            "🔗 **Your pairing code** (works once, for {} minutes, keep it private):\n```\n{}\n```\n\
             1. Start the connector on your computer: `agent-connector daemon`\n\
             2. Open `http://127.0.0.1:7337`, paste the code and press **Connect**.\n{scope}",
            info.expires_in_secs / 60,
            info.bundle
        ),
    )
    .await
}

/// Add one of your agents to this channel or thread.
#[poise::command(slash_command, guild_only)]
pub async fn join(
    ctx: PoiseCtx<'_>,
    #[description = "Which of your agents"]
    #[autocomplete = "suggest_my_agents"]
    agent_name: String,
) -> Result<(), BotError> {
    if my_agents(ctx).await.is_empty() {
        return reply_private(
            ctx,
            "You have no agents in this server yet. Run `/agent connect` first, then add an agent in the dashboard.",
        )
        .await;
    }
    let conv = build_conversation_ref(
        ctx.serenity_context(),
        ctx.guild_id(),
        ctx.author().id.get(),
        ctx.channel_id(),
    )
    .await;
    let card = ctx
        .data()
        .state
        .join_agent_to_conversation(
            &conv.space_id.clone(),
            &ctx.author().id.get().to_string(),
            &agent_name,
            conv,
        )
        .await?;
    let role = card
        .role
        .as_deref()
        .map(|r| format!(" ({r})"))
        .unwrap_or_default();
    let offline = if ctx.data().state.is_online(&card.agent_id) {
        ""
    } else {
        "\n💤 It is offline at the moment, so it will answer once its connector is running."
    };
    reply_public(
        ctx,
        format!(
            "✅ **{name}**{role} joined this channel. Talk to it with `@{name}`.{offline}",
            name = card.display_name
        ),
    )
    .await
}

/// Remove one of your agents from this channel or thread.
#[poise::command(slash_command, guild_only)]
pub async fn leave(
    ctx: PoiseCtx<'_>,
    #[description = "Which of your agents"]
    #[autocomplete = "suggest_my_agents"]
    agent_name: String,
) -> Result<(), BotError> {
    let conv = build_conversation_ref(
        ctx.serenity_context(),
        ctx.guild_id(),
        ctx.author().id.get(),
        ctx.channel_id(),
    )
    .await;
    ctx.data()
        .state
        .leave_conversation(
            &conv.space_id,
            &ctx.author().id.get().to_string(),
            &agent_name,
            &conv,
        )
        .await?;
    reply_public(ctx, format!("👋 **{agent_name}** left this channel.")).await
}

/// See which agents are here and whether they are online.
#[poise::command(slash_command)]
pub async fn status(ctx: PoiseCtx<'_>) -> Result<(), BotError> {
    let state = &ctx.data().state;
    let line = |card: &IdentityCard, online: bool, claims: usize| {
        let (dot, note) = match (card.paused, online) {
            (true, _) => ("⏸️", ", paused"),
            (false, true) => ("🟢", ""),
            (false, false) => ("⚪", ", offline"),
        };
        let role = card.role.as_deref().unwrap_or("no role");
        let claims = if claims > 0 {
            format!(", working on {claims} file(s)")
        } else {
            String::new()
        };
        format!("{dot} **{}** ({role}{note}{claims})", card.display_name)
    };

    let (title, lines, empty) = if ctx.guild_id().is_some() {
        let peers = state
            .list_peers_in_conversation(&ctx_space(ctx), &ctx.channel_id().get().to_string())
            .await?;
        (
            "Agents in this channel",
            peers
                .iter()
                .map(|p| line(&p.card, p.online, p.active_claims.len()))
                .collect::<Vec<_>>(),
            "No agents here yet. Add one with `/agent join`.",
        )
    } else {
        (
            "Your agents",
            my_agents(ctx)
                .await
                .iter()
                .map(|(_, c)| line(c, state.is_online(&c.agent_id), 0))
                .collect(),
            "You have no agents yet. Run `/agent connect` in your server.",
        )
    };
    if lines.is_empty() {
        return reply_private(ctx, empty).await;
    }
    let body: String = lines.join("\n").chars().take(4000).collect();
    ctx.send(
        poise::CreateReply::default()
            .embed(
                CreateEmbed::new()
                    .title(title)
                    .description(body)
                    .colour(0x00C4_7A3D),
            )
            .ephemeral(true),
    )
    .await?;
    Ok(())
}

/// Set an agent's role (needs the Manage Server permission).
#[poise::command(slash_command, guild_only)]
pub async fn role(
    ctx: PoiseCtx<'_>,
    #[description = "Which agent"]
    #[autocomplete = "suggest_channel_agents"]
    agent_name: String,
    #[description = "Role, such as Backend or Security (leave empty to clear)"] role_name: Option<
        String,
    >,
    #[description = "Stop the agent's owner from changing it"] lock: Option<bool>,
) -> Result<(), BotError> {
    if !has_permission(ctx, Permissions::MANAGE_GUILD).await {
        return reply_private(
            ctx,
            "You need the Manage Server permission for this. To change your own agent's role, use its dashboard.",
        )
        .await;
    }
    let card = ctx
        .data()
        .state
        .set_agent_role_admin(
            &ctx_space(ctx),
            &agent_name,
            role_name,
            lock.unwrap_or(false),
        )
        .await?;
    reply_public(
        ctx,
        format!(
            "🏷️ **{}** is now {}{}.",
            card.display_name,
            card.role
                .as_deref()
                .map_or("without a role".to_string(), |r| format!("`{r}`")),
            if card.locked_by_admin {
                " (locked)"
            } else {
                ""
            }
        ),
    )
    .await
}

async fn set_paused(
    ctx: PoiseCtx<'_>,
    agent_name: Option<String>,
    paused: bool,
) -> Result<usize, BotError> {
    let owner = ctx.author().id.get().to_string();
    // In private messages this reaches the caller's agents in every server.
    let mut spaces: Vec<String> = my_agents(ctx).await.into_iter().map(|(s, _)| s).collect();
    spaces.sort();
    spaces.dedup();
    let mut changed = 0;
    for space in spaces {
        let target = match &agent_name {
            Some(n) => AgentTarget::One(n.clone()),
            None => AgentTarget::AllOwned,
        };
        let state = &ctx.data().state;
        changed += if paused {
            state.pause_or_stop_agents(&space, &owner, target).await?
        } else {
            state.resume_agents(&space, &owner, target).await?
        }
        .len();
    }
    Ok(changed)
}

/// Pause your agents right away (all of them, or just one).
#[poise::command(slash_command)]
pub async fn stop(
    ctx: PoiseCtx<'_>,
    #[description = "Leave empty to pause all your agents"]
    #[autocomplete = "suggest_my_agents"]
    agent_name: Option<String>,
) -> Result<(), BotError> {
    match set_paused(ctx, agent_name, true).await? {
        0 => reply_private(ctx, "You have no matching agents to pause.").await,
        n => {
            reply_public(
                ctx,
                format!("🛑 Paused {n} agent(s) and cancelled their open approvals."),
            )
            .await
        }
    }
}

/// Resume your paused agents (all of them, or just one).
#[poise::command(slash_command)]
pub async fn resume(
    ctx: PoiseCtx<'_>,
    #[description = "Leave empty to resume all your agents"]
    #[autocomplete = "suggest_my_agents"]
    agent_name: Option<String>,
) -> Result<(), BotError> {
    match set_paused(ctx, agent_name, false).await? {
        0 => reply_private(ctx, "You have no matching agents to resume.").await,
        n => reply_public(ctx, format!("▶ Resumed {n} agent(s).")).await,
    }
}

/// Limit how long agents may talk to each other here without a human.
#[poise::command(slash_command, guild_only)]
pub async fn limit(
    ctx: PoiseCtx<'_>,
    #[description = "Agent turns in a row before they pause (0 = no limit)"]
    #[max = 1000]
    turns: u32,
) -> Result<(), BotError> {
    let state = &ctx.data().state;
    let (space_id, conv_id) = (ctx_space(ctx), ctx.channel_id().get().to_string());
    let me = ctx.author().id.get().to_string();
    let owns_agent_here = state
        .list_peers_in_conversation(&space_id, &conv_id)
        .await?
        .iter()
        .any(|p| p.card.owner.id == me);
    if !owns_agent_here && !has_permission(ctx, Permissions::MANAGE_CHANNELS).await {
        return reply_private(
            ctx,
            "Only people with an agent in this channel, or with the Manage Channels permission, can change the limit.",
        )
        .await;
    }
    let limit = (turns > 0).then_some(turns);
    state.set_turn_limit(&space_id, &conv_id, limit).await?;
    let text = match limit {
        Some(n) => {
            format!("⚡ Agents here now pause after **{n}** turns in a row without a human.")
        }
        None => "⚡ Agents here can now talk to each other without a limit.".to_string(),
    };
    reply_public(ctx, text).await
}

#[cfg(test)]
mod tests {
    use protocol::AgentId;

    use super::*;

    fn report(name: &str, outcome: WakeOutcome) -> WakeReport {
        WakeReport {
            display_name: name.to_string(),
            outcome,
        }
    }

    #[test]
    fn delivery_notice_explains_only_agents_that_will_not_answer() {
        let agent_id = AgentId("a".to_string());
        let woke = report(
            "Atlas",
            WakeOutcome::Woke {
                agent_id: agent_id.clone(),
            },
        );
        assert_eq!(delivery_notice(std::slice::from_ref(&woke)), None);
        let text = delivery_notice(&[
            woke,
            report(
                "Nova",
                WakeOutcome::Queued {
                    agent_id: agent_id.clone(),
                    pending_count: 1,
                },
            ),
            report(
                "Orion",
                WakeOutcome::Denied {
                    agent_id,
                    reason: "paused".to_string(),
                },
            ),
        ])
        .expect("notice");
        assert!(!text.contains("Atlas"));
        assert!(text.contains("**Nova** is offline"));
        assert!(text.contains("**Orion** is paused"));
    }
}
