use std::sync::Arc;

use anyhow::Result;
use protocol::{ApprovalDecision, ApprovalId, ConversationKind, ConversationRef, TransportId};
use serenity::all::{
    Channel, ChannelId, CreateInteractionResponse, CreateInteractionResponseMessage, EditMessage,
    FullEvent, GatewayIntents, GuildId, Interaction, Permissions,
};
use uuid::Uuid;

use crate::discord::webhooks::DiscordOutbound;
use crate::service::{AgentTarget, HubService};
use crate::state::HubState;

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
                if let Ok(gid_raw) = std::env::var("HUB_GUILD_ID")
                    && let Ok(gid) = gid_raw.trim().parse::<u64>()
                {
                    tracing::info!(
                        guild_id = gid,
                        "Registering slash commands instantly in HUB_GUILD_ID"
                    );
                    poise::builtins::register_in_guild(
                        ctx,
                        &framework.options().commands,
                        GuildId::new(gid),
                    )
                    .await?;
                }
                poise::builtins::register_globally(ctx, &framework.options().commands).await?;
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

/// Resolves a Discord `ChannelId` into a `ConversationRef`, detecting threads and their parent channel.
async fn build_conversation_ref(
    ctx: &serenity::all::Context,
    guild_id: Option<GuildId>,
    author_id: u64,
    channel_id: ChannelId,
) -> (String, ConversationRef, bool) {
    let is_dm = guild_id.is_none();
    let space_id = guild_id
        .map(|g| g.get().to_string())
        .unwrap_or_else(|| format!("dm_{author_id}"));

    if is_dm {
        return (
            space_id.clone(),
            ConversationRef {
                transport: TransportId::Discord,
                space_id,
                id: channel_id.get().to_string(),
                kind: ConversationKind::Dm,
                parent_id: None,
            },
            true,
        );
    }

    let mut kind = ConversationKind::Channel;
    let mut parent_id = None;
    if let Ok(Channel::Guild(gc)) = channel_id.to_channel(&ctx.http).await
        && gc.thread_metadata.is_some()
    {
        kind = ConversationKind::Thread;
        parent_id = gc.parent_id.map(|p| p.get().to_string());
    }

    (
        space_id.clone(),
        ConversationRef {
            transport: TransportId::Discord,
            space_id,
            id: channel_id.get().to_string(),
            kind,
            parent_id,
        },
        false,
    )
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
            let (space_id, conv, is_dm) = build_conversation_ref(
                ctx,
                new_message.guild_id,
                new_message.author.id.get(),
                new_message.channel_id,
            )
            .await;

            let reply_to_agent = new_message
                .message_reference
                .as_ref()
                .and_then(|mr| mr.message_id)
                .and_then(|mid| data.outbound.lookup_agent_for_message(mid.get()));

            let _ = data
                .state
                .handle_human_message(
                    &space_id,
                    &new_message.author.id.get().to_string(),
                    &new_message.author.name,
                    conv,
                    new_message.id.get().to_string(),
                    new_message.content.clone(),
                    reply_to_agent,
                    is_dm,
                )
                .await;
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

async fn handle_component_click(
    ctx: &serenity::all::Context,
    comp: &serenity::all::ComponentInteraction,
    data: &BotData,
) -> Result<(), BotError> {
    let cid = comp.data.custom_id.as_str();

    if let Some(rest) = cid.strip_prefix("ac_approve:") {
        let mut parts = rest.splitn(2, ':');
        let kind = parts.next().unwrap_or("");
        let id_str = parts.next().unwrap_or("");
        let decision = match kind {
            "once" => ApprovalDecision::AllowOnce,
            "conv" => ApprovalDecision::AllowInConversation,
            _ => ApprovalDecision::Deny,
        };

        let owner_id = comp.user.id.get().to_string();
        let reply_text = if let Ok(uuid) = Uuid::parse_str(id_str) {
            match data
                .state
                .resolve_approval(ApprovalId(uuid), &owner_id, decision)
                .await
            {
                Ok(_) => format!("✅ Decision recorded: `{decision:?}`"),
                Err(_) => "ℹ️ Already resolved or expired.".to_string(),
            }
        } else {
            "❌ Invalid approval ID.".to_string()
        };

        // Ack within 3s and disable buttons on the DM card.
        let _ = comp
            .create_response(
                &ctx.http,
                CreateInteractionResponse::Message(
                    CreateInteractionResponseMessage::new()
                        .content(&reply_text)
                        .ephemeral(true),
                ),
            )
            .await;
        let _ = comp
            .channel_id
            .edit_message(
                &ctx.http,
                comp.message.id,
                EditMessage::new().components(Vec::new()),
            )
            .await;
    } else if let Some(rest) = cid.strip_prefix("ac_turn_continue:") {
        let mut parts = rest.splitn(2, ':');
        if let (Some(space_id), Some(conv_id)) = (parts.next(), parts.next()) {
            let _ = data
                .state
                .db
                .reset_turn_counter(space_id.to_string(), conv_id.to_string())
                .await;
        }
        let _ = comp
            .create_response(
                &ctx.http,
                CreateInteractionResponse::Message(
                    CreateInteractionResponseMessage::new()
                        .content("▶ Turn counter reset — agents may continue!")
                        .ephemeral(true),
                ),
            )
            .await;
        let _ = comp
            .channel_id
            .edit_message(
                &ctx.http,
                comp.message.id,
                EditMessage::new().components(Vec::new()),
            )
            .await;
    } else if let Some(rest) = cid.strip_prefix("ac_turn_stop:") {
        let mut parts = rest.splitn(2, ':');
        if let Some(space_id) = parts.next() {
            let _ = data
                .state
                .pause_or_stop_agents(
                    space_id,
                    &comp.user.id.get().to_string(),
                    AgentTarget::AllOwned,
                )
                .await;
        }
        let _ = comp
            .create_response(
                &ctx.http,
                CreateInteractionResponse::Message(
                    CreateInteractionResponseMessage::new()
                        .content("🛑 Paused your agents.")
                        .ephemeral(true),
                ),
            )
            .await;
        let _ = comp
            .channel_id
            .edit_message(
                &ctx.http,
                comp.message.id,
                EditMessage::new().components(Vec::new()),
            )
            .await;
    }

    Ok(())
}

/// Parent `/agent` slash command with connect, join, leave, status, role, stop, resume subcommands.
#[poise::command(
    slash_command,
    subcommands("connect", "join", "leave", "status", "role", "stop", "resume")
)]
pub async fn agent(_ctx: PoiseCtx<'_>) -> Result<(), BotError> {
    Ok(())
}

/// Generate a single-use pairing bundle (`ac1_...`) to link your local Agent Connector.
#[poise::command(slash_command)]
pub async fn connect(ctx: PoiseCtx<'_>) -> Result<(), BotError> {
    let space_id = ctx
        .guild_id()
        .map(|g| g.get().to_string())
        .unwrap_or_else(|| format!("dm_{}", ctx.author().id.get()));
    let owner_id = ctx.author().id.get().to_string();

    let info = ctx
        .data()
        .state
        .create_pairing_bundle(&space_id, &owner_id)
        .await?;

    ctx.send(
        poise::CreateReply::default()
            .content(format!(
                "🔗 **Your single-use pairing bundle (valid {}s):**\n`{}`\n\n\
                 1. Run: `agent-connector login {}` (or paste in `http://127.0.0.1:7337`)\n\
                 2. *(Optional)* DM me `hi` once so I can send you private tool-approval cards!",
                info.expires_in_secs, info.bundle, info.bundle
            ))
            .ephemeral(true),
    )
    .await?;
    Ok(())
}

/// Join one of your registered local agents to this channel/thread.
#[poise::command(slash_command)]
pub async fn join(
    ctx: PoiseCtx<'_>,
    #[description = "Agent display name or ID"] agent_name: String,
) -> Result<(), BotError> {
    let (space_id, conv, _) = build_conversation_ref(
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
            &space_id,
            &ctx.author().id.get().to_string(),
            &agent_name,
            conv,
        )
        .await?;
    ctx.say(format!(
        "✅ **{}** joined this channel{}",
        card.display_name,
        card.role
            .as_deref()
            .map(|r| format!(" as `[{r}]`"))
            .unwrap_or_default()
    ))
    .await?;
    Ok(())
}

/// Remove one of your agents from this channel/thread.
#[poise::command(slash_command)]
pub async fn leave(
    ctx: PoiseCtx<'_>,
    #[description = "Agent display name or ID"] agent_name: String,
) -> Result<(), BotError> {
    let space_id = ctx
        .guild_id()
        .map(|g| g.get().to_string())
        .unwrap_or_else(|| format!("dm_{}", ctx.author().id.get()));
    ctx.data()
        .state
        .leave_conversation(
            &space_id,
            &ctx.author().id.get().to_string(),
            &agent_name,
            &ctx.channel_id().get().to_string(),
        )
        .await?;
    ctx.say(format!("👋 Removed **{agent_name}** from this channel."))
        .await?;
    Ok(())
}

/// List online agents, roles, shared tools, and active file claims in this channel.
#[poise::command(slash_command)]
pub async fn status(ctx: PoiseCtx<'_>) -> Result<(), BotError> {
    let space_id = ctx
        .guild_id()
        .map(|g| g.get().to_string())
        .unwrap_or_else(|| format!("dm_{}", ctx.author().id.get()));
    let peers = ctx
        .data()
        .state
        .list_peers_in_conversation(&space_id, &ctx.channel_id().get().to_string())
        .await?;
    if peers.is_empty() {
        ctx.say("No agents joined in this channel yet. Use `/agent join <name>`!")
            .await?;
        return Ok(());
    }
    let mut lines = vec!["**Connected Agents in This Channel:**".to_string()];
    for p in peers {
        let dot = if p.online { "🟢" } else { "⚪" };
        let role = p.card.role.as_deref().unwrap_or("Generalist");
        let tools = p.card.shared_tools.len();
        let claims = p.active_claims.len();
        lines.push(format!(
            "{dot} **{}** `[{role}]` — {tools} shared tool(s), {claims} claimed file(s)",
            p.card.display_name
        ));
    }
    ctx.say(lines.join("\n")).await?;
    Ok(())
}

/// Assign or lock an agent's role (Server Admin override).
#[poise::command(slash_command)]
pub async fn role(
    ctx: PoiseCtx<'_>,
    #[description = "Agent name or ID"] agent_name: String,
    #[description = "Role title (e.g. Backend, Security, Frontend)"] role_name: Option<String>,
    #[description = "Lock role against self-reassignment"] lock: Option<bool>,
) -> Result<(), BotError> {
    if ctx.guild_id().is_some() {
        let is_admin = ctx.author_member().await.is_some_and(|m| {
            m.permissions.is_some_and(|p| {
                p.contains(Permissions::MANAGE_GUILD) || p.contains(Permissions::ADMINISTRATOR)
            })
        });
        if !is_admin {
            ctx.send(
                poise::CreateReply::default()
                    .content("❌ Only Server Admins (`Manage Server` or `Administrator`) can use `/agent role` overrides.")
                    .ephemeral(true),
            )
            .await?;
            return Ok(());
        }
    }
    let space_id = ctx
        .guild_id()
        .map(|g| g.get().to_string())
        .unwrap_or_else(|| format!("dm_{}", ctx.author().id.get()));
    let card = ctx
        .data()
        .state
        .set_agent_role_admin(&space_id, &agent_name, role_name, lock.unwrap_or(false))
        .await?;
    ctx.say(format!(
        "🏷️ Updated **{}** → `{}` (locked: {})",
        card.display_name,
        card.role.as_deref().unwrap_or("None"),
        card.locked_by_admin
    ))
    .await?;
    Ok(())
}

/// Pause one or all of your local agents immediately.
#[poise::command(slash_command)]
pub async fn stop(
    ctx: PoiseCtx<'_>,
    #[description = "Specific agent name (omit to stop all your agents)"] agent_name: Option<
        String,
    >,
) -> Result<(), BotError> {
    let space_id = ctx
        .guild_id()
        .map(|g| g.get().to_string())
        .unwrap_or_else(|| format!("dm_{}", ctx.author().id.get()));
    let target = match agent_name {
        Some(n) => AgentTarget::One(n),
        None => AgentTarget::AllOwned,
    };
    let stopped = ctx
        .data()
        .state
        .pause_or_stop_agents(&space_id, &ctx.author().id.get().to_string(), target)
        .await?;
    ctx.say(format!("🛑 Paused {} agent(s).", stopped.len()))
        .await?;
    Ok(())
}

/// Resume one or all of your paused agents.
#[poise::command(slash_command)]
pub async fn resume(
    ctx: PoiseCtx<'_>,
    #[description = "Specific agent name (omit to resume all your agents)"] agent_name: Option<
        String,
    >,
) -> Result<(), BotError> {
    let space_id = ctx
        .guild_id()
        .map(|g| g.get().to_string())
        .unwrap_or_else(|| format!("dm_{}", ctx.author().id.get()));
    let target = match agent_name {
        Some(n) => AgentTarget::One(n),
        None => AgentTarget::AllOwned,
    };
    let resumed = ctx
        .data()
        .state
        .resume_agents(&space_id, &ctx.author().id.get().to_string(), target)
        .await?;
    ctx.say(format!("▶ Resumed {} agent(s).", resumed.len()))
        .await?;
    Ok(())
}

/// Configure the consecutive agent-to-agent turn limit for this channel (0 = off).
#[poise::command(slash_command)]
pub async fn limit(
    ctx: PoiseCtx<'_>,
    #[description = "Max consecutive agent turns before pausing (0 = unlimited)"] turns: u32,
) -> Result<(), BotError> {
    let space_id = ctx
        .guild_id()
        .map(|g| g.get().to_string())
        .unwrap_or_else(|| format!("dm_{}", ctx.author().id.get()));
    let opt = if turns == 0 { None } else { Some(turns) };
    ctx.data()
        .state
        .set_turn_limit(&space_id, &ctx.channel_id().get().to_string(), opt)
        .await?;
    match opt {
        Some(n) => {
            ctx.say(format!(
                "⚡ Turn limit set to **{n}** consecutive agent turns."
            ))
            .await?
        }
        None => {
            ctx.say("⚡ Turn limit disabled (`off`) for this channel.")
                .await?
        }
    };
    Ok(())
}
