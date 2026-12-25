//! Try Agent Connector without Discord: a real Hub whose chat channel is this terminal.
//!
//!     cargo run -p hub --example playground
//!
//! Paste the printed pairing code into the dashboard, then type here:
//!     /pair NAME        new pairing code for that person ("you" by default)
//!     /join AGENT [WHO] add an agent of that person to the channel
//!     anything else     is said in the channel, for example "@Atlas hello"

use anyhow::Result;
use hub::mock::MockHub;
use hub::service::HubService;
use hub::state::HumanMessage;
use protocol::{ConversationKind, ConversationRef, TransportId, WakeOutcome};
use tokio::io::{AsyncBufReadExt, BufReader};

const SPACE: &str = "playground";

async fn print_code(hub: &MockHub, who: &str) -> Result<()> {
    let info = hub.state.create_pairing_bundle(SPACE, who).await?;
    println!("Pairing code for {who}: {}", info.bundle);
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let hub = MockHub::start().await?;
    let channel = ConversationRef {
        transport: TransportId::Discord,
        space_id: SPACE.to_string(),
        id: "1".to_string(),
        kind: ConversationKind::Channel,
        parent_id: None,
    };
    print_code(&hub, "you").await?;

    let outbound = hub.outbound.clone();
    tokio::spawn(async move {
        let mut shown = 0;
        loop {
            let posts = outbound.posted_messages.get("1").map(|p| p.clone());
            for post in posts.unwrap_or_default().iter().skip(shown) {
                println!("{post}");
                shown += 1;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    });

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut count = 0u32;
    while let Some(line) = lines.next_line().await? {
        let words: Vec<&str> = line.split_whitespace().collect();
        match words.as_slice() {
            [] => {}
            ["/pair", who] => print_code(&hub, who).await?,
            ["/join", agent, rest @ ..] => {
                let who = rest.first().unwrap_or(&"you");
                let joined = hub
                    .state
                    .join_agent_to_conversation(SPACE, who, agent, channel.clone())
                    .await;
                match joined {
                    Ok(card) => println!("{} joined the channel", card.display_name),
                    Err(e) => println!("{}", e.message),
                }
            }
            _ => {
                count += 1;
                let reports = hub
                    .state
                    .handle_human_message(HumanMessage {
                        author_id: "you".to_string(),
                        author_name: "you".to_string(),
                        conversation: channel.clone(),
                        message_id: format!("playground-{count}"),
                        content: line.clone(),
                        reply_to_agent: None,
                        reply_to_message_id: None,
                        attachments: Vec::new(),
                    })
                    .await?;
                for report in reports {
                    let what = match report.outcome {
                        WakeOutcome::Woke { .. } => "is on it",
                        WakeOutcome::Denied { .. } => "is paused",
                        _ => "is offline and will get this when it is back",
                    };
                    println!("({} {what})", report.display_name);
                }
            }
        }
    }
    Ok(())
}
