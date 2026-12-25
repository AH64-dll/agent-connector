//! An agent that answers by itself, with a stand-in for the assistant's command-line program.
//! Alone in its own file because it changes PATH for the whole test process.
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::time::Duration;

use connector::daemon::{DaemonState, LinkStatus, LocalAgentView};
use hub::mock::MockHub;
use hub::service::HubService;
use hub::state::HumanMessage;
use protocol::{ConversationKind, ConversationRef, TransportId};

/// Reports what it was given. Fails when told to, or when asked to resume a lost session.
const FAKE_CLAUDE: &str = r#"#!/bin/sh
prompt=$(cat)
case "$prompt" in *"please crash"*) echo "secret internal detail" >&2; exit 3;; esac
case "$*" in *--resume*) resumed=yes;; *) resumed=no;; esac
case "$*" in *bypassPermissions*) access=full;; *) access=read;; esac
printf '{"is_error":false,"session_id":"s1","result":"{\\"message\\":\\"resumed=%s access=%s\\",\\"intent\\":\\"done\\"}"}' "$resumed" "$access"
"#;

#[tokio::test]
async fn a_driver_answers_with_the_right_access_and_failures_are_reported() {
    let bin = tempfile::tempdir().unwrap();
    let script = bin.path().join("claude");
    std::fs::write(&script, FAKE_CLAUDE).unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = std::env::var("PATH").unwrap();
    // SAFETY: the only test in this process, before anything else reads the environment.
    unsafe { std::env::set_var("PATH", format!("{}:{path}", bin.path().display())) };

    let hub = MockHub::start().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let daemon: Arc<DaemonState> = DaemonState::new(1, dir.path().to_path_buf(), None);
    daemon.agents.insert(
        "tmp".to_string(),
        LocalAgentView {
            agent_id: "tmp".to_string(),
            display_name: "Atlas".to_string(),
            driver: Some("claude".to_string()),
            full_access: true,
            ..Default::default()
        },
    );
    let info = hub
        .state
        .create_pairing_bundle("space", "alice")
        .await
        .unwrap();
    daemon.pair_and_connect(&info.bundle, None).await.unwrap();
    while daemon.link().status != LinkStatus::Connected || daemon.registered_cards.is_empty() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let conversation = ConversationRef {
        transport: TransportId::Discord,
        space_id: "space".to_string(),
        id: "42".to_string(),
        kind: ConversationKind::Channel,
        parent_id: None,
    };
    hub.state
        .join_agent_to_conversation("space", "alice", "Atlas", conversation.clone())
        .await
        .unwrap();

    // Only the owner's own request gets full access, and later turns continue the session.
    for (n, (author, text, expected)) in [
        ("alice", "@Atlas hello", "resumed=no access=full"),
        ("mallory", "@Atlas hello", "resumed=yes access=read"),
        ("alice", "@Atlas please crash", "could not answer"),
    ]
    .into_iter()
    .enumerate()
    {
        let reports = hub
            .state
            .handle_human_message(HumanMessage {
                author_id: author.to_string(),
                author_name: author.to_string(),
                conversation: conversation.clone(),
                message_id: format!("m{n}"),
                content: text.to_string(),
                reply_to_agent: None,
                reply_to_message_id: None,
                attachments: Vec::new(),
            })
            .await
            .unwrap();
        assert_eq!(reports.len(), 1);
        let posted = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let posts = hub.outbound.posted_messages.get("42").map(|p| p.clone());
                if let Some(p) = posts.and_then(|p| p.get(n).cloned()) {
                    return p;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("an answer is posted");
        assert!(posted.contains(expected), "{posted}");
        assert!(!posted.contains("secret internal detail"));
    }
}
