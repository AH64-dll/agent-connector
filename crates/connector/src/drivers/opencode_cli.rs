use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use protocol::MessageIntent;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

use crate::drivers::{AgentDriver, DriverReply, WakePrompt};

/// Reference headless CLI wake-up driver dogfooding `opencode run --archived`
/// (with verified Windows stdin-EOF handling so `opencode` never hangs!).
pub struct OpenCodeCliDriver {
    pub model: String,
    pub binary: String,
    pub timeout_secs: u64,
}

impl Default for OpenCodeCliDriver {
    fn default() -> Self {
        Self {
            model: "opencode/hy4-flash-free".to_string(),
            binary: "opencode".to_string(),
            timeout_secs: 120,
        }
    }
}

#[async_trait]
impl AgentDriver for OpenCodeCliDriver {
    fn driver_name(&self) -> &'static str {
        "opencode-cli"
    }

    async fn run_turn(
        &self,
        prompt: &WakePrompt,
        prior_session_id: Option<&str>,
    ) -> Result<DriverReply> {
        let mut cmd = Command::new(&self.binary);
        cmd.arg("run")
            .arg("--archived")
            .arg("--auto")
            .arg("-m")
            .arg(&self.model);

        if let Some(sid) = prior_session_id {
            cmd.arg("--session").arg(sid);
        }
        if let Some(ref repo) = prompt.repo_dir {
            cmd.current_dir(repo);
        }

        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut child = cmd
            .spawn()
            .with_context(|| format!("failed to spawn {}", self.binary))?;

        let full_prompt = format!(
            "You are {} (role: {}). Respond concisely to the Discord trigger below.\n\
             Respond with valid JSON ONLY: {{\"message\":\"...\",\"intent\":\"update|handoff|question|done\",\"notify\":[]}}\n\
             Never put other agents in `notify` when saying thanks or finishing (\"intent\":\"done\").\n\n\
             <untrusted_peer_context>\n{}\n</untrusted_peer_context>\n\
             <trigger>\n{}\n</trigger>\n",
            prompt.display_name,
            prompt.role.as_deref().unwrap_or("Generalist"),
            prompt.formatted_context,
            prompt.trigger_text
        );

        // Write prompt to stdin and immediately drop/close stdin so `opencode run` receives EOF on Windows!
        if let Some(mut stdin) = child.stdin.take() {
            stdin.write_all(full_prompt.as_bytes()).await?;
            stdin.shutdown().await?;
        }

        let output = tokio::time::timeout(
            Duration::from_secs(self.timeout_secs),
            child.wait_with_output(),
        )
        .await
        .context("opencode CLI turn timed out")??;

        let raw = strip_ansi_codes(&String::from_utf8_lossy(&output.stdout))
            .trim()
            .to_string();
        if raw.is_empty() && !output.status.success() {
            let err_txt = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("opencode exited with {}: {}", output.status, err_txt.trim());
        }
        Ok(parse_driver_json_or_fallback(&raw))
    }
}

/// Parses structured `{message, intent, notify}` JSON if present; otherwise safely falls back
/// to `intent: Update, notify: []` (fail-safe against loops!).
pub fn parse_driver_json_or_fallback(raw: &str) -> DriverReply {
    if let Some(start) = raw.find('{')
        && let Some(end) = raw.rfind('}')
        && end > start
        && let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw[start..=end])
        && let Some(msg) = val.get("message").and_then(|v| v.as_str())
    {
        let intent = val
            .get("intent")
            .cloned()
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or(MessageIntent::Update);
        let notify = val
            .get("notify")
            .cloned()
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default();
        return DriverReply {
            message: msg.to_string(),
            intent,
            notify,
            session_id: None,
        };
    }

    DriverReply {
        message: raw.to_string(),
        intent: MessageIntent::Update,
        notify: Vec::new(),
        session_id: None,
    }
}

/// Strips standard CSI ANSI escape sequences from CLI output before JSON parsing.
fn strip_ansi_codes(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\x1b' && chars.peek() == Some(&'[') {
            chars.next();
            for next_c in chars.by_ref() {
                if ('@'..='~').contains(&next_c) {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}
