//! Wakes a locally installed coding assistant in its headless mode.
//!
//! The prompt always travels over stdin: it never appears in the process list, is not subject
//! to command-line length limits, and closing stdin keeps the tools from waiting for input.

use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

use crate::drivers::{
    AgentDriver, DriverReply, WakePrompt, format_wake_prompt, parse_driver_json_or_fallback,
};

/// OpenCode permissions for a turn that may look around but not change anything.
const OPENCODE_READ_ONLY: &str =
    r#"{"*":"deny","read":"allow","grep":"allow","glob":"allow","list":"allow"}"#;
const CLAUDE_READ_ONLY_TOOLS: &str = "Read,Grep,Glob";
const TURN_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CliKind {
    OpenCode,
    ClaudeCode,
    Codex,
    Gemini,
}

impl CliKind {
    pub fn binary(self) -> &'static str {
        match self {
            Self::OpenCode => "opencode",
            Self::ClaudeCode => "claude",
            Self::Codex => "codex",
            Self::Gemini => "gemini",
        }
    }

    /// Arguments and extra environment for one turn.
    fn invocation(
        self,
        model: Option<&str>,
        session: Option<&str>,
        full_access: bool,
    ) -> (Vec<String>, Vec<(&'static str, &'static str)>) {
        let mut args: Vec<&str> = Vec::new();
        let mut env = Vec::new();
        match self {
            Self::OpenCode => {
                args.push("run");
                if full_access {
                    args.push("--auto");
                } else {
                    env.push(("OPENCODE_PERMISSION", OPENCODE_READ_ONLY));
                }
                if let Some(sid) = session {
                    args.extend(["--session", sid]);
                }
            }
            Self::ClaudeCode => {
                args.extend(["-p", "--output-format", "json"]);
                if full_access {
                    args.extend(["--permission-mode", "bypassPermissions"]);
                } else {
                    args.extend(["--tools", CLAUDE_READ_ONLY_TOOLS]);
                    args.extend(["--allowedTools", CLAUDE_READ_ONLY_TOOLS]);
                }
                if let Some(sid) = session {
                    args.extend(["--resume", sid]);
                }
            }
            Self::Codex => {
                let sandbox = if full_access {
                    "workspace-write"
                } else {
                    "read-only"
                };
                args.extend(["exec", "--skip-git-repo-check", "--sandbox", sandbox]);
            }
            Self::Gemini => {
                let mode = if full_access { "yolo" } else { "default" };
                args.extend(["--approval-mode", mode]);
            }
        }
        if let Some(m) = model {
            args.extend(["--model", m]);
        }
        if self == Self::Codex {
            args.push("-");
        }
        (args.into_iter().map(str::to_string).collect(), env)
    }
}

pub struct CliDriver {
    pub kind: CliKind,
    pub model: Option<String>,
}

#[async_trait]
impl AgentDriver for CliDriver {
    async fn run_turn(
        &self,
        prompt: &WakePrompt,
        prior_session_id: Option<&str>,
    ) -> Result<DriverReply> {
        let name = self.kind.binary();
        let binary = find_in_path(name)
            .with_context(|| format!("`{name}` is not installed or not on PATH"))?;
        let (args, env) =
            self.kind
                .invocation(self.model.as_deref(), prior_session_id, prompt.full_access);
        let mut cmd = Command::new(binary);
        cmd.args(args)
            .envs(env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(ref repo) = prompt.repo_dir {
            cmd.current_dir(repo);
        }
        let mut child = cmd
            .spawn()
            .with_context(|| format!("could not start `{name}`"))?;

        let text = format_wake_prompt(prompt);
        let mut stdin = child.stdin.take();
        let feed = async move {
            if let Some(ref mut pipe) = stdin {
                // A tool that exits early closes the pipe; its exit status explains why.
                let _ = pipe.write_all(text.as_bytes()).await;
                let _ = pipe.shutdown().await;
            }
        };
        let (_, output) = tokio::time::timeout(TURN_TIMEOUT, async {
            tokio::join!(feed, child.wait_with_output())
        })
        .await
        .with_context(|| format!("`{name}` did not answer within 5 minutes"))?;
        let output = output?;

        let stdout = strip_ansi_codes(&String::from_utf8_lossy(&output.stdout));
        let stdout = stdout.trim();
        if !output.status.success() {
            let stderr = strip_ansi_codes(&String::from_utf8_lossy(&output.stderr));
            let detail = if stderr.trim().is_empty() {
                stdout
            } else {
                stderr.trim()
            };
            bail!("`{name}` failed ({}): {}", output.status, tail(detail, 600));
        }
        match self.kind {
            CliKind::ClaudeCode => parse_claude_json(stdout),
            _ => Ok(parse_driver_json_or_fallback(stdout)),
        }
    }
}

/// `claude --output-format json` wraps the answer together with the session id to resume.
fn parse_claude_json(raw: &str) -> Result<DriverReply> {
    let Ok(envelope) = serde_json::from_str::<serde_json::Value>(raw) else {
        return Ok(parse_driver_json_or_fallback(raw));
    };
    let text = envelope
        .get("result")
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    if envelope.get("is_error").and_then(|v| v.as_bool()) == Some(true) {
        bail!("`claude` reported an error: {}", tail(text, 600));
    }
    let mut reply = parse_driver_json_or_fallback(text);
    reply.session_id = envelope
        .get("session_id")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    Ok(reply)
}

fn tail(text: &str, max: usize) -> String {
    let count = text.chars().count();
    text.chars().skip(count.saturating_sub(max)).collect()
}

/// Finds an executable the way a shell would. npm installs `.cmd` launchers on Windows, which
/// are not found by name alone.
pub fn find_in_path(name: &str) -> Option<PathBuf> {
    let extensions: Vec<String> = if cfg!(windows) {
        std::env::var("PATHEXT")
            .unwrap_or_else(|_| ".COM;.EXE;.BAT;.CMD".to_string())
            .split(';')
            .map(str::to_string)
            .collect()
    } else {
        vec![String::new()]
    };
    std::env::split_paths(&std::env::var_os("PATH")?)
        .flat_map(|dir| {
            extensions
                .iter()
                .map(move |ext| dir.join(format!("{name}{ext}")))
                .collect::<Vec<_>>()
        })
        .find(|candidate| candidate.is_file())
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_only_is_the_default_for_every_tool() {
        let (args, env) = CliKind::OpenCode.invocation(None, None, false);
        assert_eq!(args, ["run"]);
        assert!(env[0].1.contains(r#""*":"deny""#));
        let (args, _) = CliKind::ClaudeCode.invocation(None, None, false);
        assert!(!args.iter().any(|a| a == "bypassPermissions"));
        assert!(args.iter().any(|a| a == CLAUDE_READ_ONLY_TOOLS));
        let (args, _) = CliKind::Codex.invocation(None, None, false);
        assert_eq!(
            args,
            [
                "exec",
                "--skip-git-repo-check",
                "--sandbox",
                "read-only",
                "-"
            ]
        );
        let (args, _) = CliKind::Gemini.invocation(None, None, false);
        assert_eq!(args, ["--approval-mode", "default"]);
    }

    #[test]
    fn full_access_model_and_session_are_passed_on() {
        let (args, env) = CliKind::OpenCode.invocation(Some("a/b"), Some("s1"), true);
        assert_eq!(args, ["run", "--auto", "--session", "s1", "--model", "a/b"]);
        assert!(env.is_empty());
    }

    #[test]
    fn claude_envelope_yields_reply_and_session() {
        let raw = r#"{"type":"result","is_error":false,"session_id":"abc",
            "result":"{\"message\":\"done\",\"intent\":\"done\",\"notify\":[]}"}"#;
        let reply = parse_claude_json(raw).unwrap();
        assert_eq!(reply.message, "done");
        assert_eq!(reply.session_id.as_deref(), Some("abc"));
        let failed = r#"{"is_error":true,"result":"Credit balance is too low"}"#;
        assert!(
            parse_claude_json(failed)
                .unwrap_err()
                .to_string()
                .contains("Credit balance")
        );
    }
}
