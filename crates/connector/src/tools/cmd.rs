use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use protocol::MAX_TOOL_OUTPUT_BYTES;
use serde::{Deserialize, Serialize};

use crate::security::{SecurityError, redact_secrets};

/// Strictly enum-allowlisted local commands — NEVER invokes `sh -c` or `cmd /c`!
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AllowedCommand {
    GitStatus,
    GitDiff,
    CargoCheck,
    CargoTest,
    CargoFmtCheck,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandOutput {
    pub success: bool,
    pub exit_code: Option<i32>,
    pub output: String,
    pub truncated: bool,
    pub timed_out: bool,
}

/// Runs a fixed enum-allowlisted command inside `repo_root` with cleared environment,
/// strict timeout, and bounded streaming output cap (<= 1 MiB) + secret redaction.
pub fn run_allowed_command(
    repo_root: &Path,
    cmd_kind: AllowedCommand,
    timeout_secs: u64,
) -> Result<CommandOutput, SecurityError> {
    let canon_root = dunce::canonicalize(repo_root)
        .map_err(|e| SecurityError::Io(format!("cannot canonicalize repo_root: {e}")))?;

    let (exe, args): (&str, &[&str]) = match cmd_kind {
        AllowedCommand::GitStatus => (
            "git",
            &[
                "-c",
                "core.pager=cat",
                "-c",
                "core.fsmonitor=false",
                "-c",
                "diff.external=",
                "-c",
                "core.sshCommand=false",
                "-c",
                "core.hooksPath=/dev/null",
                "status",
                "--porcelain",
                "-b",
            ],
        ),
        AllowedCommand::GitDiff => (
            "git",
            &[
                "-c",
                "core.pager=cat",
                "-c",
                "core.fsmonitor=false",
                "-c",
                "diff.external=",
                "-c",
                "core.sshCommand=false",
                "-c",
                "core.hooksPath=/dev/null",
                "diff",
                "--no-ext-diff",
            ],
        ),
        AllowedCommand::CargoCheck => ("cargo", &["check", "--offline"]),
        AllowedCommand::CargoTest => ("cargo", &["test", "--offline"]),
        AllowedCommand::CargoFmtCheck => ("cargo", &["fmt", "--all", "--", "--check"]),
    };

    let mut command = Command::new(exe);
    command
        .args(args)
        .current_dir(&canon_root)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    // Pass ONLY minimal safe environment variables needed for git/cargo.
    for key in [
        "PATH",
        "SystemRoot",
        "COMSPEC",
        "HOME",
        "USERPROFILE",
        "RUSTUP_HOME",
        "CARGO_HOME",
        "TEMP",
        "TMP",
    ] {
        if let Ok(val) = std::env::var(key) {
            command.env(key, val);
        }
    }
    command
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_PAGER", "cat")
        .env("GIT_TERMINAL_PROMPT", "0");

    let mut child = command
        .spawn()
        .map_err(|e| SecurityError::Io(format!("failed to spawn {exe}: {e}")))?;

    let deadline = Instant::now() + Duration::from_secs(timeout_secs.clamp(1, 120));
    let mut timed_out = false;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break Some(st),
            Ok(None) => {
                if Instant::now() >= deadline {
                    timed_out = true;
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(e) => {
                let _ = child.kill();
                return Err(SecurityError::Io(format!("wait failed: {e}")));
            }
        }
    };

    let cap = MAX_TOOL_OUTPUT_BYTES;
    let mut combined = Vec::with_capacity(16 * 1024);
    if let Some(stdout) = child.stdout.take() {
        let _ = stdout
            .take((cap as u64).saturating_add(1))
            .read_to_end(&mut combined);
    }
    if combined.len() <= cap
        && let Some(stderr) = child.stderr.take()
    {
        let remaining = (cap - combined.len()) as u64;
        let _ = stderr
            .take(remaining.saturating_add(1))
            .read_to_end(&mut combined);
    }

    let truncated = combined.len() > cap;
    if truncated {
        combined.truncate(cap);
    }

    let raw_text = String::from_utf8_lossy(&combined);
    let mut redacted = redact_secrets(&raw_text);
    if truncated {
        redacted.push_str("\n...[truncated]");
    }

    Ok(CommandOutput {
        success: status.is_some_and(|s| s.success()) && !timed_out,
        exit_code: status.and_then(|s| s.code()),
        output: redacted,
        truncated,
        timed_out,
    })
}
