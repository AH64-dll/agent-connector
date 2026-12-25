use std::io::Read;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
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

/// Collects a pipe on its own thread, keeping the first `cap` bytes and discarding the rest.
struct PipeReader {
    buf: Arc<Mutex<(Vec<u8>, bool)>>,
    thread: std::thread::JoinHandle<()>,
}

impl PipeReader {
    fn spawn(mut pipe: impl Read + Send + 'static, cap: usize) -> Self {
        let buf = Arc::new(Mutex::new((Vec::new(), false)));
        let shared = Arc::clone(&buf);
        let thread = std::thread::spawn(move || {
            let mut chunk = [0u8; 16 * 1024];
            while let Ok(n) = pipe.read(&mut chunk) {
                if n == 0 {
                    break;
                }
                let Ok(mut out) = shared.lock() else { break };
                let room = cap.saturating_sub(out.0.len()).min(n);
                out.0.extend_from_slice(&chunk[..room]);
                out.1 |= room < n;
            }
        });
        Self { buf, thread }
    }

    /// Returns what was read. A leftover background process can hold the pipe open forever, so
    /// this waits only briefly for the end of the stream.
    fn finish(self) -> (Vec<u8>, bool) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !self.thread.is_finished() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        self.buf
            .lock()
            .map(|mut out| std::mem::take(&mut *out))
            .unwrap_or_default()
    }
}

fn kill_tree(child: &mut Child) {
    #[cfg(unix)]
    {
        let _ = Command::new("kill")
            .args(["-KILL", "--", &format!("-{}", child.id())])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    let _ = child.kill();
    let _ = child.wait();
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

    // Its own process group, so a timeout also stops whatever the command started.
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }

    let mut child = command
        .spawn()
        .map_err(|e| SecurityError::Io(format!("failed to spawn {exe}: {e}")))?;

    // Drain both pipes while the command runs. Reading only after it exits would block any
    // command that prints more than the pipe buffer holds.
    let cap = MAX_TOOL_OUTPUT_BYTES;
    let stdout = child.stdout.take().map(|p| PipeReader::spawn(p, cap));
    let stderr = child.stderr.take().map(|p| PipeReader::spawn(p, cap));

    let deadline = Instant::now() + Duration::from_secs(timeout_secs.clamp(1, 120));
    let mut timed_out = false;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break Some(st),
            Ok(None) => {
                if Instant::now() >= deadline {
                    timed_out = true;
                    kill_tree(&mut child);
                    break None;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(e) => {
                kill_tree(&mut child);
                return Err(SecurityError::Io(format!("wait failed: {e}")));
            }
        }
    };

    let (mut combined, mut truncated) = stdout.map(PipeReader::finish).unwrap_or_default();
    let (err_bytes, err_truncated) = stderr.map(PipeReader::finish).unwrap_or_default();
    combined.extend_from_slice(&err_bytes);
    truncated |= err_truncated || combined.len() > cap;
    combined.truncate(cap);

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_larger_than_a_pipe_buffer_does_not_block() {
        let dir = tempfile::tempdir().expect("tempdir");
        let git = |args: &[&str]| {
            let ok = Command::new("git")
                .args(args)
                .current_dir(dir.path())
                .output()
                .expect("git runs")
                .status
                .success();
            assert!(ok, "git {args:?}");
        };
        git(&["init", "-q"]);
        std::fs::write(dir.path().join("big.txt"), "").expect("write");
        git(&["add", "big.txt"]);
        std::fs::write(
            dir.path().join("big.txt"),
            "a line of text\n".repeat(40_000),
        )
        .expect("write");

        let started = Instant::now();
        let out = run_allowed_command(dir.path(), AllowedCommand::GitDiff, 20).expect("runs");
        assert!(out.success && !out.timed_out);
        assert!(out.output.len() > 500_000);
        assert!(started.elapsed() < Duration::from_secs(10));
    }
}
