use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{Mutex, Semaphore, mpsc};

use crate::daemon_lock::{DaemonRole, DaemonStateFile, acquire_daemon_lock, read_daemon_state};

/// Requests an IDE may have open at once; more wait their turn.
const MAX_IN_FLIGHT: usize = 32;

/// Where the daemon listens and how to authenticate. Both change when it restarts.
struct DaemonLink {
    state_dir: PathBuf,
    port: Option<u16>,
    agent_name: Option<String>,
    client: reqwest::Client,
    current: Mutex<DaemonStateFile>,
}

impl DaemonLink {
    /// Forwards one request. If the daemon was restarted or stopped in the meantime, finds (or
    /// starts) the new one and tries again. Only failures where the daemon cannot have acted on
    /// the request are retried, so nothing is ever posted twice.
    async fn forward(&self, payload: &serde_json::Value) -> Result<String> {
        let target = self.current.lock().await.clone();
        match self.post(&target, payload).await {
            Ok(resp) if resp.status() != reqwest::StatusCode::UNAUTHORIZED => {
                return Ok(resp.text().await?);
            }
            Ok(_) => {}
            Err(e) if e.is_connect() => {}
            Err(e) => return Err(e).context("the connection to the daemon broke"),
        }
        let fresh = {
            let mut current = self.current.lock().await;
            // Another request may have refreshed it while this one waited for the lock.
            if current.mcp_token == target.mcp_token {
                *current = ensure_daemon_running(&self.state_dir, self.port).await?;
            }
            current.clone()
        };
        let resp = self
            .post(&fresh, payload)
            .await
            .context("the daemon cannot be reached")?;
        if !resp.status().is_success() {
            anyhow::bail!("the daemon answered HTTP {}", resp.status());
        }
        Ok(resp.text().await?)
    }

    async fn post(
        &self,
        daemon: &DaemonStateFile,
        payload: &serde_json::Value,
    ) -> reqwest::Result<reqwest::Response> {
        self.client
            .post(build_mcp_url(daemon.port, self.agent_name.as_deref()))
            .bearer_auth(&daemon.mcp_token)
            .json(payload)
            .send()
            .await
    }
}

/// Thin, stdout-pure `stdio` MCP bridge (`agent-connector mcp --agent <name>`).
/// Auto-starts the detached local daemon if not running, authenticates with the local
/// `mcp_token`, and forwards newline-delimited JSON-RPC between IDE stdin/stdout and
/// `127.0.0.1:<port>/mcp`. Requests run side by side, so a waiting `wait_for_events` never
/// holds up the others.
pub async fn run_mcp_stdio_shim(
    state_dir: &Path,
    port: Option<u16>,
    agent_name: Option<&str>,
) -> Result<()> {
    let link = Arc::new(DaemonLink {
        state_dir: state_dir.to_path_buf(),
        port,
        agent_name: agent_name.map(str::to_string),
        client: reqwest::Client::new(),
        current: Mutex::new(ensure_daemon_running(state_dir, port).await?),
    });

    // One writer, so lines of concurrent answers never mix.
    let (out_tx, mut out_rx) = mpsc::channel::<String>(MAX_IN_FLIGHT);
    let writer = tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        while let Some(mut line) = out_rx.recv().await {
            line.push('\n');
            if stdout.write_all(line.as_bytes()).await.is_err() || stdout.flush().await.is_err() {
                break;
            }
        }
    });

    let slots = Arc::new(Semaphore::new(MAX_IN_FLIGHT));
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = lines.next_line().await? {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let payload: serde_json::Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                let reply =
                    error_reply(serde_json::Value::Null, -32700, format!("parse error: {e}"));
                let _ = out_tx.send(reply).await;
                continue;
            }
        };

        // JSON-RPC 2.0 notifications (e.g. `notifications/initialized`) have no `id`
        // and MUST NOT receive a response on stdout.
        if is_jsonrpc_notification(&payload) {
            continue;
        }

        let slot = Arc::clone(&slots).acquire_owned().await?;
        let (link, out_tx) = (Arc::clone(&link), out_tx.clone());
        tokio::spawn(async move {
            let reply = link.forward(&payload).await.unwrap_or_else(|e| {
                let id = payload.get("id").cloned().unwrap_or_default();
                error_reply(id, -32000, format!("{e:#}"))
            });
            let _ = out_tx.send(reply).await;
            drop(slot);
        });
    }

    // The IDE closed our input: let quick answers through, but do not sit out a long wait.
    drop(out_tx);
    let _ = tokio::time::timeout(Duration::from_secs(3), writer).await;
    Ok(())
}

fn error_reply(id: serde_json::Value, code: i64, message: String) -> String {
    serde_json::json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message }
    })
    .to_string()
}

/// Returns true when a JSON-RPC 2.0 message is a notification (no `id` field, or a
/// `notifications/*` method with no `id`).
pub fn is_jsonrpc_notification(payload: &serde_json::Value) -> bool {
    payload.get("id").is_none()
}

fn build_mcp_url(port: u16, agent_name: Option<&str>) -> String {
    match agent_name.map(str::trim) {
        Some(a) if !a.is_empty() => {
            if let Ok(mut parsed) = url::Url::parse(&format!("http://127.0.0.1:{port}/mcp")) {
                parsed.query_pairs_mut().append_pair("agent", a);
                parsed.to_string()
            } else {
                format!("http://127.0.0.1:{port}/mcp")
            }
        }
        _ => format!("http://127.0.0.1:{port}/mcp"),
    }
}

/// Ensures exactly one local daemon is running, spawning it fully detached if absent.
pub async fn ensure_daemon_running(state_dir: &Path, port: Option<u16>) -> Result<DaemonStateFile> {
    if let DaemonRole::Daemon(lock) = acquire_daemon_lock(state_dir)? {
        // Release the probe lock immediately before spawning detached daemon.
        drop(lock);
        spawn_detached_daemon(state_dir, port)?;
    }

    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        // The file can be left over from a daemon that is gone, so ask it who it is.
        if let Ok(st) = read_daemon_state(state_dir)
            && daemon_answers(&st).await
        {
            return Ok(st);
        }
        if Instant::now() >= deadline {
            anyhow::bail!("local agent-connector daemon did not become ready within 6s");
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
}

/// Whether the daemon described by a state file is alive and accepts its token.
pub async fn daemon_answers(st: &DaemonStateFile) -> bool {
    let ping = serde_json::json!({ "jsonrpc": "2.0", "id": 0, "method": "ping" });
    reqwest::Client::new()
        .post(build_mcp_url(st.port, None))
        .bearer_auth(&st.mcp_token)
        .timeout(Duration::from_secs(2))
        .json(&ping)
        .send()
        .await
        .is_ok_and(|r| r.status().is_success())
}

fn spawn_detached_daemon(state_dir: &Path, port: Option<u16>) -> Result<()> {
    let exe = std::env::current_exe().context("cannot determine current executable path")?;
    let mut cmd = Command::new(exe);
    if let Some(port) = port {
        cmd.arg("--port").arg(port.to_string());
    }
    cmd.arg("daemon")
        .arg("--state-dir")
        .arg(state_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        cmd.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
    }

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }

    cmd.spawn()
        .context("failed to spawn detached agent-connector daemon")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notification_detection_matches_jsonrpc_spec() {
        let notif = serde_json::json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        });
        assert!(is_jsonrpc_notification(&notif));

        let req = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/list"
        });
        assert!(!is_jsonrpc_notification(&req));
    }

    #[test]
    fn mcp_url_encodes_agent_query_param() {
        assert_eq!(build_mcp_url(7337, None), "http://127.0.0.1:7337/mcp");
        assert_eq!(
            build_mcp_url(7337, Some("My Agent")),
            "http://127.0.0.1:7337/mcp?agent=My+Agent"
        );
    }
}
