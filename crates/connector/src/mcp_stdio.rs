use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use crate::daemon_lock::{DaemonRole, DaemonStateFile, acquire_daemon_lock, read_daemon_state};

/// Thin, stdout-pure `stdio` MCP bridge (`agent-connector mcp --agent <name>`).
/// Auto-starts the detached local daemon if not running, authenticates with the local
/// `mcp_token`, and forwards newline-delimited JSON-RPC between IDE stdin/stdout and `127.0.0.1:<port>/mcp`.
pub async fn run_mcp_stdio_shim(state_dir: &Path, agent_name: Option<&str>) -> Result<()> {
    let daemon_state = ensure_daemon_running(state_dir).await?;
    let client = reqwest::Client::new();
    let url = build_mcp_url(daemon_state.port, agent_name);

    let stdin = BufReader::new(tokio::io::stdin());
    let mut stdout = tokio::io::stdout();
    let mut lines = stdin.lines();

    while let Some(line) = lines.next_line().await? {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let payload: serde_json::Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                let err_resp = serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": null,
                    "error": { "code": -32700, "message": format!("parse error: {e}") }
                });
                let mut s = serde_json::to_string(&err_resp)?;
                s.push('\n');
                stdout.write_all(s.as_bytes()).await?;
                stdout.flush().await?;
                continue;
            }
        };

        // JSON-RPC 2.0 notifications (e.g. `notifications/initialized`) have no `id`
        // and MUST NOT receive a response on stdout.
        if is_jsonrpc_notification(&payload) {
            continue;
        }

        let resp = client
            .post(&url)
            .header(
                "Authorization",
                format!("Bearer {}", daemon_state.mcp_token),
            )
            .json(&payload)
            .send()
            .await;

        let out_json = match resp {
            Ok(r) => r.text().await.unwrap_or_else(|e| {
                format!(r#"{{"jsonrpc":"2.0","error":{{"code":-32000,"message":"{e}"}}}}"#)
            }),
            Err(e) => serde_json::to_string(&serde_json::json!({
                "jsonrpc": "2.0",
                "id": payload.get("id").cloned().unwrap_or(serde_json::Value::Null),
                "error": { "code": -32000, "message": format!("daemon unreachable: {e}") }
            }))?,
        };

        stdout.write_all(out_json.as_bytes()).await?;
        stdout.write_all(b"\n").await?;
        stdout.flush().await?;
    }

    Ok(())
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
pub async fn ensure_daemon_running(state_dir: &Path) -> Result<DaemonStateFile> {
    if let DaemonRole::Daemon(lock) = acquire_daemon_lock(state_dir)? {
        // Release the probe lock immediately before spawning detached daemon.
        drop(lock);
        spawn_detached_daemon(state_dir)?;
    }

    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        if let Ok(st) = read_daemon_state(state_dir)
            && tokio::net::TcpStream::connect(("127.0.0.1", st.port))
                .await
                .is_ok()
        {
            return Ok(st);
        }
        if Instant::now() >= deadline {
            anyhow::bail!("local agent-connector daemon did not become ready within 6s");
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
}

fn spawn_detached_daemon(state_dir: &Path) -> Result<()> {
    let exe = std::env::current_exe().context("cannot determine current executable path")?;
    let mut cmd = Command::new(exe);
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
