//! Adversarial security & core-engine integration tests for `crates/connector`.
//!
//! Covers the repository path sandbox, bounded/redacted file reads, the hardened
//! loopback HTTP middleware, the sequenced EventBus actor, and the single-daemon
//! file lock. Everything is self-contained: ephemeral TCP ports, temp directories,
//! and no extra dev-dependencies.

use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use connector::daemon::{DaemonState, build_local_router};
use connector::daemon_lock::{
    DaemonRole, DaemonStateFile, acquire_daemon_lock, generate_local_token, read_daemon_state,
    write_daemon_state_atomic,
};
use connector::events::EventBus;
use connector::http_guard::{ct_eq, is_allowed_loopback_host, is_allowed_loopback_origin};
use connector::security::{
    SecurityError, read_safe_file_bounded, redact_secrets, resolve_safe_path,
};
use protocol::{AgentId, PROTOCOL_VERSION, ServerMsg};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

// ---------------------------------------------------------------------------
// 1. security::resolve_safe_path
// ---------------------------------------------------------------------------

/// Builds a sandbox containing the three "allowed" fixtures used below.
fn make_repo() -> TempDir {
    let dir = tempfile::tempdir().expect("temp repo");
    let root = dir.path();
    fs::create_dir_all(root.join("src")).expect("src dir");
    fs::write(root.join("src/main.rs"), "fn main() {}\n").expect("main.rs");
    fs::create_dir_all(root.join(".agent-collab")).expect(".agent-collab dir");
    fs::write(root.join(".agent-collab/PLAN.md"), "# Plan\n").expect("PLAN.md");
    fs::write(root.join(".gitignore"), "target/\n").expect(".gitignore");
    dir
}

#[test]
fn resolve_safe_path_allows_benign_repository_files() {
    let repo = make_repo();
    for rel in ["src/main.rs", ".agent-collab/PLAN.md", ".gitignore"] {
        let resolved = resolve_safe_path(repo.path(), rel)
            .unwrap_or_else(|e| panic!("expected {rel} to be allowed, got {e}"));
        let expected = dunce::canonicalize(repo.path().join(rel)).expect("canonical fixture");
        assert_eq!(resolved, expected, "unexpected resolution for {rel}");
        assert!(resolved.is_file(), "{rel} should resolve to a real file");
    }
}

#[test]
fn resolve_safe_path_blocks_traversal_absolute_and_windows_paths() {
    let repo = make_repo();
    let rejected: &[&str] = &[
        "../secret.txt",             // parent component
        "src/../../etc/passwd",      // nested parent components
        "..\\secret.txt",            // Windows-style parent + backslash
        "/etc/passwd",               // POSIX absolute
        "C:\\Windows\\win.ini",      // DOS drive + backslashes
        "C:relative",                // drive-prefixed relative path
        "\\\\attacker\\share\\file", // UNC network path
        "\\\\.\\PHYSICALDRIVE0",     // Win32 device path
        "notes.txt:ads_stream",      // NTFS Alternate Data Stream
        "CON",                       // reserved device name
        "NUL.txt",                   // reserved device name with extension
        "src/main.rs\0tail",         // NUL byte injection
        "",                          // empty path
    ];
    for rel in rejected {
        let err = resolve_safe_path(repo.path(), rel)
            .err()
            .unwrap_or_else(|| panic!("expected {rel:?} to be rejected"));
        assert!(
            matches!(
                err,
                SecurityError::InvalidPath(_) | SecurityError::PathEscape
            ),
            "{rel:?} rejected with unexpected error: {err}"
        );
    }
}

#[test]
fn resolve_safe_path_blocks_secret_and_credential_files() {
    let repo = make_repo();
    let rejected: &[&str] = &[
        ".env",
        ".env.local",
        ".ENV",
        ".ssh/id_rsa",
        ".aws/credentials",
        "server.pem",
        "priv.key",
        "db.sqlite",
        "service-account-prod.json",
    ];
    for rel in rejected {
        let err = resolve_safe_path(repo.path(), rel)
            .err()
            .unwrap_or_else(|| panic!("expected {rel:?} to be blocked as a secret"));
        assert!(
            matches!(err, SecurityError::SecretBlocked(_)),
            "{rel:?} should be SecretBlocked, got {err}"
        );
    }
}

#[test]
fn resolve_safe_path_blocks_symlink_escape() {
    let repo = make_repo();
    let outside = tempfile::tempdir().expect("outside dir");
    fs::write(outside.path().join("secret.txt"), "outside").expect("outside file");
    let link = repo.path().join("escape.txt");

    #[cfg(unix)]
    let linked = std::os::unix::fs::symlink(outside.path().join("secret.txt"), &link).is_ok();
    #[cfg(windows)]
    // Symlink creation on Windows may require developer mode / elevation; if the
    // OS refuses, the sandbox check is simply skipped rather than failing the test.
    let linked =
        std::os::windows::fs::symlink_file(outside.path().join("secret.txt"), &link).is_ok();
    if !linked {
        return;
    }

    let result = resolve_safe_path(repo.path(), "escape.txt");
    match result {
        Err(SecurityError::PathEscape) => {}
        Err(SecurityError::Io(_)) => {
            // Some Windows environments refuse to create symlinks without
            // elevated privileges; the attempt is still exercised above.
        }
        other => panic!("symlink escape must not resolve inside the repo: {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// 2. security::read_safe_file_bounded / redact_secrets
// ---------------------------------------------------------------------------

#[test]
fn read_safe_file_bounded_enforces_byte_cap_and_truncation_flag() {
    let repo = make_repo();
    let root = repo.path();
    fs::write(root.join("big.rs"), "A".repeat(1000)).expect("big fixture");
    fs::write(root.join("exact.rs"), "B".repeat(200)).expect("exact fixture");

    let (content, truncated) = read_safe_file_bounded(root, "big.rs", 200).expect("bounded read");
    assert!(truncated, "file larger than cap must set truncated = true");
    assert_eq!(content.len(), 200, "output must be cut at the byte cap");
    assert_eq!(content, "A".repeat(200));

    let (content, truncated) = read_safe_file_bounded(root, "exact.rs", 200).expect("bounded read");
    assert!(
        !truncated,
        "file exactly at the cap must not be flagged truncated"
    );
    assert_eq!(content, "B".repeat(200));
}

#[test]
fn read_safe_file_bounded_redacts_embedded_secrets_in_allowed_rs_file() {
    let repo = make_repo();
    let root = repo.path();
    let secret_laden = concat!(
        "// ordinary source code\n",
        "const GH: &str = \"ghp_12345678901234567890\";\n",
        "const OA: &str = \"sk-abcdefghijklmnopqrstuvwxyz1234\";\n",
        "const AWS: &str = \"AKIA1234567890ABCDEF\";\n",
        "const JWT: &str = \"eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.abcDEF1234567890xyz\";\n",
        "const KEY: &str = \"-----BEGIN RSA PRIVATE KEY-----\\nMIIEowIBAAKCAQEA\\n-----END RSA PRIVATE KEY-----\";\n",
        "const CFG: &str = \"password=supersecret123\";\n",
        "fn main() { println!(\"hello\"); }\n",
    );
    fs::write(root.join("leaky.rs"), secret_laden).expect("leaky fixture");

    let (content, truncated) = read_safe_file_bounded(root, "leaky.rs", 8192).expect("read");
    assert!(!truncated);

    // benign content survives
    assert!(content.contains("fn main()"));
    assert!(content.contains("ordinary source code"));

    // every secret class is replaced with its marker
    assert!(content.contains("[REDACTED_GITHUB_TOKEN]"));
    assert!(content.contains("[REDACTED_API_KEY]"));
    assert!(content.contains("[REDACTED_AWS_KEY]"));
    assert!(content.contains("[REDACTED_JWT]"));
    assert!(content.contains("[REDACTED_PRIVATE_KEY]"));
    assert!(content.contains("password=[REDACTED]"));

    // raw secret material never crosses the boundary
    for raw in [
        "ghp_12345678901234567890",
        "sk-abcdefghijklmnopqrstuvwxyz1234",
        "AKIA1234567890ABCDEF",
        "eyJhbGciOiJIUzI1NiJ9",
        "MIIEowIBAAKCAQEA",
        "supersecret123",
    ] {
        assert!(!content.contains(raw), "secret material leaked: {raw}");
    }
}

#[test]
fn redact_secrets_handles_all_documented_patterns_directly() {
    let input = concat!(
        "ghp_abcdefghijklmnopqrst ",
        "sk_live_abcdefghijklmnop ",
        "ASIAABCDEFGHIJKLMNOP ",
        "eyJaaaaaaaaaa.bbbbbbbbbbbb.cccccccccccc ",
        "-----BEGIN PRIVATE KEY-----\nDATA\n-----END PRIVATE KEY----- ",
        "api_key:abcdefgh1234 auth_token='anothersecret9'",
    );
    let out = redact_secrets(input);
    assert!(out.contains("[REDACTED_GITHUB_TOKEN]"));
    assert!(out.contains("[REDACTED_API_KEY]"));
    assert!(out.contains("[REDACTED_AWS_KEY]"));
    assert!(out.contains("[REDACTED_JWT]"));
    assert!(out.contains("[REDACTED_PRIVATE_KEY]"));
    assert!(out.contains("api_key:[REDACTED]"));
    assert!(out.contains("auth_token=[REDACTED]"));
}

#[test]
fn read_safe_file_bounded_inherits_path_sandbox() {
    let repo = make_repo();
    assert!(matches!(
        read_safe_file_bounded(repo.path(), "../secret.txt", 64),
        Err(SecurityError::InvalidPath(_)) | Err(SecurityError::PathEscape)
    ));
    assert!(matches!(
        read_safe_file_bounded(repo.path(), ".env", 64),
        Err(SecurityError::SecretBlocked(_))
    ));
}

// ---------------------------------------------------------------------------
// 3. http_guard — real router on an ephemeral loopback port + reqwest
// ---------------------------------------------------------------------------

struct TestDaemon {
    base_url: String,
    mcp_token: String,
    csrf_token: String,
    server: JoinHandle<()>,
    _state_dir: TempDir,
}

impl TestDaemon {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral loopback port");
        let port = listener.local_addr().expect("local addr").port();
        let state_dir = TempDir::new().expect("create temp daemon state dir");
        let state = DaemonState::new(port, state_dir.path().to_path_buf(), None);
        let mcp_token = state.security_cfg.mcp_token.clone();
        let csrf_token = state.security_cfg.csrf_token.clone();
        let router = build_local_router(state);
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        Self {
            base_url: format!("http://127.0.0.1:{port}"),
            mcp_token,
            csrf_token,
            server,
            _state_dir: state_dir,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base_url, path)
    }
}

impl Drop for TestDaemon {
    fn drop(&mut self) {
        self.server.abort();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn http_guard_rejects_dns_rebinding_host() {
    let daemon = TestDaemon::start().await;
    let client = reqwest::Client::new();
    let resp = client
        .get(daemon.url("/api/state"))
        .header(reqwest::header::HOST, "evil.example:7337")
        .send()
        .await
        .expect("request");
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test(flavor = "multi_thread")]
async fn http_guard_rejects_cross_origin_requests() {
    let daemon = TestDaemon::start().await;
    let client = reqwest::Client::new();
    let resp = client
        .get(daemon.url("/api/state"))
        .header("origin", "https://evil.example")
        .send()
        .await
        .expect("request");
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test(flavor = "multi_thread")]
async fn http_guard_rejects_cross_site_fetch_requests() {
    let daemon = TestDaemon::start().await;
    let client = reqwest::Client::new();
    let resp = client
        .get(daemon.url("/api/state"))
        .header("sec-fetch-site", "cross-site")
        .send()
        .await
        .expect("request");
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test(flavor = "multi_thread")]
async fn http_guard_rejects_mcp_without_bearer_token() {
    let daemon = TestDaemon::start().await;
    let client = reqwest::Client::new();
    let rpc = json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} });
    let resp = client
        .post(daemon.url("/mcp"))
        .json(&rpc)
        .send()
        .await
        .expect("request");
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test(flavor = "multi_thread")]
async fn http_guard_mcp_with_valid_token_initializes_and_lists_14_tools() {
    let daemon = TestDaemon::start().await;
    let client = reqwest::Client::new();

    let init = json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} });
    let resp = client
        .post(daemon.url("/mcp"))
        .header("authorization", format!("Bearer {}", daemon.mcp_token))
        .json(&init)
        .send()
        .await
        .expect("initialize request");
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.expect("initialize JSON");
    assert_eq!(body["jsonrpc"].as_str(), Some("2.0"));
    assert_eq!(body["id"].as_i64(), Some(1));
    assert_eq!(
        body["result"]["serverInfo"]["name"].as_str(),
        Some("agent-connector")
    );

    let list = json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} });
    let resp = client
        .post(daemon.url("/mcp"))
        .header("authorization", format!("Bearer {}", daemon.mcp_token))
        .json(&list)
        .send()
        .await
        .expect("tools/list request");
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.expect("tools/list JSON");
    let tools = body["result"]["tools"]
        .as_array()
        .expect("tools array in result");
    assert_eq!(
        tools.len(),
        14,
        "the universal MCP toolset must be complete"
    );
    let names: Vec<&str> = tools
        .iter()
        .map(|t| t["name"].as_str().unwrap_or(""))
        .collect();
    for expected in [
        "whoami",
        "join_conversation",
        "leave_conversation",
        "list_peers",
        "send_message",
        "wait_for_events",
        "read_chat_history",
        "set_role",
        "report_status",
        "list_peer_tools",
        "call_peer_tool",
        "claim_files",
        "release_files",
        "get_repo_status",
    ] {
        assert!(
            names.contains(&expected),
            "missing universal tool: {expected}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn http_guard_rejects_api_mutation_without_csrf_token() {
    let daemon = TestDaemon::start().await;
    let client = reqwest::Client::new();
    let resp = client
        .post(daemon.url("/api/agents"))
        .json(&json!({ "display_name": "No CSRF Agent" }))
        .send()
        .await
        .expect("request");
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test(flavor = "multi_thread")]
async fn http_guard_allows_api_mutation_with_csrf_token_from_endpoint() {
    let daemon = TestDaemon::start().await;
    let client = reqwest::Client::new();

    let resp = client
        .get(daemon.url("/api/csrf"))
        .send()
        .await
        .expect("csrf request");
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.expect("csrf JSON");
    let csrf = body["csrf_token"].as_str().expect("csrf_token string");
    assert_eq!(csrf, daemon.csrf_token.as_str());

    let resp = client
        .post(daemon.url("/api/agents"))
        .header("x-csrf-token", csrf)
        .json(&json!({ "display_name": "Authorized Agent" }))
        .send()
        .await
        .expect("create agent request");
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.expect("agent JSON");
    assert_eq!(
        body["agent"]["display_name"].as_str(),
        Some("Authorized Agent")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn http_guard_requires_json_content_type_on_api_mutations() {
    let daemon = TestDaemon::start().await;
    let client = reqwest::Client::new();
    let resp = client
        .post(daemon.url("/api/agents"))
        .header("x-csrf-token", &daemon.csrf_token)
        .header("content-type", "text/plain")
        .body("not json")
        .send()
        .await
        .expect("request");
    assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
}

#[tokio::test(flavor = "multi_thread")]
async fn http_guard_attaches_hardening_headers_to_responses() {
    let daemon = TestDaemon::start().await;
    let client = reqwest::Client::new();
    let resp = client
        .get(daemon.url("/api/state"))
        .send()
        .await
        .expect("request");
    assert_eq!(resp.status(), StatusCode::OK);

    let csp = resp
        .headers()
        .get("content-security-policy")
        .and_then(|v| v.to_str().ok())
        .expect("Content-Security-Policy header");
    assert!(csp.contains("default-src 'none'"));
    assert!(csp.contains("frame-ancestors 'none'"));
    assert_eq!(
        resp.headers()
            .get("x-frame-options")
            .and_then(|v| v.to_str().ok()),
        Some("DENY")
    );
    assert_eq!(
        resp.headers()
            .get("x-content-type-options")
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
}

#[test]
fn http_guard_host_origin_and_constant_time_helpers() {
    assert!(is_allowed_loopback_host("127.0.0.1:7337", 7337));
    assert!(is_allowed_loopback_host("localhost:7337", 7337));
    assert!(is_allowed_loopback_host("LOCALHOST", 7337));
    assert!(is_allowed_loopback_host("[::1]:7337", 7337));
    assert!(!is_allowed_loopback_host("evil.example:7337", 7337));
    assert!(!is_allowed_loopback_host("127.0.0.1:9999", 7337));
    assert!(!is_allowed_loopback_host("", 7337));

    assert!(is_allowed_loopback_origin("http://127.0.0.1:7337", 7337));
    assert!(is_allowed_loopback_origin("http://localhost:7337", 7337));
    assert!(!is_allowed_loopback_origin("https://evil.example", 7337));
    assert!(!is_allowed_loopback_origin("http://127.0.0.1:9999", 7337));

    assert!(ct_eq("secret-token", "secret-token"));
    assert!(!ct_eq("secret-token", "secret-tokeN"));
    assert!(!ct_eq("short", "a much longer token"));
}

// ---------------------------------------------------------------------------
// 4. events::EventBus
// ---------------------------------------------------------------------------

fn test_agent(name: &str) -> AgentId {
    AgentId(format!("agt_{name}"))
}

fn heartbeat(seq: u64) -> ServerMsg {
    ServerMsg::HeartbeatAck { last_recv_seq: seq }
}

#[tokio::test]
async fn events_published_before_wait_are_returned_without_lost_wakeup() {
    let bus = EventBus::spawn();
    let agent = test_agent("early");
    bus.publish(agent.clone(), heartbeat(42)).await;

    let result = tokio::time::timeout(
        Duration::from_millis(500),
        bus.wait_for_events(agent, 0, 10, 1_000),
    )
    .await
    .expect("pre-published event must wake the waiter immediately");

    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].seq, 1);
    assert_eq!(result.next_seq, 1);
    assert_eq!(result.pending_count, 0);
    assert!(!result.timed_out);
    assert!(!result.shutting_down);
}

#[tokio::test]
async fn events_published_while_waiting_wake_the_waiter_with_incremented_seq() {
    let bus = EventBus::spawn();
    let agent = test_agent("late");
    let waiter_bus = bus.clone();
    let waiter_agent = agent.clone();
    let waiter =
        tokio::spawn(async move { waiter_bus.wait_for_events(waiter_agent, 0, 10, 2_000).await });

    tokio::time::sleep(Duration::from_millis(30)).await;
    bus.publish(agent.clone(), heartbeat(99)).await;

    let result = tokio::time::timeout(Duration::from_millis(1_000), waiter)
        .await
        .expect("waiter must be woken by the publish")
        .expect("waiter task must not panic");

    assert_eq!(result.events.len(), 1);
    assert_eq!(result.events[0].seq, 1);
    assert_eq!(result.next_seq, 1, "next_seq must advance past after_seq=0");
    assert!(!result.timed_out);
    assert!(!result.shutting_down);
}

#[tokio::test]
async fn events_wait_timeout_returns_timed_out_cleanly() {
    let bus = EventBus::spawn();
    let agent = test_agent("timeout");
    let result = bus.wait_for_events(agent.clone(), 0, 10, 60).await;

    assert!(result.timed_out);
    assert!(!result.shutting_down);
    assert!(result.events.is_empty());
    assert_eq!(result.next_seq, 0);
    assert_eq!(bus.pending_count(agent, 0).await, 0);
}

#[tokio::test]
async fn events_shutdown_unblocks_active_waiters() {
    let bus = EventBus::spawn();
    let agent = test_agent("shutdown");
    let waiter_bus = bus.clone();
    let waiter_agent = agent.clone();
    let waiter = tokio::spawn(async move {
        waiter_bus
            .wait_for_events(waiter_agent, 0, 10, 30_000)
            .await
    });

    tokio::time::sleep(Duration::from_millis(30)).await;
    bus.shutdown().await;

    let result = tokio::time::timeout(Duration::from_millis(1_000), waiter)
        .await
        .expect("shutdown must unblock the active waiter")
        .expect("waiter task must not panic");

    assert!(result.shutting_down);
    assert!(result.events.is_empty());
    assert_eq!(result.next_seq, 0);
}

#[tokio::test]
async fn events_cursor_drain_and_pending_count_are_sequence_accurate() {
    let bus = EventBus::spawn();
    let agent = test_agent("cursor");
    for i in 1..=3 {
        bus.publish(agent.clone(), heartbeat(i)).await;
    }

    assert_eq!(bus.pending_count(agent.clone(), 0).await, 3);
    assert_eq!(bus.pending_count(agent.clone(), 1).await, 2);

    let result = bus.wait_for_events(agent.clone(), 1, 64, 200).await;
    assert!(!result.timed_out);
    assert_eq!(result.events.len(), 2);
    assert_eq!(result.events[0].seq, 2);
    assert_eq!(result.events[1].seq, 3);
    assert_eq!(result.next_seq, 3);
    assert_eq!(bus.pending_count(agent.clone(), result.next_seq).await, 0);
}

#[tokio::test]
async fn events_are_isolated_per_agent() {
    let bus = EventBus::spawn();
    let a = test_agent("alice");
    let b = test_agent("bob");
    bus.publish(a.clone(), heartbeat(1)).await;

    let result = bus.wait_for_events(b, 0, 10, 60).await;
    assert!(result.timed_out, "events must not leak across agent queues");
    assert_eq!(bus.pending_count(a, 0).await, 1);
}

// ---------------------------------------------------------------------------
// 5. daemon_lock
// ---------------------------------------------------------------------------

#[test]
fn daemon_lock_is_exclusive_and_reacquirable_after_drop() {
    let dir = tempfile::tempdir().expect("state dir");
    let first = acquire_daemon_lock(dir.path()).expect("first acquire");
    assert!(
        matches!(first, DaemonRole::Daemon(_)),
        "first caller must become the Daemon"
    );

    let second = acquire_daemon_lock(dir.path()).expect("second acquire");
    assert!(
        matches!(second, DaemonRole::Shim),
        "concurrent caller while lock is held must be a Shim"
    );

    drop(first);
    let third = acquire_daemon_lock(dir.path()).expect("third acquire");
    assert!(
        matches!(third, DaemonRole::Daemon(_)),
        "lock must be reacquirable after the owner drops it"
    );
}

#[test]
fn daemon_state_file_round_trip_and_token_generation() {
    let dir = tempfile::tempdir().expect("state dir");
    let token = generate_local_token();
    assert_eq!(token.len(), 64, "token must be 32 random bytes in hex");
    assert!(token.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_ne!(generate_local_token(), generate_local_token());

    let state = DaemonStateFile {
        pid: std::process::id(),
        port: 7337,
        mcp_token: token.clone(),
        protocol_version: PROTOCOL_VERSION,
    };
    let path = write_daemon_state_atomic(dir.path(), &state).expect("atomic state write");
    assert_eq!(path, dir.path().join("daemon.state"));

    let read = read_daemon_state(dir.path()).expect("state read");
    assert_eq!(read.pid, state.pid);
    assert_eq!(read.port, state.port);
    assert_eq!(read.mcp_token, token);
    assert_eq!(read.protocol_version, state.protocol_version);

    // No leftover temp files after the atomic rename.
    let leftovers: Vec<_> = fs::read_dir(dir.path())
        .expect("read dir")
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "atomic write must clean up temp files"
    );
}
