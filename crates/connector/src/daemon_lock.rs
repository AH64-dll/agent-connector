use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use fs2::FileExt;
use rand::Rng;
use serde::{Deserialize, Serialize};

/// Ownership result when attempting to become the single local `agent-connector` daemon.
pub enum DaemonRole {
    Daemon(DaemonLock),
    Shim,
}

/// Kernel-held exclusive file lock; automatically released by the OS on process exit or crash.
pub struct DaemonLock {
    _file: File,
}

/// Atomically-written discovery file describing how shims reach the active daemon.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DaemonStateFile {
    pub pid: u32,
    pub port: u16,
    pub mcp_token: String,
    pub protocol_version: u16,
}

pub fn default_state_dir() -> PathBuf {
    if let Ok(local) = std::env::var("LOCALAPPDATA") {
        PathBuf::from(local).join("agent-connector")
    } else if let Ok(xdg) = std::env::var("XDG_STATE_HOME") {
        PathBuf::from(xdg).join("agent-connector")
    } else if let Ok(home) = std::env::var("HOME") {
        PathBuf::from(home).join(".agent-connector")
    } else {
        std::env::temp_dir().join("agent-connector")
    }
}

/// Acquires the kernel-held exclusive lock on `daemon.lock`.
/// Never uses PID-file deletion or kill logic.
pub fn acquire_daemon_lock(state_dir: &Path) -> Result<DaemonRole> {
    std::fs::create_dir_all(state_dir)
        .with_context(|| format!("failed to create state dir {}", state_dir.display()))?;
    let lock_path = state_dir.join("daemon.lock");
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)
        .with_context(|| format!("failed to open {}", lock_path.display()))?;

    match file.try_lock_exclusive() {
        Ok(()) => Ok(DaemonRole::Daemon(DaemonLock { _file: file })),
        Err(e) if is_would_block(&e) => Ok(DaemonRole::Shim),
        Err(e) => Err(e).context("failed to lock daemon.lock"),
    }
}

/// Atomically writes `daemon.state` (write temp file -> rename) with restricted permissions.
pub fn write_daemon_state_atomic(state_dir: &Path, state: &DaemonStateFile) -> Result<PathBuf> {
    std::fs::create_dir_all(state_dir)?;
    let target = state_dir.join("daemon.state");
    let tmp = state_dir.join(format!("daemon.state.{}.tmp", std::process::id()));
    let json = serde_json::to_vec_pretty(state)?;

    std::fs::write(&tmp, &json)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    std::fs::rename(&tmp, &target)?;
    Ok(target)
}

pub fn read_daemon_state(state_dir: &Path) -> Result<DaemonStateFile> {
    let path = state_dir.join("daemon.state");
    let raw = std::fs::read_to_string(&path)
        .with_context(|| format!("failed to read {}", path.display()))?;
    serde_json::from_str(&raw).context("invalid daemon.state JSON")
}

pub fn generate_local_token() -> String {
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    hex::encode(bytes)
}

fn is_would_block(e: &io::Error) -> bool {
    matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::PermissionDenied)
        || e.raw_os_error() == Some(33) // Windows ERROR_LOCK_VIOLATION
        || e.raw_os_error() == Some(32) // Windows ERROR_SHARING_VIOLATION
}
