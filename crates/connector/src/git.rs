//! Local Git repository inspection and safe shared-repo metadata.
//!
//! Security invariants (see `docs/DESIGN.md` §4.4 / §5.3):
//! * Remote URLs are normalized **before** they are stored, logged or hashed.
//!   HTTPS userinfo (`user:token@`) is discarded entirely — the raw URL is
//!   never returned, printed or passed to a logger.
//! * Only local, read-only `git` commands with a fixed, safe `-c` flag set are
//!   spawned (no shell, no network, no credential prompts, cleared env).
//! * Nothing here panics: every failure degrades to an empty `RepoStatus` or a
//!   `None` fingerprint.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// Fixed hardening flags matching `crates/connector/src/tools/cmd.rs`.
const SAFE_GIT_FLAGS: &[&str] = &[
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
];

const GIT_TIMEOUT_SECS: u64 = 10;
const MAX_GIT_OUTPUT_BYTES: u64 = 1024 * 1024;
const MAX_DIRTY_FILES: usize = 1024;
const MAX_METADATA_LEN: usize = 4096;

const PLAN_STARTER: &str = "\
# Collaboration Plan

Shared workspace for agent collaboration.

## Goals
- Describe the task here.

## Ownership
- Record which agent owns which files here (soft claims live in the Hub).

## Status
- Update as work progresses.
";

const CONTRACTS_STARTER: &str = "\
# Contracts

Interfaces agreed between collaborating agents.

## API / Data contracts
- Document shared types, endpoints and invariants here.

## Ground rules
- Never commit secrets or raw remote URLs with credentials.
";

/// Normalizes a `git` remote URL into an opaque, credential-free fingerprint
/// of the form `host/owner/repo`.
///
/// Supported forms: `https://`, `http://`, `ssh://`, `git://` and the SCP-like
/// `git@host:owner/repo.git` syntax. HTTPS userinfo, ports, query strings,
/// fragments, trailing slashes and a trailing `.git` are removed; host and
/// path are lowercased. Unsupported/dangerous forms (`ext::`, `file://`, local
/// paths, empty strings) return `None`. The input is never logged.
pub fn normalize_remote_url(raw: &str) -> Option<String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }

    let (host, path) = if raw.contains("://") {
        let scheme_end = raw.find("://")?;
        let scheme = &raw[..scheme_end];
        if !is_allowed_scheme(scheme) {
            return None;
        }
        parse_url_body(&raw[scheme_end + 3..])?
    } else {
        parse_scp_style(raw)?
    };

    if !valid_host(host) {
        return None;
    }

    Some(format!("{}/{}", host.to_lowercase(), normalize_path(path)?))
}

fn is_allowed_scheme(scheme: &str) -> bool {
    scheme.eq_ignore_ascii_case("https")
        || scheme.eq_ignore_ascii_case("http")
        || scheme.eq_ignore_ascii_case("ssh")
        || scheme.eq_ignore_ascii_case("git")
}

/// Splits `user[:pass]@host[:port]/path` into `(host, path)`, discarding
/// userinfo and port. The discarded portion is never returned or logged.
fn parse_url_body(body: &str) -> Option<(&str, &str)> {
    if body.is_empty() {
        return None;
    }
    let (authority, path) = match body.find('/') {
        Some(idx) => (&body[..idx], &body[idx + 1..]),
        None => (body, ""),
    };
    let hostport = match authority.rfind('@') {
        Some(idx) => &authority[idx + 1..],
        None => authority,
    };
    let host = split_host(hostport)?;
    Some((host, path))
}

/// SCP-style syntax: `git@github.com:owner/repo.git`.
fn parse_scp_style(raw: &str) -> Option<(&str, &str)> {
    let (user, rest) = raw.split_once('@')?;
    if user.is_empty()
        || user.contains('/')
        || user.contains('\\')
        || user.contains(':')
        || user.contains('?')
        || user.contains('#')
    {
        return None;
    }
    let (host, path) = rest.split_once(':')?;
    Some((host, path))
}

/// Removes an optional `:port` while leaving bracketed IPv6 hosts intact.
fn split_host(hostport: &str) -> Option<&str> {
    let host = if hostport.starts_with('[') {
        let end = hostport.find(']')?;
        &hostport[..=end]
    } else {
        match hostport.find(':') {
            Some(idx) => &hostport[..idx],
            None => hostport,
        }
    };
    if valid_host(host) { Some(host) } else { None }
}

fn valid_host(host: &str) -> bool {
    !host.is_empty()
        && !host.starts_with('.')
        && host.chars().all(|c| {
            !c.is_whitespace()
                && !c.is_control()
                && !matches!(c, '/' | '\\' | '@' | '?' | '#' | ':')
        })
}

fn normalize_path(path: &str) -> Option<String> {
    let cut = match (path.find('?'), path.find('#')) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) | (None, Some(a)) => Some(a),
        (None, None) => None,
    };
    let path = match cut {
        Some(idx) => &path[..idx],
        None => path,
    };
    let path = path.trim_matches('/');
    if path.is_empty() {
        return None;
    }

    let path = match path.len().checked_sub(4).and_then(|idx| path.get(idx..)) {
        Some(suffix) if suffix.eq_ignore_ascii_case(".git") => &path[..path.len() - 4],
        _ => path,
    };
    if path.is_empty() {
        return None;
    }
    if path
        .split('/')
        .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return None;
    }
    if path
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || c == '\\')
    {
        return None;
    }
    Some(path.to_lowercase())
}

/// Returns a clean status for a path that is not a Git work tree, and never
/// fails otherwise. `repo_fingerprint` is the normalized origin remote URL
/// (`None` when there is no usable origin).
pub fn inspect_repo(repo_root: &Path) -> protocol::RepoStatus {
    let empty = || protocol::RepoStatus {
        repo_fingerprint: None,
        branch: None,
        dirty_files: Vec::new(),
        head_commit: None,
    };

    if !repo_root.join(".git").exists() {
        return empty();
    }

    let remote = git_output(repo_root, &["remote", "get-url", "origin"])
        .and_then(|raw| first_line(&raw, MAX_METADATA_LEN))
        .and_then(|raw| normalize_remote_url(&raw))
        .or_else(|| origin_from_config(repo_root).and_then(|raw| normalize_remote_url(&raw)));

    let branch = git_output(repo_root, &["rev-parse", "--abbrev-ref", "HEAD"])
        .and_then(|raw| first_line(&raw, 256))
        .filter(|line| line != "HEAD");

    let head_commit = git_output(repo_root, &["rev-parse", "--short", "HEAD"])
        .and_then(|raw| first_line(&raw, 256));

    let dirty_files = git_output(repo_root, &["status", "--porcelain"])
        .map(|raw| parse_dirty_files(&raw))
        .unwrap_or_default();

    protocol::RepoStatus {
        repo_fingerprint: remote,
        branch,
        dirty_files,
        head_commit,
    }
}

/// Fallback origin lookup: reads `.git/config` directly (including linked
/// worktrees whose `.git` is a `gitdir:` pointer file). The raw value is only
/// ever handed to `normalize_remote_url`.
fn origin_from_config(repo_root: &Path) -> Option<String> {
    let dot_git = repo_root.join(".git");
    let config_path = if dot_git.is_dir() {
        dot_git.join("config")
    } else if dot_git.is_file() {
        let pointer = std::fs::read_to_string(&dot_git).ok()?;
        let gitdir = pointer.strip_prefix("gitdir:")?.trim();
        let gitdir = Path::new(gitdir);
        let gitdir = if gitdir.is_absolute() {
            gitdir.to_path_buf()
        } else {
            repo_root.join(gitdir)
        };
        gitdir.join("config")
    } else {
        return None;
    };

    let config = std::fs::read_to_string(config_path).ok()?;
    let mut in_origin = false;
    for line in config.lines() {
        let line = line.trim();
        if line.starts_with('[') {
            in_origin = line.eq_ignore_ascii_case("[remote \"origin\"]")
                || line.eq_ignore_ascii_case("[remote 'origin']");
            continue;
        }
        if in_origin
            && let Some((key, value)) = line.split_once('=')
            && key.trim().eq_ignore_ascii_case("url")
        {
            let value = value.trim().trim_matches('"');
            if !value.is_empty() {
                return Some(value.to_string());
            }
        }
    }
    None
}

/// Runs a fixed, read-only git command with a cleared environment and a hard
/// timeout; `None` on any failure. Stderr is deliberately discarded so raw
/// remote URLs can never leak into logs.
fn git_output(repo_root: &Path, args: &[&str]) -> Option<Vec<u8>> {
    let canon_root = dunce::canonicalize(repo_root).ok()?;
    let mut command = Command::new("git");
    command
        .args(SAFE_GIT_FLAGS)
        .arg("-C")
        .arg(&canon_root)
        .args(args)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());

    for key in [
        "PATH",
        "SystemRoot",
        "COMSPEC",
        "HOME",
        "USERPROFILE",
        "TEMP",
        "TMP",
    ] {
        if let Ok(value) = std::env::var(key) {
            command.env(key, value);
        }
    }
    command
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_PAGER", "cat")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_OPTIONAL_LOCKS", "0");

    let mut child = command.spawn().ok()?;
    let deadline = Instant::now() + Duration::from_secs(GIT_TIMEOUT_SECS);
    let success = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status.success(),
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(_) => {
                let _ = child.kill();
                return None;
            }
        }
    };
    if !success {
        return None;
    }

    let mut stdout = Vec::with_capacity(4096);
    if let Some(mut pipe) = child.stdout.take() {
        let _ = pipe
            .by_ref()
            .take(MAX_GIT_OUTPUT_BYTES)
            .read_to_end(&mut stdout);
    }
    Some(stdout)
}

fn first_line(bytes: &[u8], max_len: usize) -> Option<String> {
    let line = String::from_utf8_lossy(bytes)
        .lines()
        .next()?
        .trim()
        .to_string();
    if line.is_empty() || line.len() > max_len || line.chars().any(char::is_control) {
        return None;
    }
    Some(line)
}

fn parse_dirty_files(bytes: &[u8]) -> Vec<String> {
    let mut files = Vec::new();
    for line in String::from_utf8_lossy(bytes).lines() {
        if files.len() >= MAX_DIRTY_FILES {
            break;
        }
        let path = match line.get(3..) {
            Some(rest) => rest,
            None => continue,
        };
        let path = match path.find(" -> ") {
            Some(idx) => &path[idx + 4..],
            None => path,
        };
        let path = path.trim().trim_matches('"');
        if path.is_empty() || path.len() > MAX_METADATA_LEN || path.chars().any(char::is_control) {
            continue;
        }
        files.push(path.to_string());
    }
    files
}

/// Creates `<repo_root>/.agent-collab/` with starter notes. Existing files are
/// never overwritten (idempotent `create_new` writes).
pub fn ensure_collab_dir(repo_root: &Path) -> anyhow::Result<PathBuf> {
    let dir = repo_root.join(".agent-collab");
    std::fs::create_dir_all(&dir)?;
    write_starter(&dir.join("PLAN.md"), PLAN_STARTER)?;
    write_starter(&dir.join("CONTRACTS.md"), CONTRACTS_STARTER)?;
    Ok(dir)
}

fn write_starter(path: &Path, contents: &str) -> std::io::Result<()> {
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(mut file) => file.write_all(contents.as_bytes()),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(err) => Err(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    /// Golden URL -> `repo_fingerprint` corpus (docs/BUILD_PLAN.md M3b).
    #[test]
    fn golden_normalize_remote_url_cases() {
        let cases: &[(&str, Option<&str>)] = &[
            (
                "https://github.com/Org/Repo.git",
                Some("github.com/org/repo"),
            ),
            (
                "https://user:ghp_secretToken123@github.com/Org/Repo.git",
                Some("github.com/org/repo"),
            ),
            (
                "https://oauth2:token@gitlab.com/group/subgroup/repo.git",
                Some("gitlab.com/group/subgroup/repo"),
            ),
            ("git@github.com:Org/Repo.git", Some("github.com/org/repo")),
            (
                "ssh://git@github.com:22/Org/Repo.git",
                Some("github.com/org/repo"),
            ),
            (
                "ssh://git@gitlab.example.com:2222/team/sub/proj/",
                Some("gitlab.example.com/team/sub/proj"),
            ),
            (
                "https://GitHub.Com/Org/Repo.git",
                Some("github.com/org/repo"),
            ),
            (
                "https://GITHUB.COM/ORG/REPO.GIT",
                Some("github.com/org/repo"),
            ),
            (
                "https://github.com/Org/Repo.git/",
                Some("github.com/org/repo"),
            ),
            (
                "https://github.com/Org/Repo.git///",
                Some("github.com/org/repo"),
            ),
            (
                "https://github.com/Org/Repo.git?ref=main",
                Some("github.com/org/repo"),
            ),
            (
                "https://github.com/Org/Repo.git#readme",
                Some("github.com/org/repo"),
            ),
            (
                "https://github.com/Org/Repo?x=1#y",
                Some("github.com/org/repo"),
            ),
            (
                "https://token@github.com/Org/Repo.git",
                Some("github.com/org/repo"),
            ),
            (
                "https://x-access-token:ghp_abc123@github.com/team/proj.git",
                Some("github.com/team/proj"),
            ),
            (
                "https://user:pass@gitlab.com/a/b/c/d.git?foo=bar#frag",
                Some("gitlab.com/a/b/c/d"),
            ),
            (
                "ssh://git@github.com/Org/Repo.git",
                Some("github.com/org/repo"),
            ),
            (
                "ssh://git@EXAMPLE.com:22/Team/Repo.git",
                Some("example.com/team/repo"),
            ),
            (
                "git@gitlab.example.com:team/sub/proj.git",
                Some("gitlab.example.com/team/sub/proj"),
            ),
            ("git@github.com:Org/Repo", Some("github.com/org/repo")),
            (
                "http://github.com/Org/Repo.git",
                Some("github.com/org/repo"),
            ),
            ("git://github.com/Org/Repo.git", Some("github.com/org/repo")),
            (
                "  https://github.com/Org/Repo.git  ",
                Some("github.com/org/repo"),
            ),
            (
                "https://github.com:443/Org/Repo.git",
                Some("github.com/org/repo"),
            ),
            (
                "git@github.com:Org/Repo.GIT?x=1",
                Some("github.com/org/repo"),
            ),
            ("ext::ssh -i /tmp/key git@github.com %S /repo", None),
            ("ext:ssh -oStrictHostKeyChecking=no git@host:repo", None),
            ("file:///home/user/repo", None),
            ("file://server/share/repo.git", None),
            ("", None),
            ("   ", None),
            ("/home/user/repo", None),
            ("./repo", None),
            ("../repo", None),
            (r"C:\repo\project", None),
            ("C:/repo/project", None),
            ("ftp://github.com/org/repo.git", None),
            ("https://github.com/", None),
            ("https://user:token@github.com/", None),
            ("not a url", None),
        ];

        for (idx, (raw, expected)) in cases.iter().enumerate() {
            let actual = normalize_remote_url(raw);
            assert_eq!(actual.as_deref(), *expected, "golden case #{idx}");
        }
    }

    #[test]
    fn embedded_credentials_never_leak_into_fingerprint() {
        let fingerprint = normalize_remote_url(
            "https://alice:ghp_supersecretToken999@GitHub.com/Org/PrivateRepo.git",
        );
        let fingerprint = fingerprint.as_deref().unwrap_or("");
        assert_eq!(fingerprint, "github.com/org/privaterepo");
        assert!(!fingerprint.contains("ghp_"));
        assert!(!fingerprint.contains("alice"));
        assert!(!fingerprint.contains("supersecret"));
    }

    #[test]
    fn inspect_repo_non_git_dir_is_clean() {
        let dir = tempfile::tempdir().expect("tempdir");
        let status = inspect_repo(dir.path());
        assert_eq!(status.repo_fingerprint, None);
        assert_eq!(status.branch, None);
        assert!(status.dirty_files.is_empty());
        assert_eq!(status.head_commit, None);
    }

    #[test]
    fn ensure_collab_dir_is_idempotent() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();

        let first = ensure_collab_dir(root).expect("first ensure_collab_dir");
        assert_eq!(first, root.join(".agent-collab"));
        let plan = first.join("PLAN.md");
        let contracts = first.join("CONTRACTS.md");
        assert!(plan.is_file());
        assert!(contracts.is_file());

        fs::write(&plan, "# Hand-written plan\n").expect("customize PLAN.md");
        let second = ensure_collab_dir(root).expect("second ensure_collab_dir");
        assert_eq!(first, second);
        assert_eq!(
            fs::read_to_string(&plan).expect("read PLAN.md"),
            "# Hand-written plan\n"
        );
        assert!(contracts.is_file());
    }
}
