use std::fs::File;
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::sync::LazyLock;

use regex::Regex;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SecurityError {
    #[error("path rejected: {0}")]
    InvalidPath(String),
    #[error("path escapes repository sandbox")]
    PathEscape,
    #[error("access to sensitive/secret file is blocked: {0}")]
    SecretBlocked(String),
    #[error("io error: {0}")]
    Io(String),
}

const RESERVED_WINDOWS_NAMES: &[&str] = &[
    "con", "prn", "aux", "nul", "com1", "com2", "com3", "com4", "com5", "com6", "com7", "com8",
    "com9", "lpt1", "lpt2", "lpt3", "lpt4", "lpt5", "lpt6", "lpt7", "lpt8", "lpt9",
];

const BLOCKED_DIR_COMPONENTS: &[&str] = &[
    ".ssh", ".aws", ".kube", ".git", ".gnupg", ".claude", ".cursor", "appdata",
];

const BLOCKED_EXTENSIONS: &[&str] = &[
    "pem",
    "key",
    "pfx",
    "p12",
    "jks",
    "keystore",
    "kdbx",
    "ovpn",
    "sqlite",
    "sqlite3",
    "db",
    "keychain-db",
];

const BLOCKED_FILENAMES: &[&str] = &[
    ".env",
    ".git-credentials",
    ".npmrc",
    ".pypirc",
    ".netrc",
    "_netrc",
    ".htpasswd",
    "id_rsa",
    "id_ed25519",
    "id_ecdsa",
    "id_dsa",
    "credentials.json",
    "terraform.tfstate",
    "daemon.state",
];

const ALLOWED_DOT_DIRS: &[&str] = &[".agent-collab", ".github"];

/// Resolves a user/peer-supplied relative path safely inside `repo_root`.
/// Blocks `..`, absolute paths, Windows UNC (`\\server\share`), device paths (`\\.\`),
/// NTFS Alternate Data Streams (`file:stream`), drive prefixes (`C:`), symlinks escaping the repo,
/// and sensitive credential files/directories.
pub fn resolve_safe_path(repo_root: &Path, user_rel_path: &str) -> Result<PathBuf, SecurityError> {
    if user_rel_path.is_empty() {
        return Err(SecurityError::InvalidPath("empty path".to_string()));
    }
    if user_rel_path.contains('\0') {
        return Err(SecurityError::InvalidPath("null byte in path".to_string()));
    }
    if user_rel_path.contains('\\') {
        return Err(SecurityError::InvalidPath(
            "backslashes are not permitted; use forward slashes".to_string(),
        ));
    }
    if user_rel_path.contains(':') {
        return Err(SecurityError::InvalidPath(
            "colons are not permitted (blocks drive letters & NTFS ADS)".to_string(),
        ));
    }
    if user_rel_path.starts_with('/') {
        return Err(SecurityError::InvalidPath(
            "absolute paths are not permitted".to_string(),
        ));
    }

    let rel = Path::new(user_rel_path);
    let mut normal_segments: Vec<String> = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::Normal(os_str) => {
                let seg = os_str
                    .to_str()
                    .ok_or_else(|| SecurityError::InvalidPath("non-UTF-8 path".to_string()))?;
                validate_segment(seg)?;
                normal_segments.push(seg.to_string());
            }
            _ => {
                return Err(SecurityError::InvalidPath(
                    "only normal relative path components are allowed".to_string(),
                ));
            }
        }
    }

    if normal_segments.is_empty() {
        return Err(SecurityError::InvalidPath(
            "empty relative path".to_string(),
        ));
    }

    // Check secret/dotfile rules on logical segments BEFORE touching the disk.
    check_secret_rules(&normal_segments)?;

    let canon_root = dunce::canonicalize(repo_root)
        .map_err(|e| SecurityError::Io(format!("cannot canonicalize repo root: {e}")))?;

    // Walk segments checking each step isn't a symlink escaping the repo.
    let mut cur = canon_root.clone();
    for seg in &normal_segments {
        cur.push(seg);
    }

    let canon_target = dunce::canonicalize(&cur)
        .map_err(|e| SecurityError::Io(format!("cannot resolve target path: {e}")))?;

    // Component-wise containment check (case-insensitive on Windows).
    if !is_path_within(&canon_root, &canon_target) {
        return Err(SecurityError::PathEscape);
    }

    // Re-check secret rules on the canonicalized final filename as well (defeats 8.3 short names).
    let relative_canon = strip_root_components(&canon_root, &canon_target)?;
    check_secret_rules(&relative_canon)?;

    Ok(canon_target)
}

/// Reads a validated repo file with a strict streaming byte cap (`Read::take`) and applies
/// secret redaction before returning `(redacted_text, truncated)`.
pub fn read_safe_file_bounded(
    repo_root: &Path,
    user_rel_path: &str,
    max_bytes: usize,
) -> Result<(String, bool), SecurityError> {
    let safe_path = resolve_safe_path(repo_root, user_rel_path)?;
    let meta = std::fs::symlink_metadata(&safe_path)
        .map_err(|e| SecurityError::Io(format!("stat failed: {e}")))?;
    if !meta.is_file() {
        return Err(SecurityError::InvalidPath(
            "target is not a regular file".to_string(),
        ));
    }

    let file = File::open(&safe_path).map_err(|e| SecurityError::Io(e.to_string()))?;
    let cap = max_bytes.min(protocol::MAX_TOOL_OUTPUT_BYTES);
    let mut buf = Vec::with_capacity(cap.min(64 * 1024));
    file.take((cap as u64).saturating_add(1))
        .read_to_end(&mut buf)
        .map_err(|e| SecurityError::Io(e.to_string()))?;

    let truncated = buf.len() > cap;
    if truncated {
        buf.truncate(cap);
    }

    let text = String::from_utf8_lossy(&buf);
    let redacted = redact_secrets(&text);
    Ok((redacted, truncated))
}

/// Scans and redacts common secret patterns (private keys, API keys, GitHub/AWS tokens, JWTs,
/// inline passwords/secrets) before any tool output crosses the WebSocket.
pub fn redact_secrets(input: &str) -> String {
    static PATTERNS: LazyLock<Vec<(Regex, &'static str)>> = LazyLock::new(|| {
        let specs: &[(&str, &str)] = &[
            (
                r"(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
                "[REDACTED_PRIVATE_KEY]",
            ),
            (
                r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b",
                "[REDACTED_GITHUB_TOKEN]",
            ),
            (r"\bgithub_pat_[A-Za-z0-9_]{20,}\b", "[REDACTED_GITHUB_PAT]"),
            (
                r"\b(?:sk|pk)_(?:live|test)_[A-Za-z0-9]{16,}\b",
                "[REDACTED_API_KEY]",
            ),
            (r"\bsk-[A-Za-z0-9_-]{20,}\b", "[REDACTED_API_KEY]"),
            (r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b", "[REDACTED_AWS_KEY]"),
            (
                r"\beyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b",
                "[REDACTED_JWT]",
            ),
            (
                r"(?i)(password|passwd|secret|api[_-]?key|access[_-]?token|auth[_-]?token)\s*([:=])\s*['\x22]?([^\s'\x22]{8,})['\x22]?",
                "$1$2[REDACTED]",
            ),
        ];
        specs
            .iter()
            .filter_map(|(pat, rep)| Regex::new(pat).ok().map(|re| (re, *rep)))
            .collect()
    });

    let mut out = input.to_string();
    for (re, replacement) in PATTERNS.iter() {
        out = re.replace_all(&out, *replacement).into_owned();
    }
    out
}

fn validate_segment(seg: &str) -> Result<(), SecurityError> {
    let trimmed_win = seg.trim_end_matches(['.', ' ']);
    if trimmed_win.is_empty() {
        return Err(SecurityError::InvalidPath("empty segment".to_string()));
    }
    let stem = trimmed_win
        .split('.')
        .next()
        .unwrap_or(trimmed_win)
        .to_ascii_lowercase();
    if RESERVED_WINDOWS_NAMES.contains(&stem.as_str()) {
        return Err(SecurityError::InvalidPath(format!(
            "reserved device name '{seg}'"
        )));
    }
    Ok(())
}

fn check_secret_rules(segments: &[String]) -> Result<(), SecurityError> {
    let last_idx = segments.len().saturating_sub(1);
    for (idx, seg) in segments.iter().enumerate() {
        let cleaned = seg.trim_end_matches(['.', ' ']).to_ascii_lowercase();

        if BLOCKED_DIR_COMPONENTS.contains(&cleaned.as_str()) {
            return Err(SecurityError::SecretBlocked(seg.clone()));
        }

        // Dotfiles / dotdirs: allow only explicit safe directories like `.agent-collab`.
        if cleaned.starts_with('.') {
            if idx < last_idx {
                if !ALLOWED_DOT_DIRS.contains(&cleaned.as_str()) {
                    return Err(SecurityError::SecretBlocked(seg.clone()));
                }
            } else {
                // Any `.env` or `.env.*` or other dotfile at leaf is blocked unless `.gitignore` / `.gitattributes`.
                let safe_leaf_dotfiles = [".gitignore", ".gitattributes", ".editorconfig"];
                if !safe_leaf_dotfiles.contains(&cleaned.as_str()) {
                    return Err(SecurityError::SecretBlocked(seg.clone()));
                }
            }
        }

        if idx == last_idx {
            if BLOCKED_FILENAMES.contains(&cleaned.as_str())
                || cleaned.starts_with(".env")
                || cleaned.starts_with("service-account")
                || cleaned.starts_with("id_rsa")
                || cleaned.starts_with("id_ed25519")
            {
                return Err(SecurityError::SecretBlocked(seg.clone()));
            }
            if let Some((_, ext)) = cleaned.rsplit_once('.')
                && BLOCKED_EXTENSIONS.contains(&ext)
            {
                return Err(SecurityError::SecretBlocked(seg.clone()));
            }
        }
    }
    Ok(())
}

fn is_path_within(root: &Path, candidate: &Path) -> bool {
    strip_root_components(root, candidate).is_ok()
}

fn strip_root_components(root: &Path, candidate: &Path) -> Result<Vec<String>, SecurityError> {
    let root_comps: Vec<String> = root
        .components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect();
    let cand_comps: Vec<String> = candidate
        .components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect();

    if cand_comps.len() < root_comps.len() {
        return Err(SecurityError::PathEscape);
    }

    for (r, c) in root_comps.iter().zip(cand_comps.iter()) {
        let eq = if cfg!(windows) {
            r.eq_ignore_ascii_case(c)
        } else {
            r == c
        };
        if !eq {
            return Err(SecurityError::PathEscape);
        }
    }

    Ok(cand_comps[root_comps.len()..].to_vec())
}
