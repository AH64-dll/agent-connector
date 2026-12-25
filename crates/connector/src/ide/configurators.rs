//! Auto-configurators for the seven supported IDEs.
//!
//! Every configurator implements [`crate::ide::IdeConfigurator`] and produces a
//! [`ConfigPatch`] that is safe to apply: it preserves every pre-existing
//! top-level key, every other MCP server entry, and is idempotent (feeding the
//! produced JSON back into `build_patch` yields byte-identical output).

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result};
use serde::Serialize;
use serde_json::{Map, Value};

use crate::ide::{ConfigPatch, IdeConfigurator, McpEndpointConfig};

/// Key used by Cursor, Claude, Gemini CLI, Windsurf and Antigravity.
const SERVERS_KEY: &str = "mcpServers";
/// OpenCode deliberately uses a different top-level key.
const OPENCODE_MCP_KEY: &str = "mcp";

// ---------------------------------------------------------------------------
// Path helpers
// ---------------------------------------------------------------------------

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .filter(|p| !p.as_os_str().is_empty())
}

fn home_config_path(relative: &str) -> Option<PathBuf> {
    home_dir().map(|home| home.join(relative))
}

fn cursor_paths() -> Vec<PathBuf> {
    home_config_path(".cursor/mcp.json").into_iter().collect()
}

fn claude_code_paths() -> Vec<PathBuf> {
    let mut paths = Vec::new();
    if let Some(path) = home_config_path(".claude.json") {
        paths.push(path);
    }
    if let Ok(cwd) = std::env::current_dir() {
        paths.push(cwd.join(".mcp.json"));
    }
    paths
}

fn claude_desktop_paths() -> Vec<PathBuf> {
    let mut paths = Vec::new();
    // Windows: %APPDATA%/Claude/claude_desktop_config.json
    if let Some(appdata) = std::env::var_os("APPDATA") {
        let path = PathBuf::from(appdata)
            .join("Claude")
            .join("claude_desktop_config.json");
        if !path.as_os_str().is_empty() {
            paths.push(path);
        }
    }
    // macOS: ~/Library/Application Support/Claude/claude_desktop_config.json
    if let Some(path) =
        home_config_path("Library/Application Support/Claude/claude_desktop_config.json")
    {
        paths.push(path);
    }
    paths
}

fn gemini_cli_paths() -> Vec<PathBuf> {
    home_config_path(".gemini/settings.json")
        .into_iter()
        .collect()
}

fn windsurf_paths() -> Vec<PathBuf> {
    home_config_path(".codeium/windsurf/mcp_config.json")
        .into_iter()
        .collect()
}

fn opencode_paths() -> Vec<PathBuf> {
    let mut paths = Vec::new();
    if let Ok(cwd) = std::env::current_dir() {
        paths.push(cwd.join("opencode.json"));
    }
    if let Some(path) = home_config_path(".config/opencode/opencode.json") {
        paths.push(path);
    }
    paths
}

fn antigravity_paths() -> Vec<PathBuf> {
    let mut paths = Vec::new();
    // Official Antigravity global MCP config path (~/.gemini/config/mcp_config.json)
    if let Some(path) = home_config_path(".gemini/config/mcp_config.json") {
        paths.push(path);
    }
    // Legacy/alternate fallback path
    if let Some(path) = home_config_path(".gemini/antigravity/mcp_config.json") {
        paths.push(path);
    }
    paths
}

// ---------------------------------------------------------------------------
// Patch construction
// ---------------------------------------------------------------------------

/// Shape of the MCP entry written into the config file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryShape {
    /// `{ "command": "<binary>", "args": ["mcp", "--agent", "<agent>"] }`
    Stdio,
    /// `{ "type": "local", "command": ["<binary>", "mcp", "--agent", "<agent>"], "enabled": true }`
    OpenCodeLocal,
}

fn parse_config(existing_content: Option<&str>) -> Result<Value> {
    match existing_content {
        None => Ok(Value::Object(Map::new())),
        Some(text) if text.trim().is_empty() => Ok(Value::Object(Map::new())),
        Some(text) => serde_json::from_str(text).context("existing IDE config is not valid JSON"),
    }
}

fn build_patch_for(
    ide_name: &str,
    top_key: &str,
    shape: EntryShape,
    config_path: &Path,
    existing_content: Option<&str>,
    mcp: &McpEndpointConfig,
) -> Result<ConfigPatch> {
    let existed = existing_content.is_some();
    let mut root = parse_config(existing_content)?;
    let binary = mcp.binary_path.to_string_lossy().into_owned();

    {
        let root_obj = root
            .as_object_mut()
            .ok_or_else(|| anyhow::anyhow!("{ide_name}: config root must be a JSON object"))?;

        match root_obj.get(top_key) {
            None => {
                root_obj.insert(top_key.to_string(), Value::Object(Map::new()));
            }
            Some(Value::Object(_)) => {}
            Some(other) => {
                anyhow::bail!("{ide_name}: '{top_key}' must be a JSON object, found {other}");
            }
        }

        let servers = match root_obj.get_mut(top_key) {
            Some(Value::Object(map)) => map,
            _ => anyhow::bail!("{ide_name}: '{top_key}' must be a JSON object"),
        };

        // Merge into our own entry instead of replacing it so that any extra
        // keys a user placed there survive. Other servers are never touched.
        let mut entry = match servers.get(&mcp.server_name) {
            Some(Value::Object(map)) => map.clone(),
            _ => Map::new(),
        };

        match shape {
            EntryShape::Stdio => {
                entry.insert("command".to_string(), Value::String(binary));
                entry.insert(
                    "args".to_string(),
                    Value::Array(vec![
                        Value::String("mcp".to_string()),
                        Value::String("--agent".to_string()),
                        Value::String(mcp.agent_name.clone()),
                    ]),
                );
            }
            EntryShape::OpenCodeLocal => {
                entry.insert("type".to_string(), Value::String("local".to_string()));
                entry.insert(
                    "command".to_string(),
                    Value::Array(vec![
                        Value::String(binary),
                        Value::String("mcp".to_string()),
                        Value::String("--agent".to_string()),
                        Value::String(mcp.agent_name.clone()),
                    ]),
                );
                entry.insert("enabled".to_string(), Value::Bool(true));
            }
        }

        servers.insert(mcp.server_name.clone(), Value::Object(entry));
    }

    let patched_json =
        serde_json::to_string_pretty(&root).context("failed to serialize patched IDE config")?;

    Ok(ConfigPatch {
        ide_name: ide_name.to_string(),
        config_path: config_path.to_path_buf(),
        existed,
        patched_json,
        restart_required: true,
    })
}

// ---------------------------------------------------------------------------
// The seven configurators
// ---------------------------------------------------------------------------

/// Cursor — `~/.cursor/mcp.json`.
pub struct CursorConfigurator;

impl IdeConfigurator for CursorConfigurator {
    fn ide_name(&self) -> &'static str {
        "Cursor"
    }

    fn default_config_paths(&self) -> Vec<PathBuf> {
        cursor_paths()
    }

    fn build_patch(
        &self,
        config_path: &Path,
        existing_content: Option<&str>,
        mcp: &McpEndpointConfig,
    ) -> Result<ConfigPatch> {
        build_patch_for(
            self.ide_name(),
            SERVERS_KEY,
            EntryShape::Stdio,
            config_path,
            existing_content,
            mcp,
        )
    }
}

/// Claude Code — `~/.claude.json` and the project-local `.mcp.json`.
pub struct ClaudeCodeConfigurator;

impl IdeConfigurator for ClaudeCodeConfigurator {
    fn ide_name(&self) -> &'static str {
        "Claude Code"
    }

    fn default_config_paths(&self) -> Vec<PathBuf> {
        claude_code_paths()
    }

    fn build_patch(
        &self,
        config_path: &Path,
        existing_content: Option<&str>,
        mcp: &McpEndpointConfig,
    ) -> Result<ConfigPatch> {
        build_patch_for(
            self.ide_name(),
            SERVERS_KEY,
            EntryShape::Stdio,
            config_path,
            existing_content,
            mcp,
        )
    }
}

/// Claude Desktop — `%APPDATA%/Claude/claude_desktop_config.json` on Windows,
/// `~/Library/Application Support/Claude/claude_desktop_config.json` on macOS.
pub struct ClaudeDesktopConfigurator;

impl IdeConfigurator for ClaudeDesktopConfigurator {
    fn ide_name(&self) -> &'static str {
        "Claude Desktop"
    }

    fn default_config_paths(&self) -> Vec<PathBuf> {
        claude_desktop_paths()
    }

    fn build_patch(
        &self,
        config_path: &Path,
        existing_content: Option<&str>,
        mcp: &McpEndpointConfig,
    ) -> Result<ConfigPatch> {
        build_patch_for(
            self.ide_name(),
            SERVERS_KEY,
            EntryShape::Stdio,
            config_path,
            existing_content,
            mcp,
        )
    }
}

/// Gemini CLI — `~/.gemini/settings.json`.
pub struct GeminiCliConfigurator;

impl IdeConfigurator for GeminiCliConfigurator {
    fn ide_name(&self) -> &'static str {
        "Gemini CLI"
    }

    fn default_config_paths(&self) -> Vec<PathBuf> {
        gemini_cli_paths()
    }

    fn build_patch(
        &self,
        config_path: &Path,
        existing_content: Option<&str>,
        mcp: &McpEndpointConfig,
    ) -> Result<ConfigPatch> {
        build_patch_for(
            self.ide_name(),
            SERVERS_KEY,
            EntryShape::Stdio,
            config_path,
            existing_content,
            mcp,
        )
    }
}

/// Windsurf — `~/.codeium/windsurf/mcp_config.json`.
pub struct WindsurfConfigurator;

impl IdeConfigurator for WindsurfConfigurator {
    fn ide_name(&self) -> &'static str {
        "Windsurf"
    }

    fn default_config_paths(&self) -> Vec<PathBuf> {
        windsurf_paths()
    }

    fn build_patch(
        &self,
        config_path: &Path,
        existing_content: Option<&str>,
        mcp: &McpEndpointConfig,
    ) -> Result<ConfigPatch> {
        build_patch_for(
            self.ide_name(),
            SERVERS_KEY,
            EntryShape::Stdio,
            config_path,
            existing_content,
            mcp,
        )
    }
}

/// OpenCode — `opencode.json` / `~/.config/opencode/opencode.json`.
///
/// OpenCode is the odd one out: it uses the top-level `"mcp"` key and a
/// `"type": "local"` entry whose `command` is an argv array.
pub struct OpenCodeConfigurator;

impl IdeConfigurator for OpenCodeConfigurator {
    fn ide_name(&self) -> &'static str {
        "OpenCode"
    }

    fn default_config_paths(&self) -> Vec<PathBuf> {
        opencode_paths()
    }

    fn build_patch(
        &self,
        config_path: &Path,
        existing_content: Option<&str>,
        mcp: &McpEndpointConfig,
    ) -> Result<ConfigPatch> {
        build_patch_for(
            self.ide_name(),
            OPENCODE_MCP_KEY,
            EntryShape::OpenCodeLocal,
            config_path,
            existing_content,
            mcp,
        )
    }
}

/// Antigravity — `~/.gemini/antigravity/mcp_config.json`.
///
/// Probe-based: when no content is supplied it reads the config file itself,
/// then merges into the existing `"mcpServers"` object while preserving all
/// pre-existing keys.
pub struct AntigravityConfigurator;

impl IdeConfigurator for AntigravityConfigurator {
    fn ide_name(&self) -> &'static str {
        "Antigravity"
    }

    fn default_config_paths(&self) -> Vec<PathBuf> {
        antigravity_paths()
    }

    fn build_patch(
        &self,
        config_path: &Path,
        existing_content: Option<&str>,
        mcp: &McpEndpointConfig,
    ) -> Result<ConfigPatch> {
        let probed = if existing_content.is_none() && config_path.is_file() {
            fs::read_to_string(config_path).ok()
        } else {
            None
        };
        let content = existing_content.or(probed.as_deref());
        build_patch_for(
            self.ide_name(),
            SERVERS_KEY,
            EntryShape::Stdio,
            config_path,
            content,
            mcp,
        )
    }
}

// ---------------------------------------------------------------------------
// Registry, detection and application
// ---------------------------------------------------------------------------

/// All supported IDE configurators, in display order.
pub fn all_configurators() -> Vec<Box<dyn IdeConfigurator>> {
    vec![
        Box::new(CursorConfigurator),
        Box::new(ClaudeCodeConfigurator),
        Box::new(ClaudeDesktopConfigurator),
        Box::new(GeminiCliConfigurator),
        Box::new(WindsurfConfigurator),
        Box::new(OpenCodeConfigurator),
        Box::new(AntigravityConfigurator),
    ]
}

fn patches_for_paths<C: IdeConfigurator + ?Sized>(
    configurator: &C,
    paths: &[PathBuf],
    mcp: &McpEndpointConfig,
) -> Vec<ConfigPatch> {
    let mut patches = Vec::new();
    for path in paths {
        if !path.is_file() {
            continue;
        }
        let Ok(content) = fs::read_to_string(path) else {
            continue;
        };
        if let Ok(patch) = configurator.build_patch(path, Some(&content), mcp) {
            patches.push(patch);
        }
    }
    patches
}

/// Config files to touch for one IDE: those that exist, or else the standard one if the IDE's
/// own folder shows that it is installed. IDEs only create the file once a server is added.
fn patches_for_ide(
    configurator: &dyn IdeConfigurator,
    mcp: &McpEndpointConfig,
) -> Vec<ConfigPatch> {
    let paths = configurator.default_config_paths();
    let patches = patches_for_paths(configurator, &paths, mcp);
    if !patches.is_empty() || paths.iter().any(|p| p.is_file()) {
        return patches;
    }
    let home = home_dir();
    let cwd = std::env::current_dir().ok();
    paths
        .iter()
        .filter(|p| {
            p.parent().is_some_and(|dir| {
                dir.is_dir() && Some(dir) != home.as_deref() && Some(dir) != cwd.as_deref()
            })
        })
        .find_map(|p| configurator.build_patch(p, None, mcp).ok())
        .into_iter()
        .collect()
}

/// Detect installed IDEs and build idempotent patches for their config files.
pub fn detect_installed_ides(mcp: &McpEndpointConfig) -> Vec<ConfigPatch> {
    all_configurators()
        .iter()
        .flat_map(|c| patches_for_ide(c.as_ref(), mcp))
        .collect()
}

/// An installed IDE as shown in the dashboard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct IdeStatus {
    pub name: String,
    pub paths: Vec<PathBuf>,
    /// The agent this IDE is already set up to speak as.
    pub agent: Option<String>,
}

pub fn detect_ides(mcp: &McpEndpointConfig) -> Vec<IdeStatus> {
    let mut out: Vec<IdeStatus> = Vec::new();
    for patch in detect_installed_ides(mcp) {
        let agent = fs::read_to_string(&patch.config_path)
            .ok()
            .and_then(|text| configured_agent(&text, &mcp.server_name));
        match out.iter_mut().find(|i| i.name == patch.ide_name) {
            Some(ide) => {
                ide.paths.push(patch.config_path);
                ide.agent = ide.agent.take().or(agent);
            }
            None => out.push(IdeStatus {
                name: patch.ide_name,
                paths: vec![patch.config_path],
                agent,
            }),
        }
    }
    out
}

/// Reads `--agent <name>` back out of an IDE config that was set up earlier.
fn configured_agent(content: &str, server_name: &str) -> Option<String> {
    let root: Value = serde_json::from_str(content).ok()?;
    let entry = [SERVERS_KEY, OPENCODE_MCP_KEY]
        .iter()
        .find_map(|key| root.get(key)?.get(server_name))?;
    let args = entry
        .get("args")
        .or_else(|| entry.get("command"))?
        .as_array()?;
    let flag = args.iter().position(|a| a == "--agent")?;
    args.get(flag + 1)?.as_str().map(str::to_string)
}

/// Points an installed IDE at one agent, keeping a backup of every file changed.
pub fn configure_ide(ide_name: &str, mcp: &McpEndpointConfig) -> Result<Vec<PathBuf>> {
    let patches: Vec<ConfigPatch> = detect_installed_ides(mcp)
        .into_iter()
        .filter(|p| p.ide_name.eq_ignore_ascii_case(ide_name))
        .collect();
    if patches.is_empty() {
        anyhow::bail!("{ide_name} was not found, or its config file is not valid JSON");
    }
    let mut changed = Vec::new();
    for patch in patches {
        apply_patch_with_backup(&patch)?;
        changed.push(patch.config_path);
    }
    Ok(changed)
}

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Apply a patch: back up the original file (if any) to `<file>.bak`, then
/// atomically replace it with the patched JSON.
///
/// Returns `Some(backup_path)` when a backup was created, `None` otherwise.
pub fn apply_patch_with_backup(patch: &ConfigPatch) -> Result<Option<PathBuf>> {
    let target = &patch.config_path;

    let backup = if target.exists() {
        let file_name = target
            .file_name()
            .ok_or_else(|| anyhow::anyhow!("config path has no file name: {}", target.display()))?;
        let mut backup_name = OsString::from(file_name);
        backup_name.push(".bak");
        let backup_path = target.with_file_name(backup_name);
        fs::copy(target, &backup_path)
            .with_context(|| format!("failed to back up {}", target.display()))?;
        Some(backup_path)
    } else {
        None
    };

    if let Some(parent) = target.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create config directory {}", parent.display()))?;
    }

    let file_name = target
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("config path has no file name: {}", target.display()))?
        .to_string_lossy()
        .into_owned();
    let nonce = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = target.with_file_name(format!(".{file_name}.{}.{nonce}.tmp", std::process::id()));

    let write_result = (|| -> Result<()> {
        fs::write(&tmp, patch.patched_json.as_bytes())
            .with_context(|| format!("failed to write temporary config {}", tmp.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600))
                .with_context(|| format!("failed to restrict permissions on {}", tmp.display()))?;
        }
        fs::rename(&tmp, target)
            .with_context(|| format!("failed to replace config {}", target.display()))?;
        Ok(())
    })();

    if write_result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    write_result?;

    Ok(backup)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::path::Component;

    use super::*;
    use serde_json::json;

    #[test]
    fn a_configured_agent_is_read_back_from_both_layouts() {
        let mcp = sample_mcp();
        for c in all_configurators() {
            let patch = c
                .build_patch(Path::new("x.json"), Some("{}"), &mcp)
                .unwrap();
            assert_eq!(
                configured_agent(&patch.patched_json, &mcp.server_name).as_deref(),
                Some("Atlas"),
                "{}",
                c.ide_name()
            );
        }
        assert_eq!(configured_agent("{}", "agent-connector"), None);
    }

    fn sample_mcp() -> McpEndpointConfig {
        McpEndpointConfig {
            server_name: "agent-connector".to_string(),
            binary_path: PathBuf::from("C:/tools/agent-connector/agent-connector.exe"),
            agent_name: "Atlas".to_string(),
            http_url: "http://127.0.0.1:7337/mcp?agent=Atlas".to_string(),
            bearer_token_env: "AGENT_CONNECTOR_TOKEN".to_string(),
        }
    }

    fn binary_string() -> String {
        sample_mcp().binary_path.to_string_lossy().into_owned()
    }

    fn parsed(patch: &ConfigPatch) -> Value {
        serde_json::from_str(&patch.patched_json).expect("patched JSON must parse")
    }

    fn path_ends_with(path: &Path, parts: &[&str]) -> bool {
        let tail: Vec<String> = path
            .components()
            .filter_map(|component| match component {
                Component::Normal(os) => Some(os.to_string_lossy().into_owned()),
                _ => None,
            })
            .rev()
            .take(parts.len())
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        tail.iter().map(String::as_str).eq(parts.iter().copied())
    }

    /// Fresh config, merge into an existing config with unknown keys, and
    /// idempotency on the second run — for a standard `mcpServers` IDE.
    fn check_stdio_configurator<C: IdeConfigurator>(configurator: C) {
        let mcp = sample_mcp();
        let path = Path::new("/virtual/mcp_config.json");

        // Fresh config.
        let fresh = configurator
            .build_patch(path, None, &mcp)
            .expect("fresh patch must build");
        assert_eq!(fresh.ide_name, configurator.ide_name());
        assert_eq!(fresh.config_path.as_path(), path);
        assert!(!fresh.existed);
        assert!(fresh.restart_required);

        let root = parsed(&fresh);
        assert_eq!(root.as_object().map(|map| map.len()), Some(1));
        assert!(root.get(OPENCODE_MCP_KEY).is_none());
        assert_eq!(
            root[SERVERS_KEY]["agent-connector"]["command"],
            json!(binary_string())
        );
        assert_eq!(
            root[SERVERS_KEY]["agent-connector"]["args"],
            json!(["mcp", "--agent", "Atlas"])
        );

        // Merge into an existing config full of unrelated keys.
        let existing = json!({
            "customTopLevel": { "keep": true },
            "theme": "dark",
            "mcpServers": {
                "other-server": { "command": "other-bin", "args": ["--x"] },
                "agent-connector": { "command": "stale", "args": ["old"], "extra": 7 }
            }
        });
        let merged = configurator
            .build_patch(path, Some(&existing.to_string()), &mcp)
            .expect("merge patch must build");
        assert!(merged.existed);
        let merged_root = parsed(&merged);
        assert_eq!(merged_root["customTopLevel"], json!({ "keep": true }));
        assert_eq!(merged_root["theme"], json!("dark"));
        assert_eq!(
            merged_root[SERVERS_KEY]["other-server"],
            existing[SERVERS_KEY]["other-server"]
        );
        let own = &merged_root[SERVERS_KEY]["agent-connector"];
        assert_eq!(own["extra"], json!(7));
        assert_eq!(own["command"], json!(binary_string()));
        assert_eq!(own["args"], json!(["mcp", "--agent", "Atlas"]));

        // Idempotency: re-patching the patched JSON changes nothing.
        let again = configurator
            .build_patch(path, Some(&merged.patched_json), &mcp)
            .expect("second patch must build");
        assert!(again.existed);
        assert_eq!(again.patched_json, merged.patched_json);
    }

    #[test]
    fn cursor_patch() {
        check_stdio_configurator(CursorConfigurator);
    }

    #[test]
    fn claude_code_patch() {
        check_stdio_configurator(ClaudeCodeConfigurator);
    }

    #[test]
    fn claude_desktop_patch() {
        check_stdio_configurator(ClaudeDesktopConfigurator);
    }

    #[test]
    fn gemini_cli_patch() {
        check_stdio_configurator(GeminiCliConfigurator);
    }

    #[test]
    fn windsurf_patch() {
        check_stdio_configurator(WindsurfConfigurator);
    }

    #[test]
    fn antigravity_patch() {
        check_stdio_configurator(AntigravityConfigurator);
    }

    #[test]
    fn opencode_uses_mcp_key_with_exact_local_shape() {
        let mcp = sample_mcp();
        let configurator = OpenCodeConfigurator;
        let path = Path::new("/virtual/opencode.json");

        let fresh = configurator
            .build_patch(path, None, &mcp)
            .expect("fresh patch must build");
        let root = parsed(&fresh);
        assert_eq!(root.as_object().map(|map| map.len()), Some(1));
        assert!(
            root.get(SERVERS_KEY).is_none(),
            "OpenCode must not use mcpServers"
        );

        let entry = &root[OPENCODE_MCP_KEY]["agent-connector"];
        assert_eq!(entry["type"], json!("local"));
        assert_eq!(
            entry["command"],
            json!([binary_string(), "mcp", "--agent", "Atlas"])
        );
        assert_eq!(entry["enabled"], json!(true));
        assert!(entry.get("environment").is_none());

        let existing = json!({
            "unknown": 1,
            "mcp": {
                "another": { "type": "remote", "url": "http://example.test/mcp" }
            },
            "mcpServers": { "legacy": { "command": "legacy-bin" } }
        });
        let merged = configurator
            .build_patch(path, Some(&existing.to_string()), &mcp)
            .expect("merge patch must build");
        let merged_root = parsed(&merged);
        assert_eq!(merged_root["unknown"], json!(1));
        assert_eq!(
            merged_root[SERVERS_KEY]["legacy"],
            json!({ "command": "legacy-bin" })
        );
        assert_eq!(
            merged_root[OPENCODE_MCP_KEY]["another"],
            existing[OPENCODE_MCP_KEY]["another"]
        );
        assert_eq!(
            merged_root[OPENCODE_MCP_KEY]["agent-connector"]["type"],
            json!("local")
        );
        assert_eq!(
            merged_root[OPENCODE_MCP_KEY]["agent-connector"]["command"],
            json!([binary_string(), "mcp", "--agent", "Atlas"])
        );

        let again = configurator
            .build_patch(path, Some(&merged.patched_json), &mcp)
            .expect("second patch must build");
        assert_eq!(again.patched_json, merged.patched_json);
    }

    #[test]
    fn antigravity_probes_existing_file_when_content_is_absent() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("mcp_config.json");
        fs::write(
            &path,
            r#"{"probeKept": true, "mcpServers": {"other": {"command": "o"}}}"#,
        )
        .expect("write config");

        let patch = AntigravityConfigurator
            .build_patch(&path, None, &sample_mcp())
            .expect("probe patch must build");
        assert!(patch.existed);
        let root = parsed(&patch);
        assert_eq!(root["probeKept"], json!(true));
        assert_eq!(root[SERVERS_KEY]["other"], json!({ "command": "o" }));
        assert_eq!(
            root[SERVERS_KEY]["agent-connector"]["command"],
            json!(binary_string())
        );
    }

    #[test]
    fn malformed_configs_are_rejected_without_clobbering() {
        let mcp = sample_mcp();
        let path = Path::new("/virtual/mcp.json");
        assert!(
            CursorConfigurator
                .build_patch(path, Some("not json"), &mcp)
                .is_err()
        );
        assert!(
            CursorConfigurator
                .build_patch(path, Some("[1, 2, 3]"), &mcp)
                .is_err()
        );
        assert!(
            CursorConfigurator
                .build_patch(path, Some(r#"{"mcpServers": 42}"#), &mcp)
                .is_err()
        );
    }

    #[test]
    fn all_configurators_contains_seven_unique_ides() {
        let configurators = all_configurators();
        assert_eq!(configurators.len(), 7);
        let mut names: Vec<&str> = configurators.iter().map(|c| c.ide_name()).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), 7);
    }

    #[test]
    fn default_paths_match_contract() {
        assert!(
            CursorConfigurator
                .default_config_paths()
                .iter()
                .any(|p| path_ends_with(p, &[".cursor", "mcp.json"]))
        );

        let claude_code = ClaudeCodeConfigurator.default_config_paths();
        assert!(
            claude_code
                .iter()
                .any(|p| path_ends_with(p, &[".claude.json"]))
        );
        assert!(
            claude_code
                .iter()
                .any(|p| path_ends_with(p, &[".mcp.json"]))
        );

        assert!(
            ClaudeDesktopConfigurator
                .default_config_paths()
                .iter()
                .any(|p| path_ends_with(p, &["Claude", "claude_desktop_config.json"]))
        );

        assert!(
            GeminiCliConfigurator
                .default_config_paths()
                .iter()
                .any(|p| path_ends_with(p, &[".gemini", "settings.json"]))
        );

        assert!(
            WindsurfConfigurator
                .default_config_paths()
                .iter()
                .any(|p| path_ends_with(p, &[".codeium", "windsurf", "mcp_config.json"]))
        );

        let opencode = OpenCodeConfigurator.default_config_paths();
        assert!(
            opencode
                .iter()
                .any(|p| path_ends_with(p, &["opencode.json"]))
        );
        assert!(
            opencode
                .iter()
                .any(|p| path_ends_with(p, &[".config", "opencode", "opencode.json"]))
        );

        let antigravity = AntigravityConfigurator.default_config_paths();
        assert!(
            antigravity
                .iter()
                .any(|p| path_ends_with(p, &[".gemini", "config", "mcp_config.json"]))
        );
        assert!(
            antigravity
                .iter()
                .any(|p| path_ends_with(p, &[".gemini", "antigravity", "mcp_config.json"]))
        );
    }

    #[test]
    fn patches_are_only_built_for_existing_paths() {
        let dir = tempfile::tempdir().expect("tempdir");
        let existing = dir.path().join("existing.json");
        let missing = dir.path().join("missing.json");
        fs::write(&existing, r#"{"x": 1}"#).expect("write existing config");

        let patches = patches_for_paths(
            &CursorConfigurator,
            &[existing.clone(), missing],
            &sample_mcp(),
        );
        assert_eq!(patches.len(), 1);
        assert_eq!(patches[0].config_path, existing);
        assert!(patches[0].existed);
        assert_eq!(parsed(&patches[0])["x"], json!(1));
    }

    #[test]
    fn detect_installed_ides_only_touches_ides_that_are_present() {
        let patches = detect_installed_ides(&sample_mcp());
        for patch in &patches {
            // An IDE counts as installed if its config file or at least its folder exists.
            assert!(patch.config_path.parent().is_some_and(Path::is_dir));
            assert_eq!(patch.existed, patch.config_path.is_file());
            assert!(!patch.patched_json.is_empty());
        }
    }

    #[test]
    fn apply_patch_with_backup_creates_bak_and_writes_atomically() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("mcp.json");
        let backup_path = dir.path().join("mcp.json.bak");
        let original = r#"{"keepMe": true, "mcpServers": {"other": {"command": "x"}}}"#;
        fs::write(&path, original).expect("write original config");

        let mcp = sample_mcp();
        let patch = CursorConfigurator
            .build_patch(&path, Some(original), &mcp)
            .expect("patch must build");
        let backup = apply_patch_with_backup(&patch).expect("apply must succeed");
        assert_eq!(backup, Some(backup_path.clone()));
        assert_eq!(
            fs::read_to_string(&backup_path).expect("read backup"),
            original
        );
        assert_eq!(
            fs::read_to_string(&path).expect("read patched"),
            patch.patched_json
        );

        // Second run: backup now holds the patched file; result is unchanged.
        let patch2 = CursorConfigurator
            .build_patch(&path, Some(&patch.patched_json), &mcp)
            .expect("second patch must build");
        assert_eq!(patch2.patched_json, patch.patched_json);
        let backup2 = apply_patch_with_backup(&patch2).expect("second apply must succeed");
        assert_eq!(backup2, Some(backup_path.clone()));
        assert_eq!(
            fs::read_to_string(&backup_path).expect("read second backup"),
            patch.patched_json
        );
        assert_eq!(
            fs::read_to_string(&path).expect("read second patched"),
            patch2.patched_json
        );
    }

    #[test]
    fn apply_patch_without_existing_file_creates_no_backup() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("nested").join("mcp.json");
        let patch = CursorConfigurator
            .build_patch(&path, None, &sample_mcp())
            .expect("patch must build");

        let backup = apply_patch_with_backup(&patch).expect("apply must succeed");
        assert!(backup.is_none());
        assert_eq!(
            fs::read_to_string(&path).expect("read created config"),
            patch.patched_json
        );
        assert!(!dir.path().join("nested").join("mcp.json.bak").exists());
    }
}
