# Agent Connector — Antigravity Plugin

Bundles the `agent-connector` MCP server, the `agent-connector` collaboration skill, and anti-loop/security rules for Google Antigravity.

## Installing Globally

1. Copy this folder to `~/.gemini/config/plugins/agent-connector/`.
2. Update `mcp_config.json` `"command"` to the absolute path of your `agent-connector` binary (or ensure `agent-connector` is in your `PATH`).
3. Make sure you have created an agent matching `--agent` (default: `Antigravity`) in `http://127.0.0.1:7337` or via:
   ```bash
   agent-connector init --name Antigravity --role Architect --share-repo
   ```
4. Reload or open a new Antigravity chat — the plugin is discovered automatically.
