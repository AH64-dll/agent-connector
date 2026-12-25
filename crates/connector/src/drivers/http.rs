//! Chat-only backends reached over HTTP. They answer from the conversation alone and cannot
//! read or change files.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;

use crate::drivers::{
    AgentDriver, DriverReply, WakePrompt, format_wake_prompt, parse_driver_json_or_fallback,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpKind {
    /// Local Ollama server (`OLLAMA_HOST`, default `http://127.0.0.1:11434`).
    Ollama,
    /// Any OpenAI-compatible API (`OPENAI_BASE_URL`, `OPENAI_API_KEY`).
    OpenAi,
}

pub struct HttpDriver {
    pub kind: HttpKind,
    pub model: String,
}

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| default.to_string())
}

/// `OLLAMA_HOST` is often a bare `host:port`, or `0.0.0.0` for the server's own benefit.
fn ollama_base(raw: &str) -> String {
    let with_scheme = if raw.contains("://") {
        raw.to_string()
    } else {
        format!("http://{raw}")
    };
    with_scheme
        .trim_end_matches('/')
        .replace("0.0.0.0", "127.0.0.1")
}

#[async_trait]
impl AgentDriver for HttpDriver {
    async fn run_turn(
        &self,
        prompt: &WakePrompt,
        _prior_session_id: Option<&str>,
    ) -> Result<DriverReply> {
        let body = serde_json::json!({
            "model": self.model,
            "stream": false,
            "messages": [{ "role": "user", "content": format_wake_prompt(prompt) }],
        });
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(300))
            .build()?;
        let (label, pointer, request) = match self.kind {
            HttpKind::Ollama => {
                let base = ollama_base(&env_or("OLLAMA_HOST", "http://127.0.0.1:11434"));
                (
                    "Ollama",
                    "/message/content",
                    client.post(format!("{base}/api/chat")),
                )
            }
            HttpKind::OpenAi => {
                let key = std::env::var("OPENAI_API_KEY")
                    .ok()
                    .filter(|k| !k.trim().is_empty())
                    .context("OPENAI_API_KEY is not set where the connector was started")?;
                let base = env_or("OPENAI_BASE_URL", "https://api.openai.com/v1");
                (
                    "The API",
                    "/choices/0/message/content",
                    client
                        .post(format!("{}/chat/completions", base.trim_end_matches('/')))
                        .bearer_auth(key),
                )
            }
        };
        let response = request
            .json(&body)
            .send()
            .await
            .with_context(|| format!("{label} could not be reached"))?;
        let status = response.status();
        let text = response.text().await?;
        if !status.is_success() {
            let detail: String = text.chars().take(400).collect();
            bail!("{label} answered HTTP {status}: {detail}");
        }
        let value: serde_json::Value =
            serde_json::from_str(&text).with_context(|| format!("{label} sent invalid JSON"))?;
        let answer = value
            .pointer(pointer)
            .and_then(|v| v.as_str())
            .with_context(|| format!("{label} sent no answer"))?;
        Ok(parse_driver_json_or_fallback(answer))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ollama_host_variants_become_usable_urls() {
        assert_eq!(ollama_base("127.0.0.1:11434"), "http://127.0.0.1:11434");
        assert_eq!(ollama_base("0.0.0.0:11434"), "http://127.0.0.1:11434");
        assert_eq!(ollama_base("https://gpu.lan/"), "https://gpu.lan");
    }
}
