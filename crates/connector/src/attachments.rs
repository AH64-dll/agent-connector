//! Safe, size-bounded cache for Discord/peer attachments.
//!
//! Untrusted filenames are **never** used as filesystem paths: every attachment is written to a
//! fresh UUID-named `.bin` file inside a private [`tempfile::TempDir`]. Both the in-memory and the
//! streamed download paths enforce [`protocol::MAX_ATTACHMENT_BYTES`] (10 MiB), with early aborts on
//! an oversized `Content-Length` or on streamed bytes going over the cap.

use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use reqwest::header::CONTENT_LENGTH;
use reqwest::{Client, Url};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

/// An attachment safely persisted in the private cache directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedAttachment {
    /// Absolute path of the UUID-named file inside the cache directory.
    pub local_path: PathBuf,
    /// Sanitized, **display-only** filename; never used to build a filesystem path.
    pub original_name: String,
    /// Caller-supplied MIME type, kept as metadata only.
    pub mime_type: String,
    /// Number of bytes actually written to `local_path`.
    pub size_bytes: u64,
    /// Lowercase hex SHA-256 digest of the bytes written to `local_path`.
    pub sha256_hex: String,
}

const DISPLAY_NAME_MAX_CHARS: usize = 120;
const FALLBACK_DISPLAY_NAME: &str = "attachment.bin";

/// Make an untrusted peer/Discord filename safe for **display only**.
///
/// This never produces a path. Path separators (`/`, `\`), parent markers (`..`), colons and
/// NUL/control characters are removed; the result is truncated to 120 characters and falls back
/// to `"attachment.bin"` when nothing usable remains. Callers must not use the result to touch
/// the filesystem — see [`AttachmentCache`] for the safe, UUID-named on-disk representation.
pub fn sanitize_display_filename(raw: &str) -> String {
    let filtered: String = raw
        .chars()
        .filter(|ch| !matches!(ch, '/' | '\\' | ':') && !ch.is_control())
        .collect();

    // Drop every `..` pair so the metadata can never resemble a traversal sequence.
    let mut cleaned = filtered;
    while cleaned.contains("..") {
        cleaned = cleaned.replace("..", "");
    }

    let truncated: String = cleaned.chars().take(DISPLAY_NAME_MAX_CHARS).collect();
    if truncated.is_empty() {
        FALLBACK_DISPLAY_NAME.to_string()
    } else {
        truncated
    }
}

/// A private temporary directory that holds attachment bytes under unpredictable names.
pub struct AttachmentCache {
    dir: tempfile::TempDir,
}

impl AttachmentCache {
    /// Creates a fresh, private cache directory prefixed with `agent-connector-att-`.
    pub fn new() -> Result<Self> {
        let dir = tempfile::Builder::new()
            .prefix("agent-connector-att-")
            .tempdir()
            .context("create attachment temp directory")?;
        Ok(Self { dir })
    }

    /// The private cache directory (useful to check containment in tests).
    #[cfg(test)]
    fn root(&self) -> &Path {
        self.dir.path()
    }

    fn unique_path(&self) -> PathBuf {
        self.dir.path().join(format!("{}.bin", Uuid::new_v4()))
    }

    fn saved(
        local_path: PathBuf,
        original_name: &str,
        mime_type: &str,
        size_bytes: u64,
        sha256_hex: String,
    ) -> SavedAttachment {
        SavedAttachment {
            local_path,
            original_name: sanitize_display_filename(original_name),
            mime_type: mime_type.to_string(),
            size_bytes,
            sha256_hex,
        }
    }

    /// Persists in-memory attachment bytes under a fresh UUID name, enforcing the 10 MiB cap.
    pub fn save_bytes(
        &self,
        original_name: &str,
        mime_type: &str,
        bytes: &[u8],
    ) -> Result<SavedAttachment> {
        let size_bytes = bytes.len() as u64;
        if size_bytes > protocol::MAX_ATTACHMENT_BYTES {
            bail!(
                "attachment too large: {size_bytes} bytes exceeds {}",
                protocol::MAX_ATTACHMENT_BYTES
            );
        }

        let path = self.unique_path();
        let sha256_hex = hex::encode(Sha256::digest(bytes));

        let write_result = (|| -> Result<()> {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .with_context(|| format!("create attachment file {}", path.display()))?;
            file.write_all(bytes)
                .with_context(|| format!("write attachment file {}", path.display()))?;
            file.flush()
                .with_context(|| format!("flush attachment file {}", path.display()))?;
            Ok(())
        })();
        if write_result.is_err() {
            let _ = std::fs::remove_file(&path);
        }
        write_result?;

        Ok(Self::saved(
            path,
            original_name,
            mime_type,
            size_bytes,
            sha256_hex,
        ))
    }

    /// Downloads an attachment over HTTPS (loopback HTTP is allowed for local tests only),
    /// streaming it to a UUID-named file with a hard 10 MiB cap.
    pub async fn download_from_url(
        &self,
        client: &Client,
        url: &str,
        original_name: &str,
        mime_type: &str,
    ) -> Result<SavedAttachment> {
        let parsed = validate_attachment_url(url)?;

        let mut response = client
            .get(parsed)
            .send()
            .await
            .context("fetch attachment URL")?;
        ensure_content_length_ok(&response)?;
        response
            .error_for_status_ref()
            .context("attachment download returned an error status")?;

        let path = self.unique_path();
        let stream_result = stream_response_to_file(&mut response, &path).await;
        if stream_result.is_err() {
            let _ = tokio::fs::remove_file(&path).await;
        }
        let (size_bytes, sha256_hex) = stream_result?;

        Ok(Self::saved(
            path,
            original_name,
            mime_type,
            size_bytes,
            sha256_hex,
        ))
    }
}

/// Only HTTPS URLs are accepted, with a narrow `http://127.0.0.1` exception for local tests.
fn validate_attachment_url(url: &str) -> Result<Url> {
    let parsed = Url::parse(url).context("invalid attachment URL")?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        bail!("attachment URL must not contain credentials");
    }

    match parsed.scheme() {
        "https" if parsed.host_str().is_some() => Ok(parsed),
        "http" if parsed.host_str() == Some("127.0.0.1") => Ok(parsed),
        _ => bail!(
            "attachment URL must use https (only http://127.0.0.1 is allowed for local tests)"
        ),
    }
}

/// Reject obvious oversize responses before writing any bytes to disk.
fn ensure_content_length_ok(response: &reqwest::Response) -> Result<()> {
    if let Some(len) = response.content_length()
        && len > protocol::MAX_ATTACHMENT_BYTES
    {
        bail!(
            "attachment Content-Length {len} exceeds {}",
            protocol::MAX_ATTACHMENT_BYTES
        );
    }
    if let Some(raw) = response.headers().get(CONTENT_LENGTH)
        && let Ok(text) = raw.to_str()
        && let Ok(len) = text.parse::<u64>()
        && len > protocol::MAX_ATTACHMENT_BYTES
    {
        bail!(
            "attachment Content-Length header {len} exceeds {}",
            protocol::MAX_ATTACHMENT_BYTES
        );
    }
    Ok(())
}

/// Streams response chunks straight to disk while hashing incrementally, aborting past the cap.
///
/// Uses `Response::chunk()` rather than `bytes_stream()` because the connector's `reqwest`
/// dependency does not enable the `stream` feature.
async fn stream_response_to_file(
    response: &mut reqwest::Response,
    path: &Path,
) -> Result<(u64, String)> {
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .await
        .with_context(|| format!("create attachment file {}", path.display()))?;

    let mut hasher = Sha256::new();
    let mut total = 0u64;
    while let Some(chunk) = response.chunk().await.context("read attachment chunk")? {
        let chunk_len = u64::try_from(chunk.len()).context("attachment chunk length overflow")?;
        total = total
            .checked_add(chunk_len)
            .context("attachment size overflow")?;
        if total > protocol::MAX_ATTACHMENT_BYTES {
            bail!(
                "attachment stream exceeds {} bytes",
                protocol::MAX_ATTACHMENT_BYTES
            );
        }
        hasher.update(&chunk);
        file.write_all(&chunk)
            .await
            .with_context(|| format!("write attachment file {}", path.display()))?;
    }
    file.flush()
        .await
        .with_context(|| format!("flush attachment file {}", path.display()))?;

    Ok((total, hex::encode(hasher.finalize())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;

    #[test]
    fn sanitize_display_filename_neutralizes_traversal_separators_and_controls() {
        // The classic `..\..\Startup\evil.exe` traversal becomes harmless display text.
        assert_eq!(
            sanitize_display_filename(r"..\..\Startup\evil.exe"),
            "Startupevil.exe"
        );
        assert_eq!(
            sanitize_display_filename("C:\\Windows\\system32:evil\u{0}\u{1f}.png"),
            "CWindowssystem32evil.png"
        );
        assert_eq!(
            sanitize_display_filename("///..\\:::\u{0}"),
            FALLBACK_DISPLAY_NAME
        );
        assert_eq!(sanitize_display_filename(""), FALLBACK_DISPLAY_NAME);

        let long = "x".repeat(DISPLAY_NAME_MAX_CHARS + 50);
        let truncated = sanitize_display_filename(&long);
        assert_eq!(truncated.chars().count(), DISPLAY_NAME_MAX_CHARS);
        assert!(
            truncated
                .chars()
                .all(|ch| ch != '/' && ch != '\\' && ch != ':' && !ch.is_control())
        );
    }

    #[test]
    fn save_bytes_never_uses_the_untrusted_filename_on_disk() {
        let cache = AttachmentCache::new().unwrap();
        let raw_name = r"..\..\Startup\evil.exe";
        let payload = b"attachment payload";

        let saved = cache
            .save_bytes(raw_name, "application/octet-stream", payload)
            .unwrap();

        // The hostile name survives only as sanitized display metadata.
        assert_eq!(saved.original_name, "Startupevil.exe");
        assert_eq!(saved.mime_type, "application/octet-stream");
        assert_eq!(saved.size_bytes, payload.len() as u64);

        // The file lands inside the tempdir under a fresh UUID `.bin` name.
        assert!(saved.local_path.starts_with(cache.root()));
        assert_eq!(saved.local_path.parent().unwrap(), cache.root());
        let file_name = saved.local_path.file_name().unwrap().to_str().unwrap();
        assert!(file_name.ends_with(".bin"), "{file_name}");
        let stem = saved.local_path.file_stem().unwrap().to_str().unwrap();
        assert!(Uuid::parse_str(stem).is_ok(), "not a UUID name: {stem}");
        assert!(!file_name.contains("evil.exe"));
        assert_eq!(std::fs::read(&saved.local_path).unwrap(), &payload[..]);
    }

    #[test]
    fn save_bytes_rejects_payloads_over_ten_mib() {
        let cache = AttachmentCache::new().unwrap();
        let too_large = vec![7u8; protocol::MAX_ATTACHMENT_BYTES as usize + 1];
        let err = cache
            .save_bytes("big.bin", "application/octet-stream", &too_large)
            .unwrap_err();
        assert!(err.to_string().contains("too large"), "{err:#}");
        assert_eq!(std::fs::read_dir(cache.root()).unwrap().count(), 0);

        // Exactly at the limit is accepted.
        let at_limit = vec![7u8; protocol::MAX_ATTACHMENT_BYTES as usize];
        let saved = cache
            .save_bytes("ok.bin", "application/octet-stream", &at_limit)
            .unwrap();
        assert_eq!(saved.size_bytes, protocol::MAX_ATTACHMENT_BYTES);
    }

    #[test]
    fn save_bytes_computes_sha256_of_the_written_bytes() {
        let cache = AttachmentCache::new().unwrap();
        let saved = cache
            .save_bytes("hello.txt", "text/plain", b"hello")
            .unwrap();

        assert_eq!(
            saved.sha256_hex,
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
        assert_eq!(saved.sha256_hex.len(), 64);
        assert!(saved.sha256_hex.chars().all(|ch| ch.is_ascii_hexdigit()));

        let on_disk = std::fs::read(&saved.local_path).unwrap();
        assert_eq!(hex::encode(Sha256::digest(&on_disk)), saved.sha256_hex);
    }

    #[tokio::test]
    async fn download_rejects_non_https_urls() {
        let cache = AttachmentCache::new().unwrap();
        let client = Client::new();
        for url in [
            "http://evil.example/attachment.png",
            "file:///etc/passwd",
            "ftp://example.com/attachment.png",
            "http://127.0.0.1.evil.example/attachment.png",
        ] {
            let err = cache
                .download_from_url(&client, url, "a.png", "image/png")
                .await
                .unwrap_err();
            assert!(err.to_string().contains("https"), "{url}: {err:#}");
        }
        assert_eq!(std::fs::read_dir(cache.root()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn download_rejects_oversized_content_length_before_writing() {
        let oversized = protocol::MAX_ATTACHMENT_BYTES + 1;
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: image/png\r\nContent-Length: {oversized}\r\nConnection: close\r\n\r\n"
        );
        let (base, server) = spawn_local_server(head, None).await;

        let cache = AttachmentCache::new().unwrap();
        let client = Client::new();
        let err = cache
            .download_from_url(&client, &format!("{base}/big.png"), "big.png", "image/png")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Content-Length"), "{err:#}");
        assert_eq!(std::fs::read_dir(cache.root()).unwrap().count(), 0);
        server.abort();
    }

    #[tokio::test]
    async fn download_aborts_when_streamed_bytes_exceed_cap() {
        // No Content-Length: the body is close-delimited, so the streamed-byte cap must catch it.
        let head = "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nConnection: close\r\n\r\n";
        let body = vec![b'A'; protocol::MAX_ATTACHMENT_BYTES as usize + 1];
        let (base, server) = spawn_local_server(head.to_string(), Some(body)).await;

        let cache = AttachmentCache::new().unwrap();
        let client = Client::new();
        let err = cache
            .download_from_url(
                &client,
                &format!("{base}/big.bin"),
                "big.bin",
                "application/octet-stream",
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("stream exceeds"), "{err:#}");
        assert_eq!(std::fs::read_dir(cache.root()).unwrap().count(), 0);
        server.abort();
    }

    #[tokio::test]
    async fn download_from_local_http_server_streams_and_hashes() {
        let head = "HTTP/1.1 200 OK\r\nContent-Type: image/png\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello";
        let (base, server) = spawn_local_server(head.to_string(), None).await;

        let cache = AttachmentCache::new().unwrap();
        let client = Client::new();
        let saved = cache
            .download_from_url(
                &client,
                &format!("{base}/pic.png"),
                r"..\..\Startup\evil.png",
                "image/png",
            )
            .await
            .unwrap();

        assert_eq!(saved.original_name, "Startupevil.png");
        assert_eq!(saved.size_bytes, 5);
        assert_eq!(std::fs::read(&saved.local_path).unwrap(), &b"hello"[..]);
        assert_eq!(
            saved.sha256_hex,
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
        let stem = saved.local_path.file_stem().unwrap().to_str().unwrap();
        assert!(Uuid::parse_str(stem).is_ok(), "not a UUID name: {stem}");
        assert!(saved.local_path.starts_with(cache.root()));
        server.abort();
    }

    /// Minimal HTTP/1.1 server used for the loopback-HTTP download tests.
    async fn spawn_local_server(head: String, body: Option<Vec<u8>>) -> (String, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = match listener.accept().await {
                Ok(pair) => pair,
                Err(_) => return,
            };
            let mut request = [0u8; 4096];
            let _ = socket.read(&mut request).await;
            let _ = socket.write_all(head.as_bytes()).await;
            if let Some(body) = body {
                let _ = socket.write_all(&body).await;
            }
            let _ = socket.shutdown().await;
        });
        (format!("http://{addr}"), server)
    }
}
