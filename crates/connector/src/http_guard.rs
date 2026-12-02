use axum::extract::{Request, State};
use axum::http::header::{AUTHORIZATION, CONTENT_SECURITY_POLICY, CONTENT_TYPE, HOST, ORIGIN};
use axum::http::{HeaderValue, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use subtle::ConstantTimeEq;

/// Security configuration enforced on EVERY route served by the local daemon (`127.0.0.1:7337`).
#[derive(Clone)]
pub struct LocalSecurityConfig {
    pub port: u16,
    pub mcp_token: String,
    pub csrf_token: String,
}

/// Validates `Host` (defeats DNS rebinding), `Origin` (defeats cross-origin browser requests),
/// `X-CSRF-Token` on mutating `/api/*` calls, and `Authorization: Bearer` on `/mcp*`,
/// while attaching strict CSP and `X-Frame-Options: DENY` headers.
pub async fn loopback_security_middleware(
    State(cfg): State<LocalSecurityConfig>,
    req: Request,
    next: Next,
) -> Response {
    // 1. Validate Host header (blocks DNS rebinding like evil.example -> 127.0.0.1).
    let host = req
        .headers()
        .get(HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !is_allowed_loopback_host(host, cfg.port) {
        return (StatusCode::FORBIDDEN, "forbidden host").into_response();
    }

    // 2. Validate Origin header if present.
    if let Some(origin) = req.headers().get(ORIGIN).and_then(|v| v.to_str().ok())
        && !is_allowed_loopback_origin(origin, cfg.port)
    {
        return (StatusCode::FORBIDDEN, "forbidden origin").into_response();
    }

    // 3. Reject cross-site Sec-Fetch-Site requests.
    if let Some(sfs) = req
        .headers()
        .get("sec-fetch-site")
        .and_then(|v| v.to_str().ok())
        && sfs.eq_ignore_ascii_case("cross-site")
    {
        return (StatusCode::FORBIDDEN, "cross-site request blocked").into_response();
    }

    let path = req.uri().path().to_string();
    let method = req.method().clone();

    // 4. Authenticate /mcp endpoints via constant-time Bearer token check.
    if path.starts_with("/mcp") {
        let auth = req
            .headers()
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .unwrap_or("");
        if !ct_eq(auth, &cfg.mcp_token) {
            return (StatusCode::UNAUTHORIZED, "missing or invalid bearer token").into_response();
        }
    }

    // 5. Require CSRF token + JSON content-type on mutating /api/* endpoints.
    if path.starts_with("/api/")
        && matches!(
            method,
            Method::POST | Method::PUT | Method::DELETE | Method::PATCH
        )
    {
        let csrf = req
            .headers()
            .get("x-csrf-token")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !ct_eq(csrf, &cfg.csrf_token) {
            return (StatusCode::FORBIDDEN, "missing or invalid CSRF token").into_response();
        }
        let ct = req
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !ct.to_ascii_lowercase().starts_with("application/json") {
            return (
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "expected application/json",
            )
                .into_response();
        }
    }

    let mut resp = next.run(req).await;
    let headers = resp.headers_mut();
    headers.insert(
        CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; frame-ancestors 'none'",
        ),
    );
    headers.insert("x-frame-options", HeaderValue::from_static("DENY"));
    headers.insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    resp
}

pub fn is_allowed_loopback_host(host: &str, port: u16) -> bool {
    let trimmed = host.trim();
    if trimmed.is_empty() {
        return false;
    }
    let allowed = [
        format!("localhost:{port}"),
        format!("127.0.0.1:{port}"),
        format!("[::1]:{port}"),
        "localhost".to_string(),
        "127.0.0.1".to_string(),
        "[::1]".to_string(),
    ];
    allowed.iter().any(|a| a.eq_ignore_ascii_case(trimmed))
}

pub fn is_allowed_loopback_origin(origin: &str, port: u16) -> bool {
    let trimmed = origin.trim();
    let allowed = [
        format!("http://localhost:{port}"),
        format!("http://127.0.0.1:{port}"),
        format!("http://[::1]:{port}"),
    ];
    allowed.iter().any(|a| a.eq_ignore_ascii_case(trimmed))
}

pub fn ct_eq(a: &str, b: &str) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.as_bytes().ct_eq(b.as_bytes()).into()
}
