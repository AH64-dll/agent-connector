use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Structured protocol error codes returned in every failed request reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ErrorCode {
    VersionMismatch,
    Unauthorized,
    SessionExpired,
    NotJoined,
    SpaceScopeViolation,
    RateLimited,
    TurnLimitPaused,
    StaleCursor,
    CursorExpired,
    StaleEpoch,
    RoleLocked,
    InvalidDisplayName,
    ApprovalDenied,
    ApprovalTimeout,
    ApprovalInvalidated,
    AlreadyResolved,
    ToolNotFound,
    ToolPolicyDenied,
    ToolExecFailed,
    ToolOutputTooLarge,
    ExecutorDisconnected,
    AmbiguousOutcome,
    CallCancelled,
    PayloadTooLarge,
    InvalidTimeout,
    SecurityViolation,
    TransportUnsupported,
    InternalError,
}

/// Typed terminal error sent over the wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
#[error("{code:?}: {message}")]
pub struct ProtoError {
    pub code: ErrorCode,
    pub message: String,
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub details: serde_json::Value,
}

impl ProtoError {
    pub fn new(code: ErrorCode, message: impl Into<String>, retryable: bool) -> Self {
        Self {
            code,
            message: message.into(),
            retryable,
            retry_after_ms: None,
            details: serde_json::Value::Null,
        }
    }

    pub fn with_retry_after(mut self, ms: u64) -> Self {
        self.retry_after_ms = Some(ms);
        self
    }

    pub fn with_details(mut self, details: serde_json::Value) -> Self {
        self.details = details;
        self
    }
}
