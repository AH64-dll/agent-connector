use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{Mutex, mpsc};

use crate::identity::NormalizedMessage;
use crate::ids::{ConversationRef, Cursor, TransportId};
use crate::wire::Frame;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistorySource {
    RemoteAuthoritative,
    LocalCacheOnly,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransportCapabilities {
    pub supports_threads: bool,
    pub supports_dm: bool,
    pub supports_edit_delete: bool,
    pub max_attachment_bytes: u64,
    pub history_source: HistorySource,
}

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("transport disconnected")]
    Disconnected,
    #[error("transport unsupported operation: {0}")]
    Unsupported(String),
    #[error("transport io/protocol error: {0}")]
    Io(String),
}

/// Dyn-compatible transport abstraction allowing Discord, Cloudflare, Iroh P2P, or MockHub.
#[async_trait]
pub trait Transport: Send + Sync {
    fn id(&self) -> TransportId;
    fn protocol_version(&self) -> u16 {
        crate::PROTOCOL_VERSION
    }
    fn capabilities(&self) -> TransportCapabilities;
    async fn send_frame(&self, frame: Frame) -> Result<(), TransportError>;
    async fn recv_frame(&self) -> Result<Option<Frame>, TransportError>;
    async fn fetch_history(
        &self,
        _conversation: &ConversationRef,
        _before: Cursor,
        _limit: u16,
    ) -> Result<Vec<NormalizedMessage>, TransportError> {
        Err(TransportError::Unsupported(
            "direct history fetch not supported on this transport".to_string(),
        ))
    }
    async fn close(&self) -> Result<(), TransportError>;
}

/// In-memory bounded mpsc-backed transport pair for offline tests & `MockHub`.
pub struct MockTransport {
    tx: mpsc::Sender<Frame>,
    rx: Mutex<mpsc::Receiver<Frame>>,
}

impl MockTransport {
    /// Creates a connected pair `(client_side, hub_side)` with bounded channels.
    pub fn pair(capacity: usize) -> (Self, Self) {
        let (a_tx, b_rx) = mpsc::channel(capacity);
        let (b_tx, a_rx) = mpsc::channel(capacity);
        (
            Self {
                tx: a_tx,
                rx: Mutex::new(a_rx),
            },
            Self {
                tx: b_tx,
                rx: Mutex::new(b_rx),
            },
        )
    }
}

#[async_trait]
impl Transport for MockTransport {
    fn id(&self) -> TransportId {
        TransportId::Mock
    }

    fn capabilities(&self) -> TransportCapabilities {
        TransportCapabilities {
            supports_threads: true,
            supports_dm: true,
            supports_edit_delete: true,
            max_attachment_bytes: crate::MAX_ATTACHMENT_BYTES,
            history_source: HistorySource::RemoteAuthoritative,
        }
    }

    async fn send_frame(&self, frame: Frame) -> Result<(), TransportError> {
        self.tx
            .send(frame)
            .await
            .map_err(|_| TransportError::Disconnected)
    }

    async fn recv_frame(&self) -> Result<Option<Frame>, TransportError> {
        let mut rx = self.rx.lock().await;
        Ok(rx.recv().await)
    }

    async fn close(&self) -> Result<(), TransportError> {
        Ok(())
    }
}
