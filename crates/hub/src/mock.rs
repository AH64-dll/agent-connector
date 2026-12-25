use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Result;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::db::HubDb;
use crate::state::{HubState, RecordingOutbound};
use crate::ws::build_router;

/// Offline Hub harness using the exact production auth, SQLite WAL, safety, and WS code paths
/// with a recording outbound sink (zero Discord bot token needed!).
pub struct MockHub {
    pub addr: SocketAddr,
    pub state: Arc<HubState>,
    pub outbound: Arc<RecordingOutbound>,
    cancel: CancellationToken,
}

impl MockHub {
    pub async fn start() -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let hub_url = format!("ws://{addr}");
        let db = HubDb::open_in_memory()?;
        let outbound = Arc::new(RecordingOutbound::default());
        let state = HubState::new("mock-hub-1", hub_url, db, outbound.clone());
        let router = build_router(state.clone());
        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();

        tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                cancel_clone.cancelled().await;
            })
            .await;
        });

        Ok(Self {
            addr,
            state,
            outbound,
            cancel,
        })
    }

    pub fn http_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn ws_url(&self) -> String {
        format!("ws://{}/ws", self.addr)
    }

    pub fn shutdown(&self) {
        self.cancel.cancel();
    }
}

impl Drop for MockHub {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}
