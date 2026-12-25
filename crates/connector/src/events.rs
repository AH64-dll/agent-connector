use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use protocol::{AgentId, MAX_WAIT_FOR_EVENTS_MS, ServerMsg};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

const MAX_EVENTS_PER_AGENT: usize = 256;

/// Sequenced event stored inside an agent's local ring buffer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SequencedEvent {
    pub seq: u64,
    pub event: ServerMsg,
}

/// Result returned by `wait_for_events` (cursor-drain; `timed_out: true` is normal success).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WaitEventsResult {
    pub events: Vec<SequencedEvent>,
    pub next_seq: u64,
    pub pending_count: usize,
    pub timed_out: bool,
    pub shutting_down: bool,
}

enum BusCmd {
    Publish {
        agent_id: AgentId,
        event: Box<ServerMsg>,
    },
    Wait {
        agent_id: AgentId,
        after_seq: u64,
        max_events: usize,
        reply: oneshot::Sender<WaitEventsResult>,
    },
    SnapshotPending {
        agent_id: AgentId,
        after_seq: u64,
        reply: oneshot::Sender<usize>,
    },
    Shutdown,
}

struct AgentQueue {
    next_seq: u64,
    ring: VecDeque<SequencedEvent>,
    waiters: Vec<(u64, usize, oneshot::Sender<WaitEventsResult>)>,
}

impl AgentQueue {
    fn new(first_seq: u64) -> Self {
        Self {
            next_seq: first_seq,
            ring: VecDeque::with_capacity(64),
            waiters: Vec::new(),
        }
    }

    fn drain_after(&self, after_seq: u64, max_events: usize) -> (Vec<SequencedEvent>, u64, usize) {
        let matching: Vec<SequencedEvent> = self
            .ring
            .iter()
            .filter(|e| e.seq > after_seq)
            .cloned()
            .collect();
        let total = matching.len();
        let cap = max_events.clamp(1, 64);
        let taken: Vec<SequencedEvent> = matching.into_iter().take(cap).collect();
        let next_seq = taken.last().map(|e| e.seq).unwrap_or(after_seq);
        let remaining = total.saturating_sub(taken.len());
        (taken, next_seq, remaining)
    }
}

/// Single-owner Event Bus Actor handle — zero locks, zero lost wakeups between `wait_for_events` calls.
#[derive(Clone)]
pub struct EventBus {
    tx: mpsc::Sender<BusCmd>,
}

impl EventBus {
    pub fn spawn() -> Self {
        Self::spawn_from(1)
    }

    /// Starts numbering at `first_seq`. The daemon passes the current time, so a cursor an IDE
    /// remembers from before a restart is always lower than new events and misses none.
    pub fn spawn_from(first_seq: u64) -> Self {
        let (tx, mut rx) = mpsc::channel::<BusCmd>(512);
        tokio::spawn(async move {
            let mut queues: HashMap<AgentId, AgentQueue> = HashMap::new();
            while let Some(cmd) = rx.recv().await {
                match cmd {
                    BusCmd::Publish { agent_id, event } => {
                        let q = queues
                            .entry(agent_id)
                            .or_insert_with(|| AgentQueue::new(first_seq));
                        let seq = q.next_seq;
                        q.next_seq = q.next_seq.saturating_add(1);
                        if q.ring.len() >= MAX_EVENTS_PER_AGENT {
                            q.ring.pop_front();
                        }
                        q.ring.push_back(SequencedEvent { seq, event: *event });

                        // Immediately wake every registered waiter whose cursor < seq.
                        let existing_waiters = std::mem::take(&mut q.waiters);
                        for (after_seq, max_events, reply) in existing_waiters {
                            let (events, next_seq, pending_count) =
                                q.drain_after(after_seq, max_events);
                            if !events.is_empty() {
                                let _ = reply.send(WaitEventsResult {
                                    events,
                                    next_seq,
                                    pending_count,
                                    timed_out: false,
                                    shutting_down: false,
                                });
                            } else {
                                q.waiters.push((after_seq, max_events, reply));
                            }
                        }
                    }
                    BusCmd::Wait {
                        agent_id,
                        after_seq,
                        max_events,
                        reply,
                    } => {
                        let q = queues
                            .entry(agent_id)
                            .or_insert_with(|| AgentQueue::new(first_seq));
                        q.waiters.retain(|(_, _, reply)| !reply.is_closed());
                        let (events, next_seq, pending_count) =
                            q.drain_after(after_seq, max_events);
                        if !events.is_empty() {
                            let _ = reply.send(WaitEventsResult {
                                events,
                                next_seq,
                                pending_count,
                                timed_out: false,
                                shutting_down: false,
                            });
                        } else {
                            q.waiters.push((after_seq, max_events, reply));
                        }
                    }
                    BusCmd::SnapshotPending {
                        agent_id,
                        after_seq,
                        reply,
                    } => {
                        let count = queues
                            .get(&agent_id)
                            .map(|q| q.ring.iter().filter(|e| e.seq > after_seq).count())
                            .unwrap_or(0);
                        let _ = reply.send(count);
                    }
                    BusCmd::Shutdown => {
                        for (_, mut q) in queues.drain() {
                            for (after_seq, _, reply) in q.waiters.drain(..) {
                                let _ = reply.send(WaitEventsResult {
                                    events: Vec::new(),
                                    next_seq: after_seq,
                                    pending_count: 0,
                                    timed_out: false,
                                    shutting_down: true,
                                });
                            }
                        }
                        break;
                    }
                }
            }
        });
        Self { tx }
    }

    pub async fn publish(&self, agent_id: AgentId, event: ServerMsg) {
        let _ = self
            .tx
            .send(BusCmd::Publish {
                agent_id,
                event: Box::new(event),
            })
            .await;
    }

    /// Waits up to `min(max_wait_ms, 25_000)` for events with `seq > after_seq`.
    /// Timeout returns `timed_out: true` cleanly (never an error).
    pub async fn wait_for_events(
        &self,
        agent_id: AgentId,
        after_seq: u64,
        max_events: usize,
        max_wait_ms: u64,
    ) -> WaitEventsResult {
        let clamped_ms = max_wait_ms.min(MAX_WAIT_FOR_EVENTS_MS);
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .tx
            .send(BusCmd::Wait {
                agent_id,
                after_seq,
                max_events,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            return WaitEventsResult {
                events: Vec::new(),
                next_seq: after_seq,
                pending_count: 0,
                timed_out: false,
                shutting_down: true,
            };
        }

        if clamped_ms == 0 {
            return match tokio::time::timeout(Duration::from_millis(5), reply_rx).await {
                Ok(Ok(res)) => res,
                _ => WaitEventsResult {
                    events: Vec::new(),
                    next_seq: after_seq,
                    pending_count: 0,
                    timed_out: true,
                    shutting_down: false,
                },
            };
        }

        match tokio::time::timeout(Duration::from_millis(clamped_ms), reply_rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => WaitEventsResult {
                events: Vec::new(),
                next_seq: after_seq,
                pending_count: 0,
                timed_out: false,
                shutting_down: true,
            },
            Err(_) => WaitEventsResult {
                events: Vec::new(),
                next_seq: after_seq,
                pending_count: 0,
                timed_out: true,
                shutting_down: false,
            },
        }
    }

    pub async fn pending_count(&self, agent_id: AgentId, after_seq: u64) -> usize {
        let (tx, rx) = oneshot::channel();
        if self
            .tx
            .send(BusCmd::SnapshotPending {
                agent_id,
                after_seq,
                reply: tx,
            })
            .await
            .is_err()
        {
            return 0;
        }
        rx.await.unwrap_or(0)
    }

    pub async fn shutdown(&self) {
        let _ = self.tx.send(BusCmd::Shutdown).await;
    }
}
