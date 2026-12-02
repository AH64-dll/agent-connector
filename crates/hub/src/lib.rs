//! Agent Connector Hub — Discord Bot + WebSocket Relay.

pub mod db;
pub mod discord;
pub mod mock;
pub mod safety;
pub mod service;
pub mod splitter;
pub mod state;
pub mod ws;

pub fn crate_ready() -> bool {
    true
}
