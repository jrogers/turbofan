//! A node's Raft term and vote, which must be durable before it answers in a term.
//!
//! Two fixed slots, written alternately and synced, each with a generation and checksum, after
//! Turbojet's `.seqnums`: a write torn by power loss leaves the other slot whole.

use crate::raft::NodeId;

// Not in WebAssembly, which has no positioned reads and writes.
#[cfg(not(target_family = "wasm"))]
mod file;
#[cfg(not(target_family = "wasm"))]
pub use file::{MetaFile, OnDisk};

/// A node's durable Raft state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Meta {
    /// The latest term the node has seen.
    pub term: u64,
    /// The node it voted for in `term`, if any.
    pub vote: Option<NodeId>,
}
