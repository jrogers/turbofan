//! Turbofan: a Raft-replicated state machine framework. A leader orders client input into a log,
//! a quorum makes it durable, and every node applies it to the same deterministic [`Service`].
//! Nothing here knows what the service does; its messages are opaque bytes.
//!
//! A service implements [`Service`] and runs with [`run`], or with [`driver::serve`] for control
//! over its [`driver::Config`]. Gateways connect with [`ClusterClient`], or [`client::Client`]
//! to do their own IO. A service's tests can run a whole cluster of it in memory, on their own
//! clock, with `testing` (the `testing` feature).
//!
//! The [`guide`] goes from a first service to running a cluster in production:
//! clients, members, operations, upgrades and performance.
//!
//! Semver covers what these docs show, with the `tls` and `testing` features. The core and its
//! storage (`raft`, `node`, `log`, `meta`, `pipeline`, `snapshot`, `storage`, `codec` and `wire`)
//! are public for the simulation, the fuzz targets and the benchmark, but hidden here and not
//! covered: they may change in any release. What a service needs of them is re-exported at the root.
#![cfg_attr(
    target_family = "wasm",
    allow(dead_code, unused_imports, reason = "what only the driver, which isn't built, calls")
)]
#![warn(clippy::unwrap_used)]
// Conversions go through `From`, `TryFrom` or `widen`, never `as`: the cast lints miss
// `usize as u64`, which is lossless only on targets where usize fits.
#![warn(clippy::as_conversions)]

/// The guide's chapter links, as rustdoc resolves them: see `guide.rs`.
macro_rules! guide_links {
    () => {
        "[guide]: crate::guide\n\
         [use-cases]: crate::guide::use_cases\n\
         [first-service]: crate::guide::first_service\n\
         [services]: crate::guide::services\n\
         [clients]: crate::guide::clients\n\
         [running]: crate::guide::running\n\
         [membership]: crate::guide::membership\n\
         [operations]: crate::guide::operations\n\
         [upgrades]: crate::guide::upgrades\n\
         [performance]: crate::guide::performance\n"
    };
}

// The guide: from a first service to running a cluster in production (docs/guide).
pub mod guide;

pub mod capture;
// What does IO on tokio (here, `driver`, `remote` and `tls`) isn't in a WebAssembly build: the core is,
// with the cluster in memory (`testing`), for the website's simulator (crates/simulator).
#[cfg(not(target_family = "wasm"))]
mod cli;
pub mod client;
// The cluster's framing, for the simulation, the fuzz targets and the tests: not part of the API.
#[doc(hidden)]
pub mod codec;
mod drive_flush;
#[cfg(not(target_family = "wasm"))]
pub mod driver;
#[cfg(not(target_family = "wasm"))]
mod inspect;
pub mod metrics;
#[cfg(not(target_family = "wasm"))]
mod remote;
#[cfg(feature = "testing")]
pub mod testing;
#[cfg(not(target_family = "wasm"))]
pub mod tls;

// The core and its storage: public for the simulation, the fuzz targets and the benchmark, but not
// part of the API. What a service needs from them is re-exported below.
#[doc(hidden)]
pub mod log;
#[doc(hidden)]
pub mod meta;
#[doc(hidden)]
pub mod node;
#[doc(hidden)]
pub mod pipeline;
#[doc(hidden)]
pub mod raft;
#[doc(hidden)]
pub mod snapshot;
#[cfg(not(target_family = "wasm"))]
#[doc(hidden)]
pub mod storage;

#[cfg(not(target_family = "wasm"))]
pub use cli::{run, run_with};
pub use node::{
    Config as NodeConfig, Ctx, Effect, MAX_EGRESS_RING, MAX_PRINCIPAL_BYTES, MAX_SESSIONS, PROTOCOL, PayloadTooLong,
    Service, SessionId, SnapshotWriter,
};
pub use raft::{Config as RaftConfig, MAX_MEMBERS, Member, NodeId, Role};
#[cfg(not(target_family = "wasm"))]
pub use remote::{Admin, AdminError, Captured, ClusterClient, ClusterStatus, MemberStatus};
pub use wire::CloseReason;

/// The codecs generated from `schema/cluster.xml`: public for the simulation, the fuzz targets and
/// the tests, but not part of the API, so that a message added, or a field, breaks no one.
/// [`CloseReason`] is re-exported above.
#[doc(hidden)]
#[allow(
    dead_code,
    missing_docs,
    missing_debug_implementations,
    clippy::all,
    clippy::pedantic,
    clippy::as_conversions,
    reason = "generated"
)]
pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/wire.rs"));
}

const _: () = assert!(usize::BITS <= u64::BITS, "a length fits a u64");

/// A length or count as a `u64`: lossless, as the assertion above guarantees.
#[allow(clippy::as_conversions, reason = "lossless: usize is at most 64 bits")]
pub(crate) const fn widen(n: usize) -> u64 {
    n as u64
}
