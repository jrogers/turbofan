//! What a node reports through the [`metrics`] facade, to whichever recorder the binary installs
//! (a Prometheus exporter, say): none, and they go nowhere. The core only counts, into
//! [`Metrics`] from `Node::metrics` and the latencies in `Outputs::latencies`; the driver
//! publishes them.
//!
//! | Name | Kind | |
//! |---|---|---|
//! | `turbofan_role` | gauge, by `role` | 1 for this node's role, 0 for the others |
//! | `turbofan_term` | gauge | the current Raft term |
//! | `turbofan_leader` | gauge | the leader's ID, 0 if none is known |
//! | `turbofan_members` | gauge | how many members the cluster has |
//! | `turbofan_commit_index` | gauge | the highest index known committed |
//! | `turbofan_applied_index` | gauge | the index applied to the service |
//! | `turbofan_last_index` | gauge | the last index in the log |
//! | `turbofan_snapshot_index` | gauge | the index the latest snapshot covers to |
//! | `turbofan_snapshot_age_seconds` | gauge | since the latest snapshot was taken or installed |
//! | `turbofan_sessions` | gauge | client sessions open |
//! | `turbofan_in_doubt` | gauge | 1 while the node doubts its log, which dropped a damaged tail |
//! | `turbofan_follower_lag_entries` | gauge, by `peer` | as leader, how far behind its log each member is |
//! | `turbofan_tls_reloads` | counter, by `result` | TLS files found changed and loaded again (`ok`), or not loading (`failed`): see [`crate::tls`] |
//! | `turbofan_plain_connections` | counter, by `listener` | connections taken on plain TCP beside TLS, on the `peer` or `client` listener: see [`crate::tls::NodeTls::plain`] |
//! | `turbofan_persist_latency_seconds` | histogram | as leader, from its entry proposed to durable on its own disk |
//! | `turbofan_commit_latency_seconds` | histogram | as leader, from its entry proposed to committed |
//! | `turbofan_apply_latency_seconds` | histogram | as leader, from its entry proposed to applied, and answered |

use metrics::{gauge, histogram};

use crate::raft::{NodeId, Role, Stage};

/// A node's state, at a moment.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Metrics {
    /// Its role.
    pub role: Role,
    /// The current term.
    pub term: u64,
    /// The leader it knows of.
    pub leader: Option<NodeId>,
    /// How many members there are.
    pub members: usize,
    /// The highest index known committed.
    pub commit: u64,
    /// The index applied to the service.
    pub applied: u64,
    /// The last index in its log.
    pub last_index: u64,
    /// The index its latest snapshot covers to.
    pub snapshot_index: u64,
    /// How long since it took, or was sent, its latest snapshot (or started, with none), in
    /// nanoseconds.
    pub snapshot_age_ns: u64,
    /// Client sessions open.
    pub sessions: usize,
    /// It doubts its log (`Entries::doubt`).
    pub in_doubt: bool,
    /// As leader, how many entries each other member is behind its log.
    pub follower_lag: Vec<(NodeId, u64)>,
}

impl Metrics {
    /// Sets the gauges.
    #[allow(
        clippy::cast_precision_loss,
        clippy::as_conversions,
        reason = "gauges are f64; indices that big don't happen"
    )]
    pub(crate) fn publish(&self) {
        for (role, name) in [
            (Role::Follower, "follower"),
            (Role::PreCandidate, "pre_candidate"),
            (Role::Candidate, "candidate"),
            (Role::Leader, "leader"),
        ] {
            gauge!("turbofan_role", "role" => name).set(f64::from(u8::from(self.role == role)));
        }
        gauge!("turbofan_term").set(self.term as f64);
        gauge!("turbofan_leader").set(f64::from(NodeId::to_wire(self.leader)));
        gauge!("turbofan_members").set(self.members as f64);
        gauge!("turbofan_commit_index").set(self.commit as f64);
        gauge!("turbofan_applied_index").set(self.applied as f64);
        gauge!("turbofan_last_index").set(self.last_index as f64);
        gauge!("turbofan_snapshot_index").set(self.snapshot_index as f64);
        gauge!("turbofan_snapshot_age_seconds").set(seconds(self.snapshot_age_ns));
        gauge!("turbofan_sessions").set(self.sessions as f64);
        gauge!("turbofan_in_doubt").set(f64::from(u8::from(self.in_doubt)));
        for &(peer, lag) in &self.follower_lag {
            gauge!("turbofan_follower_lag_entries", "peer" => peer.to_string()).set(lag as f64);
        }
    }
}

/// Records entries' times from proposed to each stage, in nanoseconds: a batch's, together. The
/// recorder is asked for a stage's histogram once a batch: once an entry, that was most of the
/// 97 ns an entry's three took with a Prometheus exporter, now 24 in a full batch. Not once and for
/// all: a recorder may be installed later, or drop a histogram that's idle.
pub(crate) fn record_latencies(latencies: &[(Stage, u64)]) {
    for (stage, name) in [
        (Stage::Persisted, "turbofan_persist_latency_seconds"),
        (Stage::Committed, "turbofan_commit_latency_seconds"),
        (Stage::Applied, "turbofan_apply_latency_seconds"),
    ] {
        let mut reached = latencies.iter().filter(|&&(s, _)| s == stage).peekable();
        if reached.peek().is_some() {
            let histogram = histogram!(name);
            reached.for_each(|&(_, ns)| histogram.record(seconds(ns)));
        }
    }
}

#[allow(clippy::cast_precision_loss, clippy::as_conversions, reason = "nanoseconds to seconds, for a metric")]
fn seconds(ns: u64) -> f64 {
    ns as f64 / 1e9
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use metrics::{Counter, Gauge, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder, SharedString, Unit};

    use super::*;

    #[derive(Debug, Default)]
    struct Values(Mutex<Vec<f64>>);

    impl HistogramFn for Values {
        fn record(&self, value: f64) {
            self.0.lock().unwrap().push(value);
        }
    }

    /// Each histogram asked for, how many times, and what it recorded.
    #[derive(Debug, Default)]
    struct Asked(Mutex<BTreeMap<String, (usize, Arc<Values>)>>);

    impl Recorder for Asked {
        fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn register_counter(&self, _: &Key, _: &Metadata<'_>) -> Counter {
            Counter::noop()
        }
        fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
            Gauge::noop()
        }
        fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
            let mut asked = self.0.lock().unwrap();
            let (times, values) = asked.entry(key.name().to_owned()).or_default();
            *times += 1;
            Histogram::from_arc(values.clone())
        }
    }

    /// A batch's latencies each go to their stage's histogram, asked for once, and only if the
    /// batch has some.
    #[test]
    fn a_batchs_latencies_ask_for_each_histogram_once() {
        let recorder = Asked::default();
        let (persisted, committed) = (Stage::Persisted, Stage::Committed);
        metrics::with_local_recorder(&recorder, || {
            record_latencies(&[(persisted, 1_000_000_000), (committed, 3_000_000_000), (persisted, 2_000_000_000)]);
            record_latencies(&[]);
        });
        let asked = recorder.0.into_inner().unwrap();
        let recorded: Vec<_> =
            asked.iter().map(|(name, (times, v))| (&name[..], *times, v.0.lock().unwrap().clone())).collect();
        let expected = [
            ("turbofan_commit_latency_seconds", 1, vec![3.0]),
            ("turbofan_persist_latency_seconds", 1, vec![1.0, 2.0]),
        ];
        assert_eq!(recorded, expected);
    }
}
