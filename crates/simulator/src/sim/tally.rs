//! The service the simulator's cluster runs: it counts messages, and checks, as it applies each,
//! what Turbofan promises it.

use std::collections::{BTreeMap, VecDeque};
use std::io::{self, Read};
use std::sync::{Arc, Mutex};

use turbofan::{CloseReason, Ctx, Service, SessionId, SnapshotWriter};

/// How many messages back nodes are compared. A node starting again has a snapshot of no more
/// than a few hundred back, or is sent one.
const MAX_HISTORY: usize = 1 << 16;

/// Counts messages, answering each with itself. Messages are numbers, each session's 1, 2, 3 and so
/// on: it panics if one is applied other than once, in order, or if it isn't as the other nodes
/// were with as many applied.
#[derive(Debug)]
pub struct Tally {
    applied: u64,
    /// Of every message applied, in order: two nodes with the same have applied the same.
    digest: u64,
    /// The last message of each session open.
    last: BTreeMap<SessionId, u64>,
    history: Arc<Mutex<History>>,
}

/// The digest after each message, from the node that applied it first: what the others must have.
#[derive(Debug, Default)]
pub struct History {
    /// How many messages were applied before `digests[0]`'s.
    before: u64,
    digests: VecDeque<u64>,
    checked: u64,
}

impl Tally {
    pub fn new(history: Arc<Mutex<History>>) -> Self {
        Self { applied: 0, digest: 0, last: BTreeMap::new(), history }
    }

    /// How many messages it has applied.
    pub fn applied(&self) -> u64 {
        self.applied
    }

    fn check(&self) {
        self.history.lock().expect("one thread").check(self.applied, self.digest);
    }
}

impl History {
    /// How many times a node was compared with another.
    pub fn checked(&self) -> u64 {
        self.checked
    }

    /// A node has applied `applied` messages, to `digest`.
    fn check(&mut self, applied: u64, digest: u64) {
        // None: from before the history kept, or no messages yet.
        let Some(at) = applied.checked_sub(self.before + 1) else { return };
        let at = usize::try_from(at).expect("within the history, or next");
        assert!(at <= self.digests.len(), "a node applied messages none had before it");
        if let Some(&first) = self.digests.get(at) {
            assert_eq!(digest, first, "two nodes differ after {applied} messages");
            self.checked += 1;
            return;
        }
        self.digests.push_back(digest);
        if self.digests.len() > MAX_HISTORY {
            self.digests.pop_front();
            self.before += 1;
        }
    }
}

impl Service for Tally {
    fn on_session_close(&mut self, _ctx: &mut Ctx, session: SessionId, _reason: CloseReason) {
        self.last.remove(&session);
    }

    fn on_message(&mut self, ctx: &mut Ctx, session: SessionId, payload: &[u8]) {
        let n = number(payload);
        let last = self.last.entry(session).or_default();
        assert_eq!(n, *last + 1, "a session's messages are applied once each, in order");
        *last = n;
        self.applied += 1;
        for word in [session.0, n] {
            self.digest = (self.digest ^ word).wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(29);
        }
        self.check();
        ctx.send(session, payload).expect("as short as it came");
    }

    fn snapshot(&self) -> SnapshotWriter {
        let sessions = self.last.iter().flat_map(|(session, n)| [session.0, *n]);
        let words: Vec<u64> = [self.applied, self.digest].into_iter().chain(sessions).collect();
        Box::new(move |out| words.iter().try_for_each(|word| out.write_all(&word.to_le_bytes())))
    }

    fn restore(&mut self, from: &mut dyn Read) -> io::Result<()> {
        let mut bytes = Vec::new();
        from.read_to_end(&mut bytes)?;
        let words: Vec<u64> = bytes.chunks(8).map(number).collect();
        let [applied, digest, sessions @ ..] = &words[..] else { return Err(io::ErrorKind::InvalidData.into()) };
        (self.applied, self.digest) = (*applied, *digest);
        self.last = sessions.as_chunks().0.iter().map(|&[session, n]| (SessionId(session), n)).collect();
        self.check();
        Ok(())
    }
}

/// A message's number.
pub fn number(payload: &[u8]) -> u64 {
    u64::from_le_bytes(payload.try_into().expect("the simulator's messages are eight bytes"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Nodes that agree are counted as checked; the first to reach a message isn't.
    #[test]
    fn nodes_are_compared_with_the_first() {
        let mut history = History::default();
        history.check(0, 0);
        history.check(1, 10);
        history.check(2, 20);
        history.check(1, 10);
        history.check(2, 20);
        assert_eq!(history.checked(), 2);
    }

    #[test]
    #[should_panic(expected = "two nodes differ after 2 messages")]
    fn a_node_that_differs_is_found() {
        let mut history = History::default();
        history.check(1, 10);
        history.check(2, 20);
        history.check(2, 21);
    }

    /// The history is bounded; what it forgot isn't compared, what it kept still is.
    #[test]
    fn the_history_forgets_the_oldest() {
        let mut history = History::default();
        let n = u64::try_from(MAX_HISTORY).unwrap() + 5;
        (1..=n).for_each(|i| history.check(i, i));
        assert_eq!(history.digests.len(), MAX_HISTORY);
        history.check(5, 0);
        assert_eq!(history.checked(), 0);
        history.check(6, 6);
        history.check(n, n);
        assert_eq!(history.checked(), 2);
    }
}
