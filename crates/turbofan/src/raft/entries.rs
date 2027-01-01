//! The log in memory: every entry's term, the records of the latest, and its `Members` entries.

use super::*;

/// The most a block of records holds: several of the largest, so that little of one goes unused.
pub(super) const BLOCK_BYTES: usize = 256 << 10;
const _: () = assert!(BLOCK_BYTES > 3 * codec::MAX_RECORD_BYTES);
/// How many of the latest blocks a record is looked for in, one by one, before all of them are
/// searched: those not yet applied, which nearly every lookup is for, may span more than one.
pub(super) const LATEST_BLOCKS: usize = 4;

/// The log since the snapshot: every entry's term, and the records of the latest. Older records
/// are on disk only.
#[derive(Debug)]
pub struct Entries {
    /// The first index in the log.
    pub(super) first: u64,
    /// Where each run of entries of one term starts, and its term; empty for an empty log.
    pub(super) terms: Vec<(u64, u64)>,
    /// The index of the first record kept in memory; they run to the last entry.
    pub(super) window_first: u64,
    /// The records, in blocks of up to [`BLOCK_BYTES`], each block's following the one's before. The
    /// first may start before `window_first`: it's freed whole, once all it holds is dropped. The
    /// last is kept even then, if the next record continues it.
    ///
    /// Not a buffer for each: a snapshot drops hundreds of thousands. Freed at once, they held the
    /// node up for milliseconds; a few at a time, they cost a tenth of the throughput, likely as
    /// new records were then written to memory long out of the cache.
    pub(super) blocks: VecDeque<Run>,
    /// Of the records from `window_first` on.
    pub(super) bytes: usize,
    /// The `Members` entries, by index.
    pub(super) configs: Vec<(u64, Vec<Member>)>,
    /// The log on disk dropped a damaged tail ([`Entries::doubt`]).
    pub(super) doubt: bool,
}

impl Default for Entries {
    fn default() -> Self {
        Self::starting_at(1)
    }
}

impl Entries {
    pub(super) fn starting_at(first: u64) -> Self {
        let (terms, blocks, configs) = (Vec::new(), VecDeque::new(), Vec::new());
        Self { first, terms, window_first: first, blocks, bytes: 0, configs, doubt: false }
    }

    /// The log on disk dropped a damaged tail on restart ([`crate::log::Log::in_doubt`]), which
    /// may have held entries this node acknowledged: Raft doubts its own log until it's caught up.
    pub fn doubt(&mut self) {
        self.doubt = true;
    }

    /// Adds the next record of the log as found on disk, keeping at most `window_bytes` of
    /// records in memory.
    ///
    /// # Panics
    ///
    /// If it doesn't continue the log.
    pub fn recover(&mut self, record: Record<'_>, window_bytes: usize) {
        if self.terms.is_empty() {
            *self = Self::starting_at(record.index);
        }
        self.push(record);
        self.evict(record.index, window_bytes);
    }

    /// The log of `records`, whole and continuing each other, as [`Entries::recover`] keeps it.
    ///
    /// # Panics
    ///
    /// If they aren't.
    #[must_use]
    pub fn from_records(records: &[u8], window_bytes: usize) -> Self {
        let mut log = Self::default();
        for record in codec::records(records) {
            log.recover(record.expect("whole, valid records"), window_bytes);
        }
        log
    }

    /// The members as of the latest `Members` entry, if it has one.
    #[must_use]
    pub fn members(&self) -> Option<&[Member]> {
        self.configs.last().map(|(_, members)| members.as_slice())
    }

    pub(super) fn last(&self) -> u64 {
        self.blocks.back().map_or(self.window_first, Run::next) - 1
    }

    /// Which of `terms` holds `index`, which is in the log.
    pub(super) fn run_of(&self, index: u64) -> usize {
        self.terms.partition_point(|&(first, _)| first <= index) - 1
    }

    /// The term of the entry at `index`, if it's in the log.
    #[must_use]
    pub fn term_at(&self, index: u64) -> Option<u64> {
        (self.first..=self.last()).contains(&index).then(|| self.terms[self.run_of(index)].1)
    }

    pub(super) fn record(&self, index: u64) -> Option<&[u8]> {
        if index < self.window_first {
            return None;
        }
        let latest = self.blocks.iter().rev().take(LATEST_BLOCKS).find(|block| block.first <= index);
        let block = match latest {
            Some(block) => block,
            None => &self.blocks[self.blocks.partition_point(|block| block.first <= index).checked_sub(1)?],
        };
        block.record(index)
    }

    /// Appends `record`, returning its bytes as stored and shipped.
    pub(super) fn push(&mut self, record: Record<'_>) -> &[u8] {
        self.push_encoded(record, None)
    }

    /// Appends `record`, returning its bytes as stored and shipped: `encoded`, if it came in so and
    /// was checked then, not encoded again, which would sum its checksum again.
    pub(super) fn push_encoded(&mut self, record: Record<'_>, encoded: Option<&[u8]>) -> &[u8] {
        assert_eq!(record.index, self.last() + 1, "records continue the log");
        if self.terms.last().is_none_or(|&(_, term)| term != record.term) {
            self.terms.push((record.index, record.term));
        }
        // Decoded only if it's a `Members` entry: nearly every one is a service's, for the node.
        let header = record.payload.get(..wire::MessageHeader::SIZE).map(wire::MessageHeader::decode);
        if header.is_some_and(|h| h.template_id == wire::Members::TEMPLATE_ID)
            && let Ok((wire::Decoded::Members(m), _)) = wire::decode(record.payload)
        {
            let members = m
                .member()
                .map(|a| Member::read(NodeId(a.id()), a.learner(), a.peer(), a.client(), a.admin()))
                .collect();
            self.configs.push((record.index, members));
        }
        let len = codec::RECORD_HEADER + record.payload.len();
        if self.blocks.back().is_none_or(|block| block.bytes.len() + len > BLOCK_BYTES) {
            // All its room at once: growing would copy it.
            let bytes = Vec::with_capacity(BLOCK_BYTES);
            self.blocks.push_back(Run { first: record.index, bytes, ends: Vec::new() });
        }
        let block = self.blocks.back_mut().expect("just pushed");
        let start = block.bytes.len();
        match encoded {
            Some(encoded) => block.bytes.extend_from_slice(encoded),
            None => record.encode_into(&mut block.bytes),
        }
        debug_assert_eq!(block.bytes.len(), start + len, "one record");
        block.ends.push(block.bytes.len());
        self.bytes += len;
        &block.bytes[start..]
    }

    /// Removes the entries from `index` on. After a restart, their records may be on disk only.
    pub(super) fn truncate_from(&mut self, index: u64) {
        assert!(index >= self.first);
        while let Some(block) = self.blocks.back_mut() {
            self.bytes -= block.bytes.len() - block.start_of(index.max(self.window_first));
            if block.first < index {
                block.truncate_from(index);
                break;
            }
            self.blocks.pop_back();
        }
        self.window_first = self.window_first.min(index);
        self.terms.retain(|&(first, _)| first < index);
        self.configs.retain(|&(at, _)| at < index);
    }

    /// Drops the entries up to `index`, which a snapshot covers.
    pub(super) fn trim_to(&mut self, index: u64) {
        if index < self.first {
            return;
        }
        self.drop_before(self.window_first.max(index + 1));
        self.first = index + 1;
        self.configs.retain(|&(at, _)| at > index);
        // The runs that start by `first`, but the last of them, which holds it.
        let by_first = self.terms.partition_point(|&(start, _)| start <= self.first);
        self.terms.drain(..by_first.saturating_sub(1));
        if self.first > self.last() {
            self.terms.clear();
        } else if let Some(run) = self.terms.first_mut() {
            run.0 = self.first;
        }
    }

    /// Where to compact to for a snapshot of `index`, keeping as many as `tail` entries before
    /// it: never before the log's first entry, whose term is known, nor before a change of members
    /// at or before `index`, so the members before what's kept are the snapshot's.
    pub(super) fn compact_point(&self, index: u64, tail: u64) -> u64 {
        let config = self.configs.iter().rev().map(|&(at, _)| at).find(|&at| at <= index).unwrap_or(0);
        self.first.max(index.saturating_sub(tail)).max(config).min(index)
    }

    /// Lets the records up to `index` leave memory, oldest first, while there are more than
    /// `max_bytes`.
    pub(super) fn evict(&mut self, index: u64, max_bytes: usize) {
        while self.bytes > max_bytes && self.window_first <= index {
            self.drop_before(self.window_first + 1);
        }
    }

    /// Drops the records before `first`, which none kept is, and frees the blocks that held only
    /// those: but for the last, if the record at `first` would continue it.
    fn drop_before(&mut self, first: u64) {
        while let Some(block) = self.blocks.front() {
            let to = first.min(block.next());
            self.bytes -= block.start_of(to) - block.start_of(self.window_first);
            self.window_first = to;
            if first < block.next() || (first == block.next() && self.blocks.len() == 1) {
                return;
            }
            self.blocks.pop_front();
        }
        self.window_first = first;
    }
}

/// A run of whole records in one buffer, not one for each: a block of the log's, or some read back
/// from disk, kept as read.
#[derive(Debug)]
pub(super) struct Run {
    /// The index of the first.
    pub(super) first: u64,
    pub(super) bytes: Vec<u8>,
    /// Where each record ends in `bytes`, in order.
    pub(super) ends: Vec<usize>,
}

impl Run {
    /// The index after its last record's.
    fn next(&self) -> u64 {
        self.first + crate::widen(self.ends.len())
    }

    /// Where the record at `index` starts in `bytes`: at 0, for one before the first.
    ///
    /// # Panics
    ///
    /// If it's past [`Run::next`].
    fn start_of(&self, index: u64) -> usize {
        let i = usize::try_from(index.saturating_sub(self.first)).expect("in the run");
        i.checked_sub(1).map_or(0, |before| self.ends[before])
    }

    /// The record at `index`, if the run has it.
    pub(super) fn record(&self, index: u64) -> Option<&[u8]> {
        let i = usize::try_from(index.checked_sub(self.first)?).ok()?;
        let end = *self.ends.get(i)?;
        Some(&self.bytes[self.start_of(index)..end])
    }

    /// Removes the records from `index` on, which is in the run or next.
    fn truncate_from(&mut self, index: u64) {
        self.bytes.truncate(self.start_of(index));
        self.ends.truncate(usize::try_from(index - self.first).expect("in the run"));
    }
}
