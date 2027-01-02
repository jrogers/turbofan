//! What a node has on disk: its log, its term and vote, and its snapshots. Opens them as a node
//! starts, durable before it relies on them, and carries out its writes. The driver and the
//! simulation both run it.

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, BufReader};
use std::path::{Path, PathBuf};

use crate::codec::{self, Record};
use crate::log::{DirChange, Fsync, Log};
use crate::meta::{Meta, MetaFile, OnDisk};
use crate::node::{self, ConnId};
use crate::pipeline::Batch;
use crate::raft::{Entries, MAX_READ_BYTES, Persist, Snapshot, SnapshotRead};
use crate::{snapshot, wire};

/// The log, the meta file and the snapshot directory.
#[derive(Debug)]
pub struct Storage {
    dir: PathBuf,
    /// The log.
    pub log: Log,
    /// The term and vote.
    pub meta: MetaFile,
    /// Where the snapshots are.
    pub snapshots: PathBuf,
    /// [`node::Config::snapshots_kept`].
    pub snapshots_kept: usize,
    /// The most bytes of a snapshot read at once.
    chunk_bytes: usize,
    /// Snapshots are synced: unless simulated.
    durable: bool,
}

/// A node's durable state, opened: its latest snapshot with its bytes, and the log's records.
pub type Opened = (Storage, Meta, Option<(Snapshot, io::Take<BufReader<File>>)>, Entries);

/// What a simulation, whose crashes are modelled, opens a [`Storage`] with: nothing is synced, but
/// what a process before, killed, hadn't synced is given, and opening it must sync that.
#[derive(Debug)]
pub struct Simulated {
    /// See [`Log::open_simulated`].
    pub segment_bytes: u64,
    /// The changes to the log's directory not synced: see [`Log::unsynced`].
    pub log_changes: Vec<DirChange>,
    /// See [`MetaFile::open_simulated`].
    pub meta_on_disk: OnDisk,
    /// A snapshot was renamed into place, and the directory not synced: cleared as it is.
    pub snapshot_unsynced: bool,
    /// The most bytes of a snapshot read at once.
    pub chunk_bytes: usize,
}

impl Storage {
    /// Opens a node's durable state, keeping `window_bytes` of the log's records in memory.
    ///
    /// # Errors
    ///
    /// If it can't be read, is damaged, or can't be made durable: the log's tail dropped for damage
    /// isn't an error ([`Log::in_doubt`]).
    pub fn open(dir: &Path, fsync: Fsync, window_bytes: usize) -> io::Result<Opened> {
        let log = |dir: &Path, recover: &mut dyn FnMut(Record<'_>)| Log::open(dir, fsync, recover);
        Self::open_with(dir, window_bytes, None, log)
    }

    /// [`Storage::open`], for a simulation, passing `each` every record the log holds too.
    ///
    /// # Errors
    ///
    /// As [`Storage::open`].
    pub fn open_simulated(
        dir: &Path,
        window_bytes: usize,
        simulated: &mut Simulated,
        mut each: impl FnMut(Record<'_>),
    ) -> io::Result<Opened> {
        let (segment_bytes, changes) = (simulated.segment_bytes, std::mem::take(&mut simulated.log_changes));
        let log = |dir: &Path, recover: &mut dyn FnMut(Record<'_>)| {
            Log::open_simulated(dir, segment_bytes, changes, |record| {
                recover(record);
                each(record);
            })
        };
        Self::open_with(dir, window_bytes, Some(simulated), log)
    }

    fn open_with(
        dir: &Path,
        window_bytes: usize,
        mut simulated: Option<&mut Simulated>,
        open_log: impl FnOnce(&Path, &mut dyn FnMut(Record<'_>)) -> io::Result<Log>,
    ) -> io::Result<Opened> {
        let snapshots = dir.join("snapshots");
        // A node killed between renaming a snapshot into place and syncing that left it to be lost
        // with the power, and the log is about to be compacted, or reset, to go on from it.
        if let Some(simulated) = &mut simulated {
            fs::create_dir_all(&snapshots)?;
            simulated.snapshot_unsynced = false;
        } else {
            crate::log::create_dir_durably(&snapshots)?;
            crate::log::sync_dir(&snapshots)?;
        }
        let snapshot = snapshot::load(&snapshots)?;
        let mut entries = Entries::default();
        let mut newest = 0;
        let mut log = open_log(&dir.join("log"), &mut |record| {
            newest = newest.max(record.term);
            entries.recover(record, window_bytes);
        })?;
        log.resume(snapshot.as_ref().map(|(s, _)| (s.index, s.term)), &mut entries)?;
        let meta_path = dir.join("meta");
        let (meta_file, meta) = match &simulated {
            None => MetaFile::open(&meta_path)?,
            Some(simulated) => MetaFile::open_simulated(&meta_path, simulated.meta_on_disk)?,
        };
        let at = snapshot.as_ref().map(|(s, _)| (s.index, s.term));
        if let Some(why) = missing(meta.term, newest, at, log.first_index()) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, why));
        }
        let storage = Self {
            dir: dir.to_owned(),
            log,
            meta: meta_file,
            snapshots,
            snapshots_kept: 1,
            chunk_bytes: simulated.as_ref().map_or(MAX_READ_BYTES, |s| s.chunk_bytes),
            durable: simulated.is_none(),
        };
        Ok((storage, meta, snapshot, entries))
    }

    /// Writes `batches` in order, each one's reads and captures after its operations, then syncs.
    /// Returns the records and snapshot chunks read, a read that an earlier batch asked for once,
    /// and the answers to the captures.
    ///
    /// Appends running on from one batch to the next are written together: a leader gives a
    /// small batch nearly every turn, and a write of hundreds, each its own syscall, took far
    /// longer than its sync.
    ///
    /// # Errors
    ///
    /// If one can't be written, read or synced: what of them is on disk isn't known.
    pub fn write(&mut self, batches: &[Batch]) -> io::Result<Done> {
        let (mut reads, mut chunks, mut captured) = (Vec::new(), Vec::new(), Vec::new());
        let (mut froms, mut offsets) = (HashSet::new(), HashSet::new());
        let mut appends = Vec::new();
        for batch in batches {
            for op in &batch.persist {
                if let Persist::Append(records) = op {
                    appends.extend_from_slice(records);
                } else {
                    self.append(&mut appends)?;
                    self.apply(op)?;
                }
            }
            if !batch.reads.is_empty() || !batch.snapshot_reads.is_empty() || !batch.captures.is_empty() {
                self.append(&mut appends)?;
            }
            for &from in &batch.reads {
                if froms.insert(from) {
                    reads.push(self.log.read(from, MAX_READ_BYTES)?);
                }
            }
            for &read @ SnapshotRead { index, offset } in &batch.snapshot_reads {
                if offsets.insert(read) {
                    chunks.push((index, offset, snapshot::read(&self.snapshots, index, offset, self.chunk_bytes)?));
                }
            }
            captured.extend(batch.captures.iter().map(|c| (c.conn, self.capture(c))));
        }
        self.append(&mut appends)?;
        self.log.sync()?;
        Ok((reads, chunks, captured))
    }

    /// Makes `capture`, and answers it: a capture that fails is refused, saying why.
    fn capture(&self, capture: &node::Capture) -> Vec<u8> {
        let (refused, snapshot_index, detail) = match crate::capture::make(&self.dir, &self.log, capture.to) {
            Ok((dir, snapshot)) => (0, snapshot, dir.display().to_string()),
            Err(e) => (1, 0, format!("capture: {e}")),
        };
        // A path or an error, far shorter than a payload: cut to fit, should one not be.
        let detail = &detail.as_bytes()[..detail.len().min(codec::MAX_PAYLOAD_BYTES)];
        let mut frame = Vec::new();
        let (request_id, to) = (capture.request_id, capture.to);
        let captured = wire::Captured { request_id, refused, snapshot_index, to, detail };
        codec::encode_frame(&captured, &mut frame).expect("a payload's length fits");
        frame
    }

    /// Writes the `records` gathered so far, if any, and empties them.
    fn append(&mut self, records: &mut Vec<u8>) -> io::Result<()> {
        if !records.is_empty() {
            self.log.append(records)?;
            records.clear();
        }
        Ok(())
    }

    /// Carries out `op`, without syncing the log.
    ///
    /// # Errors
    ///
    /// If it can't be written, or a snapshot to install isn't whole.
    pub fn apply(&mut self, op: &Persist) -> io::Result<()> {
        match op {
            Persist::Meta(meta) => self.meta.save(*meta)?,
            Persist::Append(records) => self.log.append(records)?,
            Persist::TruncateFrom(index) => self.log.truncate_from(*index)?,
            Persist::Trust => self.log.trust()?,
            Persist::Compact { log, snapshot } => {
                self.log.compact_to(*log)?;
                snapshot::remove_older(&self.snapshots, *snapshot, self.snapshots_kept)?;
            }
            Persist::SnapshotChunk { offset, bytes, .. } => snapshot::write_chunk(&self.snapshots, *offset, bytes)?,
            Persist::InstallSnapshot { snapshot, replace_log } => {
                snapshot::install(&self.snapshots, snapshot, self.durable)?;
                snapshot::remove_older(&self.snapshots, snapshot.index, self.snapshots_kept)?;
                if *replace_log {
                    self.log.reset(snapshot.index + 1)?;
                } else {
                    self.log.compact_to(snapshot.index)?;
                }
            }
        }
        Ok(())
    }
}

/// Why a node mustn't start, if what it has can't be all it had: files gone, or the term and vote
/// damaged. `term` is the one saved, `newest` the latest of the log's records, `snapshot` its index and
/// term, and `first` the log's first index.
pub(crate) fn missing(term: u64, newest: u64, snapshot: Option<(u64, u64)>, first: u64) -> Option<String> {
    let (index, snapshot_term) = snapshot.unwrap_or((0, 0));
    let newest = newest.max(snapshot_term);
    // Saved before anything of it is written. A vote this node gave may be gone with it, and it mustn't
    // give another.
    if term < newest {
        return Some(format!("meta: the term saved, {term}, is before the log's or snapshot's, {newest}"));
    }
    // Compacted only up to a snapshot, the log starts no later than what follows one.
    (first > index + 1).then(|| format!("the log starts at entry {first}, and nothing has those after {index}"))
}

/// What a write read: records, snapshot chunks (index, offset, bytes), and the answers to
/// captures, for admin connections.
pub type Done = (Vec<Vec<u8>>, Vec<(u64, u64, Vec<u8>)>, Vec<(ConnId, Vec<u8>)>);

#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(crate) mod tests {
    use super::*;

    /// A batch of `persist` and nothing to read.
    pub(crate) fn batch(persist: Vec<Persist>) -> Batch {
        Batch { persist, reads: Vec::new(), snapshot_reads: Vec::new(), captures: Vec::new() }
    }

    /// Records of `term` at `indices`, whose payload is the term.
    pub(crate) fn records(term: u64, indices: std::ops::RangeInclusive<u64>) -> Vec<u8> {
        let mut records = Vec::new();
        for index in indices {
            Record { term, index, payload: &term.to_le_bytes() }.encode_into(&mut records);
        }
        records
    }

    /// Appends from several batches are written together, and a batch's read still sees every
    /// append before it, its own included.
    #[test]
    fn a_writes_appends_are_joined_and_read_back() {
        let dir = tempfile::tempdir().unwrap();
        let (mut storage, ..) = Storage::open(dir.path(), Fsync::Never, usize::MAX).unwrap();
        let append = |index| {
            let mut records = Vec::new();
            Record { term: 1, index, payload: b"x" }.encode_into(&mut records);
            let (reads, snapshot_reads, captures) = (Vec::new(), Vec::new(), Vec::new());
            Batch { persist: vec![Persist::Append(records)], reads, snapshot_reads, captures }
        };
        let read = Batch { reads: vec![1], ..append(3) };
        let (reads, ..) = storage.write(&[append(1), append(2), read, append(4)]).unwrap();
        let indices: Vec<u64> = codec::records(&reads[0]).map(|r| r.unwrap().index).collect();
        assert_eq!(indices, [1, 2, 3], "the read follows its own batch's append, not the next");
        assert_eq!(storage.log.next_index(), 5);
    }

    /// The `(index, term)` of each record in `bytes`.
    fn terms(bytes: &[u8]) -> Vec<(u64, u64)> {
        codec::records(bytes).map(|r| r.unwrap()).map(|r| (r.index, r.term)).collect()
    }

    /// A follower whose log a new leader's replaces from an index on has the leader's records
    /// there, and its own before: appends gathered from the batches before are written before the
    /// truncation, those after it after, and a restart finds the same.
    #[test]
    fn a_truncation_falls_between_the_appends_around_it() {
        let dir = tempfile::tempdir().unwrap();
        let (mut storage, ..) = Storage::open(dir.path(), Fsync::EachBatch, usize::MAX).unwrap();
        let replaced = batch(vec![Persist::TruncateFrom(3), Persist::Append(records(2, 3..=3))]);
        let term = batch(vec![Persist::Meta(Meta { term: 2, vote: None })]);
        storage.write(&[term, batch(vec![Persist::Append(records(1, 1..=4))]), replaced]).unwrap();
        let expected = [(1, 1), (2, 1), (3, 2)];
        assert_eq!(terms(&storage.log.read(1, usize::MAX).unwrap()), expected);
        drop(storage);

        let (mut storage, ..) = Storage::open(dir.path(), Fsync::EachBatch, usize::MAX).unwrap();
        assert_eq!(storage.log.next_index(), 4);
        assert_eq!(terms(&storage.log.read(1, usize::MAX).unwrap()), expected, "after a restart");
    }

    /// A log in doubt is still in doubt after a restart, until the node says to trust it: then it
    /// isn't, nor after the next.
    #[test]
    fn a_log_trusted_is_not_in_doubt_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let open = || Storage::open(dir.path(), Fsync::EachBatch, usize::MAX).unwrap().0;
        drop(open());
        std::fs::write(dir.path().join("log/00000000000000000001.log"), [0; 40]).unwrap();
        assert!(open().log.in_doubt());
        let mut storage = open();
        assert!(storage.log.in_doubt(), "still, after a restart");
        storage.write(&[batch(vec![Persist::Trust])]).unwrap();
        assert!(!storage.log.in_doubt());
        drop(storage);
        assert!(!open().log.in_doubt(), "nor after a restart");
    }

    /// A leader's snapshot that the log goes on from, agreeing with it, leaves the records after
    /// it, dropping only the segments it covers and the older snapshot; one that replaces the log
    /// leaves no records. Either way the snapshot is what a restart loads.
    #[test]
    fn a_snapshot_installed_keeps_the_log_after_it_unless_it_replaces_it() {
        for replace_log in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let snapshots = dir.path().join("snapshots");
            let (mut storage, ..) = Storage::open(dir.path(), Fsync::Never, usize::MAX).unwrap();
            storage.meta.save(Meta { term: 1, vote: None }).unwrap();
            drop(storage);
            // A segment a record.
            let mut log = Log::open_simulated(&dir.path().join("log"), 1, Vec::new(), |_| {}).unwrap();
            log.append(&records(1, 1..=5)).unwrap();
            drop(log);
            let save = |dir: &Path, index| {
                let writer: node::SnapshotWriter = Box::new(|out| out.write_all(b"state"));
                snapshot::save(dir, index, 1, Vec::new(), writer, false).unwrap()
            };
            save(&snapshots, 1);
            let leaders = save(tempfile::tempdir().unwrap().path(), 3);

            let (mut storage, ..) = Storage::open(dir.path(), Fsync::EachBatch, usize::MAX).unwrap();
            let chunk = |offset, bytes: &[u8]| Persist::SnapshotChunk { index: 3, offset, bytes: bytes.to_vec() };
            let install = Persist::InstallSnapshot { snapshot: leaders.clone(), replace_log };
            storage.write(&[batch(vec![chunk(0, b"sta"), chunk(3, b"te")]), batch(vec![install])]).unwrap();
            let next_index = if replace_log { 4 } else { 6 };
            // Before a restart too, which resets a log that disagrees with the snapshot.
            assert_eq!(storage.log.next_index(), next_index);
            drop(storage);

            let (mut storage, _, loaded, _) = Storage::open(dir.path(), Fsync::EachBatch, usize::MAX).unwrap();
            let (loaded, mut state) = loaded.expect("installed");
            assert_eq!(loaded, leaders);
            assert_eq!(io::read_to_string(&mut state).unwrap(), "state");
            let segment = |first: u64| dir.path().join(format!("log/{first:020}.log")).exists();
            assert_eq!([1, 2, 3].map(segment), [false; 3], "covered by the snapshot");
            assert_eq!(std::fs::read_dir(&snapshots).unwrap().count(), 1, "the older snapshot removed");
            assert_eq!(storage.log.next_index(), next_index, "after a restart");
            if !replace_log {
                assert_eq!(terms(&storage.log.read(4, 0).unwrap()), [(4, 1)]);
                assert_eq!(terms(&storage.log.read(5, 0).unwrap()), [(5, 1)]);
            }
        }
    }

    /// A capture in a batch sees the batch's appends, and starts after the snapshot: here a log
    /// that holds nothing before it.
    #[test]
    fn a_capture_sees_its_batchs_appends() {
        let dir = tempfile::tempdir().unwrap();
        let (mut storage, ..) = Storage::open(dir.path(), Fsync::Never, usize::MAX).unwrap();
        snapshot::save(&dir.path().join("snapshots"), 3, 1, Vec::new(), Box::new(|_| Ok(())), false).unwrap();
        storage.log.reset(4).unwrap();
        let mut records = Vec::new();
        for index in [4, 5] {
            Record { term: 1, index, payload: b"x" }.encode_into(&mut records);
        }
        let capture = node::Capture { conn: 9, request_id: 1, to: 5 };
        let (reads, snapshot_reads) = (Vec::new(), Vec::new());
        let batch = Batch { persist: vec![Persist::Append(records)], reads, snapshot_reads, captures: vec![capture] };
        let (.., captured) = storage.write(&[batch]).unwrap();
        let (conn, frame) = &captured[0];
        let Some((wire::Decoded::Captured(m), _)) = codec::decode_frame(frame).unwrap() else { panic!() };
        let detail = String::from_utf8_lossy(m.detail()).into_owned();
        assert_eq!((*conn, m.refused(), m.snapshot_index(), m.to()), (9, 0, 3, 5), "{detail}");
        assert!(Path::new(&detail).join("log").join(format!("{:020}.log", 4)).exists());
    }

    /// A node that has lost its term and vote, or what came before its log, doesn't start, rather than
    /// vote again in a term, or go on without some of its state. One with nothing is new.
    #[test]
    fn a_node_missing_some_of_what_it_had_does_not_start() {
        let refused = |harm: &dyn Fn(&Path)| {
            let dir = tempfile::tempdir().unwrap();
            let (mut storage, ..) = Storage::open(dir.path(), Fsync::Never, usize::MAX).unwrap();
            // Both of its slots written.
            for term in [1, 2] {
                storage.meta.save(Meta { term, vote: None }).unwrap();
            }
            storage.log.reset(4).unwrap();
            storage.log.append(&records(2, 4..=5)).unwrap();
            let snapshots = storage.snapshots.clone();
            snapshot::save(&snapshots, 3, 2, Vec::new(), Box::new(|_| Ok(())), false).unwrap();
            drop(storage);
            harm(dir.path());
            let opened = Storage::open(dir.path(), Fsync::Never, usize::MAX);
            opened.err().map(|e| (e.kind(), e.to_string()))
        };
        let damaged = |what: &str| Some((io::ErrorKind::InvalidData, what.to_owned()));
        let remove = |file: &'static str| move |dir: &Path| fs::remove_file(dir.join(file)).unwrap();
        assert_eq!(refused(&|_| ()), None);
        let gone = damaged("meta: the term saved, 0, is before the log's or snapshot's, 2");
        assert_eq!(refused(&remove("meta")), gone);
        let rot = |dir: &Path| fs::write(dir.join("meta"), [7; 64]).unwrap();
        assert_eq!(refused(&rot), damaged("meta: the term and vote are damaged"));
        let gap = damaged("the log starts at entry 4, and nothing has those after 0");
        assert_eq!(refused(&remove("snapshots/00000000000000000003.snapshot")), gap);
        assert_eq!(refused(&|dir| fs::remove_dir_all(dir).unwrap()), None, "a new node");
    }
}
