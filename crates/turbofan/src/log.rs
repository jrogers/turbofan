//! The log on disk: [`Record`]s appended to segment files named by their first index.
//!
//! Appends are written straight away and, with [`Fsync::EachBatch`], made durable by [`Log::sync`],
//! which the driver calls once per batch (group commit), the default. With [`Fsync::Never`] the log
//! isn't synced: a crashed process loses nothing, but a machine losing power may lose what it
//! acknowledged, and the copies on the other nodes are what keep it.
//!
//! On open, the log is truncated at its first damaged record, and at a gap between segments: the
//! records after it, and the segments, go. A power cut mid-write leaves that: a torn last record;
//! or, the disk keeping a later page of a batch and losing an earlier one, a torn record with
//! whole ones after it; or, unsynced, a segment's tail lost and the next one kept. Bit rot looks
//! the same, so what's truncated may have been synced and acknowledged. The log is then [in
//! doubt](Log::in_doubt), durably, until Raft has caught it up ([`Log::trust`]): a `doubt` file,
//! written before anything is truncated, which says what was ([`Cut`]). However much was dropped, the doubt keeps elections
//! safe, and the node catches up from the others rather than refusing to start.
//!
//! A synced log is written over [`filler`], put ahead of it a stretch at a time: a sync of
//! bytes a file already has waits for them alone, where one of a file that grew waits for the
//! filesystem's journal too (on ext4, on NVMe, 17 µs and 49). What's left of it is cut off as a
//! segment is closed, and as the log is; after a crash, filler to a segment's end is where its
//! records end, not damage. It isn't zeros, which are what a disk that lost a write may read as:
//! those are damage still.
//!
//! Filler also tells a write that power cut off from rot, where any of it is left in the write: a
//! record with a sector of filler still in it was never whole on the disk, so no sync after it
//! finished, and nothing from it on was acknowledged. It goes with no doubt (`unfinished`).
//!
//! [`Log::read`] reads records back, for a follower that's behind what the node keeps in memory,
//! and checks them: damage is an error there too, never served.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, mpsc};

use crate::codec::{CHECKSUM_START, CodecError, MAX_RECORD_BYTES, RECORD_HEADER, Record, checksum_on};
use crate::drive_flush::DriveFlush;
use crate::raft::Entries;

/// A segment is closed and a new one started once it holds this much.
pub const MAX_SEGMENT_BYTES: u64 = 64 << 20;

/// With [`Fsync::Never`], each time this much is written, the segment's data is synced on a thread
/// of its own that nothing waits for. Else the OS lets unwritten data pile up, then makes every
/// write wait while it writes it out: for seconds on a slow disk, on every node that shares it.
const FLUSH_BEHIND_BYTES: u64 = 4 << 20;

/// The file in the log's directory that's there while the log is in doubt: see [`doubt`].
const DOUBT: &str = "doubt";

/// What a disk writes whole or not at all, at least: a write cut off leaves each as it was or as
/// it was to be.
const SECTOR_BYTES: usize = 512;

/// Filler left where a record should be is told by this much of it at the least: less could be the
/// record's own bytes by chance.
const MIN_FILLER_BYTES: usize = 8;

const _: () = assert!(MAX_FILLER_BYTES.is_multiple_of(SECTOR_BYTES));

/// How much filler is put ahead of the records at a time. The write that does it waits for the
/// journal and for this much more. More at a time and the wait is longer, for all that arrive
/// meanwhile: on c9gd, synced, at a steady 100,000 messages a second, p99.9 was 209 µs with 64 KiB,
/// 285 with 256, and 241 with none. Less and it's oftener: of messages on their own, with 64 KiB one in
/// some 560 waits, and p99.9 is 178 µs, not 111 with 256, nor 151 with none.
const FILL_BYTES: usize = 64 << 10;

/// A write of more than this share of [`FILL_BYTES`] puts none ahead: under load, records are
/// written in batches that make little of the journal's wait, and would each be written twice.
const FILL_SHARE: usize = 4;

/// The most [`filler`] gives at once: over what's put ahead at a time, and a record.
pub const MAX_FILLER_BYTES: usize = 256 << 10;
const _: () = assert!(FILL_BYTES <= MAX_FILLER_BYTES && MAX_RECORD_BYTES <= MAX_FILLER_BYTES);

/// Whether the log is synced to disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Fsync {
    /// Never before acknowledging: the cluster's copies on other machines are the redundancy;
    /// a majority losing power together may lose committed entries. The log is still synced
    /// behind the writes, on a thread of its own, so that unwritten data doesn't pile up.
    Never,
    /// Once a batch, before it's acknowledged: committed entries survive any crash.
    #[default]
    EachBatch,
}

/// A change a simulated log made to its directory, which a power loss before the directory's
/// next sync may undo: [`Log::unsynced`].
#[derive(Debug, Clone)]
pub enum DirChange {
    /// A file created.
    Created(PathBuf),
    /// A file removed, with its bytes.
    Removed(PathBuf, Vec<u8>),
    /// A file renamed over another, with the bytes of the one it replaced.
    Renamed { from: PathBuf, to: PathBuf, replaced: Vec<u8> },
}

/// Where a log's records end short of its files' end, and what's past there: what [`Log::open`]
/// drops. Its `Display` is the line kept in the `doubt` file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cut {
    /// The index and term of the last record kept, if any is.
    pub kept: Option<(u64, u64)>,
    /// The segment the records end in, by its first index, and the byte they end at.
    pub segment: u64,
    pub offset: u64,
    /// How many bytes are dropped, the later segments' too, and how many of those there are.
    pub bytes: u64,
    pub later_segments: usize,
    /// The highest index of a whole record among what's dropped, if there's one: this node held
    /// the log at least that far.
    pub whole_to: Option<u64>,
    /// It's a write that power cut off, which was never acknowledged: dropped with no doubt.
    pub unfinished: bool,
}

impl fmt::Display for Cut {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kept {
            Some((index, term)) => write!(f, "kept to entry {index} of term {term}")?,
            None => f.write_str("kept no entries")?,
        }
        let Self { segment, offset, bytes, later_segments, .. } = self;
        write!(f, ", dropped {bytes} bytes from byte {offset} of segment {segment}")?;
        if *later_segments > 0 {
            write!(f, " on, {later_segments} later segments among them")?;
        }
        match self.whole_to {
            Some(index) => write!(f, ", with whole entries up to {index}"),
            None => f.write_str(", with no whole entry"),
        }
    }
}

/// An open log directory, locked against a second process.
#[derive(Debug)]
pub struct Log {
    dir: PathBuf,
    /// First index of each segment, oldest first; the last is being appended to.
    segments: Vec<u64>,
    file: File,
    /// Where the segment's records end, and the next is written.
    file_len: u64,
    /// Where the segment's file ends: past `file_len`, it's [`filler`].
    filled_to: u64,
    /// How much filler is put ahead at a time: [`FILL_BYTES`], or none if the log isn't synced.
    fill_bytes: usize,
    /// A segment is closed once it holds this much: [`MAX_SEGMENT_BYTES`] unless simulated.
    segment_bytes: u64,
    /// Syncs are made: with [`Fsync::EachBatch`], never simulated.
    sync: bool,
    /// How a sync of the segment being appended to is made, when `sync`.
    flush: DriveFlush,
    /// A damaged tail was truncated, and the log hasn't been trusted since.
    doubt: bool,
    /// The index the next record must have.
    next_index: u64,
    /// The segment being appended to was written or cut since it was last synced: else a sync, for
    /// a vote or a compaction say, has nothing to wait on the disk for.
    data_dirty: bool,
    /// A segment was created or removed since the directory was last synced.
    dir_dirty: bool,
    /// Simulated: the changes to the directory since it was last synced, as it would have been.
    changes: Option<Vec<DirChange>>,
    /// Where the last read stopped: its segment, the next index and its offset there.
    cursor: Option<(u64, u64, u64)>,
    /// With [`Fsync::Never`], where to send a handle on the segment to sync behind the writes,
    /// and how much has been written since the last.
    flush_behind: Option<mpsc::SyncSender<File>>,
    unflushed: u64,
    /// Held while the log is open, and while any handle [`Log::lock`] made is: one node's files,
    /// one node's at a time.
    lock: File,
}

impl Log {
    /// Opens or creates the log in `dir`, passing `each` every record it holds, in order. Only
    /// one segment is in memory at a time.
    ///
    /// # Errors
    ///
    /// If the directory is locked by another process, or can't be read or truncated.
    pub fn open(dir: &Path, fsync: Fsync, each: impl FnMut(Record<'_>)) -> io::Result<Self> {
        let mut log = Self::open_with(dir, MAX_SEGMENT_BYTES, fsync == Fsync::EachBatch, None, each)?;
        if fsync == Fsync::Never {
            log.flush_behind = Some(flusher()?);
        }
        Ok(log)
    }

    /// [`Log::open`], for a simulation, whose crashes are modelled: segments close once they
    /// hold `segment_bytes`, small so that many roll and compact, and nothing is synced, but what
    /// it would have been is kept: [`Log::is_synced`], and the changes to the directory since it
    /// was, [`Log::unsynced`], `unsynced` those of the process before, killed.
    ///
    /// # Errors
    ///
    /// As [`Log::open`].
    pub fn open_simulated(
        dir: &Path,
        segment_bytes: u64,
        unsynced: Vec<DirChange>,
        each: impl FnMut(Record<'_>),
    ) -> io::Result<Self> {
        let mut log = Self::open_with(dir, segment_bytes, false, Some(unsynced), each)?;
        // As a synced log is, but several times a segment, however small.
        log.fill_bytes = FILL_BYTES.min(usize::try_from(segment_bytes / 4).unwrap_or(usize::MAX));
        Ok(log)
    }

    /// Simulated, the changes made to the directory since it would last have been synced,
    /// oldest first: what a power loss now may undo, each on its own. Else none.
    #[must_use]
    pub fn unsynced(&self) -> &[DirChange] {
        self.changes.as_deref().unwrap_or_default()
    }

    /// Whether everything in the log is durable, or, simulated, would be.
    #[must_use]
    pub fn is_synced(&self) -> bool {
        !self.data_dirty && !self.dir_dirty && self.unsynced().is_empty()
    }

    fn open_with(
        dir: &Path,
        segment_bytes: u64,
        sync: bool,
        changes: Option<Vec<DirChange>>,
        each: impl FnMut(Record<'_>),
    ) -> io::Result<Self> {
        if sync {
            create_dir_durably(dir)?
        } else {
            fs::create_dir_all(dir)?
        }
        let lock = OpenOptions::new().create(true).truncate(false).write(true).open(dir.join("lock"))?;
        lock.try_lock().map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "log directory is in use"))?;
        let mut segments = list_segments(dir)?;
        if segments.is_empty() {
            segments.push(1);
            File::create(segment_path(dir, 1))?;
            if sync {
                sync_dir(dir)?;
            }
        }
        let Walk { next_index, file_len, kept, tail, cut } = walk(dir, &segments, each)?;
        let damage = cut.filter(|cut| !cut.unfinished);
        let doubt = dir.join(DOUBT).exists() || damage.is_some();
        if let Some(damage) = damage {
            cut_segments(dir, &mut segments, kept, &damage, sync)?;
        }
        let file = OpenOptions::new().write(true).open(segment_path(dir, segments[kept - 1]))?;
        // Drops the damage and what follows it, or what a crash left: a write cut off, and filler.
        file.set_len(file_len)?;
        // A log never synced needn't be here either.
        let synced = sync || changes.is_some();
        let mut log = Self {
            dir: dir.into(),
            segments,
            file,
            file_len,
            filled_to: file_len,
            fill_bytes: if sync { FILL_BYTES } else { 0 },
            segment_bytes,
            sync,
            flush: DriveFlush::for_dir(dir)?,
            doubt,
            next_index,
            data_dirty: synced,
            dir_dirty: synced,
            changes,
            cursor: None,
            flush_behind: None,
            unflushed: 0,
            lock,
        };
        if synced {
            log.write_again(&tail)?;
        }
        log.file.seek(SeekFrom::End(0))?;
        Ok(log)
    }

    /// Makes a log just opened durable: a process killed, or whose sync failed, may have left what
    /// it holds in the page cache alone.
    fn write_again(&mut self, tail: &[u8]) -> io::Result<()> {
        // The last segment written again, as the same bytes: after a failed sync, the OS may hold
        // records that never reached the disk for written, so that syncing them again does nothing,
        // and succeeds. Those checked, not the file's as it reads now, which may be the disk's. The
        // segments before were synced before this one was begun.
        self.file.write_all(tail)?;
        if self.sync {
            self.file.sync_all()?;
        }
        self.data_dirty = false;
        // A node killed before it synced a segment it had begun left its name unsynced.
        self.sync_dir()?;
        self.dir_dirty = false;
        Ok(())
    }

    /// Makes the next write fail, as a disk gone read-only does.
    #[cfg(test)]
    pub(crate) fn fail_writes(&mut self) {
        self.file = File::open(segment_path(&self.dir, *self.segments.last().expect("never empty"))).unwrap();
    }

    /// Makes the next sync fail, what's written before it lost: `/dev/null` takes writes, but
    /// can't be synced. Flushes of its own, for the failure not to reach other tests' logs.
    #[cfg(test)]
    pub(crate) fn fail_syncs(&mut self) {
        self.file = OpenOptions::new().write(true).open("/dev/null").unwrap();
        self.flush = DriveFlush::alone();
    }

    /// Whether a damaged tail was truncated, which may have held records this node acknowledged,
    /// and the log hasn't been [trusted](Log::trust) since.
    #[must_use]
    pub fn in_doubt(&self) -> bool {
        self.doubt
    }

    /// Syncs, then ends the doubt: Raft has caught the log up.
    ///
    /// # Errors
    ///
    /// If syncing or removing the `doubt` file fails. One already gone, an operator's doing, is
    /// what's wanted.
    pub fn trust(&mut self) -> io::Result<()> {
        if self.doubt {
            self.sync()?;
            match self.remove(&self.dir.join(DOUBT)) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
            self.dir_dirty = true;
            self.sync()?;
            self.doubt = false;
        }
        Ok(())
    }

    /// Readies a log just opened, whose records are `entries`, for Raft. One that ends before the
    /// snapshot `(index, term)`, or holds another term at its index, goes on from the snapshot,
    /// without its records: a crash between installing a leader's snapshot and resetting the log
    /// (or partway through the reset), or a damaged tail the snapshot covers, dropped. Then
    /// `entries` carry its doubt. Returns whether it was reset.
    ///
    /// # Errors
    ///
    /// If resetting it fails.
    pub fn resume(&mut self, snapshot: Option<(u64, u64)>, entries: &mut Entries) -> io::Result<bool> {
        let reset = snapshot.filter(|&snapshot| superseded(self.next_index, entries, snapshot)).map(|(index, _)| index);
        if let Some(index) = reset {
            self.reset(index + 1)?;
            *entries = Entries::default();
        }
        if self.doubt {
            entries.doubt();
        }
        Ok(reset.is_some())
    }

    /// A handle on the directory's lock, which keeps it locked while it's open, though the log is
    /// dropped: for work on the node's files that may outlive it, a snapshot still being saved by
    /// a node whose task was stopped, so that a node started again in the same process waits for
    /// it rather than writing beside it.
    ///
    /// # Errors
    ///
    /// If the lock's file can't be opened again.
    pub(crate) fn lock(&self) -> io::Result<File> {
        self.lock.try_clone()
    }

    /// The index its first record has, or would.
    pub(crate) fn first_index(&self) -> u64 {
        self.segments[0]
    }

    /// The index the next record must have.
    #[must_use]
    pub fn next_index(&self) -> u64 {
        self.next_index
    }

    /// Writes `records`, whole records continuing from [`Log::next_index`], without syncing them.
    ///
    /// # Errors
    ///
    /// If writing fails. The log should then be closed and reopened, which drops a partial write.
    pub fn append(&mut self, records: &[u8]) -> io::Result<()> {
        // Written a segment's run at a time, not a record: one syscall for a batch.
        let (mut at, mut run, mut count) = (0, 0, 0);
        while at < records.len() {
            // Whole, valid records, from the node: checked as they came in.
            let (record, len) = Record::decode_trusted(&records[at..]);
            assert_eq!(record.index, self.next_index + count, "records must continue the log");
            if self.file_len + crate::widen(at - run) >= self.segment_bytes {
                self.write_run(&records[run..at], count)?;
                self.roll(record.index)?;
                (run, count) = (at, 0);
            }
            count += 1;
            at += len;
        }
        self.write_run(&records[run..], count)
    }

    /// Writes `count` whole records, `bytes`, at the end of the current segment.
    fn write_run(&mut self, bytes: &[u8], count: u64) -> io::Result<()> {
        self.data_dirty |= !bytes.is_empty();
        if let Err(e) = self.file.write_all(bytes) {
            // If that fails too, a restart cuts it off, in doubt unless filler tells what it was.
            let _ = self.cut_back();
            return Err(e);
        }
        self.file_len += crate::widen(bytes.len());
        self.next_index += count;
        if self.file_len > self.filled_to {
            self.filled_to = self.file_len;
            if bytes.len() <= self.fill_bytes / FILL_SHARE {
                self.fill()?;
            }
        }
        self.unflushed += crate::widen(bytes.len());
        if self.unflushed >= FLUSH_BEHIND_BYTES
            && let Some(flush) = &self.flush_behind
        {
            self.unflushed = 0;
            // Still busy with the last, it's catching up anyway: this one's skipped.
            if let Ok(file) = self.file.try_clone() {
                let _ = flush.try_send(file);
            }
        }
        Ok(())
    }

    /// Cuts off what a failed write left after the records, which a restart could take for damage
    /// and doubt the log for: a full disk's nodes, all in doubt, might then elect no one.
    fn cut_back(&mut self) -> io::Result<()> {
        self.file.set_len(self.file_len)?;
        self.filled_to = self.file_len;
        Ok(())
    }

    /// Puts filler ahead of the records, which then end the file. The next sync has it too.
    fn fill(&mut self) -> io::Result<()> {
        assert_eq!(self.filled_to, self.file_len, "no filler left");
        let at = usize::try_from(self.file_len).expect("a segment is far under usize's most");
        self.file.write_all(filler(at, self.fill_bytes))?;
        self.file.seek(SeekFrom::Start(self.file_len))?;
        self.filled_to += crate::widen(self.fill_bytes);
        Ok(())
    }

    /// Cuts off the filler after the records.
    fn trim(&mut self) -> io::Result<()> {
        if self.filled_to > self.file_len {
            self.file.set_len(self.file_len)?;
            self.filled_to = self.file_len;
        }
        Ok(())
    }

    /// Reads whole records from `from` on: at least one, then up to `max_bytes`, or to the end
    /// of `from`'s segment.
    ///
    /// # Errors
    ///
    /// If reading fails.
    ///
    /// # Panics
    ///
    /// If the log doesn't hold `from`.
    pub fn read(&mut self, from: u64, max_bytes: usize) -> io::Result<Vec<u8>> {
        assert!(from >= self.segments[0] && from < self.next_index, "the log holds {from}");
        let at = self.segments.partition_point(|&first| first <= from) - 1;
        let segment = self.segments[at];
        // Where its records end: the next segment's first, or the log's end.
        let end = self.segments.get(at + 1).copied().unwrap_or(self.next_index);
        // A follower catching up reads on from where the last read stopped.
        let (mut index, mut offset) = match self.cursor {
            Some((s, index, offset)) if s == segment && index <= from => (index, offset),
            _ => (segment, 0),
        };
        let mut file = BufReader::new(File::open(segment_path(&self.dir, segment))?);
        file.seek(SeekFrom::Start(offset))?;
        let mut out = Vec::new();
        while index < self.next_index {
            let mut len = [0; 4];
            match file.read_exact(&mut len) {
                // The file ends before its records do: a damaged length skipped past them.
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof && index < end => {
                    return Err(invalid(format!("damaged record before {index} in segment {segment}")));
                }
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                result => result?,
            }
            let len = 4 + usize::try_from(u32::from_le_bytes(len)).expect("u32 fits usize");
            // A damaged length isn't trusted with an allocation.
            if len > MAX_RECORD_BYTES {
                return Err(invalid(format!("damaged record {index} in segment {segment}")));
            }
            if index < from {
                file.seek_relative(i64::try_from(len - 4).expect("a record is small"))?;
            } else {
                if !out.is_empty() && out.len() + len > max_bytes {
                    break;
                }
                let start = out.len();
                out.resize(start + len, 0);
                out[start..start + 4].copy_from_slice(&u32::try_from(len - 4).expect("read as u32").to_le_bytes());
                file.read_exact(&mut out[start + 4..])?;
                let whole =
                    Record::decode(&out[start..]).ok().flatten().is_some_and(|(r, l)| r.index == index && l == len);
                if !whole {
                    return Err(invalid(format!("damaged record {index} in segment {segment}")));
                }
            }
            index += 1;
            offset += crate::widen(len);
        }
        self.cursor = Some((segment, index, offset));
        Ok(out)
    }

    /// Makes everything appended so far durable: a no-op with [`Fsync::Never`].
    ///
    /// # Errors
    ///
    /// If syncing fails; what was appended since the last sync may then be lost.
    pub fn sync(&mut self) -> io::Result<()> {
        if self.sync && self.data_dirty {
            self.flush.sync_data(&self.file)?;
        }
        self.data_dirty = false;
        if self.dir_dirty {
            self.sync_dir()?;
            self.dir_dirty = false;
        }
        Ok(())
    }

    /// Syncs the directory, or, simulated, forgets the changes that would have made durable.
    fn sync_dir(&mut self) -> io::Result<()> {
        if self.sync {
            sync_dir(&self.dir)?;
        }
        if let Some(changes) = &mut self.changes {
            changes.clear();
        }
        Ok(())
    }

    /// Removes the file at `path`, kept as a change if simulated.
    fn remove(&mut self, path: &Path) -> io::Result<()> {
        if let Some(changes) = &mut self.changes {
            changes.push(DirChange::Removed(path.into(), fs::read(path)?));
        }
        fs::remove_file(path)
    }

    /// Notes that the file at `path` was created, if simulated.
    fn created(&mut self, path: PathBuf) {
        if let Some(changes) = &mut self.changes {
            changes.push(DirChange::Created(path));
        }
    }

    /// Removes the records from `index` on, which a new leader's log has replaced, and syncs.
    ///
    /// # Errors
    ///
    /// If the files can't be changed.
    pub fn truncate_from(&mut self, index: u64) -> io::Result<()> {
        assert!(index >= self.segments[0], "can't truncate into the compacted prefix");
        self.cursor = None;
        if index >= self.next_index {
            return Ok(());
        }
        let mut reopened = false;
        while self.segments.len() > 1 && *self.segments.last().expect("not empty") >= index {
            let first = self.segments.pop().expect("not empty");
            self.remove(&segment_path(&self.dir, first))?;
            (self.dir_dirty, reopened) = (true, true);
        }
        let first = *self.segments.last().expect("never empty");
        let path = segment_path(&self.dir, first);
        let mut bytes = Vec::new();
        File::open(&path)?.read_to_end(&mut bytes)?;
        let mut keep = 0;
        let mut at_index = first;
        while at_index < index {
            let Some((_, len)) = Record::decode(&bytes[keep..]).ok().flatten() else {
                return Err(invalid(format!("damaged record {at_index} in segment {first}")));
            };
            keep += len;
            at_index += 1;
        }
        if reopened {
            // A closed segment, which a capture may have linked as never written again: a new
            // file of what's kept, synced before it replaces it, so as not to change the capture.
            let temp = path.with_extension("tmp");
            fs::write(&temp, &bytes[..keep])?;
            self.created(temp.clone());
            self.file = OpenOptions::new().write(true).open(&temp)?;
            if self.sync {
                self.file.sync_data()?;
            }
            if let Some(changes) = &mut self.changes {
                changes.push(DirChange::Renamed { from: temp.clone(), to: path.clone(), replaced: bytes });
            }
            fs::rename(&temp, &path)?;
        } else {
            self.file = OpenOptions::new().write(true).open(&path)?;
            self.file.set_len(crate::widen(keep))?;
        }
        self.data_dirty = true;
        self.file.seek(SeekFrom::End(0))?;
        self.file_len = crate::widen(keep);
        self.filled_to = self.file_len;
        self.next_index = index;
        self.sync()
    }

    /// Deletes the segments holding only records up to `index`, which a snapshot now covers.
    /// Returns the first index the log still holds.
    ///
    /// # Errors
    ///
    /// If a segment can't be removed.
    pub fn compact_to(&mut self, index: u64) -> io::Result<u64> {
        self.cursor = None;
        while self.segments.len() > 1 && self.segments[1] <= index + 1 {
            self.remove(&segment_path(&self.dir, self.segments[0]))?;
            self.segments.remove(0);
            // Synced one by one: else a crash could keep this removal and lose an earlier one, a
            // gap that opens as damage, and the records after it, acknowledged, cut.
            self.sync_dir()?;
        }
        Ok(self.segments[0])
    }

    /// Puts the segments holding `from` to `to` in `into`: hard links to the closed ones, which
    /// are never written again, and a copy of the one being appended to. Records outside that
    /// range come too; what reads them skips them.
    ///
    /// # Errors
    ///
    /// If the log no longer holds `from`, or doesn't hold `to` yet, or linking or copying fails.
    pub fn capture(&self, into: &Path, from: u64, to: u64) -> io::Result<()> {
        if to < from {
            return Ok(());
        }
        if from < self.segments[0] || to >= self.next_index {
            let held = format!("{}..{}", self.segments[0], self.next_index);
            return Err(io::Error::other(format!("the log holds {held}, not {from}..={to}")));
        }
        for (i, &first) in self.segments.iter().enumerate() {
            let next = self.segments.get(i + 1).copied();
            if next.is_some_and(|next| next <= from) || first > to {
                continue;
            }
            let (segment, linked) = (segment_path(&self.dir, first), segment_path(into, first));
            match next {
                Some(_) => fs::hard_link(segment, linked)?,
                None => {
                    fs::copy(segment, &linked)?;
                    // Without the filler.
                    OpenOptions::new().write(true).open(linked)?.set_len(self.file_len)?;
                }
            }
        }
        Ok(())
    }

    /// Discards the whole log, which a snapshot from the leader replaces: the next record is
    /// `next_index`.
    ///
    /// # Errors
    ///
    /// If the files can't be changed.
    pub fn reset(&mut self, next_index: u64) -> io::Result<()> {
        self.cursor = None;
        // Newest first, and all gone before the new one: a crash partway leaves the start of the
        // old log, which [`Log::resume`] resets, never a gap.
        for first in std::mem::take(&mut self.segments).into_iter().rev() {
            self.remove(&segment_path(&self.dir, first))?;
        }
        self.sync_dir()?;
        self.file =
            OpenOptions::new().create(true).truncate(true).write(true).open(segment_path(&self.dir, next_index))?;
        self.created(segment_path(&self.dir, next_index));
        self.segments = vec![next_index];
        (self.file_len, self.filled_to) = (0, 0);
        self.next_index = next_index;
        (self.data_dirty, self.dir_dirty) = (true, true);
        self.sync()
    }

    fn roll(&mut self, first: u64) -> io::Result<()> {
        self.trim()?;
        if self.sync {
            self.flush.sync_data(&self.file)?;
        }
        self.file = OpenOptions::new().create_new(true).write(true).open(segment_path(&self.dir, first))?;
        self.created(segment_path(&self.dir, first));
        self.segments.push(first);
        (self.file_len, self.filled_to) = (0, 0);
        self.dir_dirty = true;
        Ok(())
    }
}

impl Drop for Log {
    /// Cuts off the filler, for a version from before there was any, which takes it for damage.
    /// Failing that, or crashing first, this one doesn't. Simulated, a log is dropped as it crashes.
    fn drop(&mut self) {
        if self.changes.is_none() {
            let _ = self.trim();
        }
    }
}

/// Whether a log that ends before `next_index`, its records `entries`, gives way to the snapshot
/// `(index, term)`: it ends before the snapshot does, or holds another term at its index.
pub(crate) fn superseded(next_index: u64, entries: &Entries, (index, term): (u64, u64)) -> bool {
    next_index <= index || entries.term_at(index).is_some_and(|t| t != term)
}

/// What the `doubt` file in the log directory `dir` says was dropped, if the log is in doubt: a
/// [`Cut`] a line, oldest first. Empty if a version up to 0.15.6 wrote it, or an operator did.
///
/// # Errors
///
/// If it can't be read.
pub fn doubt(dir: &Path) -> io::Result<Option<String>> {
    match fs::read(dir.join(DOUBT)) {
        Ok(bytes) => Ok(Some(String::from_utf8_lossy(&bytes).trim_end().to_owned())),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Passes `each` every record [`Log::open`] would keep of the log in `dir`, in order, changing
/// nothing. Returns the index the next record would have, and what it would drop, if anything.
///
/// # Errors
///
/// If a node has the directory open, or it can't be read.
pub fn survey(dir: &Path, each: impl FnMut(Record<'_>)) -> io::Result<(u64, Option<Cut>)> {
    // Held until it's read. A copy may be without one.
    let lock = match File::open(dir.join("lock")) {
        Ok(lock) => Some(lock),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(e),
    };
    if let Some(lock) = &lock {
        lock.try_lock().map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "log directory is in use"))?;
    }
    let segments = list_segments(dir)?;
    if segments.is_empty() {
        return Ok((1, None));
    }
    let walk = walk(dir, &segments, each)?;
    Ok((walk.next_index, walk.cut))
}

/// What [`walk`] found.
struct Walk {
    /// The index after the last record's.
    next_index: u64,
    /// Where the records end, in the last segment kept.
    file_len: u64,
    /// How many segments are kept.
    kept: usize,
    /// The records' bytes of the last segment kept.
    tail: Vec<u8>,
    cut: Option<Cut>,
}

/// Passes `each` the records in `segments` of `dir`, at least one, up to the first that isn't whole
/// or a gap. Changes nothing. Only one segment is in memory at a time, or two past damage.
fn walk(dir: &Path, segments: &[u64], mut each: impl FnMut(Record<'_>)) -> io::Result<Walk> {
    let mut bytes = Vec::new();
    let (mut next_index, mut valid, mut last) = (segments[0], 0, None);
    let found = |next_index, valid, kept, mut tail: Vec<u8>, cut| {
        tail.truncate(valid);
        Walk { next_index, file_len: crate::widen(valid), kept, tail, cut }
    };
    for (i, &first) in segments.iter().enumerate() {
        // A gap: the segment before lost its tail, and this one and the rest go.
        if first != next_index {
            let cut = describe(dir, segments, i, &bytes, valid, last);
            return Ok(found(next_index, valid, i, bytes, Some(cut)));
        }
        bytes.clear();
        File::open(segment_path(dir, first))?.read_to_end(&mut bytes)?;
        valid = scan(&bytes, &mut next_index);
        for record in crate::codec::records(&bytes[..valid]) {
            let record = record.expect("scanned");
            last = Some((record.index, record.term));
            each(record);
        }
        if !is_filler(valid, &bytes[valid..]) {
            // One closed was synced before the next was made: whatever's wrong with it is damage.
            let unfinished = i + 1 == segments.len() && unfinished(&bytes, valid);
            let cut = Cut { unfinished, ..describe(dir, segments, i + 1, &bytes, valid, last) };
            return Ok(found(next_index, valid, i + 1, bytes, Some(cut)));
        }
    }
    Ok(found(next_index, valid, segments.len(), bytes, None))
}

/// The [`Cut`] that keeps `kept` of `segments`, the last of them, `bytes`, to `valid`, where the
/// record `last` ends. It only says what's lost, so a later segment that can't be read, on a
/// failing disk, doesn't stop the node that drops it.
fn describe(dir: &Path, segments: &[u64], kept: usize, bytes: &[u8], valid: usize, last: Option<(u64, u64)>) -> Cut {
    let segment = segments[kept - 1];
    let mut dropped = crate::widen(bytes.len() - valid);
    let mut whole_to = last_whole(&bytes[valid..], last.map_or(segment, |(index, _)| index + 1));
    let mut later_bytes = Vec::new();
    for &later in &segments[kept..] {
        later_bytes.clear();
        // What was read before an error is looked through all the same.
        let _ = File::open(segment_path(dir, later)).and_then(|mut file| file.read_to_end(&mut later_bytes));
        dropped += crate::widen(later_bytes.len());
        whole_to = whole_to.max(last_whole(&later_bytes, later));
    }
    let later_segments = segments.len() - kept;
    let offset = crate::widen(valid);
    Cut { kept: last, segment, offset, bytes: dropped, later_segments, whole_to, unfinished: false }
}

/// The highest index of a whole record anywhere in `bytes`, whose first would be `first`: after
/// damage, where the next record starts isn't known, so each byte is tried.
fn last_whole(bytes: &[u8], first: u64) -> Option<u64> {
    // No more records fit: an index past that isn't one, and its checksum needn't be summed.
    let indices = first..=first.saturating_add(crate::widen(bytes.len() / RECORD_HEADER));
    let (mut at, mut last) = (0, None);
    while let Some(header) = bytes.get(at..at + RECORD_HEADER) {
        let index = u64::from_le_bytes(header[RECORD_HEADER - 8..].try_into().expect("eight bytes"));
        let record = if indices.contains(&index) { Record::decode(&bytes[at..]).ok().flatten() } else { None };
        if let Some((_, len)) = record {
            last = last.max(Some(index));
            at += len;
        } else {
            at += 1;
        }
    }
    last
}

/// Doubts the log in `dir` for `cut`, durably, then removes its `segments` from the `kept`th on:
/// newest first, so a crash partway leaves a prefix of the log, which opens the same.
fn cut_segments(dir: &Path, segments: &mut Vec<u64>, kept: usize, cut: &Cut, sync: bool) -> io::Result<()> {
    // Added to what an earlier cut left, not written over it: opened again after a crash partway,
    // there's less to drop than there was.
    let mut doubt = OpenOptions::new().create(true).append(true).open(dir.join(DOUBT))?;
    writeln!(doubt, "{cut}")?;
    if sync {
        doubt.sync_all()?;
    }
    if sync {
        sync_dir(dir)?;
    }
    for &first in segments[kept..].iter().rev() {
        fs::remove_file(segment_path(dir, first))?;
    }
    segments.truncate(kept);
    if sync {
        sync_dir(dir)?;
    }
    Ok(())
}

/// How many bytes of `bytes`, from the start, are whole, valid records continuing from
/// `next_index`: fewer than all of them if damage stops them.
fn scan(bytes: &[u8], next_index: &mut u64) -> usize {
    let mut at = 0;
    while at < bytes.len() {
        match Record::decode(&bytes[at..]) {
            Ok(Some((record, len))) if record.index == *next_index => {
                at += len;
                *next_index += 1;
            }
            Ok(_) | Err(CodecError::Checksum | CodecError::Short | CodecError::TooLong { .. }) => break,
            Err(_) => unreachable!("Record::decode returns only record errors"),
        }
    }
    at
}

/// The bytes a segment is filled with past its records, `len` of them from its byte `at`: noise, the
/// same in each sector, so that no message has a stretch of it but by design, and no record starts
/// with it.
///
/// # Panics
///
/// If `len` is over [`MAX_FILLER_BYTES`].
#[must_use]
pub fn filler(at: usize, len: usize) -> &'static [u8] {
    static FILLER: LazyLock<Vec<u8>> = LazyLock::new(|| {
        // Splitmix64, from an arbitrary seed: it's in files, so it never changes.
        let mut state = 0x7475_7262_6f66_616e_u64;
        let word = || {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            (z ^ (z >> 31)).to_le_bytes()
        };
        let sector: Vec<u8> = std::iter::repeat_with(word).take(SECTOR_BYTES / 8).flatten().collect();
        sector.repeat(MAX_FILLER_BYTES / SECTOR_BYTES + 1)
    });
    &FILLER[at % SECTOR_BYTES..][..len]
}

/// Whether `bytes`, at `at` in their segment, are filler.
#[must_use]
pub fn is_filler(at: usize, bytes: &[u8]) -> bool {
    // Whole sectors to a chunk, so each starts as the first does.
    bytes.chunks(MAX_FILLER_BYTES).all(|chunk| chunk == filler(at, chunk.len()))
}

/// Whether the record at `at` in `segment`, the first that isn't whole, was never written whole, the
/// power cut partway: if so neither it nor what follows was synced, as a batch is written and synced
/// before the next is written, and so none was acknowledged. Told by filler where the record's
/// bytes would be, which a disk that keeps what it synced can't have there otherwise: rot doesn't
/// make filler. False when in doubt.
///
/// A record that rotted may only seem to have filler in it, its length now reaching past its end:
/// so its length is checked, by looking for an end that its checksum, which doesn't cover its
/// length, agrees with.
fn unfinished(segment: &[u8], at: usize) -> bool {
    let bytes = &segment[at..];
    let is_left = |from: usize, to: usize| to - from >= MIN_FILLER_BYTES && is_filler(at + from, &bytes[from..to]);
    // Not even its start was written.
    if bytes.len() >= MIN_FILLER_BYTES && is_left(0, MIN_FILLER_BYTES) {
        return true;
    }
    let Some(header) = bytes.get(..RECORD_HEADER) else { return false };
    let len = 4 + usize::try_from(u32::from_le_bytes(header[..4].try_into().expect("four bytes"))).expect("fits");
    if !(RECORD_HEADER..=MAX_RECORD_BYTES).contains(&len) {
        return false;
    }
    let end = len.min(bytes.len());
    // The first sector of it, past the one it starts in, that's still filler.
    let next = SECTOR_BYTES - at % SECTOR_BYTES;
    let left = (next..end).step_by(SECTOR_BYTES).find(|&from| is_left(from, end.min(from + SECTOR_BYTES)));
    let Some(left) = left else { return false };
    // What was written goes up to it: records that ended short of it have filler between.
    if left >= MIN_FILLER_BYTES && is_left(left - MIN_FILLER_BYTES, left) {
        return false;
    }
    let sum = u64::from_le_bytes(header[4..12].try_into().expect("eight bytes"));
    let summed = &bytes[12..left.max(12)];
    let mut hash = CHECKSUM_START;
    !summed.iter().any(|&byte| {
        hash = checksum_on(hash, &[byte]);
        hash == sum
    })
}

fn list_segments(dir: &Path) -> io::Result<Vec<u64>> {
    let mut segments = Vec::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        let Some(first) = name.to_str().and_then(|n| n.strip_suffix(".log")) else { continue };
        segments.push(first.parse().map_err(|_| invalid(format!("not a segment: {}", name.display())))?);
    }
    segments.sort_unstable();
    Ok(segments)
}

fn segment_path(dir: &Path, first: u64) -> PathBuf {
    dir.join(format!("{first:020}.log"))
}

/// A thread that syncs the data of each file it's sent, until the log is dropped. A failed sync is
/// no worse than none: nothing waits on it.
fn flusher() -> io::Result<mpsc::SyncSender<File>> {
    let (tx, rx) = mpsc::sync_channel::<File>(1);
    std::thread::Builder::new().name("turbofan-log-flush".into()).spawn(move || {
        for file in rx {
            let _ = file.sync_data();
        }
    })?;
    Ok(tx)
}

pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Creates `dir`, and its parents that are missing, each synced into its parent: else a crash
/// could lose the directory a synced file is in.
///
/// # Errors
///
/// If creating or syncing one fails.
pub(crate) fn create_dir_durably(dir: &Path) -> io::Result<()> {
    let missing: Vec<&Path> = dir.ancestors().take_while(|d| !d.as_os_str().is_empty() && !d.exists()).collect();
    fs::create_dir_all(dir)?;
    for created in missing.iter().rev() {
        let parent = created.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
        sync_dir(parent)?;
    }
    Ok(())
}

fn invalid(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// Encodes records `first..first + n` of term 1, for tests.
#[cfg(test)]
pub(crate) fn test_records(first: u64, n: u64) -> Vec<u8> {
    let mut out = Vec::new();
    for index in first..first + n {
        Record { term: 1, index, payload: format!("entry {index}").as_bytes() }.encode_into(&mut out);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec;

    fn indices(bytes: &[u8]) -> Vec<u64> {
        codec::records(bytes).map(|r| r.unwrap().index).collect()
    }

    /// Opens the log, with the indices of the records it holds.
    fn open(dir: &Path) -> (Log, Vec<u64>) {
        let mut found = Vec::new();
        let log = Log::open(dir, Fsync::EachBatch, |r| found.push(r.index)).unwrap();
        (log, found)
    }

    /// Unsynced, a log handed to the flushing thread several times over reads back whole.
    #[test]
    fn a_log_flushed_behind_reads_back_whole() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = Log::open(dir.path(), Fsync::Never, |_| {}).unwrap();
        assert!(log.flush_behind.is_some());
        let payload = vec![7; 64 << 10];
        let mut records = Vec::new();
        for index in 1..=300 {
            records.clear();
            Record { term: 1, index, payload: &payload }.encode_into(&mut records);
            log.append(&records).unwrap();
        }
        drop(log);
        let mut found = Vec::new();
        Log::open(dir.path(), Fsync::Never, |r| found.push(r.index)).unwrap();
        assert_eq!(found, (1..=300).collect::<Vec<_>>());
    }

    #[test]
    fn records_survive_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, found) = open(dir.path());
        assert!(found.is_empty());
        log.append(&test_records(1, 3)).unwrap();
        log.sync().unwrap();
        drop(log);
        let (log, found) = open(dir.path());
        assert_eq!((found, log.next_index()), (vec![1, 2, 3], 4));
    }

    /// A sync waits on the disk only once the log was written since the last, and always then.
    #[test]
    fn a_log_not_written_isnt_synced() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _) = open(dir.path());
        assert!(!log.data_dirty, "synced as it opened");
        log.append(&[]).unwrap();
        assert!(!log.data_dirty);
        log.append(&test_records(1, 3)).unwrap();
        assert!(log.data_dirty);
        log.roll(4).unwrap();
        log.append(&test_records(4, 2)).unwrap();
        assert!(log.data_dirty, "the new segment too");
        log.sync().unwrap();
        assert!(!log.data_dirty);
        // These sync what they change themselves.
        log.truncate_from(5).unwrap();
        log.reset(10).unwrap();
        assert!(!log.data_dirty);
        log.append(&test_records(10, 1)).unwrap();
        assert!(log.data_dirty);
    }

    /// The disk itself isn't asked to sync a log not written: a pipe, which can't be synced,
    /// stands in for the segment, so asking fails.
    #[cfg(unix)]
    #[test]
    fn a_sync_with_nothing_written_leaves_the_disk_alone() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _) = open(dir.path());
        log.sync().unwrap();
        let (_reader, writer) = io::pipe().unwrap();
        // A pipe can't be filled ahead of, either.
        log.fill_bytes = 0;
        log.file = File::from(std::os::fd::OwnedFd::from(writer));
        log.sync().unwrap();
        log.append(&test_records(1, 1)).unwrap();
        log.sync().unwrap_err();
    }

    #[test]
    fn a_reset_log_continues_from_the_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _) = open(dir.path());
        log.append(&test_records(1, 3)).unwrap();
        log.reset(10).unwrap();
        log.append(&test_records(10, 2)).unwrap();
        log.sync().unwrap();
        drop(log);
        let (log, found) = open(dir.path());
        assert_eq!((found, log.next_index()), (vec![10, 11], 12));
    }

    /// Opens the log as the driver does, resumed from the snapshot `(index, term)`: whether it
    /// was reset, and its next index.
    fn resume(dir: &Path, snapshot: (u64, u64)) -> (bool, u64) {
        let mut entries = Entries::default();
        let mut log = Log::open(dir, Fsync::EachBatch, |r| entries.recover(r, usize::MAX)).unwrap();
        (log.resume(Some(snapshot), &mut entries).unwrap(), log.next_index())
    }

    /// Records 1 to 6 of term 1, in segments at 1, 3 and 5.
    fn three_segments(dir: &Path) {
        let (mut log, _) = open(dir);
        log.append(&test_records(1, 2)).unwrap();
        log.roll(3).unwrap();
        log.append(&test_records(3, 2)).unwrap();
        log.roll(5).unwrap();
        log.append(&test_records(5, 2)).unwrap();
        log.sync().unwrap();
        assert_eq!(log.segments, [1, 3, 5]);
    }

    /// A crash after a leader's snapshot was installed, before the log it replaces was reset:
    /// the log holds another term at the snapshot's index, and goes on from the snapshot.
    #[test]
    fn a_log_disagreeing_with_the_snapshot_is_reset() {
        let dir = tempfile::tempdir().unwrap();
        three_segments(dir.path());
        assert_eq!(resume(dir.path(), (4, 1)), (false, 7), "the same term: kept");
        assert_eq!(resume(dir.path(), (4, 2)), (true, 5));
        assert_eq!(open(dir.path()).1, Vec::<u64>::new());
    }

    /// Missing directories are made, parents and all.
    #[test]
    fn directories_are_created_parents_and_all() {
        let dir = tempfile::tempdir().unwrap();
        let deep = dir.path().join("a/b/c");
        create_dir_durably(&deep).unwrap();
        create_dir_durably(&deep).unwrap();
        assert!(deep.is_dir());
    }

    /// A crash partway through a reset, which removes the newest segments first: what's left
    /// opens, and goes on from the snapshot.
    #[test]
    fn a_reset_cut_short_resumes_from_the_snapshot() {
        for gone in 1..=3 {
            let dir = tempfile::tempdir().unwrap();
            three_segments(dir.path());
            for first in [5, 3, 1].into_iter().take(gone) {
                fs::remove_file(segment_path(dir.path(), first)).unwrap();
            }
            assert_eq!(resume(dir.path(), (4, 2)), (true, 5), "{gone} gone");
        }
    }

    #[test]
    fn a_second_process_is_locked_out() {
        let dir = tempfile::tempdir().unwrap();
        let _log = open(dir.path());
        assert_eq!(Log::open(dir.path(), Fsync::EachBatch, |_| {}).unwrap_err().kind(), io::ErrorKind::WouldBlock);
    }

    /// A handle on the lock keeps the directory locked after the log is dropped, until it's
    /// dropped too.
    #[test]
    fn a_handle_on_the_lock_outlives_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let (log, _) = open(dir.path());
        let lock = log.lock().unwrap();
        drop(log);
        assert_eq!(Log::open(dir.path(), Fsync::EachBatch, |_| {}).unwrap_err().kind(), io::ErrorKind::WouldBlock);
        drop(lock);
        assert!(Log::open(dir.path(), Fsync::EachBatch, |_| {}).is_ok(), "free once it's dropped");
    }

    /// Power lost mid-write leaves any prefix of the last record: it's dropped, and the log goes
    /// on from there.
    #[test]
    fn a_torn_tail_is_truncated_at_every_cut() {
        let records = test_records(1, 3);
        let whole_two = codec::records(&records).take(2).map(|r| r.unwrap().payload.len() + codec::RECORD_HEADER).sum();
        for cut in whole_two..records.len() {
            let dir = tempfile::tempdir().unwrap();
            fs::write(segment_path(dir.path(), 1), &records[..cut]).unwrap();
            let (mut log, found) = open(dir.path());
            assert_eq!(found, [1, 2], "cut at {cut}");
            // Only what was truncated may have been acknowledged.
            assert_eq!(log.in_doubt(), cut > whole_two, "cut at {cut}");
            log.append(&test_records(3, 1)).unwrap();
            drop(log);
            // The tail's gone, and the doubt with it is still there.
            let (mut log, found) = open(dir.path());
            assert_eq!((found, log.in_doubt()), (vec![1, 2, 3], cut > whole_two), "cut at {cut}");
            log.trust().unwrap();
            drop(log);
            assert!(!open(dir.path()).0.in_doubt(), "cut at {cut}");
        }
    }

    /// An operator who deleted the `doubt` file while the node ran: trusting the log is still fine.
    #[test]
    fn a_doubt_file_already_gone_is_trusted_all_the_same() {
        let records = test_records(1, 2);
        let dir = tempfile::tempdir().unwrap();
        fs::write(segment_path(dir.path(), 1), &records[..records.len() - 1]).unwrap();
        let (mut log, _) = open(dir.path());
        assert!(log.in_doubt());
        fs::remove_file(dir.path().join("doubt")).unwrap();
        log.trust().unwrap();
        assert!(!log.in_doubt());
    }

    /// A power cut mid-batch that kept a later page and lost an earlier: a damaged record with
    /// whole ones after it. The log is truncated at the damage, in doubt, and goes on from there.
    #[test]
    fn damage_with_records_after_it_is_truncated() {
        let dir = tempfile::tempdir().unwrap();
        let mut records = test_records(1, 3);
        records[RECORD_HEADER + 2] ^= 1;
        let len = records.len();
        fs::write(segment_path(dir.path(), 1), records).unwrap();
        let (mut log, found) = open(dir.path());
        assert_eq!((found, log.in_doubt()), (vec![], true));
        let said = format!("kept no entries, dropped {len} bytes from byte 0 of segment 1, with whole entries up to 3");
        assert_eq!(doubt(dir.path()).unwrap(), Some(said));
        log.append(&test_records(1, 1)).unwrap();
        drop(log);
        assert_eq!(open(dir.path()).1, [1], "the damage and what followed it gone");
    }

    /// What's read back for a follower is checked: damage is an error, not served.
    #[test]
    fn a_damaged_record_is_not_read_back() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _) = open(dir.path());
        log.append(&test_records(1, 3)).unwrap();
        log.sync().unwrap();
        assert_eq!(indices(&log.read(1, usize::MAX).unwrap()), [1, 2, 3]);
        let path = segment_path(dir.path(), 1);
        let mut bytes = fs::read(&path).unwrap();
        let second = codec::records(&bytes).next().map(|r| RECORD_HEADER + r.unwrap().payload.len()).unwrap();
        bytes[second + RECORD_HEADER] ^= 1;
        fs::write(&path, bytes).unwrap();
        assert_eq!(log.read(1, usize::MAX).unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    /// A damaged length is an error, not a read of that many bytes.
    #[test]
    fn a_damaged_length_is_not_read() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _) = open(dir.path());
        log.append(&test_records(1, 2)).unwrap();
        let path = segment_path(dir.path(), 1);
        let mut bytes = fs::read(&path).unwrap();
        bytes[..4].copy_from_slice(&u32::MAX.to_le_bytes());
        fs::write(&path, bytes).unwrap();
        assert_eq!(log.read(1, usize::MAX).unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    /// A damaged length that skips the rest of the file is an error, not an empty read: the
    /// records after it are there, damaged, not missing.
    #[test]
    fn a_damaged_length_skipped_over_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _) = open(dir.path());
        log.append(&test_records(1, 3)).unwrap();
        let path = segment_path(dir.path(), 1);
        let mut bytes = fs::read(&path).unwrap();
        let to_end = u32::try_from(bytes.len() - 4).unwrap();
        bytes[..4].copy_from_slice(&to_end.to_le_bytes());
        fs::write(&path, bytes).unwrap();
        assert_eq!(log.read(3, usize::MAX).unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    /// Truncating reads the records it keeps: damage there is an error, not a panic.
    #[test]
    fn truncating_past_damage_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _) = open(dir.path());
        log.append(&test_records(1, 3)).unwrap();
        let path = segment_path(dir.path(), 1);
        let mut bytes = fs::read(&path).unwrap();
        bytes[RECORD_HEADER] ^= 1;
        fs::write(&path, bytes).unwrap();
        assert_eq!(log.truncate_from(3).unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    /// The last whole record is found among many after damage, and not one whose index can't be
    /// there, as a record in another's payload may have.
    #[test]
    fn the_last_whole_record_is_found_past_damage() {
        for n in 2..60 {
            let mut records = test_records(7, n);
            records[RECORD_HEADER] ^= 1;
            assert_eq!(last_whole(&records, 7), Some(6 + n), "{n} records");
            assert_eq!(last_whole(&records, 7 + n), None, "{n} records, all before");
        }
        assert_eq!(last_whole(&test_records(1_000, 1), 7), None, "too far on");
    }

    /// Only a file that isn't there is taken for none: one that can't be read is an error.
    #[test]
    fn a_doubt_or_lock_that_cant_be_read_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(doubt(dir.path()).unwrap(), None);
        assert!(survey(dir.path(), |_| {}).is_ok(), "a copy without its lock");
        for name in [DOUBT, "lock"] {
            std::os::unix::fs::symlink(name, dir.path().join(name)).unwrap();
        }
        assert!(doubt(dir.path()).is_err());
        assert!(survey(dir.path(), |_| {}).is_err());
    }

    /// Damage before the last segment, or a gap between segments (unsynced, a segment's tail lost
    /// and the next kept): truncated there, the later segments gone, in doubt.
    #[test]
    fn damage_or_a_gap_before_the_last_segment_drops_the_rest() {
        let damaged = || {
            let mut first = test_records(1, 2);
            let second = codec::records(&first).next().unwrap().unwrap().payload.len() + RECORD_HEADER;
            first[second + 10] ^= 1;
            first
        };
        let lost_tail = || {
            let first = test_records(1, 2);
            first[..codec::records(&first).next().unwrap().unwrap().payload.len() + RECORD_HEADER].to_vec()
        };
        for first in [damaged(), lost_tail()] {
            let dir = tempfile::tempdir().unwrap();
            fs::write(segment_path(dir.path(), 1), first).unwrap();
            fs::write(segment_path(dir.path(), 3), test_records(3, 1)).unwrap();
            fs::write(segment_path(dir.path(), 4), test_records(4, 1)).unwrap();
            // Surveyed first: the same, with nothing changed.
            let mut surveyed = Vec::new();
            let (next, cut) = survey(dir.path(), |r| surveyed.push(r.index)).unwrap();
            let cut = cut.unwrap();
            assert_eq!((surveyed, next, cut.kept), (vec![1], 2, Some((1, 1))));
            assert_eq!((cut.later_segments, cut.whole_to, cut.unfinished), (2, Some(4), false));
            let sizes = [1, 3, 4].map(|first| fs::metadata(segment_path(dir.path(), first)).unwrap().len());
            assert_eq!(cut.bytes, sizes.iter().sum::<u64>() - cut.offset);
            let said = cut.to_string();
            assert!(
                said.ends_with("of segment 1 on, 2 later segments among them, with whole entries up to 4"),
                "{said}"
            );
            assert_eq!(list_segments(dir.path()).unwrap(), [1, 3, 4], "a survey removes nothing");
            assert_eq!(doubt(dir.path()).unwrap(), None, "nor doubts");
            let (log, found) = open(dir.path());
            assert_eq!((found, log.in_doubt(), log.next_index()), (vec![1], true, 2));
            assert_eq!(doubt(dir.path()).unwrap(), Some(cut.to_string()));
            assert_eq!(survey(dir.path(), |_| {}).unwrap_err().kind(), io::ErrorKind::WouldBlock, "in use");
            assert_eq!(list_segments(dir.path()).unwrap(), [1], "the later segments gone");
        }
    }

    #[test]
    fn truncating_across_segments_and_compacting() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _) = open(dir.path());
        log.append(&test_records(1, 2)).unwrap();
        // Force segments at 3 and 5.
        log.roll(3).unwrap();
        log.append(&test_records(3, 2)).unwrap();
        log.roll(5).unwrap();
        log.append(&test_records(5, 2)).unwrap();
        assert_eq!(log.segments, [1, 3, 5]);

        log.truncate_from(4).unwrap();
        assert_eq!((log.segments.clone(), log.next_index()), (vec![1, 3], 4));
        log.append(&test_records(4, 1)).unwrap();
        assert_eq!(log.compact_to(2).unwrap(), 3);
        log.sync().unwrap();
        // Reads stop at a segment's end, and at `max_bytes` after the first record.
        assert_eq!(indices(&log.read(3, usize::MAX).unwrap()), [3, 4]);
        assert_eq!(indices(&log.read(3, 0).unwrap()), [3]);
        assert_eq!(indices(&log.read(4, 0).unwrap()), [4], "on from where the last stopped");
        assert_eq!(log.read(4, 0).unwrap(), test_records(4, 1));
        drop(log);
        let (log, found) = open(dir.path());
        assert_eq!((found, log.next_index()), (vec![3, 4], 5));
    }

    /// A capture takes the segments holding its range: the closed ones linked, so they're the
    /// same files, the last copied, so the log appending to it later doesn't change it.
    #[test]
    fn a_capture_takes_the_segments_holding_its_range() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _) = open(dir.path());
        log.append(&test_records(1, 2)).unwrap();
        for first in [3, 5] {
            log.roll(first).unwrap();
            log.append(&test_records(first, 2)).unwrap();
        }
        assert_eq!(log.segments, [1, 3, 5]);
        let into = tempfile::tempdir().unwrap();
        log.capture(into.path(), 4, 5).unwrap();
        let taken = |name: u64| into.path().join(format!("{name:020}.log"));
        assert!(!taken(1).exists(), "before the range");
        assert_eq!(fs::metadata(taken(3)).unwrap().nlink(), 2, "closed: linked");
        assert_eq!(fs::metadata(taken(5)).unwrap().nlink(), 1, "appended to: copied");
        log.append(&test_records(7, 1)).unwrap();
        let (_, found) = open(into.path());
        assert_eq!(found, [3, 4, 5, 6], "as the log was");

        assert!(log.capture(into.path(), 4, 8).is_err(), "not yet held");
        log.compact_to(4).unwrap();
        assert!(log.capture(into.path(), 2, 5).is_err(), "no longer held");
        let one = tempfile::tempdir().unwrap();
        log.capture(one.path(), 6, 6).unwrap();
        assert_eq!(fs::read_dir(one.path()).unwrap().count(), 1, "one entry, its segment");
        let none = tempfile::tempdir().unwrap();
        log.capture(none.path(), 8, 7).unwrap();
        assert_eq!(fs::read_dir(none.path()).unwrap().count(), 0, "an empty range takes nothing");
    }

    /// A new leader truncating back into a closed segment a capture linked writes a new file, so
    /// the capture is as it was.
    #[test]
    fn a_truncation_into_a_captured_segment_leaves_the_capture() {
        let dir = tempfile::tempdir().unwrap();
        three_segments(dir.path());
        let (mut log, _) = open(dir.path());
        let into = tempfile::tempdir().unwrap();
        log.capture(into.path(), 3, 6).unwrap();
        let linked = into.path().join(format!("{:020}.log", 3));
        let before = fs::read(&linked).unwrap();
        log.truncate_from(4).unwrap();
        let mut replaced = Vec::new();
        Record { term: 2, index: 4, payload: b"new" }.encode_into(&mut replaced);
        log.append(&replaced).unwrap();
        log.sync().unwrap();
        assert_eq!(fs::read(&linked).unwrap(), before, "the capture's segment unchanged");
        drop(log);
        let mut found = Vec::new();
        Log::open(dir.path(), Fsync::EachBatch, |r| found.push((r.index, r.term))).unwrap();
        assert_eq!(found, [(1, 1), (2, 1), (3, 1), (4, 2)]);
    }

    /// A copy of the log in `dir`, as a crash now would leave it: the filler still there.
    fn crashed(dir: &Path) -> tempfile::TempDir {
        let copy = tempfile::tempdir().unwrap();
        for first in list_segments(dir).unwrap() {
            fs::copy(segment_path(dir, first), segment_path(copy.path(), first)).unwrap();
        }
        copy
    }

    /// Records are written over the filler ahead of them, the file growing only once it's used up;
    /// a crash then leaves filler, which isn't damage, and a log closed leaves none.
    #[test]
    fn records_are_written_over_filler_which_is_not_damage() {
        let dir = tempfile::tempdir().unwrap();
        let len = |dir: &Path| fs::metadata(segment_path(dir, 1)).unwrap().len();
        let (mut log, _) = open(dir.path());
        log.append(&test_records(1, 1)).unwrap();
        let filled = len(dir.path());
        assert_eq!(filled, log.file_len + crate::widen(FILL_BYTES));
        log.append(&test_records(2, 2)).unwrap();
        log.sync().unwrap();
        assert_eq!(len(dir.path()), filled, "written over");
        assert_eq!(indices(&log.read(1, usize::MAX).unwrap()), [1, 2, 3]);

        let crash = crashed(dir.path());
        let (mut reopened, found) = open(crash.path());
        assert_eq!((found, reopened.in_doubt()), (vec![1, 2, 3], false));
        reopened.append(&test_records(4, 1)).unwrap();
        drop(reopened);
        assert_eq!(open(crash.path()).1, [1, 2, 3, 4]);
        // Whatever the log is opened as.
        let unsynced = Log::open(crashed(dir.path()).path(), Fsync::Never, |_| {}).unwrap();
        assert!(!unsynced.in_doubt());

        let records = log.file_len;
        drop(log);
        assert_eq!(len(dir.path()), records, "closed: the filler cut off");
    }

    /// The filler used up, more is put ahead: the log over many times as much reads back whole.
    #[test]
    fn a_log_filled_ahead_many_times_reads_back_whole() {
        let dir = tempfile::tempdir().unwrap();
        let mut log = Log::open_simulated(dir.path(), 4 << 10, Vec::new(), |_| {}).unwrap();
        // Several to a segment.
        log.fill_bytes = 1 << 10;
        let mut fills = 0;
        for index in 1..=2_000 {
            let before = log.filled_to;
            log.append(&test_records(index, 1)).unwrap();
            fills += usize::from(log.filled_to != before);
            assert!(log.filled_to >= log.file_len);
        }
        assert!(fills > 2 * log.segments.len(), "{fills}");
        // Closed segments have no filler, for what reads them, or links them, to find.
        for &first in &log.segments[..log.segments.len() - 1] {
            assert!(codec::records(&fs::read(segment_path(dir.path(), first)).unwrap()).all(|r| r.is_ok()));
        }
        drop(log);
        let (log, found) = open(dir.path());
        assert_eq!((found, log.in_doubt()), ((1..=2_000).collect(), false));
    }

    /// Batches past a share of the filler aren't written twice: none is put ahead of them. Nor is
    /// any in a log that isn't synced.
    #[test]
    fn big_writes_and_unsynced_logs_are_not_filled_ahead() {
        let mut big = Vec::new();
        let mut count = 0;
        while big.len() <= FILL_BYTES / FILL_SHARE {
            count += 1;
            Record { term: 1, index: count, payload: &[7; 1000] }.encode_into(&mut big);
        }
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _) = open(dir.path());
        log.append(&big).unwrap();
        assert_eq!(log.filled_to, log.file_len);
        log.append(&test_records(count + 1, 1)).unwrap();
        assert_eq!(log.filled_to, log.file_len + crate::widen(FILL_BYTES), "a small one is");

        let dir = tempfile::tempdir().unwrap();
        let mut log = Log::open(dir.path(), Fsync::Never, |_| {}).unwrap();
        log.append(&test_records(1, 1)).unwrap();
        assert_eq!(fs::metadata(segment_path(dir.path(), 1)).unwrap().len(), log.file_len);
    }

    /// The segment with `whole` records and `tail` after them, opened: whether it's in doubt,
    /// having found those records alone.
    fn doubts(whole: &[u8], tail: &[u8]) -> bool {
        let dir = tempfile::tempdir().unwrap();
        fs::write(segment_path(dir.path(), 1), [whole, tail].concat()).unwrap();
        let (log, found) = open(dir.path());
        assert_eq!(found, indices(whole));
        assert_eq!(fs::metadata(segment_path(dir.path(), 1)).unwrap().len(), crate::widen(whole.len()));
        log.in_doubt()
    }

    /// After the records, filler is no damage, however little of it, nor with rot further on. Zeros
    /// are, which a lost write may read as.
    #[test]
    fn filler_after_the_records_is_not_damage_and_zeros_are() {
        let whole = test_records(1, 2);
        for len in [1, 3, 4, 100, 2 * SECTOR_BYTES] {
            assert!(!doubts(&whole, filler(whole.len(), len)), "{len} of filler");
            assert!(doubts(&whole, &vec![0; len]), "{len} zeros");
        }
        for (at, doubt) in [(0, true), (7, true), (8, false), (99, false)] {
            let mut tail = filler(whole.len(), 100).to_vec();
            tail[at] ^= 1;
            assert_eq!(doubts(&whole, &tail), doubt, "at {at}");
        }
    }

    /// Logs have it in them, so its bytes never change.
    #[test]
    fn filler_is_what_it_always_was() {
        assert_eq!(codec::checksum(filler(0, SECTOR_BYTES)), 0x3ee9_7cf8);
        assert_eq!(filler(3 * SECTOR_BYTES + 5, 20), &filler(0, 25)[5..], "the same in each sector");
        let long = filler(7, MAX_FILLER_BYTES).iter().chain(filler(7, SECTOR_BYTES)).copied().collect::<Vec<_>>();
        assert!(is_filler(7, &long), "longer than is given at once");
        assert!(!is_filler(8, &long));
    }

    /// Records a failed sync left in the page cache alone are written again as the log opens. Here
    /// the OS lets go of them once they're read, and the file reads as the disk has it: without the
    /// last. What's before the last segment was synced, and is left alone.
    #[test]
    fn opening_writes_the_last_segment_it_read_again() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _) = open(dir.path());
        log.append(&test_records(1, 2)).unwrap();
        log.roll(3).unwrap();
        log.append(&test_records(3, 3)).unwrap();
        log.sync().unwrap();
        drop(log);
        let [closed, last] = [1, 3].map(|first| segment_path(dir.path(), first));
        let whole = fs::read(&last).unwrap();
        assert_eq!(whole, test_records(3, 3));
        let long_ago = std::time::SystemTime::UNIX_EPOCH;
        File::options().write(true).open(&closed).unwrap().set_modified(long_ago).unwrap();

        let mut found = Vec::new();
        let log = Log::open(dir.path(), Fsync::EachBatch, |r| {
            found.push(r.index);
            if r.index == 5 {
                let mut on_disk = test_records(3, 2);
                on_disk.extend_from_slice(filler(on_disk.len(), whole.len() - on_disk.len()));
                fs::write(&last, on_disk).unwrap();
            }
        })
        .unwrap();
        assert_eq!((&found[..], log.next_index()), (&[1, 2, 3, 4, 5][..], 6));
        assert_eq!(fs::read(&last).unwrap(), whole, "written again");
        assert_eq!(fs::metadata(&closed).unwrap().modified().unwrap(), long_ago, "not written");
        drop(log);
        assert_eq!(open(dir.path()).1, [1, 2, 3, 4, 5]);
    }

    /// What a write that failed partway left is cut off, with filler after it or none: opened
    /// again, the log has its records, and no doubt. Left there, with none, it's doubted.
    #[test]
    fn a_failed_writes_bytes_are_cut_off() {
        for (fsync, cut) in [(Fsync::EachBatch, true), (Fsync::Never, true), (Fsync::Never, false)] {
            let dir = tempfile::tempdir().unwrap();
            let mut log = Log::open(dir.path(), fsync, |_| {}).unwrap();
            log.append(&test_records(1, 2)).unwrap();
            log.sync().unwrap();
            log.file.write_all(&test_records(3, 1)[..RECORD_HEADER + 1]).unwrap();
            if cut {
                log.cut_back().unwrap();
            }
            drop(log);
            let (log, found) = open(dir.path());
            assert_eq!((found, log.in_doubt()), (vec![1, 2], !cut), "{fsync:?}");
        }
    }

    /// Less filler than tells it from a record's own bytes leaves doubt: the end of a record, in a
    /// sector never written.
    #[test]
    fn too_little_filler_to_tell_is_doubted() {
        for left in 1..20 {
            let record = sized(&[SECTOR_BYTES - RECORD_HEADER + left]);
            let segment = [&record[..SECTOR_BYTES], filler(0, 2 * SECTOR_BYTES)].concat();
            assert_eq!(unfinished(&segment, 0), left >= MIN_FILLER_BYTES, "{left} bytes of it");
        }
    }

    /// Rot in both a record's length, now reaching into the filler, and its payload, so that no end
    /// agrees with its checksum: doubted still, as filler follows it short of a sector's end.
    #[test]
    fn a_record_rotten_twice_is_doubted() {
        for size in [100, 700, 1100] {
            let mut segment = sized(&[size]);
            let end = segment.len();
            segment.extend_from_slice(filler(end, 8 * SECTOR_BYTES));
            segment[..4].copy_from_slice(&3000_u32.to_le_bytes());
            segment[RECORD_HEADER + 3] ^= 1;
            assert!(!unfinished(&segment, 0), "{size}");
        }
    }

    /// No record starts with filler, wherever it starts.
    #[test]
    fn filler_starts_no_record() {
        for at in 0..SECTOR_BYTES {
            assert!(!matches!(Record::decode(filler(at, MAX_RECORD_BYTES)), Ok(Some(_))), "at {at}");
        }
    }

    /// Records of these payloads' sizes, from 1.
    fn sized(sizes: &[usize]) -> Vec<u8> {
        let mut out = Vec::new();
        for (index, &size) in (1..).zip(sizes) {
            let payload: Vec<u8> = (0..size).map(|i| u8::try_from((i * 7 + size) % 251).unwrap()).collect();
            Record { term: 3, index, payload: &payload }.encode_into(&mut out);
        }
        out
    }

    /// Logs of small records and big, ending in a sector and at its end: as written, then filler.
    fn filled_logs() -> Vec<(Vec<u8>, usize)> {
        let to_sector_end = 3 * SECTOR_BYTES - 2 * RECORD_HEADER - 700;
        [&[64; 9][..], &[700, 20, 1500], &[3000], &[10, 600, 0, 0, 40], &[700, to_sector_end]]
            .into_iter()
            .map(|sizes| {
                let mut bytes = sized(sizes);
                let end = bytes.len();
                bytes.extend_from_slice(filler(end, 8 * SECTOR_BYTES));
                (bytes, end)
            })
            .collect()
    }

    /// Whether opening `segment` would lose a record of the `end` bytes synced of it, and with no
    /// doubt: never to be.
    fn loses_quietly(segment: &[u8], end: usize) -> bool {
        let valid = scan(segment, &mut 1);
        valid < end && (is_filler(valid, &segment[valid..]) || unfinished(segment, valid))
    }

    /// Rot in a synced log is always doubted: any bit of it flipped, a length's above all, which
    /// may then reach into the filler; or any sector zeroed, or with another's bytes, or noise.
    #[test]
    fn rot_is_never_taken_for_a_write_cut_off() {
        for (written, end) in filled_logs() {
            for bit in 0..end * 8 {
                let mut segment = written.clone();
                segment[bit / 8] ^= 1 << (bit % 8);
                assert!(!loses_quietly(&segment, end), "bit {bit} of {end} bytes");
            }
            for sector in (0..end).step_by(SECTOR_BYTES) {
                let noise: Vec<u8> = (0..SECTOR_BYTES).map(|i| u8::try_from((i * i + sector) % 253).unwrap()).collect();
                for bad in [&[0; SECTOR_BYTES][..], &noise, &written[..SECTOR_BYTES]] {
                    let mut segment = written.clone();
                    segment[sector..sector + SECTOR_BYTES].copy_from_slice(bad);
                    assert!(!loses_quietly(&segment, end), "the sector at {sector} of {end} bytes");
                }
            }
        }
    }

    /// Every way a write over filler can be cut off, each of its sectors written or not: what was
    /// synced before it is kept, and the log isn't doubted, but where what's left of a record in its
    /// last sector is too little to tell.
    #[test]
    fn a_write_cut_off_over_filler_is_not_doubted() {
        let (mut quiet, mut doubted) = (0, 0);
        for (written, end) in filled_logs() {
            for synced in codec::records(&written[..end]).scan(0, |at, r| {
                let start = *at;
                *at += RECORD_HEADER + r.unwrap().payload.len();
                Some(start)
            }) {
                let first = synced / SECTOR_BYTES;
                let sectors = end.div_ceil(SECTOR_BYTES) - first;
                for made in 0..1_usize << sectors {
                    let mut segment = written.clone();
                    segment[synced..].copy_from_slice(filler(synced, written.len() - synced));
                    for i in (0..sectors).filter(|i| made >> i & 1 == 1) {
                        let at = (first + i) * SECTOR_BYTES;
                        segment[at..at + SECTOR_BYTES].copy_from_slice(&written[at..at + SECTOR_BYTES]);
                    }
                    let valid = scan(&segment, &mut 1);
                    assert!(valid >= synced, "what was synced is kept");
                    if is_filler(valid, &segment[valid..]) || unfinished(&segment, valid) {
                        quiet += 1;
                    } else {
                        doubted += 1;
                    }
                }
            }
        }
        assert!(quiet > 20 * doubted, "{quiet} not doubted, {doubted} doubted");
    }

    /// A message of filler doesn't make rot elsewhere in its record look like a write cut off,
    /// unless it's this version's filler, in its place: one of another place is just bytes.
    #[test]
    fn a_message_like_filler_is_doubted_when_it_rots() {
        for shift in 1..SECTOR_BYTES {
            let mut segment = Vec::new();
            Record { term: 1, index: 1, payload: filler(RECORD_HEADER + shift, 1500) }.encode_into(&mut segment);
            let end = segment.len();
            segment.extend_from_slice(filler(end, SECTOR_BYTES));
            segment[RECORD_HEADER - 1] ^= 1;
            assert!(!loses_quietly(&segment, end), "shifted {shift}");
        }
    }

    /// A segment closed was synced: a write cut off in one can't be, and is damage.
    #[test]
    fn a_write_cut_off_before_the_last_segment_is_damage() {
        let dir = tempfile::tempdir().unwrap();
        let cut = [&sized(&[2000])[..SECTOR_BYTES], filler(0, 4 * SECTOR_BYTES)].concat();
        fs::write(segment_path(dir.path(), 1), &cut).unwrap();
        assert!(!open(dir.path()).0.in_doubt(), "the last");
        fs::write(segment_path(dir.path(), 1), &cut).unwrap();
        fs::write(segment_path(dir.path(), 2), test_records(2, 1)).unwrap();
        let (log, found) = open(dir.path());
        assert_eq!((found, log.in_doubt()), (vec![], true));
    }

    /// A log cut back, or started again, has no filler of what it was: a crash finds its records.
    #[test]
    fn a_log_truncated_or_reset_is_filled_afresh() {
        let dir = tempfile::tempdir().unwrap();
        let (mut log, _) = open(dir.path());
        log.append(&test_records(1, 5)).unwrap();
        log.truncate_from(3).unwrap();
        assert_eq!(fs::metadata(segment_path(dir.path(), 1)).unwrap().len(), log.file_len);
        log.append(&test_records(3, 1)).unwrap();
        assert!(log.filled_to > log.file_len);
        let (after, found) = open(crashed(dir.path()).path());
        assert_eq!((found, after.in_doubt()), (vec![1, 2, 3], false));
        log.reset(10).unwrap();
        log.append(&test_records(10, 1)).unwrap();
        assert!(log.filled_to > log.file_len);
        let (after, found) = open(crashed(dir.path()).path());
        assert_eq!((found, after.in_doubt()), (vec![10], false));
    }

    /// A capture's copy of the segment being appended to has its records alone.
    #[test]
    fn a_capture_has_no_filler() {
        let (dir, into) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (mut log, _) = open(dir.path());
        log.append(&test_records(1, 3)).unwrap();
        log.capture(into.path(), 1, 3).unwrap();
        assert_eq!(fs::read(segment_path(into.path(), 1)).unwrap(), test_records(1, 3));
    }
}
