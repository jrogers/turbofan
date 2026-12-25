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
//! written before anything is truncated. However much was dropped, the doubt keeps elections
//! safe, and the node catches up from the others rather than refusing to start.
//!
//! A synced log is written over filler, [`FILL`], put ahead of it a stretch at a time: a sync of
//! bytes a file already has waits for them alone, where one of a file that grew waits for the
//! filesystem's journal too (on ext4, on NVMe, 17 µs and 49). What's left of it is cut off as a
//! segment is closed, and as the log is; after a crash, filler to a segment's end is where its
//! records end, not damage. It isn't zeros, which are what a disk that lost a write may read as:
//! those are damage still.
//!
//! [`Log::read`] reads records back, for a follower that's behind what the node keeps in memory,
//! and checks them: damage is an error there too, never served.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc;

use crate::codec::{CodecError, MAX_RECORD_BYTES, Record};
use crate::drive_flush::DriveFlush;
use crate::raft::Entries;

/// A segment is closed and a new one started once it holds this much.
pub const MAX_SEGMENT_BYTES: u64 = 64 << 20;

/// With [`Fsync::Never`], each time this much is written, the segment's data is synced on a thread
/// of its own that nothing waits for. Else the OS lets unwritten data pile up, then makes every
/// write wait while it writes it out: for seconds on a slow disk, on every node that shares it.
const FLUSH_BEHIND_BYTES: u64 = 4 << 20;

/// The byte a segment is filled with past its records: as a record's length, over
/// [`MAX_RECORD_BYTES`], so never the start of one.
pub const FILL: u8 = 0xa5;
// Its top byte alone makes it 16 MiB or more.
const _: () = assert!(FILL > 0 && MAX_RECORD_BYTES < 1 << 24);

/// How much filler is put ahead of the records at a time. The write that does it waits for the
/// journal and for this much more, about 0.1 ms on NVMe: one in 2,000 of a message each.
const FILL_BYTES: usize = 256 << 10;

/// A write of more than this share of [`FILL_BYTES`] puts none ahead: under load, records are
/// written in batches that make little of the journal's wait, and would each be written twice.
const FILL_SHARE: usize = 16;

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

/// An open log directory, locked against a second process.
#[derive(Debug)]
pub struct Log {
    dir: PathBuf,
    /// First index of each segment, oldest first; the last is being appended to.
    segments: Vec<u64>,
    file: File,
    /// Where the segment's records end, and the next is written.
    file_len: u64,
    /// Where the segment's file ends: past `file_len`, it's [`FILL`].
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
        let mut log = Self::open_with(dir, MAX_SEGMENT_BYTES, fsync == Fsync::EachBatch, each)?;
        if fsync == Fsync::Never {
            log.flush_behind = Some(flusher()?);
        }
        Ok(log)
    }

    /// [`Log::open`], for a simulation, whose crashes are modelled: segments close once they
    /// hold `segment_bytes`, small so that many roll and compact, and nothing is synced, but the
    /// changes to the directory since it would have been are kept: [`Log::unsynced`].
    ///
    /// # Errors
    ///
    /// As [`Log::open`].
    pub fn open_simulated(dir: &Path, segment_bytes: u64, each: impl FnMut(Record<'_>)) -> io::Result<Self> {
        let mut log = Self::open_with(dir, segment_bytes, false, each)?;
        log.changes = Some(Vec::new());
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

    fn open_with(dir: &Path, segment_bytes: u64, sync: bool, mut each: impl FnMut(Record<'_>)) -> io::Result<Self> {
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
        let mut bytes = Vec::new();
        let mut next_index = segments[0];
        let (mut file_len, mut damaged, mut kept) = (0, false, segments.len());
        for (i, &first) in segments.iter().enumerate() {
            // A gap: the segment before lost its tail, and this one and the rest go.
            if first != next_index {
                (damaged, kept) = (true, i);
                break;
            }
            bytes.clear();
            File::open(segment_path(dir, first))?.read_to_end(&mut bytes)?;
            let valid = scan(&bytes, &mut next_index);
            for record in crate::codec::records(&bytes[..valid]) {
                each(record.expect("scanned"));
            }
            file_len = crate::widen(valid);
            if bytes[valid..].iter().any(|&byte| byte != FILL) {
                (damaged, kept) = (true, i + 1);
                break;
            }
        }
        let doubt = dir.join("doubt").exists() || damaged;
        if damaged {
            cut_segments(dir, &mut segments, kept, sync)?;
        }
        let file = OpenOptions::new().write(true).open(segment_path(dir, segments[kept - 1]))?;
        // Drops the damage and what follows it, or the filler a crash left.
        file.set_len(file_len)?;
        if sync {
            file.sync_all()?;
        }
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
            data_dirty: false,
            dir_dirty: false,
            changes: None,
            cursor: None,
            flush_behind: None,
            unflushed: 0,
            lock,
        };
        log.file.seek(SeekFrom::End(0))?;
        Ok(log)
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
            match self.remove(&self.dir.join("doubt")) {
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
        let reset = snapshot
            .filter(|&(index, term)| self.next_index <= index || entries.term_at(index).is_some_and(|t| t != term))
            .map(|(index, _)| index);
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
        self.file.write_all(bytes)?;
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

    /// Puts filler ahead of the records, which then end the file. The next sync has it too.
    fn fill(&mut self) -> io::Result<()> {
        static FILLER: [u8; FILL_BYTES] = [FILL; FILL_BYTES];
        assert_eq!(self.filled_to, self.file_len, "no filler left");
        self.file.write_all(&FILLER[..self.fill_bytes])?;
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

/// Doubts the log in `dir`, durably, then removes its `segments` from the `kept`th on: newest
/// first, so a crash partway leaves a prefix of the log, which opens the same.
fn cut_segments(dir: &Path, segments: &mut Vec<u64>, kept: usize, sync: bool) -> io::Result<()> {
    if !dir.join("doubt").exists() {
        File::create(dir.join("doubt"))?;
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
    use crate::codec::{self, RECORD_HEADER};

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
        fs::write(segment_path(dir.path(), 1), records).unwrap();
        let (mut log, found) = open(dir.path());
        assert_eq!((found, log.in_doubt()), (vec![], true));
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
            let (log, found) = open(dir.path());
            assert_eq!((found, log.in_doubt(), log.next_index()), (vec![1], true, 2));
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
        let mut log = Log::open_simulated(dir.path(), 4 << 10, |_| {}).unwrap();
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

    /// Power lost writing over the filler: any part of a record there is damage, as is anything
    /// after the records but filler, zeros above all, which a lost write may read as.
    #[test]
    fn anything_but_filler_after_the_records_is_damage() {
        let (whole, torn) = (test_records(1, 2), test_records(3, 1));
        let opened = |tail: &[u8]| {
            let dir = tempfile::tempdir().unwrap();
            fs::write(segment_path(dir.path(), 1), [&whole, tail].concat()).unwrap();
            let (log, found) = open(dir.path());
            assert_eq!(fs::metadata(segment_path(dir.path(), 1)).unwrap().len(), crate::widen(whole.len()));
            (found, log.in_doubt())
        };
        for cut in 1..torn.len() {
            let tail = [&torn[..cut], &[FILL; 100]].concat();
            assert_eq!(opened(&tail), (vec![1, 2], true), "cut at {cut}");
        }
        for (tail, doubt) in [([FILL; 100], false), ([0; 100], true)] {
            assert_eq!(opened(&tail), (vec![1, 2], doubt));
        }
        for at in [0, 50, 99] {
            let mut tail = [FILL; 100];
            tail[at] = 0;
            assert_eq!(opened(&tail), (vec![1, 2], true), "at {at}");
        }
        for short in 1..4 {
            assert_eq!(opened(&vec![FILL; short]), (vec![1, 2], false), "less than a length");
        }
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
