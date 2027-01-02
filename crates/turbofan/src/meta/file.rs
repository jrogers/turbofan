//! The file a [`Meta`] is kept in.

use std::fs::{File, OpenOptions};
use std::io::{self, Read as _};
use std::os::unix::fs::FileExt;
use std::path::Path;

use super::Meta;
use crate::codec::checksum;
use crate::raft::NodeId;

/// generation · term · vote · checksum.
const SLOT: usize = 32;

/// The file holding a [`Meta`].
#[derive(Debug)]
pub struct MetaFile {
    file: File,
    generation: u64,
    /// Simulated, what the disk has of the file, which saves would have synced: they aren't.
    on_disk: Option<OnDisk>,
}

/// A simulated [`MetaFile`]'s bytes on the disk, zeros before they're written: what a power loss
/// leaves of it.
pub type OnDisk = [u8; 2 * SLOT];

impl MetaFile {
    /// Opens or creates `path`, returning it and the meta it holds (the default for a new file),
    /// made durable if it wasn't.
    ///
    /// # Errors
    ///
    /// If the file can't be opened, read, written or synced.
    pub fn open(path: &Path) -> io::Result<(Self, Meta)> {
        Self::open_with(path, None)
    }

    /// [`MetaFile::open`], for a simulation, whose crashes are modelled: saves aren't synced, but
    /// what the disk would have of them is kept ([`MetaFile::on_disk`]), from `on_disk`.
    ///
    /// # Errors
    ///
    /// As [`MetaFile::open`].
    pub fn open_simulated(path: &Path, on_disk: OnDisk) -> io::Result<(Self, Meta)> {
        Self::open_with(path, Some(on_disk))
    }

    /// What the disk has of the file, simulated: else `None`.
    #[must_use]
    pub fn on_disk(&self) -> Option<OnDisk> {
        self.on_disk
    }

    fn open_with(path: &Path, on_disk: Option<OnDisk>) -> io::Result<(Self, Meta)> {
        let file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path)?;
        if on_disk.is_none() {
            // Else a new file's entry may be lost with power, and its synced vote with it.
            crate::log::sync_dir(path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new(".")))?;
        }
        let Some((generation, meta)) = latest(&file)? else {
            // A first save, torn, leaves the first slot unwritten. Else both are damaged, and with them
            // a vote this node may have given: it mustn't give another.
            let mut first = Vec::new();
            (&file).take(crate::widen(SLOT)).read_to_end(&mut first)?;
            if first.iter().any(|&byte| byte != 0) {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "meta: the term and vote are damaged"));
            }
            return Ok((Self { file, generation: 0, on_disk }, Meta::default()));
        };
        // Saved again where it is, as the same bytes, so that it's durable: a node killed between a
        // save's write and its sync, or whose sync failed, left it in the page cache alone. The
        // node would repeat its vote unsaved, then lose it with the power and vote for another.
        let mut file = Self { file, generation: generation - 1, on_disk };
        file.save(meta)?;
        Ok((file, meta))
    }

    /// The meta the file at `path` holds, if it has one whole, changing nothing.
    ///
    /// # Errors
    ///
    /// If the file can't be opened or read.
    pub fn read(path: &Path) -> io::Result<Option<Meta>> {
        Ok(latest(&File::open(path)?)?.map(|(_, meta)| meta))
    }

    /// Makes the next save fail: its write, or, with `sync`, its sync, as `Log::fail_syncs`.
    #[cfg(test)]
    pub(crate) fn fail_saves(&mut self, sync: bool) {
        self.file = OpenOptions::new().read(true).write(sync).open("/dev/null").unwrap();
    }

    /// Makes `meta` durable.
    ///
    /// # Errors
    ///
    /// If writing or syncing fails; the previous meta is then still on disk.
    pub fn save(&mut self, meta: Meta) -> io::Result<()> {
        let generation = self.generation + 1;
        let mut slot = [0; SLOT];
        slot[..8].copy_from_slice(&generation.to_le_bytes());
        slot[8..16].copy_from_slice(&meta.term.to_le_bytes());
        slot[16..24].copy_from_slice(&meta.vote.map_or(0, |v| u64::from(v.0) + 1).to_le_bytes());
        let sum = checksum(&slot[..24]);
        slot[24..].copy_from_slice(&sum.to_le_bytes());
        let at = if generation.is_multiple_of(2) { 0 } else { SLOT };
        self.file.write_all_at(&slot, crate::widen(at))?;
        match &mut self.on_disk {
            None => self.file.sync_data()?,
            // Only what's written: a sync wouldn't write what a failed one left.
            Some(on_disk) => on_disk[at..at + SLOT].copy_from_slice(&slot),
        }
        self.generation = generation;
        Ok(())
    }
}

/// The latest save in `file` that's whole, and its generation.
fn latest(file: &File) -> io::Result<Option<(u64, Meta)>> {
    let mut slots = [0; 2 * SLOT];
    let len = usize::try_from(file.metadata()?.len()).unwrap_or(usize::MAX).min(slots.len());
    file.read_exact_at(&mut slots[..len], 0)?;
    Ok([&slots[..SLOT], &slots[SLOT..]].into_iter().filter_map(parse).max_by_key(|&(generation, _)| generation))
}

fn parse(slot: &[u8]) -> Option<(u64, Meta)> {
    let word = |i: usize| u64::from_le_bytes(slot[i * 8..i * 8 + 8].try_into().expect("eight bytes"));
    if word(0) == 0 || checksum(&slot[..24]) != word(3) {
        return None;
    }
    let vote = match word(2) {
        0 => None,
        v => Some(NodeId(u8::try_from(v - 1).ok()?)),
    };
    Some((word(0), Meta { term: word(1), vote }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_latest_save_survives_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("meta");
        let (mut file, meta) = MetaFile::open(&path).unwrap();
        assert_eq!(meta, Meta::default());
        file.save(Meta { term: 3, vote: Some(NodeId(2)) }).unwrap();
        file.save(Meta { term: 4, vote: None }).unwrap();
        drop(file);
        assert_eq!(MetaFile::open(&path).unwrap().1, Meta { term: 4, vote: None });
    }

    /// What's opened is written again, in place: read from the page cache, it may never have
    /// reached the disk. The save before it stays.
    #[test]
    fn opening_saves_what_it_read_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("meta");
        let (mut file, _) = MetaFile::open(&path).unwrap();
        file.save(Meta { term: 3, vote: Some(NodeId(2)) }).unwrap();
        file.save(Meta { term: 4, vote: Some(NodeId(1)) }).unwrap();
        let long_ago = std::time::SystemTime::UNIX_EPOCH;
        file.file.set_modified(long_ago).unwrap();
        drop(file);
        let before = std::fs::read(&path).unwrap();
        let (_, meta) = MetaFile::open(&path).unwrap();
        assert_eq!(meta, Meta { term: 4, vote: Some(NodeId(1)) });
        assert_ne!(std::fs::metadata(&path).unwrap().modified().unwrap(), long_ago, "written");
        assert_eq!(std::fs::read(&path).unwrap(), before, "as it was");
    }

    /// A save torn at any byte leaves the previous meta.
    #[test]
    fn a_torn_save_leaves_the_previous_meta() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("meta");
        let (mut file, _) = MetaFile::open(&path).unwrap();
        file.save(Meta { term: 3, vote: Some(NodeId(2)) }).unwrap();
        file.save(Meta { term: 4, vote: Some(NodeId(1)) }).unwrap();
        let whole = std::fs::read(&path).unwrap();
        // Generation 2 went to slot 0. Tear it: any of its bytes left as zero.
        for byte in 0..SLOT {
            let mut torn = whole.clone();
            torn[byte] ^= 0xFF;
            std::fs::write(&path, &torn).unwrap();
            assert_eq!(MetaFile::open(&path).unwrap().1, Meta { term: 3, vote: Some(NodeId(2)) }, "byte {byte}");
        }
    }
}
