//! A node's data directory, written as the driver writes one, then damaged: bytes flipped, zeroed or
//! copied from elsewhere, files cut short, grown or gone. Started on it, a node may refuse, with an
//! error, but mustn't panic, nor take for its own what it never wrote: every record, snapshot, term
//! and vote it goes on from is one it had. What it does go on from, it can write to, and finds
//! again. Undamaged, it finds all of it.

#![no_main]

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use turbofan::codec::{self, Record};
use turbofan::meta::Meta;
use turbofan::node::{self, Node};
use turbofan::raft::{Member, NodeId, Persist};
use turbofan::storage::{Opened, Simulated, Storage};
use turbofan::{Ctx, Service, SessionId, SnapshotWriter, snapshot};

#[derive(Debug, Arbitrary)]
enum Write {
    Append {
        count: u8,
        len: u8,
    },
    /// A newer term, and a vote in it.
    Term {
        vote: Option<u8>,
    },
    /// A snapshot of the log but its last entries, and the log compacted, some before it kept.
    Snapshot {
        after: u8,
        kept: u8,
    },
}

#[derive(Debug, Arbitrary)]
struct Damage {
    file: u8,
    at: u16,
    kind: Kind,
}

#[derive(Debug, Arbitrary)]
enum Kind {
    Flip {
        bits: u8,
    },
    Zero {
        len: u16,
    },
    /// Another place's bytes, or another file's: a write gone to the wrong place.
    Copy {
        file: u8,
        from: u16,
        len: u16,
    },
    Cut,
    Grow {
        bytes: [u8; 8],
        times: u8,
    },
    Remove,
}

/// What was written: the whole log's records, compacted or not, every term and vote, every snapshot.
#[derive(Debug, Default)]
struct Written {
    records: BTreeMap<u64, Vec<u8>>,
    metas: Vec<Meta>,
    snapshots: Vec<(u64, u64)>,
}

struct Nothing;

impl Service for Nothing {
    fn on_message(&mut self, _ctx: &mut Ctx, _session: SessionId, _payload: &[u8]) {}
    fn snapshot(&self) -> SnapshotWriter {
        Box::new(|_| Ok(()))
    }
    fn restore(&mut self, _from: &mut dyn Read) -> io::Result<()> {
        Ok(())
    }
}

fn open(dir: &Path) -> io::Result<(Opened, Vec<u8>)> {
    let mut simulated = Simulated {
        // Small, for many segments.
        segment_bytes: 256,
        log_changes: Vec::new(),
        meta_on_disk: [0; _],
        snapshot_unsynced: false,
        chunk_bytes: 4096,
    };
    let mut records = Vec::new();
    let opened = Storage::open_simulated(dir, 512, &mut simulated, |record| record.encode_into(&mut records))?;
    Ok((opened, records))
}

/// The snapshot's bytes, of `index`: no two alike.
fn state(index: u64) -> Vec<u8> {
    index.to_le_bytes().repeat(5)
}

fn write(dir: &Path, writes: &[Write]) -> Written {
    let ((mut storage, ..), _) = open(dir).expect("a new directory");
    let (mut written, mut meta) = (Written::default(), Meta { term: 1, vote: None });
    let members = || vec![Member::new(NodeId(1), "p1", "c1", "a1")];
    storage.apply(&Persist::Meta(meta)).unwrap();
    written.metas.push(meta);
    let mut term_at = BTreeMap::new();
    for write in writes {
        let next = storage.log.next_index();
        match *write {
            Write::Append { count, len } => {
                let mut records = Vec::new();
                for index in next..next + u64::from(count % 8) {
                    let payload = vec![index as u8; usize::from(len)];
                    let mut record = Vec::new();
                    Record { term: meta.term, index, payload: &payload }.encode_into(&mut record);
                    records.extend_from_slice(&record);
                    written.records.insert(index, record);
                    term_at.insert(index, meta.term);
                }
                storage.apply(&Persist::Append(records)).unwrap();
            }
            Write::Term { vote } => {
                meta = Meta { term: meta.term + 1, vote: vote.map(|v| NodeId(v.max(1))) };
                storage.apply(&Persist::Meta(meta)).unwrap();
                written.metas.push(meta);
            }
            Write::Snapshot { after, kept } => {
                let index = (next - 1).saturating_sub(u64::from(after % 16));
                if index <= written.snapshots.last().map_or(0, |&(last, _)| last) {
                    continue;
                }
                let writer: SnapshotWriter = Box::new(move |out| out.write_all(&state(index)));
                let term = term_at[&index];
                snapshot::save(&storage.snapshots, index, term, members(), writer, false).unwrap();
                written.snapshots.push((index, term));
                let log = index.saturating_sub(u64::from(kept % 16));
                storage.apply(&Persist::Compact { log, snapshot: index }).unwrap();
            }
        }
    }
    storage.log.sync().unwrap();
    written
}

/// The files that matter, in order.
fn files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = ["log", "snapshots"]
        .iter()
        .flat_map(|sub| fs::read_dir(dir.join(sub)).unwrap().map(|e| e.unwrap().path()))
        .filter(|p| !p.ends_with("lock"))
        .chain([dir.join("meta")].into_iter().filter(|p| p.exists()))
        .collect();
    files.sort();
    files
}

/// Does `damage`, and returns whether anything changed.
fn harm(dir: &Path, damage: &Damage) -> bool {
    let files = files(dir);
    if files.is_empty() {
        return false;
    }
    let path = &files[usize::from(damage.file) % files.len()];
    let was = fs::read(path).unwrap();
    let mut bytes = was.clone();
    let at = usize::from(damage.at) % (bytes.len() + 1);
    let end = |len: u16| (at + usize::from(len)).min(was.len());
    match &damage.kind {
        Kind::Remove => {
            fs::remove_file(path).unwrap();
            return true;
        }
        Kind::Flip { bits } => bytes[at..].iter_mut().take(1).for_each(|b| *b ^= bits),
        Kind::Zero { len } => bytes[at..end(*len)].fill(0),
        Kind::Copy { file, from, len } => {
            let other = fs::read(&files[usize::from(*file) % files.len()]).unwrap();
            let from = usize::from(*from) % (other.len() + 1);
            for (to, &byte) in bytes[at..end(*len)].iter_mut().zip(&other[from..]) {
                *to = byte;
            }
        }
        Kind::Cut => bytes.truncate(at),
        Kind::Grow { bytes: more, times } => bytes.extend(more.repeat(usize::from(*times))),
    }
    fs::write(path, &bytes).unwrap();
    bytes != was
}

fuzz_target!(|input: (Vec<Write>, Vec<Damage>)| {
    let (writes, damage) = input;
    let dir = std::env::temp_dir().join(format!("turbofan-fuzz-disk-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let written = write(&dir, &writes);
    let mut damaged = false;
    for d in &damage {
        damaged |= harm(&dir, d);
    }

    let ((mut storage, meta, snapshot, entries), records) = match open(&dir) {
        Ok(opened) => opened,
        Err(e) => {
            assert!(damaged, "refused, undamaged: {e}");
            return;
        }
    };
    for record in codec::records(&records) {
        let record = record.unwrap();
        let mut bytes = Vec::new();
        record.encode_into(&mut bytes);
        assert_eq!(written.records.get(&record.index), Some(&bytes), "a record never written");
    }
    // With nothing else left, it's a new node, to all appearances.
    let new = meta == Meta::default() && records.is_empty() && snapshot.is_none();
    assert!(new || written.metas.contains(&meta), "a term and vote never saved: {meta:?}, of {:?}", written.metas);
    let mut body = Vec::new();
    let snapshot = snapshot.map(|(snapshot, mut bytes)| {
        bytes.read_to_end(&mut body).unwrap();
        assert!(written.snapshots.contains(&(snapshot.index, snapshot.term)), "a snapshot never taken");
        assert_eq!(body, state(snapshot.index), "a snapshot's bytes");
        snapshot
    });
    if !damaged {
        assert_eq!(Some(&meta), written.metas.last());
        assert_eq!(snapshot.as_ref().map(|s| (s.index, s.term)), written.snapshots.last().copied());
        assert_eq!(storage.log.next_index(), written.records.keys().last().map_or(1, |last| last + 1));
        assert!(!storage.log.in_doubt());
    }

    // As the driver goes on.
    let config = node::Config::new(NodeId(1), vec![Member::new(NodeId(1), "p1", "c1", "a1")]);
    let mut node = Node::new(config, Nothing, meta, snapshot.clone(), entries, 0);
    if snapshot.is_some() {
        // Not a node's own snapshot, so refused or not.
        let _ = node.restore(&mut &body[..]);
    }

    // What it goes on from, it can add to, and finds again.
    let index = storage.log.next_index();
    let meta = Meta { term: meta.term + 1, vote: Some(NodeId(1)) };
    storage.apply(&Persist::Meta(meta)).unwrap();
    let mut record = Vec::new();
    Record { term: meta.term, index, payload: b"after" }.encode_into(&mut record);
    storage.apply(&Persist::Append(record.clone())).unwrap();
    storage.log.sync().unwrap();
    let doubted = storage.log.in_doubt();
    drop(storage);
    let ((storage, again, later, _), all) = open(&dir).expect("opened before");
    assert_eq!((again, later.map(|(s, _)| s)), (meta, snapshot), "opened again");
    assert!(all.ends_with(&record), "the record added");
    assert_eq!((storage.log.next_index(), storage.log.in_doubt()), (index + 1, doubted), "opened again");
});
