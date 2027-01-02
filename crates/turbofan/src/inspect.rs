//! What a stopped node has on disk, for an operator: which node has the log furthest when there's no
//! leader to ask, and what damage cost each (the guide's *No leader, with logs in doubt*).

use std::fmt::Write as _;
use std::io;
use std::path::Path;

use crate::log;
use crate::meta::MetaFile;
use crate::raft::Entries;
use crate::snapshot;

/// Describes the node's state in `data_dir`, a fact a line, changing nothing: what `serve` would
/// start from, and drop.
///
/// # Errors
///
/// If it isn't a data directory, a node is running on it, or it can't be read. A damaged snapshot
/// isn't an error but a line.
pub(crate) fn inspect(data_dir: &Path) -> io::Result<String> {
    let [log_dir, meta, snapshots] = ["log", "meta", "snapshots"].map(|name| data_dir.join(name));
    if !log_dir.exists() && !meta.exists() && !snapshots.exists() {
        let message = format!("{} isn't a node's data directory", data_dir.display());
        return Err(io::Error::new(io::ErrorKind::NotFound, message));
    }
    let mut out = String::new();
    let mut line = |text: String| writeln!(out, "{text}").expect("a String takes any text");

    // The log first: it's what says a node is running.
    let mut entries = Entries::default();
    let (mut first, mut last) = (None, None);
    let (next_index, cut) = if log_dir.exists() {
        log::survey(&log_dir, |record| {
            let at = (record.index, record.term);
            first = first.or(Some(at));
            last = Some(at);
            entries.recover(record, 0);
        })?
    } else {
        (1, None)
    };
    let doubt = log::doubt(&log_dir)?;

    let meta = if meta.exists() { MetaFile::read(&meta)? } else { None };
    let term = meta.map_or(0, |meta| meta.term);
    match meta {
        Some(meta) => {
            let vote = meta.vote.map_or("no vote".to_owned(), |id| format!("voted for node {id}"));
            line(format!("term {}, {vote}", meta.term));
        }
        None => line("term: none saved".to_owned()),
    }
    let snapshot = if snapshots.exists() { snapshot::load(&snapshots) } else { Ok(None) };
    let snapshot = match snapshot {
        Ok(Some((snapshot, _))) => {
            line(format!("snapshot: to entry {} of term {}", snapshot.index, snapshot.term));
            Some(snapshot)
        }
        Ok(None) => {
            line("snapshot: none".to_owned());
            None
        }
        Err(e) => {
            line(format!("snapshot: unusable, so the node won't start: {e}"));
            None
        }
    };
    match (first, last) {
        (Some((first, first_term)), Some((last, last_term))) => {
            line(format!("log: entry {first} of term {first_term} to entry {last} of term {last_term}"));
        }
        _ => line("log: no entries".to_owned()),
    }
    // Where Raft would start from: the snapshot, if the log gives way to it, or has nothing after it.
    let covering = snapshot.as_ref().filter(|s| log::superseded(next_index, &entries, (s.index, s.term)));
    let at = |s: &crate::raft::Snapshot| (s.index, s.term);
    match covering.map(at).or(last).or(snapshot.as_ref().map(at)) {
        Some((index, term)) => line(format!("last entry: {index} of term {term}")),
        None => line("last entry: none".to_owned()),
    }
    let logged = if covering.is_some() { None } else { entries.members() };
    for member in logged.or(snapshot.as_ref().map(|s| s.members.as_slice())).unwrap_or_default() {
        line(format!("member {} {}: {}", member.id, if member.learner { "learner" } else { "voter" }, member.peer));
    }
    // A log that gives way to the snapshot starts over from it.
    let from = if covering.is_some() { 0 } else { first.map_or(next_index, |(index, _)| index) };
    let newest = last.map_or(0, |(_, term)| term);
    if let Some(why) = crate::storage::missing(term, newest, snapshot.as_ref().map(at), from) {
        line(format!("missing some of what it had, so the node won't start: {why}"));
    }
    tell_damage(doubt.as_deref(), cut.as_ref(), line);
    Ok(out)
}

/// What was dropped from the log, and what would be.
fn tell_damage(doubt: Option<&str>, cut: Option<&log::Cut>, mut line: impl FnMut(String)) {
    match doubt {
        Some("") => line("in doubt: what was dropped wasn't recorded".to_owned()),
        Some(said) => said.lines().for_each(|cut| line(format!("in doubt: {cut}"))),
        None => line("not in doubt".to_owned()),
    }
    match cut {
        Some(cut) if cut.unfinished => line(format!("a write cut off, never acknowledged, to be dropped: {cut}")),
        Some(cut) => line(format!("damaged, and in doubt once started: {cut}")),
        None => {}
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::codec::Record;
    use crate::log::{Fsync, Log, test_records};
    use crate::meta::Meta;
    use crate::raft::{Member, NodeId};
    use crate::wire;

    /// A data directory with a term, a vote, and a log of `records`.
    fn node(records: &[u8]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let (mut meta, _) = MetaFile::open(&dir.path().join("meta")).unwrap();
        meta.save(Meta { term: 3, vote: Some(NodeId(2)) }).unwrap();
        fs::create_dir(dir.path().join("log")).unwrap();
        fs::write(dir.path().join("log/00000000000000000001.log"), records).unwrap();
        dir
    }

    fn save_snapshot(dir: &Path, index: u64) {
        let addr = |port: u16| format!("127.0.0.1:{port}");
        let member = Member { id: NodeId(1), peer: addr(1), client: addr(2), admin: addr(3), learner: false };
        fs::create_dir(dir.join("snapshots")).unwrap();
        snapshot::save(&dir.join("snapshots"), index, 2, vec![member], Box::new(|_| Ok(())), false).unwrap();
    }

    /// Damage is told before the node starts, with nothing changed, and after, when it's gone.
    #[test]
    fn damage_is_told_before_a_start_and_after() {
        let mut records = test_records(1, 4);
        let record = test_records(1, 1).len();
        records[2 * record + 30] ^= 1;
        let dir = node(&records);
        let cut = format!(
            "kept to entry 2 of term 1, dropped {} bytes from byte {} of segment 1, with whole entries up to 4",
            2 * record,
            2 * record
        );
        let same = "term 3, voted for node 2\nsnapshot: none\nlog: entry 1 of term 1 to entry 2 of term 1\n\
                    last entry: 2 of term 1\n";
        for _ in 0..2 {
            let told = inspect(dir.path()).unwrap();
            assert_eq!(told, format!("{same}not in doubt\ndamaged, and in doubt once started: {cut}\n"));
        }
        let log = Log::open(&dir.path().join("log"), Fsync::EachBatch, |_| {}).unwrap();
        assert_eq!(inspect(dir.path()).unwrap_err().kind(), io::ErrorKind::WouldBlock, "a node runs on it");
        drop(log);
        assert_eq!(inspect(dir.path()).unwrap(), format!("{same}in doubt: {cut}\n"));
        // As a version before the cut was recorded left it.
        fs::write(dir.path().join("log/doubt"), "").unwrap();
        assert_eq!(inspect(dir.path()).unwrap(), format!("{same}in doubt: what was dropped wasn't recorded\n"));
    }

    /// The last entry is the snapshot's if the log ends before it, or holds another term there,
    /// and the log's if it goes on past it.
    #[test]
    fn the_last_entry_is_the_snapshots_or_the_logs() {
        for (index, last) in [(9, "last entry: 9 of term 2"), (2, "last entry: 2 of term 2")] {
            let dir = node(&test_records(1, 4));
            save_snapshot(dir.path(), index);
            let told = inspect(dir.path()).unwrap();
            assert!(told.contains(last) && told.contains("member 1 voter: 127.0.0.1:1\n"), "{told}");
        }
        // Gone on from the snapshot, with nothing logged since.
        let dir = node(&[]);
        let segment = |first: u64| dir.path().join(format!("log/{first:020}.log"));
        fs::rename(segment(1), segment(3)).unwrap();
        save_snapshot(dir.path(), 2);
        let told = inspect(dir.path()).unwrap();
        assert!(told.contains("log: no entries\nlast entry: 2 of term 2\n"), "{told}");
        let dir = node(&test_records(3, 2));
        fs::rename(dir.path().join("log/00000000000000000001.log"), dir.path().join("log/00000000000000000003.log"))
            .unwrap();
        save_snapshot(dir.path(), 2);
        let told = inspect(dir.path()).unwrap();
        assert!(told.contains("snapshot: to entry 2 of term 2\n") && told.contains("last entry: 4 of term 1\n"));
    }

    /// A data directory with only some of its parts is told of: a log saved off a failing disk, say,
    /// or a restored node's snapshot, not yet served.
    #[test]
    fn a_data_directory_in_part_is_told() {
        let dir = node(&test_records(1, 4));
        fs::remove_file(dir.path().join("meta")).unwrap();
        let told = inspect(dir.path()).unwrap();
        assert!(told.contains("term: none saved\n") && told.contains("last entry: 4 of term 1\n"), "{told}");
        assert!(
            told.contains("won't start: meta: the term saved, 0, is before the log's or snapshot's, 1\n"),
            "{told}"
        );
        let dir = tempfile::tempdir().unwrap();
        save_snapshot(dir.path(), 2);
        let told = inspect(dir.path()).unwrap();
        assert!(told.contains("log: no entries\nlast entry: 2 of term 2\n"), "{told}");
    }

    /// The members are as the log last changed them, or the snapshot's if the log gives way to it.
    #[test]
    fn the_members_are_the_logs_latest() {
        let member = [wire::MembersMember { id: 4, learner: 1, peer: b"10.0.0.4:1", client: b"", admin: b"" }];
        let mut payload = Vec::new();
        wire::Members { timestamp: 0, member: &member }.encode_into(&mut payload).unwrap();
        let mut records = test_records(1, 2);
        Record { term: 2, index: 3, payload: &payload }.encode_into(&mut records);
        let dir = node(&records);
        save_snapshot(dir.path(), 1);
        // The log holds another term at the snapshot's index, so its members go with it.
        let told = inspect(dir.path()).unwrap();
        assert!(told.contains("member 1 voter: 127.0.0.1:1\n") && !told.contains("member 4"), "{told}");
        fs::remove_dir_all(dir.path().join("snapshots")).unwrap();
        let told = inspect(dir.path()).unwrap();
        assert!(told.contains("member 4 learner: 10.0.0.4:1\n") && !told.contains("member 1"), "{told}");
    }

    /// A write that power cut off is told from damage: it'll be dropped with no doubt.
    #[test]
    fn a_write_cut_off_is_not_told_as_damage() {
        let mut records = test_records(1, 2);
        records.extend_from_slice(log::filler(records.len(), 600));
        records.push(0);
        let told = inspect(node(&records).path()).unwrap();
        assert!(told.contains("not in doubt\na write cut off, never acknowledged"), "{told}");
        assert!(!told.contains("damaged"), "{told}");
    }

    /// A damaged snapshot is told, and the rest with it; a mistyped directory is an error, and isn't made.
    #[test]
    fn a_damaged_snapshot_is_told_and_no_data_is_an_error() {
        let dir = node(&test_records(1, 4));
        save_snapshot(dir.path(), 2);
        fs::write(dir.path().join("snapshots/00000000000000000002.snapshot"), "rot").unwrap();
        let told = inspect(dir.path()).unwrap();
        assert!(told.contains("snapshot: unusable") && told.contains("last entry: 4 of term 1\n"), "{told}");
        let missing = dir.path().join("missing");
        assert_eq!(inspect(&missing).unwrap_err().kind(), io::ErrorKind::NotFound);
        assert!(!missing.exists());
    }
}
