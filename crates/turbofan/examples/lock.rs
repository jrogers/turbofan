//! A lock service, as Chubby is: named locks held on a lease, each grant with a fencing token.
//!
//! A session asks for a lock for so long. It's granted at once if it's free, or when the sessions
//! queued ahead of it have had it. The holder keeps it by asking again before the lease runs out,
//! and loses it when the lease does, when it releases it, or when its session closes. Each grant
//! has a token higher than any before it, on any lock: a holder sends it with each write it makes
//! to whatever the lock guards, which refuses a token lower than one it has seen. That's what
//! keeps a holder that stalled past its lease (a pause, a slow network) from writing over the
//! next one's work: a lease alone can't, as the holder can't know its lease has run out.
//!
//! Its nodes run as any service's ([`turbofan::run`]). `client` sends each line typed into it, and
//! prints what comes back:
//!
//! ```sh
//! cargo run --example lock -- serve --id 1 --data /tmp/lock/1 \
//!     --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 \
//!     --clients 1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103 \
//!     --admin 1=127.0.0.1:7201,2=127.0.0.1:7202,3=127.0.0.1:7203
//! cargo run --example lock -- client --clients 127.0.0.1:7101,127.0.0.1:7102,127.0.0.1:7103
//! ```
//!
//! A request, a line of text, a name being up to 64 printable ASCII characters:
//!
//! - `acquire <name> <milliseconds>`: the lock, on a lease that long (at most ten minutes). Its
//!   holder asking again renews the lease, from now, with the same token.
//! - `release <name>`: the lock, or the session's place in its queue.
//! - `holder <name>`: who holds it, as a query, never logged.
//!
//! What comes back, each to the session it concerns:
//!
//! - `granted <name> <token>`: the session holds the lock.
//! - `queued <name>`: it's held: the session waits its turn, and is sent `granted` then.
//! - `expired <name> <token>`: the lease ran out, and the lock is the next session's.
//! - `released <name>`
//! - `rejected <why>`: `malformed`, `not-held`, or `full`.
//! - `held <name> <token> <session>` or `free <name>`: `holder`'s answer.

use std::collections::{BTreeMap, VecDeque};
use std::io::{self, Read};
use std::process::ExitCode;

use turbofan::{CloseReason, Ctx, Service, SessionId, SnapshotWriter};

/// This cluster's `Hello.service_id`.
const SERVICE_ID: u32 = 12;
/// Cluster time is in nanoseconds.
const MILLISECOND: u64 = 1_000_000;
/// The longest name: a path, say, kept short.
const MAX_NAME_BYTES: usize = 64;
/// The longest lease: a holder that's gone holds up the sessions waiting for at most this long.
const MAX_LEASE_MS: u64 = 600_000;
/// The most locks held at once, each with a timer.
const MAX_LOCKS: usize = 10_000;
/// The most sessions waiting, across every lock.
const MAX_WAITERS: usize = 10_000;

#[derive(Debug, Default, PartialEq, Eq)]
struct Locks {
    /// Every lock held. A free lock has no entry, and one that's held may have a queue.
    locks: BTreeMap<String, Lock>,
    /// The lock each lease's token is for: a lease's timer has its token as its ID.
    leases: BTreeMap<u64, String>,
    /// The sessions waiting, in every queue.
    waiters: usize,
    /// The last token granted.
    token: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Lock {
    holder: SessionId,
    token: u64,
    /// When the lease runs out, in cluster time.
    expires: u64,
    queue: VecDeque<Waiter>,
}

/// A session waiting for a lock, and the lease it asked for, in nanoseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Waiter {
    session: SessionId,
    lease: u64,
}

enum Request<'a> {
    Acquire { name: &'a str, lease: u64 },
    Release { name: &'a str },
}

impl Service for Locks {
    fn on_message(&mut self, ctx: &mut Ctx, session: SessionId, payload: &[u8]) {
        match parse(payload) {
            None => reply(ctx, session, "rejected malformed"),
            Some(Request::Acquire { name, lease }) => self.acquire(ctx, Waiter { session, lease }, name),
            Some(Request::Release { name }) => self.release(ctx, session, name),
        }
    }

    fn on_timer(&mut self, ctx: &mut Ctx, token: u64) {
        // A lease's timer is cancelled when it ends otherwise, and replaced when it's renewed.
        let name = self.leases[&token].clone();
        reply(ctx, self.locks[&name].holder, &format!("expired {name} {token}"));
        self.end(ctx, &name);
    }

    fn on_session_close(&mut self, ctx: &mut Ctx, session: SessionId, _reason: CloseReason) {
        // ponytail: a scan of every lock on each close, bounded by MAX_LOCKS and MAX_WAITERS; index
        // the locks by session if closes come often enough for it to show.
        let mut held = Vec::new();
        for (name, lock) in &mut self.locks {
            let before = lock.queue.len();
            lock.queue.retain(|w| w.session != session);
            self.waiters -= before - lock.queue.len();
            if lock.holder == session {
                held.push(name.clone());
            }
        }
        // Out of every queue first, so it isn't handed a lock it's giving up.
        for name in held {
            ctx.cancel_timer(self.locks[&name].token);
            self.end(ctx, &name);
        }
    }

    fn on_query(&self, _session: SessionId, query: &[u8]) -> Option<Vec<u8>> {
        let line = std::str::from_utf8(query).ok()?;
        let ["holder", name] = line.split_ascii_whitespace().collect::<Vec<_>>()[..] else { return None };
        let answer = match self.locks.get(valid(name)?) {
            Some(lock) => format!("held {name} {} {}", lock.token, lock.holder.0),
            None => format!("free {name}"),
        };
        Some(answer.into_bytes())
    }

    /// A line with the last token, then one for each lock: its name, holder, token and expiry,
    /// then its queue's sessions and leases.
    fn snapshot(&self) -> SnapshotWriter {
        let (token, locks) = (self.token, self.locks.clone());
        Box::new(move |out| {
            writeln!(out, "{token}")?;
            for (name, lock) in &locks {
                write!(out, "{name} {} {} {}", lock.holder.0, lock.token, lock.expires)?;
                for waiter in &lock.queue {
                    write!(out, " {} {}", waiter.session.0, waiter.lease)?;
                }
                writeln!(out)?;
            }
            Ok(())
        })
    }

    fn restore(&mut self, from: &mut dyn Read) -> io::Result<()> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "not a lock service's snapshot");
        let mut text = String::new();
        from.read_to_string(&mut text)?;
        let mut lines = text.lines();
        let mut restored =
            Self { token: lines.next().and_then(|t| t.parse().ok()).ok_or_else(invalid)?, ..Self::default() };
        for line in lines {
            let words: Vec<&str> = line.split(' ').collect();
            let numbers: Option<Vec<u64>> = words.iter().skip(1).map(|w| w.parse().ok()).collect();
            let (Some(name), Some(&[holder, token, expires, ref queue @ ..])) =
                (words.first().copied().and_then(valid), numbers.as_deref())
            else {
                return Err(invalid());
            };
            let (queue, rest) = queue.as_chunks::<2>();
            if !rest.is_empty() || token > restored.token || restored.leases.insert(token, name.to_owned()).is_some() {
                return Err(invalid());
            }
            let queue: VecDeque<Waiter> =
                queue.iter().map(|&[session, lease]| Waiter { session: SessionId(session), lease }).collect();
            restored.waiters += queue.len();
            let lock = Lock { holder: SessionId(holder), token, expires, queue };
            if restored.locks.insert(name.to_owned(), lock).is_some() {
                return Err(invalid());
            }
        }
        *self = restored;
        Ok(())
    }
}

impl Locks {
    fn acquire(&mut self, ctx: &mut Ctx, waiter: Waiter, name: &str) {
        let Some(lock) = self.locks.get_mut(name) else {
            if self.locks.len() == MAX_LOCKS {
                return reply(ctx, waiter.session, "rejected full");
            }
            return self.grant(ctx, name.to_owned(), waiter, VecDeque::new());
        };
        if lock.holder == waiter.session {
            // A renewal: the same lease, from now. The timer at the old expiry is replaced.
            lock.expires = ctx.now().saturating_add(waiter.lease);
            ctx.schedule_timer(lock.token, lock.expires);
            return reply(ctx, waiter.session, &format!("granted {name} {}", lock.token));
        }
        if !lock.queue.iter().any(|w| w.session == waiter.session) {
            if self.waiters == MAX_WAITERS {
                return reply(ctx, waiter.session, "rejected full");
            }
            lock.queue.push_back(waiter);
            self.waiters += 1;
        }
        reply(ctx, waiter.session, &format!("queued {name}"));
    }

    fn release(&mut self, ctx: &mut Ctx, session: SessionId, name: &str) {
        let Some(lock) = self.locks.get_mut(name) else { return reply(ctx, session, "rejected not-held") };
        if lock.holder == session {
            ctx.cancel_timer(lock.token);
            reply(ctx, session, &format!("released {name}"));
            self.end(ctx, name);
        } else if let Some(at) = lock.queue.iter().position(|w| w.session == session) {
            lock.queue.remove(at);
            self.waiters -= 1;
            reply(ctx, session, &format!("released {name}"));
        } else {
            reply(ctx, session, "rejected not-held");
        }
    }

    /// Grants `name` to `to`, on a lease of its own, with `queue` waiting behind it.
    fn grant(&mut self, ctx: &mut Ctx, name: String, to: Waiter, queue: VecDeque<Waiter>) {
        self.token += 1;
        let (token, expires) = (self.token, ctx.now().saturating_add(to.lease));
        ctx.schedule_timer(token, expires);
        reply(ctx, to.session, &format!("granted {name} {token}"));
        assert!(self.leases.insert(token, name.clone()).is_none(), "a token is granted once");
        self.locks.insert(name, Lock { holder: to.session, token, expires, queue });
    }

    /// Ends `name`'s lease, its timer already cancelled or fired: it's the next waiter's, or free.
    fn end(&mut self, ctx: &mut Ctx, name: &str) {
        let mut lock = self.locks.remove(name).expect("a lease ends on a lock held");
        self.leases.remove(&lock.token).expect("a lock held has a lease");
        if let Some(next) = lock.queue.pop_front() {
            self.waiters -= 1;
            self.grant(ctx, name.to_owned(), next, lock.queue);
        }
    }
}

fn reply(ctx: &mut Ctx, session: SessionId, line: &str) {
    ctx.send(session, line.as_bytes()).expect("a line is well within a payload");
}

/// The request a line is, or `None` if it's not one.
fn parse(payload: &[u8]) -> Option<Request<'_>> {
    let line = std::str::from_utf8(payload).ok()?;
    match line.split_ascii_whitespace().collect::<Vec<_>>()[..] {
        ["acquire", name, ms] => {
            let ms = ms.parse::<u64>().ok().filter(|ms| (1..=MAX_LEASE_MS).contains(ms))?;
            Some(Request::Acquire { name: valid(name)?, lease: ms * MILLISECOND })
        }
        ["release", name] => Some(Request::Release { name: valid(name)? }),
        _ => None,
    }
}

/// `name`, if it's a lock's: printable ASCII, so a word of a line and of the snapshot.
fn valid(name: &str) -> Option<&str> {
    let printable = name.bytes().all(|b| b.is_ascii_graphic());
    (printable && !name.is_empty() && name.len() <= MAX_NAME_BYTES).then_some(name)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("client") {
        return client::main(&args[1..]);
    }
    turbofan::run(SERVICE_ID, Locks::default())
}

/// A session with the cluster: each line typed is sent (`holder` as a query), and each line that
/// comes back is printed.
mod client {
    use std::io::BufRead;
    use std::process::ExitCode;
    use std::time::Duration;

    use tokio::sync::mpsc;
    use turbofan::ClusterClient;
    use turbofan::client::Event;

    use super::SERVICE_ID;

    /// As the client guide's examples.
    const KEEPALIVE: Duration = Duration::from_millis(500);
    /// Lines typed ahead of the cluster: a person types far fewer.
    const MAX_QUEUED_LINES: usize = 64;

    pub fn main(args: &[String]) -> ExitCode {
        let Some(["--clients", clients]) = args.get(..2).map(|a| [a[0].as_str(), a[1].as_str()]) else {
            eprintln!("usage: lock client --clients <addr>,<addr>,...");
            return ExitCode::from(2);
        };
        let (lines, mut typed) = mpsc::channel(MAX_QUEUED_LINES);
        std::thread::spawn(move || {
            for line in std::io::stdin().lock().lines().map_while(Result::ok) {
                if lines.blocking_send(line).is_err() {
                    break;
                }
            }
        });
        let runtime = tokio::runtime::Runtime::new().expect("a runtime starts");
        runtime.block_on(async {
            let mut session = match ClusterClient::connect(clients.split(','), SERVICE_ID, Vec::new(), KEEPALIVE) {
                Ok(session) => session,
                Err(e) => {
                    eprintln!("lock client: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let (mut applied, mut last_sent) = (session.applied(), 0);
            loop {
                tokio::select! {
                    line = typed.recv() => {
                        let Some(line) = line else { break };
                        if line.starts_with("holder") {
                            // A query isn't ordered with the messages: it sees what was sent
                            // before it once that's applied.
                            if applied.wait_for(|applied| *applied >= last_sent).await.is_err() {
                                break;
                            }
                            match session.query(line.into_bytes()).await {
                                Ok(answer) => println!("{}", String::from_utf8_lossy(&answer)),
                                Err(e) => eprintln!("query: {e}"),
                            }
                        } else {
                            match session.send(line.into_bytes()).await {
                                Ok(seq) => last_sent = seq,
                                Err(e) => eprintln!("send: {e}"),
                            }
                        }
                    },
                    event = session.recv() => match event {
                        Some(Event::Message(line)) => println!("{}", String::from_utf8_lossy(&line)),
                        Some(Event::Closed { .. }) | None => {
                            eprintln!("the session closed");
                            return ExitCode::FAILURE;
                        }
                        Some(other) => eprintln!("{other:?}"),
                    },
                }
            }
            session.close().await;
            ExitCode::SUCCESS
        })
    }
}

#[cfg(test)]
mod tests {
    use turbofan::Effect;

    use super::*;

    const ALICE: SessionId = SessionId(1);
    const BOB: SessionId = SessionId(2);
    const CAROL: SessionId = SessionId(3);
    const SECOND: u64 = 1_000 * MILLISECOND;

    /// What a line from `session` at `now` does: each line sent, with its session, and each timer
    /// scheduled or cancelled.
    fn request(locks: &mut Locks, now: u64, session: SessionId, line: &str) -> Vec<String> {
        let mut ctx = Ctx::new(now);
        locks.on_message(&mut ctx, session, line.as_bytes());
        effects(ctx)
    }

    fn effects(mut ctx: Ctx) -> Vec<String> {
        let effects = ctx.take_effects().into_iter().map(|effect| match effect {
            Effect::Send(to, line) => format!("{}: {}", to.0, String::from_utf8(line).unwrap()),
            Effect::Schedule { id, at } => format!("timer {id} at {at}"),
            Effect::Cancel(id) => format!("cancel {id}"),
            other => panic!("{other:?}"),
        });
        effects.collect()
    }

    fn fire(locks: &mut Locks, now: u64, token: u64) -> Vec<String> {
        let mut ctx = Ctx::new(now);
        locks.on_timer(&mut ctx, token);
        effects(ctx)
    }

    fn holder(locks: &Locks, name: &str) -> String {
        String::from_utf8(locks.on_query(ALICE, format!("holder {name}").as_bytes()).unwrap()).unwrap()
    }

    /// Its state, round-tripped through a snapshot, is the same.
    fn check_snapshot(locks: &Locks) {
        let mut bytes = Vec::new();
        locks.snapshot()(&mut bytes).unwrap();
        let mut restored = Locks::default();
        restored.restore(&mut bytes.as_slice()).unwrap();
        assert_eq!(&restored, locks);
    }

    #[test]
    fn a_held_lock_queues_the_next_and_a_release_hands_it_on_with_a_higher_token() {
        let mut locks = Locks::default();
        assert_eq!(request(&mut locks, 0, ALICE, "acquire a 1000"), ["timer 1 at 1000000000", "1: granted a 1"]);
        assert_eq!(request(&mut locks, 0, BOB, "acquire a 2000"), ["2: queued a"]);
        assert_eq!(request(&mut locks, 0, CAROL, "acquire a 1000"), ["3: queued a"]);
        assert_eq!(request(&mut locks, 0, BOB, "acquire a 2000"), ["2: queued a"], "once in the queue");
        assert_eq!(holder(&locks, "a"), "held a 1 1");
        check_snapshot(&locks);
        assert_eq!(
            request(&mut locks, SECOND / 2, ALICE, "release a"),
            ["cancel 1", "1: released a", "timer 2 at 2500000000", "2: granted a 2"],
            "its lease from when it's granted"
        );
        assert_eq!(holder(&locks, "a"), "held a 2 2");
        assert_eq!(request(&mut locks, SECOND, ALICE, "release a"), ["1: rejected not-held"]);
        assert_eq!(request(&mut locks, SECOND, CAROL, "release a"), ["3: released a"], "out of the queue");
        assert_eq!(request(&mut locks, SECOND, BOB, "release a"), ["cancel 2", "2: released a"]);
        assert_eq!(holder(&locks, "a"), "free a");
        assert_eq!(locks, Locks { token: 2, ..Locks::default() });
    }

    #[test]
    fn a_lease_expires_unless_renewed_and_the_lock_goes_to_the_next() {
        let mut locks = Locks::default();
        request(&mut locks, 0, ALICE, "acquire a 1000");
        request(&mut locks, 0, BOB, "acquire a 1000");
        assert_eq!(
            request(&mut locks, SECOND / 2, ALICE, "acquire a 1000"),
            ["timer 1 at 1500000000", "1: granted a 1"],
            "the same token, its timer replaced"
        );
        assert_eq!(fire(&mut locks, 3 * SECOND / 2, 1), ["1: expired a 1", "timer 2 at 2500000000", "2: granted a 2"]);
        check_snapshot(&locks);
        assert_eq!(fire(&mut locks, 5 * SECOND / 2, 2), ["2: expired a 2"]);
        assert_eq!(holder(&locks, "a"), "free a");
    }

    #[test]
    fn a_session_closing_gives_up_its_locks_and_its_places_in_queues() {
        let mut locks = Locks::default();
        request(&mut locks, 0, ALICE, "acquire a 1000");
        request(&mut locks, 0, BOB, "acquire b 1000");
        request(&mut locks, 0, BOB, "acquire a 1000");
        request(&mut locks, 0, ALICE, "acquire b 1000");
        request(&mut locks, 0, CAROL, "acquire a 1000");
        let mut ctx = Ctx::new(0);
        locks.on_session_close(&mut ctx, ALICE, CloseReason::Service);
        assert_eq!(effects(ctx), ["cancel 1", "timer 3 at 1000000000", "2: granted a 3"]);
        assert_eq!(holder(&locks, "b"), "held b 2 2");
        let mut ctx = Ctx::new(0);
        locks.on_session_close(&mut ctx, BOB, CloseReason::Service);
        assert_eq!(effects(ctx), ["cancel 3", "timer 4 at 1000000000", "3: granted a 4", "cancel 2"]);
        assert_eq!(locks.waiters, 0);
        check_snapshot(&locks);
    }

    #[test]
    fn a_malformed_request_is_rejected_and_changes_nothing() {
        let mut locks = Locks::default();
        request(&mut locks, 0, ALICE, "acquire a 1000");
        let long = "n".repeat(MAX_NAME_BYTES + 1);
        for line in [
            "",
            "acquire",
            "acquire a",
            "acquire a 0",
            "acquire a 600001",
            "acquire a -1",
            "acquire a 1000 more",
            &format!("acquire {long} 1000"),
            "acquire \u{1}a 1000",
            "acquire é 1000",
            "release",
            "lock a",
        ] {
            assert_eq!(request(&mut locks, 0, BOB, line), ["2: rejected malformed"], "{line:?}");
        }
        assert_eq!(request(&mut locks, 0, BOB, "release b"), ["2: rejected not-held"]);
        assert_eq!(locks.on_query(ALICE, b"holder"), None);
        assert_eq!(locks.on_query(ALICE, b"acquire a 1000"), None);
        assert_eq!(locks.locks.len(), 1);
        assert_eq!(locks.waiters, 0);
    }

    #[test]
    fn locks_and_waiters_are_limited() {
        let mut locks = Locks::default();
        for i in 0..MAX_LOCKS {
            request(&mut locks, 0, ALICE, &format!("acquire {i} 1000"));
        }
        assert_eq!(request(&mut locks, 0, ALICE, "acquire more 1000"), ["1: rejected full"]);
        for i in 0..MAX_WAITERS {
            request(&mut locks, 0, SessionId(10 + u64::try_from(i).unwrap()), "acquire 0 1000");
        }
        assert_eq!(request(&mut locks, 0, BOB, "acquire 1 1000"), ["2: rejected full"]);
        assert_eq!(request(&mut locks, 0, ALICE, "acquire 1 1000")[1], "1: granted 1 2", "a renewal");
        check_snapshot(&locks);
    }

    #[test]
    fn a_snapshot_that_isnt_one_is_refused() {
        for text in [
            "",
            "x\n",
            "1\na 1 1\n",
            "1\na 1 2 0\n",
            "2\na 1 1 0 5\n",
            "2\na 1 1 0\nb 1 1 0\n",
            "1\na 1 1 0\na 1 1 0\n",
        ] {
            assert!(Locks::default().restore(&mut text.as_bytes()).is_err(), "{text:?}");
        }
    }
}
