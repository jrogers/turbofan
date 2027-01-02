//! A service's command line ([`turbofan::run`]), as an operator has it: nodes as processes of their
//! own, over TCP and files, and every command run against them, by its exit status and what it says.
//! What the commands do is tested without them, in `cluster.rs` and the simulation.
//!
//! The nodes' binary is this one, run again with [`AS_SERVICE`] set: cargo gives a test no path to
//! an example's. So it has no test harness, and runs its tests itself, at once.

use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitCode, Output, Stdio};
use std::time::{Duration, Instant};

use turbofan::ClusterClient;
use turbofan::client::Event;

#[allow(dead_code, reason = "the tests share it; this uses only some of it")]
mod common;
use common::{Echo, PEER_TOKEN, SERVICE_ID, TOKEN, ports};

/// Set, this binary is the service's.
const AS_SERVICE: &str = "TURBOFAN_TEST_AS_SERVICE";
/// How long anything may take.
const PATIENCE: Duration = Duration::from_secs(30);

fn main() -> ExitCode {
    if std::env::var_os(AS_SERVICE).is_some() {
        return turbofan::run(SERVICE_ID, Echo::default());
    }
    let tests: &[(&str, fn())] = &[
        ("operators_run_a_cluster_and_restore_it", operators_run_a_cluster_and_restore_it),
        ("a_learner_is_promoted_once_its_voters_are_lost", a_learner_is_promoted_once_its_voters_are_lost),
        ("what_cannot_be_done_fails_and_says_why", what_cannot_be_done_fails_and_says_why),
        #[cfg(feature = "tls")]
        ("operators_get_through_tls_with_its_flags", operators_get_through_tls_with_its_flags),
    ];
    let running: Vec<_> = tests.iter().map(|&(name, test)| (name, std::thread::spawn(test))).collect();
    let mut code = ExitCode::SUCCESS;
    for (name, test) in running {
        // A panic has said why.
        let passed = test.join().is_ok();
        println!("test {name} ... {}", if passed { "ok" } else { "FAILED" });
        if !passed {
            code = ExitCode::FAILURE;
        }
    }
    code
}

/// Nodes 1 to 4, perhaps running.
struct Cluster {
    dir: tempfile::TempDir,
    /// Peers', then clients', then operators' addresses, four of each.
    addrs: Vec<String>,
    nodes: [Option<Child>; 4],
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for node in self.nodes.iter_mut().flatten() {
            let _ = node.kill();
            let _ = node.wait();
        }
        if std::thread::panicking() {
            for id in 1..=4 {
                let said = std::fs::read_to_string(self.dir.path().join(format!("{id}.stderr"))).unwrap_or_default();
                eprintln!("node {id} said:\n{said}");
            }
        }
    }
}

impl Cluster {
    fn new() -> Self {
        let addrs = ports(12).iter().map(ToString::to_string).collect();
        Self { dir: tempfile::tempdir().unwrap(), addrs, nodes: [None, None, None, None] }
    }

    fn data(&self, id: usize) -> PathBuf {
        self.dir.path().join(id.to_string())
    }

    fn admin(&self, id: usize) -> &str {
        &self.addrs[8 + id - 1]
    }

    /// `serve`'s flags for node `id`, its data in `data`, of a cluster of `1..=members`.
    fn flags(&self, id: usize, members: usize, data: &Path) -> Vec<String> {
        let list = |offset: usize| {
            (1..=members).map(|m| format!("{m}={}", self.addrs[offset + m - 1])).collect::<Vec<_>>().join(",")
        };
        let (id, data) = (id.to_string(), data.to_str().unwrap().to_owned());
        let flags =
            [("--id", id), ("--data", data), ("--peers", list(0)), ("--clients", list(4)), ("--admin", list(8))];
        flags.into_iter().flat_map(|(name, value)| [name.to_owned(), value]).collect()
    }

    /// Starts node `id`, with `extra` flags.
    fn serve(&mut self, id: usize, members: usize, extra: &[&str]) {
        let flags = self.flags(id, members, &self.data(id));
        self.serve_with(id, &flags, extra);
    }

    /// As [`Cluster::serve`], with all of its flags, returning once it's listening. Its ports were
    /// free when they were chosen, or are its own from before: taken for a moment since, by a
    /// connection dialled from one, it's started again.
    fn serve_with(&mut self, id: usize, flags: &[String], extra: &[&str]) {
        assert!(self.nodes[id - 1].is_none(), "node {id} is running");
        let said = self.dir.path().join(format!("{id}.stderr"));
        let began = Instant::now();
        loop {
            assert!(began.elapsed() < PATIENCE, "node {id} isn't listening");
            if let Some(node) = &mut self.nodes[id - 1] {
                if node.try_wait().unwrap().is_none() {
                    if TcpStream::connect(self.admin(id)).is_ok() {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                    continue;
                }
                let why = std::fs::read_to_string(&said).unwrap();
                assert!(why.contains("Address already in use"), "node {id} stopped: {why}");
                std::thread::sleep(Duration::from_millis(50));
            }
            let mut command = service(&["serve", "--election-timeout", "500", "--heartbeat", "50"]);
            let said = std::fs::File::create(&said).unwrap();
            let node = command.args(flags).args(extra).stdout(Stdio::null()).stderr(said).spawn().unwrap();
            self.nodes[id - 1] = Some(node);
        }
    }

    /// Runs an operator's command through node `id`, and returns what it prints.
    fn run(&self, id: usize, command: &str, args: &[&str]) -> String {
        printed(service(&[command, "--admin", self.admin(id)]).args(args))
    }

    /// Runs `status` through node `id` until `like` holds of it: a command right after an election, or
    /// a node's start, may find no leader.
    fn status(&self, id: usize, like: impl Fn(&str) -> bool) -> String {
        let began = Instant::now();
        loop {
            let out = service(&["status", "--admin", self.admin(id)]).output().unwrap();
            let status = String::from_utf8(out.stdout).unwrap();
            if out.status.success() && like(&status) {
                return status;
            }
            let said = String::from_utf8_lossy(&out.stderr);
            assert!(began.elapsed() < PATIENCE, "node {id}'s status is still {status:?}, {said:?}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Sends node `id` a signal, as `kill` names it.
    fn signal(&self, id: usize, signal: &str) {
        let pid = self.nodes[id - 1].as_ref().expect("running").id().to_string();
        assert!(Command::new("kill").args([signal, &pid]).status().unwrap().success());
    }

    /// Waits for node `id` to stop: whether it did cleanly.
    fn stopped(&mut self, id: usize) -> bool {
        let mut node = self.nodes[id - 1].take().expect("running");
        let began = Instant::now();
        loop {
            if let Some(status) = node.try_wait().unwrap() {
                return status.success();
            }
            if began.elapsed() > PATIENCE {
                // Back, to be killed.
                self.nodes[id - 1] = Some(node);
                panic!("node {id} didn't stop");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// The newest snapshot of node `id`'s.
    fn newest_snapshot(&self, id: usize) -> PathBuf {
        let files = std::fs::read_dir(self.data(id).join("snapshots")).unwrap().map(|e| e.unwrap().path());
        files.filter(|p| p.extension().is_some_and(|e| e == "snapshot")).max().expect("a snapshot")
    }
}

/// The service's binary, to run with `args` and both tokens.
fn service(args: &[&str]) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.args(args).env(AS_SERVICE, "1");
    command.env("TURBOFAN_ADMIN_TOKEN", str::from_utf8(TOKEN).unwrap());
    command.env("TURBOFAN_PEER_TOKEN", str::from_utf8(PEER_TOKEN).unwrap());
    command
}

/// What `command` prints, succeeding.
fn printed(command: &mut Command) -> String {
    let Output { status, stdout, stderr } = command.output().unwrap();
    assert!(status.success(), "{command:?}: {}", String::from_utf8_lossy(&stderr));
    String::from_utf8(stdout).unwrap()
}

/// What `command` says, failing: nothing on its output.
fn refused(command: &mut Command) -> String {
    let Output { status, stdout, stderr } = command.output().unwrap();
    let (out, said) = (String::from_utf8(stdout).unwrap(), String::from_utf8(stderr).unwrap());
    assert!(status.code() == Some(1) && out.is_empty(), "{command:?}: {status}, {out:?}, {said:?}");
    said
}

/// The first number after `before` in `text`.
fn number(text: &str, before: &str) -> u64 {
    let (_, after) = text.split_once(before).unwrap_or_else(|| panic!("no {before:?} in {text:?}"));
    let digits: String = after.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().unwrap_or_else(|_| panic!("no number after {before:?} in {text:?}"))
}

/// A client whose messages are numbered: the service checks that each session's come once each, in
/// order, so one that goes on through a restart or a restore shows that nothing was lost.
struct Client {
    runtime: tokio::runtime::Runtime,
    client: ClusterClient,
    sent: u64,
}

impl Client {
    fn new(cluster: &Cluster) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let addrs = cluster.addrs[4..8].to_vec();
        let entered = runtime.enter();
        let client = ClusterClient::connect(addrs, SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
        drop(entered);
        Self { runtime, client, sent: 0 }
    }

    /// Sends `n` messages, and waits for each to come back.
    fn exchange(&mut self, n: u64) {
        let Self { runtime, client, sent } = self;
        runtime.block_on(async {
            for k in *sent + 1..=*sent + n {
                // Closed, it says why below.
                let _ = client.send(k.to_string().into_bytes()).await;
            }
            let to = *sent + n;
            while *sent < to {
                let event = tokio::time::timeout(PATIENCE, client.recv()).await.expect("answered in time");
                match event.expect("open") {
                    Event::Opened(_) => {}
                    Event::Message(payload) => {
                        *sent += 1;
                        assert_eq!(String::from_utf8(payload).unwrap(), sent.to_string());
                    }
                    event => panic!("{event:?}"),
                }
            }
        });
    }
}

/// A cluster's life, as the guide has an operator run it. One client's session goes on through all
/// of it.
fn operators_run_a_cluster_and_restore_it() {
    let mut cluster = Cluster::new();
    (1..=3).for_each(|id| cluster.serve(id, 3, &[]));
    let status = cluster.status(1, |_| true);
    for id in 1..=3 {
        assert!(status.contains(&format!("\nmember {id} voter: matched ")), "{status}");
    }
    let mut client = Client::new(&cluster);
    client.exchange(50);
    change_members(&mut cluster);
    capture_and_replay(&mut cluster, &mut client);
    stop_and_start(&mut cluster, &mut client);
    lose_and_restore(&mut cluster, &mut client);
}

/// The node that leads, of 1 to 3.
fn leader(cluster: &Cluster) -> usize {
    usize::try_from(number(&cluster.status(1, |_| true), "leader ")).unwrap()
}

/// A snapshot; then a member added as a learner, made a voter and removed, and the leadership handed
/// over while there are four.
fn change_members(cluster: &mut Cluster) {
    let index = number(&cluster.run(1, "snapshot", &[]), "snapshot taken at index ");
    assert!(index >= 50, "covers what was answered: {index}");

    cluster.serve(4, 4, &["--join"]);
    let member = format!("4={},{},{}", cluster.addrs[3], cluster.addrs[7], cluster.addrs[11]);
    let added = cluster.run(1, "add-member", &["--member", &member, "--learner", "--wait", "0"]);
    assert!(added.starts_with("learner 4 added at index "), "{added}");
    assert!(added.ends_with("member 4 is 0 entries behind: caught up\n"), "{added}");
    cluster.status(1, |s| s.contains("\nmember 4 learner: "));
    assert!(cluster.run(1, "set-role", &["--id", "4", "--voter"]).starts_with("member 4 is a voter from index "));
    cluster.status(1, |s| s.contains("\nmember 4 voter: "));
    // To one that isn't leading, for it to win a vote it hasn't asked the others for before, of the
    // three it needs of four. Through the new member, which passes the request to the leader.
    let to = leader(cluster) % 3 + 1;
    let handed = cluster.run(4, "transfer-leadership", &["--to", &to.to_string()]);
    assert_eq!(handed, format!("node {to} leads\n"));
    cluster.status(1, |s| s.starts_with(&format!("leader {to},")));
    assert!(cluster.run(1, "remove-member", &["--id", "4"]).starts_with("member 4 removed at index "));
    cluster.status(1, |s| !s.contains("\nmember 4 "));
    cluster.signal(4, "-TERM");
    assert!(cluster.stopped(4), "a node removed stops cleanly");
}

/// What a node applied, captured while it runs, and replayed: as a bug is looked into.
fn capture_and_replay(cluster: &mut Cluster, client: &mut Client) {
    let active = cluster.run(1, "activate", &[]);
    assert!(active.contains("and service version 0 active from index "), "{active}");

    client.exchange(10);
    // The leader has committed what it answered, for the capture to have.
    let leader = leader(cluster);
    let captured = cluster.run(leader, "capture", &[]);
    let (_, to) = captured.split_once("the log to ").unwrap();
    let dir = to.split_once(" in ").unwrap().1.strip_suffix(": copy it off the node\n").unwrap();
    assert!(Path::new(dir).starts_with(cluster.data(leader)), "{captured}");
    let replay = |extra: &[&str]| printed(service(&["replay", "--capture", dir]).args(extra));
    let effects = replay(&[]);
    let sent: Vec<&str> = effects.lines().filter_map(|l| l.rsplit_once(' ')).map(|(_, hex)| hex).collect();
    let hex = |k: u64| k.to_string().bytes().map(|b| format!("{b:02x}")).collect::<String>();
    assert!(effects.lines().all(|l| l.split(' ').nth(1) == Some("send")), "{effects}");
    assert!(sent.ends_with(&(51..=60).map(hex).collect::<Vec<_>>().iter().map(String::as_str).collect::<Vec<_>>()));
    let last = effects.lines().last().unwrap().split(' ').next().unwrap().parse::<u64>().unwrap();
    let shorter = replay(&["--to", &(last - 1).to_string()]);
    assert_eq!(effects.strip_prefix(shorter.as_str()).unwrap().lines().count(), 1, "--to stops before the last");
}

/// A leader stopped as Kubernetes stops a process; then the whole cluster shut down, looked at, and
/// started again.
fn stop_and_start(cluster: &mut Cluster, client: &mut Client) {
    let stopping = leader(cluster);
    cluster.signal(stopping, "-TERM");
    assert!(cluster.stopped(stopping), "a process manager sees it end well");
    client.exchange(10);
    cluster.serve(stopping, 3, &[]);
    cluster.status(stopping, |s| s.matches(", 0 behind").count() == 3);

    let inspect = |cluster: &Cluster, id: usize| service(&["inspect", "--data", cluster.data(id).to_str().unwrap()]);
    assert!(refused(&mut inspect(cluster, 1)).starts_with("inspect: "), "a running node's");
    let index = number(&cluster.run(3, "shutdown", &[]), "snapshot taken at index ");
    for id in 1..=3 {
        assert!(cluster.stopped(id), "node {id} shut down cleanly");
        let has = printed(&mut inspect(cluster, id));
        assert!(has.contains(&format!("snapshot: to entry {index} of term ")), "{has}");
        assert!(has.contains("\nmember 3 voter: ") && has.contains("\nnot in doubt\n"), "{has}");
    }
    (1..=3).for_each(|id| cluster.serve(id, 3, &[]));
    client.exchange(10);
}

/// Every node killed, and a cluster of one made of a snapshot copied off a node before.
fn lose_and_restore(cluster: &mut Cluster, client: &mut Client) {
    let index = number(&cluster.run(1, "snapshot", &[]), "snapshot taken at index ");
    // A quorum has it: this node perhaps in a moment.
    let named = |p: &Path| p.file_stem().unwrap().to_str().unwrap().parse::<u64>().unwrap();
    let began = Instant::now();
    while named(&cluster.newest_snapshot(1)) < index {
        assert!(began.elapsed() < PATIENCE, "node 1 has no snapshot of {index}");
        std::thread::sleep(Duration::from_millis(20));
    }
    let backup = cluster.dir.path().join("backup.snapshot");
    std::fs::copy(cluster.newest_snapshot(1), &backup).unwrap();
    for id in 1..=3 {
        cluster.signal(id, "-KILL");
        assert!(!cluster.stopped(id));
    }
    let restored = cluster.dir.path().join("restored");
    let flags = cluster.flags(1, 3, &restored);
    let restore = || {
        let mut command = service(&["restore", "--from", backup.to_str().unwrap()]);
        command.args(&flags);
        command
    };
    let said = printed(&mut restore());
    assert_eq!(number(&said, "restored the snapshot of index "), named(&cluster.newest_snapshot(1)), "{said}");
    assert!(refused(&mut restore()).starts_with("restore: "), "a data directory is never overwritten");
    cluster.serve_with(1, &flags, &[]);
    let status = cluster.status(1, |_| true);
    assert_eq!(status.matches("\nmember ").count(), 1, "the one member of a new cluster: {status}");
    client.exchange(10);
    // Ctrl-C, and no one to hand over to.
    cluster.signal(1, "-INT");
    assert!(cluster.stopped(1));
}

/// Both voters lost for good, the standby is made a cluster of its own, which goes on from its log:
/// not one that still has its voters.
fn a_learner_is_promoted_once_its_voters_are_lost() {
    let mut cluster = Cluster::new();
    (1..=3).for_each(|id| cluster.serve(id, 3, &["--learners", "3"]));
    let mut client = Client::new(&cluster);
    client.exchange(50);
    // It's promoted with what it knows was committed, which the leader's next message tells it: a
    // capture says how far that is.
    let committed = number(&cluster.status(1, |s| s.contains("\nmember 3 learner: ")), "commit index ");
    let began = Instant::now();
    while number(&cluster.run(3, "capture", &[]), "the log to ") < committed {
        assert!(began.elapsed() < PATIENCE, "node 3 hasn't heard {committed} is committed");
    }
    let voter = cluster.admin(1).to_owned();
    assert!(refused(&mut service(&["promote", "--admin", &voter])).starts_with("promote: "), "a voter isn't promoted");
    for id in [1, 2] {
        cluster.signal(id, "-KILL");
        assert!(!cluster.stopped(id));
    }
    // Refused until it has heard nothing from its leader for a while.
    let (standby, began) = (cluster.admin(3).to_owned(), Instant::now());
    let promoted = loop {
        let out = service(&["promote", "--admin", &standby]).output().unwrap();
        if out.status.success() {
            break String::from_utf8(out.stdout).unwrap();
        }
        assert!(began.elapsed() < PATIENCE, "{}", String::from_utf8_lossy(&out.stderr));
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(promoted.starts_with("promoted: the one member of a new cluster"), "{promoted}");
    let status = cluster.status(3, |s| s.starts_with("leader 3,"));
    assert_eq!(status.matches("\nmember ").count(), 1, "{status}");
    client.exchange(50);
}

/// Every refusal is a failure with a reason, for a script to stop at.
fn what_cannot_be_done_fails_and_says_why() {
    let mut cluster = Cluster::new();
    for args in [&[][..], &["frobnicate"], &["serve"], &["status"], &["inspect"], &["replay"]] {
        assert!(refused(&mut service(args)).contains("usage:"), "{args:?}");
    }
    let nowhere = cluster.data(1);
    let nowhere = nowhere.to_str().unwrap();
    assert!(refused(&mut service(&["inspect", "--data", nowhere])).starts_with("inspect: "));
    assert!(refused(&mut service(&["replay", "--capture", nowhere])).starts_with("replay: "));

    cluster.serve(1, 1, &[]);
    cluster.status(1, |s| s.starts_with("leader 1,"));
    let admin = cluster.admin(1).to_owned();
    let status = || service(&["status", "--admin", &admin]);
    assert!(refused(status().env("TURBOFAN_ADMIN_TOKEN", "a guess")).starts_with("status: "));
    assert!(refused(status().env_remove("TURBOFAN_ADMIN_TOKEN")).starts_with("status: "));
    let long = "x".repeat(4096);
    assert!(refused(status().env("TURBOFAN_ADMIN_TOKEN", long)).starts_with("TURBOFAN_ADMIN_TOKEN: at most "));
    assert!(refused(&mut service(&["transfer-leadership", "--admin", &admin])).starts_with("transfer-leadership: "));
    assert!(refused(&mut service(&["remove-member", "--admin", &admin, "--id", "1"])).starts_with("remove-member: "));
    // A node running on its directory already: this one stops, and that one goes on.
    let again = refused(service(&["serve"]).args(cluster.flags(1, 1, &cluster.data(1))));
    assert!(again.contains("node stopped: "), "{again}");
    cluster.status(1, |s| s.starts_with("leader 1,"));
}

/// Over TLS, an operator with a certificate gets through, and one without is refused.
#[cfg(feature = "tls")]
fn operators_get_through_tls_with_its_flags() {
    let mut cluster = Cluster::new();
    common::certify(cluster.dir.path(), "node");
    common::certify(cluster.dir.path(), "ops");
    let pem = |name: &str| cluster.dir.path().join(name).to_str().unwrap().to_owned();
    let [cert, key, ops_ca] = ["node.pem", "node.key", "ops-ca.pem"].map(&pem);
    let [ca, ops_cert, ops_key] = ["node-ca.pem", "ops.pem", "ops.key"].map(&pem);
    cluster.serve(1, 1, &["--tls-cert", &cert, "--tls-key", &key, "--tls-admin-ca", &ops_ca]);
    let admin = cluster.admin(1).to_owned();
    let status = |tls: &[&str]| {
        let mut command = service(&["status", "--admin", &admin]);
        command.args(tls);
        command
    };
    let identity = ["--tls-ca", &ca, "--tls-cert", &ops_cert, "--tls-key", &ops_key];
    let began = Instant::now();
    while !status(&identity).output().unwrap().status.success() {
        assert!(began.elapsed() < PATIENCE, "no leader over TLS: {}", refused(&mut status(&identity)));
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(printed(&mut status(&identity)).starts_with("leader 1,"));
    assert!(refused(&mut status(&identity[..2])).starts_with("status: "), "without a certificate");
}
