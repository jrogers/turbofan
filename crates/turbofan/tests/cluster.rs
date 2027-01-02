//! Three nodes over real TCP and real files, with a gateway client: messages answered once and in
//! order while every node in turn, the leader among them, is killed and restarted from disk, and
//! while a fourth joins and the first leaves; a fourth, a learner, promoted to a cluster of its
//! own once the three are lost, that they can't take back; the three, lost, restored from a
//! copy of a snapshot; a leader cut off from the others, over a proxy between the nodes,
//! replaced; and a node's capture of its log replayed offline.

use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use turbofan::client::{Event, Status};
use turbofan::driver;
use turbofan::raft::NodeId;
#[cfg(feature = "tls")]
use turbofan::tls::{ClientTls, NodeTls};
use turbofan::{Admin, AdminError, CloseReason, ClusterClient, Effect, Role, capture};

#[allow(dead_code, reason = "the tests share it; these use only some of it")]
mod common;
use common::*;

/// Over a proxy between the nodes: the leader, cut off from the others, is replaced by one of
/// them, while a client's messages go on being answered; healed, it follows the new leader, and
/// catches up. The proxy's own check, too: its cut really cuts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_isolated_leader_is_replaced_and_follows_once_healed() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::proxied(dir.path(), |_| None);
    let admins: Vec<Admin> = cluster
        .configs
        .iter()
        .map(|c| {
            Admin::new(c.admin_listen.to_string(), SERVICE_ID).with_token(TOKEN).with_timeout(Duration::from_secs(10))
        })
        .collect();
    let mut client =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    exchange(&mut cluster, &mut client, 1, 50).await;
    let old = admins[0].status().await.unwrap().leader;
    let ids = [NodeId(1), NodeId(2), NodeId(3)];
    cluster.proxy.as_ref().unwrap().isolate(old, &ids);

    // Asked through another node, which redirects to the leader it knows.
    let other = &admins[usize::from(if old == NodeId(1) { NodeId(2) } else { NodeId(1) }) - 1];
    let mut new = old;
    for _ in 0..100 {
        if let Ok(status) = other.status().await
            && status.leader != old
        {
            new = status.leader;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_ne!(new, old, "another node elected");
    exchange(&mut cluster, &mut client, 51, 100).await;

    cluster.proxy.as_ref().unwrap().heal();
    exchange(&mut cluster, &mut client, 101, 150).await;
    let mut caught_up = false;
    for _ in 0..100 {
        let status = other.status().await.unwrap();
        assert_eq!(status.leader, new, "the new leader stays");
        if status.lag(old) == Some(0) {
            caught_up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(caught_up, "the old leader caught up");
}

/// A leader told to stop hands leadership over first: another leads, and it returns, well within
/// the election timeout the others would otherwise have waited out in silence. A long one (2 s),
/// so that a slow machine's delays can't be taken for a handover, nor a handover for an election.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_told_to_stop_hands_over_first() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::new(dir.path(), |_| None);
    let mut stops = Vec::new();
    let timeout = Duration::from_secs(2);
    for i in 0..3 {
        cluster.kill(i).await;
        cluster.configs[i].node.raft.election_timeout = timeout;
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        cluster.start_until(i, async move { drop(rx.await) });
        stops.push(Some(tx));
    }
    let mut client =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    exchange(&mut cluster, &mut client, 1, 50).await;
    let admins: Vec<String> = cluster.configs.iter().map(|c| c.admin_listen.to_string()).collect();
    let admin = |i: usize| Admin::new(admins[i].clone(), SERVICE_ID).with_token(TOKEN);
    let old = usize::from(admin(0).status().await.unwrap().leader) - 1;

    let started = std::time::Instant::now();
    stops[old].take().unwrap().send(()).unwrap();
    let stopped = tokio::time::timeout(Duration::from_secs(5), cluster.nodes[old].take().unwrap()).await;
    assert!(stopped.unwrap().unwrap().is_ok(), "stopped cleanly");
    // Asked until it names a leader: one elected the slow way takes an election timeout.
    let new = usize::from(admin((old + 1) % 3).status().await.unwrap().leader) - 1;
    let took = started.elapsed();
    assert_ne!(new, old, "another leads");
    assert!(took < timeout / 2, "led again in {took:?}");
    exchange(&mut cluster, &mut client, 51, 100).await;

    // A follower told to stop just stops.
    let follower = (0..3).find(|&i| i != old && i != new).unwrap();
    stops[follower].take().unwrap().send(()).unwrap();
    let stopped = tokio::time::timeout(Duration::from_secs(5), cluster.nodes[follower].take().unwrap()).await;
    assert!(stopped.unwrap().unwrap().is_ok());
    assert_eq!(usize::from(admin(new).status().await.unwrap().leader) - 1, new, "the leader stays");
}

/// Each node's watch says who leads, and its own part: through an election, a handover and back (the
/// same node leading a later term), a leader cut off standing down, and one stopping.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_nodes_leadership_is_watched() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::proxied(dir.path(), |_| None);
    let mut watches: Vec<_> = cluster.configs[..3].iter().map(driver::Config::leadership).collect();
    let admin = Admin::new(cluster.configs[0].admin_listen.to_string(), SERVICE_ID).with_token(TOKEN);
    let first = admin.status().await.unwrap().leader;
    let elected = led_by(&mut watches, first, 0).await;

    let second = if first == NodeId(1) { NodeId(2) } else { NodeId(1) };
    admin.transfer_leadership(Some(second)).await.unwrap();
    let handed_over = led_by(&mut watches, second, elected).await;
    admin.transfer_leadership(Some(first)).await.unwrap();
    led_by(&mut watches, first, handed_over).await;

    let ids = [NodeId(1), NodeId(2), NodeId(3)];
    cluster.proxy.as_ref().unwrap().isolate(first, &ids);
    let cut_off = usize::from(first) - 1;
    until(&mut watches[cut_off], |l| l.role != Role::Leader && l.leader.is_none()).await;
    cluster.proxy.as_ref().unwrap().heal();
    let last = admin.status().await.unwrap().leader;
    let term = led_by(&mut watches, last, handed_over + 1).await;

    let stopped = usize::from(last) - 1;
    cluster.kill(stopped).await;
    let left = *watches[stopped].borrow();
    assert_eq!((left.role, left.leader, left.term), (Role::Follower, None, term), "stopped, it doesn't lead");
}

/// Waits for every watch to say `leader` leads, and only its own that it's the leader, all in one
/// term after `after`, which it returns.
async fn led_by(watches: &mut [Watch], leader: NodeId, after: u64) -> u64 {
    let own = usize::from(leader) - 1;
    let term = until(&mut watches[own], |l| l.role == Role::Leader && l.term > after).await.term;
    for (i, watch) in watches.iter_mut().enumerate() {
        let now = until(watch, |l| l.leader == Some(leader) && l.term == term).await;
        assert_eq!(now.role == Role::Leader, i == own, "node {}: {now:?}", i + 1);
    }
    term
}

/// A client's status says when it's lost the cluster, with its events unread, when it has it back,
/// and that it's gone for good once the session closes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clients_status_says_whether_it_is_connected() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::new(dir.path(), |_| None);
    let mut client =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    let mut status = client.status();
    assert!(!status.borrow().connected, "not yet");
    for _ in 0..2 {
        wait_connected(&mut status, true).await;
        for i in 0..3 {
            cluster.kill(i).await;
        }
        wait_connected(&mut status, false).await;
        for i in 0..3 {
            cluster.start(i);
        }
    }
    exchange(&mut cluster, &mut client, 1, 10).await;
    assert!(status.borrow_and_update().connected);
    client.close().await;
    wait_connected(&mut status, false).await;
    let ended = tokio::time::timeout(Duration::from_secs(10), status.changed()).await.unwrap();
    assert!(ended.is_err(), "nothing more to come");
}

async fn wait_connected(status: &mut tokio::sync::watch::Receiver<Status>, connected: bool) {
    let changed = status.wait_for(|status| status.connected == connected);
    let changed = tokio::time::timeout(Duration::from_secs(10), changed).await;
    changed.unwrap_or_else(|_| panic!("connected: {connected}, in time")).expect("the session is open");
}

/// A client given a source of credentials asks it each time it connects, once a second at most: a
/// source that hangs, or has none, is asked again, rather than the session given up, and after
/// every node restarts the session carries on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn credentials_are_asked_for_at_each_connection() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::new(dir.path(), |_| None);
    // What the source has, and how often it's been asked.
    let source = Arc::new(Mutex::new((Some(b"ok".to_vec()), 0_u64)));
    let asked = source.clone();
    let credentials = move || {
        let mut source = asked.lock().unwrap();
        source.1 += 1;
        let (given, hangs) = (source.0.clone(), source.1 == 1);
        async move {
            if hangs {
                std::future::pending::<()>().await;
            }
            given
        }
    };
    let started = Instant::now();
    let keepalive = Duration::from_millis(500);
    let mut client =
        ClusterClient::connect_with(cluster.client_addrs(), SERVICE_ID, credentials, keepalive, None).unwrap();
    exchange(&mut cluster, &mut client, 1, 10).await;

    // Past the second in which those it gave are used again.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    source.lock().unwrap().0 = None;
    let before = source.lock().unwrap().1;
    for i in 0..3 {
        cluster.kill(i).await;
    }
    for i in 0..3 {
        cluster.start(i);
    }
    let asked_twice = async {
        while source.lock().unwrap().1 < before + 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), asked_twice).await.expect("asked again, with none to give");
    assert!(!client.status().borrow().connected, "known while it waits for some");
    source.lock().unwrap().0 = Some(b"ok".to_vec());
    // The same session: a new one's messages would have to start from 1.
    exchange(&mut cluster, &mut client, 11, 20).await;
    let asked = source.lock().unwrap().1;
    assert!(asked <= started.elapsed().as_secs() + 1, "asked {asked} times in {:?}", started.elapsed());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cluster_answers_every_message_once_through_failovers() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::new(dir.path(), |_| None);
    let mut client =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    exchange(&mut cluster, &mut client, 1, 100).await;
    // A client with the wrong credentials gets no session.
    let mut stranger =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"no".to_vec(), Duration::from_millis(500)).unwrap();
    let event = tokio::time::timeout(Duration::from_secs(10), stranger.recv()).await.unwrap();
    assert!(matches!(event, Some(Event::Closed { reason: CloseReason::Refused, .. })), "{event:?}");
    let after = tokio::time::timeout(Duration::from_secs(10), stranger.recv()).await.unwrap();
    assert!(after.is_none(), "the session is over: {after:?}");

    let anyone =
        Admin::new(cluster.configs[0].admin_listen.to_string(), SERVICE_ID).with_timeout(Duration::from_secs(10));
    // Without the token, an operator is refused at once, not left to time out.
    for token in [&b""[..], b"let me out"] {
        let refused = anyone.clone().with_token(token).request_snapshot().await.unwrap_err();
        assert!(
            matches!(&refused, AdminError::Denied(e) if e.kind() == std::io::ErrorKind::PermissionDenied),
            "{token:?}: {refused:?}"
        );
    }
    // One too long for a hello is an error, not a panic.
    let long = anyone.clone().with_token([b'x'; 256]).request_snapshot().await.unwrap_err();
    assert!(matches!(long, AdminError::TokenTooLong), "{long:?}");
    let admin = anyone.with_token(TOKEN);
    let index = admin.request_snapshot().await.unwrap();
    assert!(index > 100, "a snapshot after the first hundred: {index}");

    // Handed over, the new leader answers at once.
    let leader = admin.transfer_leadership(None).await.unwrap();
    assert!((1..=3).contains(&leader.0));
    let mut next = 101;
    for i in 0..3 {
        cluster.kill(i).await;
        exchange(&mut cluster, &mut client, next, next + 99).await;
        cluster.start(i);
        next += 100;
    }
    // Everyone back: one more round, then a snapshot every node can take.
    exchange(&mut cluster, &mut client, next, next + 99).await;
    admin.request_snapshot().await.unwrap();
    // Every one caught up first: a shutdown doesn't wait for a member it hasn't heard from in an
    // election timeout, as it takes one down, and on a busy machine the last started can be that.
    let mut caught_up = false;
    for _ in 0..100 {
        let status = admin.status().await.unwrap();
        if (1..=3).all(|id| status.lag(NodeId(id)) == Some(0)) {
            caught_up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(caught_up, "every node caught up");

    // Shut down, every node has the same snapshot and stops; started again, the session goes on.
    let index = admin.shutdown().await.unwrap();
    for i in 0..3 {
        let node = cluster.nodes[i].take().unwrap();
        tokio::time::timeout(Duration::from_secs(5), node).await.expect("stopped").unwrap().unwrap();
        let snapshots = cluster.configs[i].data_dir.join("snapshots");
        let (snapshot, _) = turbofan::snapshot::load(&snapshots).unwrap().unwrap();
        assert_eq!(snapshot.index, index, "node {}", i + 1);
    }
    for i in 0..3 {
        cluster.start(i);
    }
    exchange(&mut cluster, &mut client, next + 100, next + 199).await;
}

/// A batch is applied and answered in order, read back a batch at a time, its `client_seq`s the
/// next ones: then a message sent alone follows on from it (the service checks each follows the
/// last).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_is_answered_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::new(dir.path(), |_| None);
    let mut client =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    exchange(&mut cluster, &mut client, 1, 10).await;
    let seqs = client.send_batch((11..=1000_u64).map(|k| k.to_string().into_bytes())).await.unwrap();
    assert_eq!(seqs, 11..1001);
    let (mut events, mut expected) = (Vec::new(), 11);
    while expected <= 1000 {
        let read = tokio::time::timeout(Duration::from_secs(20), client.recv_many(&mut events, 256)).await;
        assert!(read.expect("answered in time") > 0, "session open");
        for event in events.drain(..) {
            let Event::Message(payload) = event else { panic!("{event:?}") };
            assert_eq!(String::from_utf8(payload).unwrap(), expected.to_string(), "answered out of order");
            expected += 1;
        }
    }
    exchange(&mut cluster, &mut client, 1001, 1010).await;
}

/// A client that sends while its responses wait unread, more of them than its task queues for
/// it: its sends are still answered (taken, or refused as full), so a gateway that sends and reads
/// on one task never waits on itself; and once it reads, every response comes, once and in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_sends_while_its_responses_wait_unread() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::new(dir.path(), |_| None);
    let mut client =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    exchange(&mut cluster, &mut client, 1, 10).await;
    // 6000 answers, past the 4096 queued for `recv`, none of them read.
    let mut sent = 10_u64;
    for _ in 0..3 {
        let batch = (sent + 1..=sent + 2000).map(|k| k.to_string().into_bytes());
        let seqs = tokio::time::timeout(Duration::from_secs(10), client.send_batch(batch)).await;
        assert!(seqs.expect("a send answered while responses wait").is_ok(), "room for 2000");
        sent += 2000;
        // Answered and applied, so the next batch has room.
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let more = tokio::time::timeout(Duration::from_secs(10), client.send((sent + 1).to_string().into_bytes())).await;
    assert!(more.is_ok(), "a send answered with the responses queue full");
    if more.unwrap().is_ok() {
        sent += 1;
    }
    let (mut events, mut expected) = (Vec::new(), 11);
    while expected <= sent {
        let read = tokio::time::timeout(Duration::from_secs(20), client.recv_many(&mut events, 256)).await;
        assert!(read.expect("answered in time") > 0, "session open");
        for event in events.drain(..) {
            let Event::Message(payload) = event else { panic!("{event:?}") };
            assert_eq!(String::from_utf8(payload).unwrap(), expected.to_string(), "answered out of order");
            expected += 1;
        }
    }
    exchange(&mut cluster, &mut client, sent + 1, sent + 10).await;
}

/// Unsynced, a small write is made on the node's task and a big one on a thread: messages one at
/// a time and a batch alike are answered in order, and what was answered is still there once each
/// node in turn, the leader among them, is killed and started again from its files.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cluster_without_fsync_keeps_what_it_answered() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::unsynced(dir.path());
    let mut client =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    exchange(&mut cluster, &mut client, 1, 10).await;
    let seqs = client.send_batch((11..=1000_u64).map(|k| k.to_string().into_bytes())).await.unwrap();
    assert_eq!(seqs, 11..1001);
    let (mut events, mut expected) = (Vec::new(), 11);
    while expected <= 1000 {
        let read = tokio::time::timeout(Duration::from_secs(20), client.recv_many(&mut events, 256)).await;
        assert!(read.expect("answered in time") > 0, "session open");
        for event in events.drain(..) {
            let Event::Message(payload) = event else { panic!("{event:?}") };
            assert_eq!(String::from_utf8(payload).unwrap(), expected.to_string(), "answered out of order");
            expected += 1;
        }
    }
    let mut next = 1001;
    for i in 0..3 {
        cluster.kill(i).await;
        exchange(&mut cluster, &mut client, next, next + 9).await;
        cluster.start(i);
        next += 10;
    }
    exchange(&mut cluster, &mut client, next, next + 9).await;
    let answer = tokio::time::timeout(Duration::from_secs(10), client.query(b"last".to_vec())).await;
    assert_eq!(answer.expect("answered in time"), Ok((next + 9).to_string().into_bytes()));
}

/// A gateway's query sees every message it has had answered, without logging it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_sees_what_was_applied() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::new(dir.path(), |_| None);
    let mut client =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    exchange(&mut cluster, &mut client, 1, 10).await;
    let answer = tokio::time::timeout(Duration::from_secs(10), client.query(b"last".to_vec())).await;
    assert_eq!(answer.expect("answered in time"), Ok(b"10".to_vec()));
}

/// A fourth node joins, and the first leaves, while a client's messages are answered once each.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_joins_and_another_leaves() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::new(dir.path(), |_| None);
    let mut client =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    exchange(&mut cluster, &mut client, 1, 100).await;

    cluster.start(3);
    let admin = Admin::new(cluster.configs[1].admin_listen.to_string(), SERVICE_ID)
        .with_token(TOKEN)
        .with_timeout(Duration::from_secs(20));
    let fourth = member(&cluster.addrs, NodeId(4));
    let added = match admin.add_member(&fourth).await {
        Ok(index) => index,
        Err(e) => panic!("adding node 4: {e:?}; stopped on their own: {:?}", cluster.stopped().await),
    };
    exchange(&mut cluster, &mut client, 101, 200).await;
    // Asked again, as after a lost answer: answered as made, at the change or a snapshot since.
    // Elsewhere, refused.
    let again = admin.add_member(&fourth).await.unwrap();
    assert!(again >= added, "already a member: {again} from {added}");
    let mut elsewhere = fourth.clone();
    elsewhere.peer = "127.0.0.1:1".into();
    let again = admin.add_member(&elsewhere).await.unwrap_err();
    assert!(matches!(again, AdminError::MembersRefused), "a member 4 elsewhere: {again:?}");

    admin.remove_member(NodeId(1)).await.unwrap();
    cluster.kill(0).await;
    exchange(&mut cluster, &mut client, 201, 300).await;
    // Two of the three that are left are a majority: one more can go down.
    cluster.kill(1).await;
    exchange(&mut cluster, &mut client, 301, 400).await;
}

/// A member removed and added back at another peer address is dialled there, not where it was:
/// once it's needed for a majority, the cluster still answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_back_at_another_address_is_dialled_there() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::new(dir.path(), |_| None);
    let mut client =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    exchange(&mut cluster, &mut client, 1, 50).await;
    let admin = Admin::new(cluster.configs[1].admin_listen.to_string(), SERVICE_ID)
        .with_token(TOKEN)
        .with_timeout(Duration::from_secs(20));
    cluster.start(3);
    let fourth = member(&cluster.addrs, NodeId(4));
    admin.add_member(&fourth).await.unwrap();
    exchange(&mut cluster, &mut client, 51, 100).await;

    admin.remove_member(NodeId(4)).await.unwrap();
    cluster.kill(3).await;
    let moved = ports(1)[0];
    cluster.configs[3].peer_listen = Some(moved);
    cluster.start(3);
    let mut elsewhere = fourth.clone();
    elsewhere.peer = moved.to_string();
    admin.add_member(&elsewhere).await.unwrap();
    exchange(&mut cluster, &mut client, 101, 150).await;
    // Three of the four left up: node 4, at its new address, is one of any majority.
    cluster.kill(0).await;
    exchange(&mut cluster, &mut client, 151, 200).await;
}

/// A node's capture of its log, from its snapshot to its commit index, replayed offline into the
/// service, echoes what the cluster echoed after the snapshot, in order, and ends with the
/// service as the cluster had it: each message once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_capture_replays_what_the_cluster_applied() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::new(dir.path(), |_| None);
    let mut client =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    exchange(&mut cluster, &mut client, 1, 100).await;
    let addrs: Vec<String> = cluster.configs.iter().map(|c| c.admin_listen.to_string()).collect();
    let admin = |i: usize| Admin::new(&addrs[i], SERVICE_ID).with_token(TOKEN).with_timeout(Duration::from_secs(20));
    let asked = admin(0).request_snapshot().await.unwrap();
    exchange(&mut cluster, &mut client, 101, 200).await;

    // Any member: the one asked answers, of what it knows committed, which may lag the leader's,
    // from its latest snapshot, which may not yet be the one asked for (a quorum took that).
    let mut sent = 200;
    let (captured, echoed, echo) = loop {
        let captured = admin(1).capture().await.unwrap();
        let mut echoed = Vec::new();
        let replayed = capture::replay(Path::new(&captured.dir), Echo::default(), None, |_, effects| {
            for effect in effects {
                let Effect::Send(_, payload) = effect else { panic!("{effect:?}") };
                echoed.push(String::from_utf8(payload.clone()).unwrap().parse::<u64>().unwrap());
            }
        })
        .unwrap();
        if captured.snapshot_index >= asked && replayed.last.values().any(|&k| k == sent) {
            if !echoed.is_empty() {
                break (captured, echoed, replayed);
            }
            // Its latest snapshot took the last message, leaving the log nothing to replay: one
            // more, for it to hold.
            sent += 1;
            exchange(&mut cluster, &mut client, sent, sent).await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    // From whichever snapshot is the node's latest (it takes its own every 50 entries): Echo
    // checks each message follows on from the state it restored.
    let first = echoed[0];
    assert_eq!(echoed, (first..=sent).collect::<Vec<_>>(), "echoed once each, in order");
    assert_eq!(echo.last.len(), 1, "one session: {:?}", echo.last);

    // Stopped short, at an entry before the last; past what's committed, refused. The entry
    // before the last may be the snapshot's own, leaving nothing to replay.
    let to = captured.to - 1;
    let mut last = captured.snapshot_index;
    capture::replay(Path::new(&captured.dir), Echo::default(), Some(to), |index, _| last = index).unwrap();
    assert_eq!(last, to);
    let past = capture::replay(Path::new(&captured.dir), Echo::default(), Some(captured.to + 1), |_, _| {});
    assert!(past.is_err(), "past its commit index");
}

/// A learner, promoted once its cluster is lost, leads a cluster of its own. The old cluster,
/// back, a majority of its own, can't take it back: of another epoch, it's refused, and a session
/// opened on the new cluster goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promoted_learner_leads_a_cluster_of_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::new(dir.path(), |_| None);
    let mut client =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    exchange(&mut cluster, &mut client, 1, 100).await;
    cluster.start(3);
    let addrs: Vec<String> = cluster.configs.iter().map(|c| c.admin_listen.to_string()).collect();
    let admin = |i: usize| Admin::new(&addrs[i], SERVICE_ID).with_token(TOKEN).with_timeout(Duration::from_secs(20));
    let mut learner = member(&cluster.addrs, NodeId(4));
    learner.learner = true;
    admin(1).add_member(&learner).await.unwrap();
    exchange(&mut cluster, &mut client, 101, 200).await;
    // Commits don't wait on a learner: wait for it to catch up, as an operator would, before the
    // cluster is lost. The leader reports every member.
    loop {
        let status = admin(1).status().await.unwrap();
        assert_eq!(status.members.len(), 4);
        assert!(status.members.iter().any(|m| m.id == NodeId(4) && m.learner));
        if status.lag(NodeId(4)) == Some(0) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let refused = admin(3).promote().await.unwrap_err();
    assert!(matches!(refused, AdminError::NotPromoted), "it hears its leader: {refused:?}");

    // The cluster is lost; once its leader has been silent a while, the learner is promoted.
    for i in 0..3 {
        cluster.kill(i).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    admin(3).promote().await.unwrap();
    let fourth = vec![cluster.configs[3].client_listen.to_string()];
    let mut promoted = ClusterClient::connect(fourth, SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    exchange(&mut cluster, &mut promoted, 1, 100).await;

    // The old cluster comes back, three of its four, and elects a leader of its own; the new one
    // goes on as it was.
    for i in 0..3 {
        cluster.start(i);
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    exchange(&mut cluster, &mut promoted, 101, 200).await;
}

/// Backup and restore: a snapshot taken on demand and copied off a node restores the cluster,
/// lost whole, as a cluster of one of a new epoch, which grows with `add-member`. A client that
/// saw what came after the snapshot closes its session; the old nodes, back, can't take it over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_cluster_is_restored_from_a_copy_of_a_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::new(dir.path(), |_| None);
    let mut client =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    exchange(&mut cluster, &mut client, 1, 100).await;
    let addrs: Vec<String> = cluster.configs.iter().map(|c| c.admin_listen.to_string()).collect();
    let admin = |i: usize| Admin::new(&addrs[i], SERVICE_ID).with_token(TOKEN).with_timeout(Duration::from_secs(20));
    let asked = admin(0).request_snapshot().await.unwrap();
    // The newest snapshot in its directory, once it's the one asked for or later, as an operator
    // checks by its name: a quorum has it, this node perhaps only in a moment, and perhaps none
    // before it.
    let snapshots = cluster.configs[0].data_dir.join("snapshots");
    let newest = loop {
        let newest = std::fs::read_dir(&snapshots)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == "snapshot"))
            .max();
        let index = |p: &Path| -> u64 { p.file_stem().unwrap().to_str().unwrap().parse().unwrap() };
        if let Some(newest) = newest.filter(|p| index(p) >= asked) {
            break newest;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let backup = dir.path().join("backup.snapshot");
    std::fs::copy(newest, &backup).unwrap();
    // Applied after the backup: lost with the cluster.
    exchange(&mut cluster, &mut client, 101, 150).await;
    for i in 0..3 {
        cluster.kill(i).await;
    }

    let mut restored = cluster.configs[0].clone();
    restored.data_dir = dir.path().join("restored");
    // A learner in the members it's given: restored a voter, else a cluster of one couldn't lead.
    restored.node.raft.members[0].learner = true;
    let (index, _) = driver::restore(&backup, &restored).unwrap();
    assert!(index >= asked, "the snapshot copied, {index}, is at least the one asked for, {asked}");
    let again = driver::restore(&backup, &restored).unwrap_err();
    assert_eq!(again.kind(), io::ErrorKind::AlreadyExists, "a data directory is never overwritten");
    cluster.configs[0] = restored;
    cluster.start(0);

    // The client saw 150 applied, the restored cluster has at most 100 of them: it can't go on.
    let closed = tokio::time::timeout(Duration::from_secs(20), client.recv()).await.unwrap();
    let Some(Event::Closed { reason: CloseReason::Diverged, unapplied, .. }) = closed else { panic!("{closed:?}") };
    assert!((50..=150).contains(&unapplied), "{unapplied} the restored cluster never applied");
    let restored = vec![cluster.configs[0].client_listen.to_string()];
    let mut client = ClusterClient::connect(restored, SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    exchange(&mut cluster, &mut client, 1, 100).await;

    // The old cluster's other two come back, a majority of its three, and elect a leader of their
    // own; the restored one, of another epoch, goes on as it was, and grows.
    for i in 1..3 {
        cluster.start(i);
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    exchange(&mut cluster, &mut client, 101, 150).await;
    assert_eq!(admin(0).status().await.unwrap().members.len(), 1, "it alone");
    cluster.start(3);
    admin(0).add_member(&member(&cluster.addrs, NodeId(4))).await.unwrap();
    exchange(&mut cluster, &mut client, 151, 200).await;
    assert_eq!(admin(0).status().await.unwrap().members.len(), 2);
}

/// With TLS, nodes replicate to each other, and a client and an operator get through; a client
/// without TLS, an operator without a certificate, and one with a node's, don't.
#[cfg(feature = "tls")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cluster_over_tls_takes_only_who_it_should() {
    let dir = tempfile::tempdir().unwrap();
    let certs = dir.path().join("certs");
    std::fs::create_dir(&certs).unwrap();
    certify(&certs, "node");
    certify(&certs, "operator");
    let file = |name: &str| certs.join(name);
    let tls = NodeTls::new(file("node.pem"), file("node.key"), file("node-ca.pem"), file("operator-ca.pem"));
    let mut cluster = Cluster::new(dir.path(), |_| Some(tls.clone()));

    // A hundred messages committed: the peers took each other's appends.
    let gateway = ClientTls::load(&file("node-ca.pem"), None).unwrap();
    let mut client = ClusterClient::connect_tls(
        cluster.client_addrs(),
        SERVICE_ID,
        b"ok".to_vec(),
        Duration::from_millis(500),
        gateway,
    )
    .unwrap();
    exchange(&mut cluster, &mut client, 1, 100).await;
    let mut plain =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(2), plain.recv()).await.is_err(), "no session without TLS");

    let admin = Admin::new(cluster.configs[0].admin_listen.to_string(), SERVICE_ID)
        .with_token(TOKEN)
        .with_timeout(Duration::from_secs(10));
    let operator =
        |cert: &str, key: &str| ClientTls::load(&file("node-ca.pem"), Some((&file(cert), &file(key)))).unwrap();
    let ok = operator("operator.pem", "operator.key");
    assert!(admin.clone().with_tls(ok).request_snapshot().await.unwrap() > 100);
    // Refused at once, not left to time out.
    let refused = [ClientTls::load(&file("node-ca.pem"), None).unwrap(), operator("node.pem", "node.key")];
    for tls in refused {
        let started = std::time::Instant::now();
        let error = admin.clone().with_tls(tls).request_snapshot().await.unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(5), "{error}");
        assert!(matches!(error, AdminError::Denied(_)), "{error:?}");
    }
}

/// TLS turned on over a running cluster, a node at a time, each restarted: every node to
/// `Plain::Dialled`, then `Accepted`, then TLS only; then off again, backwards. Messages are
/// exchanged while each node is down, before it's restarted, so a node restarted and one not yet
/// are the quorum: they talk, or no message is answered. A client on plain TCP is answered until every node takes TLS, one over
/// TLS from then on; with TLS only, a plain client gets no session; and once every node takes
/// plain TCP again, a plain one is answered to the end.
#[cfg(feature = "tls")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tls_is_turned_on_and_off_a_node_at_a_time() {
    use turbofan::tls::Plain;
    let dir = tempfile::tempdir().unwrap();
    let certs = dir.path().join("certs");
    std::fs::create_dir(&certs).unwrap();
    certify(&certs, "node");
    let file = |name: &str| certs.join(name);
    let tls = |plain| {
        let mut tls = NodeTls::new(file("node.pem"), file("node.key"), file("node-ca.pem"), file("node-ca.pem"));
        tls.plain = plain;
        tls
    };
    let mut cluster = Cluster::new(dir.path(), |_| None);
    let (addrs, keepalive) = (cluster.client_addrs(), Duration::from_millis(500));
    let plain_client = || ClusterClient::connect(addrs.clone(), SERVICE_ID, b"ok".to_vec(), keepalive).unwrap();
    let tls_client = || {
        let gateway = ClientTls::load(&file("node-ca.pem"), None).unwrap();
        ClusterClient::connect_tls(addrs.clone(), SERVICE_ID, b"ok".to_vec(), keepalive, gateway).unwrap()
    };
    let (mut client, mut sent) = (plain_client(), 0);
    let steps = [
        Some(tls(Plain::Dialled)),
        Some(tls(Plain::Accepted)),
        Some(tls(Plain::Refused)),
        Some(tls(Plain::Accepted)),
        Some(tls(Plain::Dialled)),
        None,
    ];
    // Each session's messages count from 1, as the service checks.
    for (step, config) in steps.into_iter().enumerate() {
        for i in 0..3 {
            cluster.kill(i).await;
            exchange(&mut cluster, &mut client, sent + 1, sent + 10).await;
            sent += 10;
            cluster.configs[i].tls.clone_from(&config);
            cluster.start(i);
        }
        match step {
            // Every node takes TLS now.
            0 => (client, sent) = (tls_client(), 0),
            2 => {
                let mut plain = plain_client();
                let opened = tokio::time::timeout(Duration::from_secs(2), plain.recv()).await;
                assert!(opened.is_err(), "no session on plain TCP with TLS only");
            }
            // Every node takes plain TCP again.
            3 => (client, sent) = (plain_client(), 0),
            _ => {}
        }
    }
}

/// With TLS on the admin listener only, peers replicate and a client gets through over plain
/// TCP; an operator gets through with its certificate, and not without TLS.
#[cfg(feature = "tls")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tls_on_the_admin_listener_alone() {
    let dir = tempfile::tempdir().unwrap();
    let certs = dir.path().join("certs");
    std::fs::create_dir(&certs).unwrap();
    certify(&certs, "node");
    certify(&certs, "operator");
    let file = |name: &str| certs.join(name);
    let tls = NodeTls::admin_only(file("node.pem"), file("node.key"), file("operator-ca.pem"));
    let mut cluster = Cluster::new(dir.path(), |_| Some(tls.clone()));

    let mut client =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    exchange(&mut cluster, &mut client, 1, 100).await;

    let admin = Admin::new(cluster.configs[0].admin_listen.to_string(), SERVICE_ID)
        .with_token(TOKEN)
        .with_timeout(Duration::from_secs(5));
    let operator = ClientTls::load(&file("node-ca.pem"), Some((&file("operator.pem"), &file("operator.key")))).unwrap();
    assert!(admin.clone().with_tls(operator).request_snapshot().await.unwrap() > 100);
    assert!(admin.request_snapshot().await.is_err(), "an operator without TLS");
}

/// Without an admin CA, an operator over TLS presents no certificate, and its token says who it
/// is: one with the token gets through, one without it doesn't.
#[cfg(feature = "tls")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tls_without_an_admin_ca_takes_operators_by_their_token() {
    let dir = tempfile::tempdir().unwrap();
    let certs = dir.path().join("certs");
    std::fs::create_dir(&certs).unwrap();
    certify(&certs, "node");
    let file = |name: &str| certs.join(name);
    let mut tls = NodeTls::admin_only(file("node.pem"), file("node.key"), file("node-ca.pem"));
    tls.admin_ca = None;
    let mut cluster = Cluster::new(dir.path(), |_| Some(tls.clone()));
    let mut client =
        ClusterClient::connect(cluster.client_addrs(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500)).unwrap();
    exchange(&mut cluster, &mut client, 1, 100).await;

    let no_cert = ClientTls::load(&file("node-ca.pem"), None).unwrap();
    let admin = Admin::new(cluster.configs[0].admin_listen.to_string(), SERVICE_ID)
        .with_tls(no_cert)
        .with_timeout(Duration::from_secs(5));
    assert!(admin.clone().with_token(TOKEN).request_snapshot().await.unwrap() > 100);
    let error = admin.with_token(b"wrong").request_snapshot().await.unwrap_err();
    assert!(matches!(error, AdminError::Denied(_)), "{error:?}");
}

/// With `peer_ids`, each node's certificate names its node ID: nodes 1 and 2, whose do, replicate
/// to each other; node 3, given a certificate naming node 1, is taken by neither, nor reached.
#[cfg(feature = "tls")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peer_ids_take_a_peer_only_as_the_node_its_certificate_names() {
    let dir = tempfile::tempdir().unwrap();
    let certs = dir.path().join("certs");
    std::fs::create_dir(&certs).unwrap();
    let names = [("node-1", &["node-1.turbofan"][..]), ("node-2", &["node-2.turbofan"][..])];
    certify_named(&certs, "node", &names);
    let file = |name: &str| certs.join(name);
    let tls = |id: NodeId| {
        // Node 3 with node 1's certificate, as if misissued or stolen.
        let cert = if id == NodeId(2) { "node-2" } else { "node-1" };
        let mut tls =
            NodeTls::new(file(&format!("{cert}.pem")), file(&format!("{cert}.key")), file("node-ca.pem"), file("x"));
        (tls.admin_ca, tls.peer_ids) = (None, true);
        Some(tls)
    };
    let mut cluster = Cluster::new(dir.path(), tls);

    let gateway = ClientTls::load(&file("node-ca.pem"), None).unwrap();
    let mut client = ClusterClient::connect_tls(
        cluster.client_addrs()[..2].to_vec(),
        SERVICE_ID,
        b"ok".to_vec(),
        Duration::from_millis(500),
        gateway.clone(),
    )
    .unwrap();
    exchange(&mut cluster, &mut client, 1, 100).await;

    let admin = Admin::new(cluster.configs[0].admin_listen.to_string(), SERVICE_ID)
        .with_token(TOKEN)
        .with_tls(gateway)
        .with_timeout(Duration::from_secs(10));
    let status = admin.status().await.unwrap();
    let matched = |id| status.members.iter().find(|m| m.id == id).unwrap().matched;
    assert!(status.leader != NodeId(3));
    assert!(matched(NodeId(1)) > 100 && matched(NodeId(2)) > 100, "{status:?}");
    assert_eq!(matched(NodeId(3)), 0, "node 3 was reached");
}

/// A certificate and CA rewritten in place are loaded again: after the node's files are swapped
/// for a new CA's, a client trusting only the new CA gets through, and one trusting only the old
/// doesn't.
#[cfg(feature = "tls")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tls_files_rewritten_are_loaded_again() {
    let dir = tempfile::tempdir().unwrap();
    let (certs, rotated) = (dir.path().join("certs"), dir.path().join("rotated"));
    std::fs::create_dir(&certs).unwrap();
    std::fs::create_dir(&rotated).unwrap();
    certify(&certs, "node");
    certify(&rotated, "node");
    let file = |name: &str| certs.join(name);
    let mut tls = NodeTls::new(file("node.pem"), file("node.key"), file("node-ca.pem"), file("node-ca.pem"));
    tls.reload_every = Duration::from_millis(100);
    let mut cluster = Cluster::new(dir.path(), |_| Some(tls.clone()));
    let addrs = cluster.client_addrs();
    let client = |ca: &Path| {
        let tls = ClientTls::load(ca, None).unwrap();
        ClusterClient::connect_tls(addrs.clone(), SERVICE_ID, b"ok".to_vec(), Duration::from_millis(500), tls).unwrap()
    };
    let old_ca = dir.path().join("old-ca.pem");
    std::fs::copy(file("node-ca.pem"), &old_ca).unwrap();
    let mut before = client(&old_ca);
    exchange(&mut cluster, &mut before, 1, 50).await;

    for name in ["node.pem", "node.key", "node-ca.pem"] {
        std::fs::copy(rotated.join(name), file(name)).unwrap();
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mut after = client(&file("node-ca.pem"));
    exchange(&mut cluster, &mut after, 1, 50).await;
    let mut stale = client(&old_ca);
    assert!(tokio::time::timeout(Duration::from_secs(2), stale.recv()).await.is_err(), "the old CA still taken");
}
