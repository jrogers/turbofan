use turbofan::wire;

use super::*;

fn answered(sim: &Sim) -> u64 {
    sim.clients.iter().map(|c| c.before + c.answered).sum()
}

/// A run with every kind of action in it, advanced `step` microseconds at a time.
fn eventful(step: u32) -> String {
    let mut sim = Sim::new(7, 5);
    let actions =
        [(0, 1, 0), (7, 40, 0), (8, 5, 0), (9, 20, 0), (3, 2, 3), (1, 1, 0), (10, 1, 0), (2, 4, 0), (4, 0, 0)];
    for (op, a, b) in actions.into_iter().chain([(5, 0, 0), (6, 0, 0)]) {
        let mut left = 700_001;
        while left > 0 {
            let next = step.min(left);
            sim.advance(next);
            left -= next;
        }
        sim.act(op, a, b);
    }
    sim.state()
}

/// So a link replays a run, however the page's frames fell.
#[test]
fn a_run_is_the_same_however_its_advanced() {
    let whole = eventful(700_001);
    assert_eq!(whole, eventful(16_667));
    assert_eq!(whole, eventful(4_999));
}

/// Through crashes, cuts, loss and reordering, every check holds, and once they stop every message
/// sent is answered and every node has applied the same.
#[test]
fn a_cluster_recovers_from_its_faults() {
    for seed in 0..10 {
        let mut sim = Sim::new(seed, [3, 5, 7][usize::try_from(seed % 3).unwrap()]);
        sim.act(7, 50, 0);
        sim.act(8, 10, 0);
        sim.act(9, 30, 0);
        sim.act(10, 1, 0);
        sim.advance(60_000_000);
        for (op, a) in [(10, 0), (8, 0), (9, 0), (7, 0)] {
            sim.act(op, a, 0);
        }
        sim.advance(10_000_000);
        let applied: Vec<u64> =
            sim.cluster.ids().iter().map(|&id| sim.cluster.service(id).unwrap().applied()).collect();
        assert!(applied.iter().all(|&a| a == applied[0]), "seed {seed}: {applied:?}");
        assert!(applied[0] > 1000, "seed {seed}: the cluster got little done: {applied:?}");
        assert!(sim.clients.iter().all(|c| c.sent == c.answered), "seed {seed}: {:?}", sim.clients);
        assert!(sim.history.lock().unwrap().checked() > applied[0], "seed {seed}: the nodes weren't compared");
    }
}

/// Faults of its own come one at a time, each for between half a second and two, and as far apart as
/// [`Sim::tick`] says, to every node; and none come once they're turned off.
#[test]
fn random_faults_come_and_go() {
    let tick = u32::try_from(TICK_MICROS).unwrap();
    let mut sim = Sim::new(2, 3);
    sim.act(10, 1, 0);
    let (mut lengths, mut pauses, mut crashed, mut isolated) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut going_on, mut since) = (false, None);
    for _ in 0..40_000 {
        sim.advance(tick);
        if sim.fault.is_some() == going_on {
            continue;
        }
        going_on = !going_on;
        match sim.fault {
            Some(Fault::Crashed(node)) => crashed.push(node),
            Some(Fault::Isolated(node)) => isolated.push(node),
            None => {}
        }
        if let Some(since) = since.replace(sim.now()) {
            if going_on { &mut pauses } else { &mut lengths }.push(sim.now() - since);
        }
    }
    assert!(pauses.len() > 50, "{} faults", pauses.len());
    assert!(lengths.iter().all(|l| (500_000..=2_000_000 + TICK_MICROS).contains(l)), "{lengths:?}");
    assert!(pauses.iter().all(|p| (400_000..=1_200_000 + TICK_MICROS).contains(p)), "{pauses:?}");
    for node in sim.cluster.ids() {
        assert!(crashed.contains(&node) && isolated.contains(&node), "node {node} had no fault of a kind");
    }
    sim.act(10, 0, 0);
    sim.advance(3_000_000);
    assert!(sim.fault.is_none(), "the last one ends");
    for _ in 0..1_000 {
        sim.advance(tick);
        assert!(sim.fault.is_none(), "turned off");
    }
}

/// Every link is whole again, the leader hands over, and it takes a snapshot, when asked.
#[test]
fn links_heal_the_leader_hands_over_and_takes_a_snapshot() {
    let mut sim = Sim::new(1, 5);
    sim.act(2, 1, 0);
    sim.act(3, 4, 5);
    sim.act(4, 0, 0);
    let ids = sim.cluster.ids();
    assert!(ids.iter().all(|&a| ids.iter().all(|&b| !sim.cluster.is_cut(a, b))));

    sim.advance(1_000_000);
    let led = sim.cluster.leader().unwrap();
    let term = sim.cluster.raft(led).unwrap().term();
    sim.advance(1_000_000);
    assert_eq!(sim.cluster.leader(), Some(led), "until asked");
    sim.act(5, 0, 0);
    sim.advance(1_000_000);
    let leader = sim.cluster.leader().unwrap();
    assert_ne!(leader, led);
    assert_eq!(sim.cluster.raft(leader).unwrap().term(), term + 1);

    // Each node takes its own at a different index: only one asked for is at the same on all. With
    // nothing sent, none is its own.
    sim.act(7, 0, 0);
    sim.advance(1_000_000);
    let snapshots = |sim: &Sim| -> Vec<u64> {
        sim.cluster.ids().iter().map(|&id| sim.cluster.raft(id).unwrap().snapshot_index()).collect()
    };
    let before = snapshots(&sim);
    sim.act(6, 0, 0);
    sim.advance(1_000_000);
    let after = snapshots(&sim);
    assert!(after.iter().all(|&i| i == after[0] && i > *before.iter().max().unwrap()), "{before:?}, {after:?}");
}

/// Messages between nodes are lost, and late, only when asked, each on its own.
#[test]
fn messages_are_lost_and_late_when_asked() {
    let tick = u32::try_from(TICK_MICROS).unwrap();
    for (loss, jitter) in [(0, 0), (20, 0), (0, 30)] {
        let mut sim = Sim::new(1, 3);
        sim.act(8, loss, 0);
        sim.act(9, jitter, 0);
        let (mut lost, mut late) = (false, false);
        for _ in 0..400 {
            sim.advance(tick);
            for m in sim.cluster.in_flight().filter(|m| m.sent > Duration::from_millis(500)) {
                lost |= m.lost;
                late |= matches!((m.from, m.to), (End::Node(_), End::Node(_))) && m.arrives - m.sent > NETWORK_LATENCY;
            }
        }
        assert_eq!((lost, late), (loss > 0, jitter > 0), "{loss}% lost, {jitter} ms late");
    }
}

/// Clients send at the rate asked, whatever part of a message is left over from tick to tick.
#[test]
fn clients_send_at_the_rate() {
    let mut sim = Sim::new(1, 3);
    sim.act(7, 70, 0);
    sim.advance(1_000_000);
    assert!(sim.clients.iter().all(|c| c.sent == 70), "{:?}", sim.clients);
}

/// A client whose session closes goes on on another, counting from what it had answered, and a
/// message to its old session is no one's.
#[test]
fn a_client_goes_on_on_a_new_session() {
    let mut sim = Sim::new(1, 3);
    sim.advance(2_000_000);
    let old = sim.clients[1].id;
    assert_eq!(sim.end_number(End::Client(old)), Some(102));
    sim.cluster.close(old);
    sim.advance(2_000_000);
    let client = &sim.clients[1];
    assert!(client.id != old && client.before > 0 && client.answered > 0, "{client:?}");
    let (sent, answered) = (client.before + client.sent, client.before + client.answered);
    assert!(answered > 30, "what it had answered is counted still: {client:?}");
    assert!(sim.state().contains(&format!(r#"{{"sent":{sent},"answered":{answered}}}"#)));
    assert_eq!(sim.end_number(End::Client(client.id)), Some(102));
    assert_eq!(sim.end_number(End::Client(old)), None);
}

/// The state says who leads, follows and stands, which links are cut, and lists its parts as JSON
/// does.
#[test]
fn the_state_is_what_the_cluster_is() {
    let mut sim = Sim::new(1, 3);
    let state = sim.state();
    for id in sim.cluster.ids() {
        let role = if sim.cluster.leader() == Some(id) { "leader" } else { "follower" };
        let comma = if id == NodeId(1) { "[" } else { "," };
        assert!(state.contains(&format!(r#"{comma}{{"id":{id},"role":"{role}""#)), "{state}");
    }
    let none = r#"{"sent":0,"answered":0}"#;
    assert!(state.contains(&format!(r#""clients":[{none},{none},{none}],"cuts":[],"#)), "{state}");
    sim.act(3, 3, 2);
    sim.act(3, 1, 3);
    assert!(sim.state().contains(r#""cuts":[[1,3],[2,3]],"#), "{}", sim.state());
    // Cut off from both, node 3 stands, and can't win.
    sim.advance(2_000_000);
    assert!(sim.state().contains(r#"{"id":3,"role":"candidate""#), "{}", sim.state());
}

/// Each message is named as the page's legend has it.
#[test]
fn messages_are_named() {
    macro_rules! named {
        ($name:literal, $message:expr) => {{
            let mut frame = Vec::new();
            codec::encode_frame(&$message, &mut frame).unwrap();
            assert_eq!(kind(&frame), $name);
        }};
    }
    let append = wire::AppendEntries {
        term: 1,
        leader: 1,
        prev_index: 0,
        prev_term: 0,
        commit: 0,
        count: 0,
        last_index: 0,
        read_round: 0,
        entries: &[],
    };
    named!("heartbeat", append);
    named!("append", wire::AppendEntries { count: 1, ..append });
    named!(
        "ack",
        wire::AppendAck {
            term: 1,
            success: 1,
            index: 1,
            snapshot_index: 0,
            protocol: 0,
            service_version: 0,
            prev_index: 0,
            read_round: 0,
            lease_window: 0,
        }
    );
    named!("ack", wire::SnapshotAck { term: 1, offset: 0, index: 1 });
    let (last_index, last_term) = (1, 1);
    named!(
        "vote",
        wire::RequestVote { term: 1, candidate: 1, last_index, last_term, pre_vote: 0, round: 0, handover: 0 }
    );
    named!("vote", wire::Vote { term: 1, granted: 1, pre_vote: 0, doubt: 0, round: 0 });
    named!("vote", wire::TimeoutNow { term: 1 });
    named!(
        "snapshot",
        wire::InstallSnapshot {
            term: 1,
            leader: 1,
            last_index,
            last_term,
            offset: 0,
            done: 1,
            checksum: 0,
            member: &[],
            chunk: &[],
        }
    );
    named!("client", wire::Message { session: 1, client_seq: 1, payload: &[] });
    named!("client", wire::Egress { session: 1, egress_seq: 1, applied_seq: 1, payload: &[] });
    named!("other", wire::Stop { term: 1, index: 1 });
}

/// A cluster without a majority answers nothing, and its clients carry on once it has one, long after.
#[test]
fn clients_come_back_after_an_outage() {
    let mut sim = Sim::new(1, 3);
    sim.advance(1_000_000);
    sim.act(0, 1, 0);
    sim.act(0, 2, 0);
    sim.advance(500_000);
    let before = answered(&sim);
    sim.advance(20_000_000);
    assert_eq!(answered(&sim), before);
    sim.act(1, 1, 0);
    sim.act(1, 2, 0);
    sim.advance(5_000_000);
    assert!(answered(&sim) > before);
}

/// As a link someone changed might ask.
#[test]
fn actions_that_make_no_sense_do_nothing() {
    let mut sim = Sim::new(1, 3);
    let before = sim.state();
    for op in [0, 1, 2, 3, 11, 12, u32::MAX] {
        for a in [0, 4, 256, u32::MAX] {
            sim.act(op, a, a);
        }
    }
    sim.act(3, 1, 1);
    assert_eq!(sim.state(), before);
    assert_eq!(Sim::new(1, 0).cluster.ids().len(), 1);
    assert_eq!(Sim::new(1, u32::MAX).cluster.ids().len(), MAX_MEMBERS);
}

/// Random faults leave a node down that someone crashed.
#[test]
fn random_faults_leave_a_crashed_node_down() {
    let mut sim = Sim::new(3, 5);
    sim.act(0, 1, 0);
    sim.act(10, 1, 0);
    for _ in 0..600 {
        sim.advance(100_000);
        assert!(sim.cluster.raft(NodeId(1)).is_none());
    }
}

/// A node that rejoins has its own links back, and no other's.
#[test]
fn a_node_rejoins_alone() {
    let mut sim = Sim::new(1, 5);
    sim.act(3, 4, 5);
    sim.act(2, 1, 0);
    assert!((2..=5).all(|other| sim.cluster.is_cut(NodeId(1), NodeId(other))));
    sim.act(11, 1, 0);
    assert!((2..=5).all(|other| !sim.cluster.is_cut(NodeId(1), NodeId(other))));
    assert!(sim.cluster.is_cut(NodeId(4), NodeId(5)));
}
