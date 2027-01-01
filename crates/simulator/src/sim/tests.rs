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

/// A cluster without a majority answers nothing, and carries on, on new sessions, once it has one
/// long after.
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
