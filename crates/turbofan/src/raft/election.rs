//! Elections: pre-vote, votes and their quorum, standing and stepping down, and doubt.

use super::*;

impl Raft {
    pub(super) fn on_request_vote(&mut self, from: NodeId, m: &wire::RequestVoteRef<'_>, now: u64) {
        let pre_vote = m.pre_vote() == 1;
        let ask = Ask {
            term: m.term(),
            last_term: m.last_term(),
            last_index: m.last_index(),
            pre_vote,
            handover: m.handover() == Some(1),
            from: from.0,
        };
        let me = Voter {
            term: self.meta.term,
            vote: self.meta.vote.map(|v| v.0),
            last_term: self.last_term(),
            last_index: self.last_index(),
            knows: !self.members().is_empty() || self.last_index() > 0,
            leads: self.role == Role::Leader,
            leader_seen: self.leader_seen_at.is_some_and(|at| at + nanos(self.config.election_timeout) > now),
        };
        let (newer, granted) = ballot(&ask, &me);
        if !pre_vote {
            if newer {
                self.become_follower(m.term(), now);
            }
            if granted && self.meta.vote.is_none() {
                self.meta.vote = Some(from);
                self.persist_meta();
            }
            if granted {
                self.reset_election(now);
            }
        }
        let doubt = u8::from(self.doubt.is_some());
        let (term, granted, pre_vote) = (self.meta.term, u8::from(granted), u8::from(pre_vote));
        let vote = wire::Vote { term, granted, pre_vote, doubt, round: m.round().unwrap_or(0) };
        self.send(from, &vote);
    }

    pub(super) fn on_vote(&mut self, from: NodeId, m: &wire::VoteRef<'_>, now: u64) {
        if m.term() > self.meta.term && m.granted() == 0 {
            self.become_follower(m.term(), now);
            return;
        }
        let counts = match self.role {
            // An older node's, without a round, counts in any.
            Role::PreCandidate => m.pre_vote() == 1 && m.round().is_none_or(|round| round == self.round),
            Role::Candidate => m.pre_vote() == 0 && m.term() == self.meta.term,
            Role::Follower | Role::Leader => false,
        };
        if !counts || m.granted() == 0 || self.votes.contains(&from) || !self.is_voter(from) {
            return;
        }
        self.votes.push(from);
        self.doubted += usize::from(m.doubt() == Some(1));
        if self.won() {
            if self.role == Role::PreCandidate {
                self.become_candidate(now, false);
            } else {
                self.become_leader(now);
            }
        }
    }

    pub(super) fn start_pre_vote(&mut self, now: u64) {
        self.role = Role::PreCandidate;
        self.leader = None;
        // Only the voters' votes count: its own too, if it's one.
        self.votes = if self.is_voter(self.config.id) { vec![self.config.id] } else { Vec::new() };
        self.doubted = usize::from(self.doubt.is_some() && !self.votes.is_empty());
        self.reset_election(now);
        assert!(now > self.round || self.round == 0, "a pre-vote round named twice");
        self.round = now;
        let request = wire::RequestVote {
            term: self.meta.term + 1,
            candidate: self.config.id.0,
            last_index: self.last_index(),
            last_term: self.last_term(),
            pre_vote: 1,
            round: now,
            handover: 0,
        };
        for i in 0..self.peers.len() {
            self.send(self.peers[i].id, &request);
        }
        if self.won() {
            self.become_candidate(now, false);
        }
    }

    /// Stands for election; with `handover`, handed the leadership by its leader (`TimeoutNow`),
    /// which voters that hear a leader vote for all the same.
    pub(super) fn become_candidate(&mut self, now: u64, handover: bool) {
        self.role = Role::Candidate;
        self.forget_stop();
        self.meta = Meta { term: self.meta.term + 1, vote: Some(self.config.id) };
        self.persist_meta();
        // Only the voters' votes count: its own too, if it's one.
        self.votes = if self.is_voter(self.config.id) { vec![self.config.id] } else { Vec::new() };
        self.doubted = usize::from(self.doubt.is_some() && !self.votes.is_empty());
        self.reset_election(now);
        let request = wire::RequestVote {
            term: self.meta.term,
            candidate: self.config.id.0,
            last_index: self.last_index(),
            last_term: self.last_term(),
            pre_vote: 0,
            round: 0,
            handover: u8::from(handover),
        };
        for i in 0..self.peers.len() {
            self.send(self.peers[i].id, &request);
        }
        if self.won() {
            self.become_leader(now);
        }
    }

    pub(super) fn become_leader(&mut self, now: u64) {
        assert_eq!(self.meta.vote, Some(self.config.id));
        self.role = Role::Leader;
        self.leader = Some(self.config.id);
        self.peers.clear();
        self.rebuild_peers();
        self.heartbeat_at = now;
        self.out.became_leader = true;
        self.out.elections.push(Election::Won { term: self.meta.term });
    }

    pub(super) fn become_follower(&mut self, term: u64, now: u64) {
        assert!(term >= self.meta.term);
        if term > self.meta.term {
            self.meta = Meta { term, vote: None };
            self.persist_meta();
            self.leader = None;
            self.forget_stop();
        }
        if self.role == Role::Leader {
            self.leader = None;
            self.drop_change();
            self.transfer = None;
            self.proposed_at.clear();
            self.unpersisted.clear();
            self.unapplied.clear();
            self.uncommitted_bytes = 0;
            self.drop_reads();
        }
        self.role = Role::Follower;
        self.votes.clear();
        self.reset_election(now);
    }

    /// Has the term and vote persisted: in one write with those just before, not yet handed out, as
    /// when it takes a candidate's term and votes for it, for each is a sync the vote waits for.
    pub(super) fn persist_meta(&mut self) {
        if let Some(Persist::Meta(last)) = self.out.persist.last_mut() {
            *last = self.meta;
        } else {
            self.out.persist.push(Persist::Meta(self.meta));
        }
    }

    /// A follower told to stop, but short of the snapshot it was to stop with, carries on in a
    /// new term: that shutdown was its leader's, and the cluster has been started since, or
    /// another leader elected. Else it stops when, much later, it gets a snapshot that far. A
    /// leader keeps its own: it answered that it's shut down.
    fn forget_stop(&mut self) {
        if self.role != Role::Leader {
            self.stop = None;
        }
    }

    /// A majority of the voters.
    pub(super) fn quorum(&self) -> usize {
        quorum(self.voters())
    }

    pub(super) fn won(&self) -> bool {
        won(self.votes.len(), self.voters(), self.doubted)
    }

    /// The log, as of an entry or snapshot of `term`, has everything this node could have
    /// acknowledged before it restarted in doubt, if that's a later term.
    pub(super) fn trust(&mut self, term: u64) {
        if self.doubt.is_some_and(|since| term > since) {
            self.end_doubt();
        }
    }

    /// The log has everything this node could have acknowledged before it restarted in doubt.
    pub(super) fn end_doubt(&mut self) {
        if self.doubt.take().is_some() {
            self.out.persist.push(Persist::Trust);
        }
    }

    pub(super) fn reset_election(&mut self, now: u64) {
        // xorshift64: deterministic jitter, so a seed replays a run exactly.
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        let timeout = nanos(self.config.election_timeout);
        self.election_at = now + timeout + self.rng % timeout;
    }
}

/// A request for a vote, or a pre-vote, as [`ballot`] weighs it.
pub(super) struct Ask {
    pub(super) term: u64,
    pub(super) last_term: u64,
    pub(super) last_index: u64,
    pub(super) pre_vote: bool,
    /// The candidate's leader handed over to it (`TimeoutNow`).
    pub(super) handover: bool,
    pub(super) from: u8,
}

/// This node, as [`ballot`] weighs a request.
pub(super) struct Voter {
    pub(super) term: u64,
    pub(super) vote: Option<u8>,
    pub(super) last_term: u64,
    pub(super) last_index: u64,
    /// It has members or a log.
    pub(super) knows: bool,
    pub(super) leads: bool,
    /// It has heard a leader within an election timeout.
    pub(super) leader_seen: bool,
}

/// What a node does with a request for its vote: whether it takes the candidate's term, and
/// whether it grants the vote. Pure, like [`won`], for `aeneas/` to prove.
///
/// A node joining with nothing (perhaps wiped, and started again under its old ID) doesn't vote:
/// with no log, its vote could elect a removed node, standing in members the cluster has left.
/// One with members or a log votes, even before it's among them, as Raft has a new member do; its
/// log then turns a stale candidate down. A member being added may have the log before the entry
/// that adds it, and so no members: its vote may be one an election needs, the voters in doubt
/// taking every member's. A pre-vote takes no term, and is granted only if no
/// leader is heard. Leader stickiness (the Raft thesis, §4.2.3): within an election timeout of
/// hearing a leader, a candidate it didn't hand over to is refused, its term not taken. Every ack
/// promised this ([`wire::AppendAck::lease_window`]): a read lease counts on it. A leader votes as
/// it always has: standing down, it gives up its lease.
pub(super) fn ballot(ask: &Ask, me: &Voter) -> (bool, bool) {
    let up_to_date =
        me.knows && (ask.last_term > me.last_term || ask.last_term == me.last_term && ask.last_index >= me.last_index);
    if ask.pre_vote {
        return (false, ask.term > me.term && up_to_date && !me.leads && !me.leader_seen);
    }
    if me.leader_seen && !me.leads && !ask.handover {
        return (false, false);
    }
    let newer = ask.term > me.term;
    // Taking a newer term, it hasn't voted in it.
    let free = match me.vote {
        None => true,
        Some(v) => newer || v == ask.from,
    };
    (newer, ask.term >= me.term && free && up_to_date)
}

/// A majority of `voters`. Pure, like [`won`], for `aeneas/` to prove.
pub(super) fn quorum(voters: usize) -> usize {
    voters / 2 + 1
}

/// `votes` of `voters`, `doubted` of them in doubt, win an election: a majority, and one more for
/// each voter in doubt. Or from three voters, every member's: one that holds what a doubter
/// dropped is among them, even a change of members it dropped (committed with two of the voters
/// it added one to, if three). Not below: two voters, and one doubts, the voter its dropped tail
/// added may be the only other to hold what was committed, and neither of them is asked (a
/// nightly simulation's seed 445203634240196).
pub(super) fn won(votes: usize, voters: usize, doubted: usize) -> bool {
    let need = quorum(voters) + doubted;
    votes >= if voters >= 3 || doubted == 0 { need.min(voters) } else { need }
}
