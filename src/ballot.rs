//! The authoritative **ballot box** for one shard of the electorate — the deterministic consensus
//! core, fully unit-tested, with no mesh I/O.
//!
//! ## The guarantee a CRDT provably cannot give
//!
//! A live poll's defining rule is **one counted vote per identity** (changeable: switching options
//! *moves* your single vote, never adds one). That is exactly the rule a CRDT cannot enforce:
//!
//! * A grow-only counter (`GCounter`) per option converges, but nothing stops one identity
//!   incrementing two options, or the same identity being double-counted after a partition heals —
//!   there is no global "this identity already voted" invariant a merge can preserve.
//! * A last-write-wins register *per voter* gets you switchable single votes **only if** every voter
//!   has exactly one register and writes only its own — but then the *tally* (sum over voters) is not
//!   a CRDT you can merge two partial copies of without re-scanning every voter, and a malicious peer
//!   can fabricate registers for identities that never voted. Uniqueness across the *whole*
//!   electorate is a global-agreement property, not a convergence property.
//!
//! CE gives the missing piece two ways, both used here:
//!
//! 1. **Authoritative single writer per shard.** Each voter NodeId is rendezvous-hashed to exactly
//!    one shard (see [`crate::shard`]); that shard's host is the sole writer of that voter's ballot.
//!    Because a voter maps to one shard only, "at most one ballot per identity" holds **globally**
//!    with no cross-shard coordination — the [`BallotBox`] here is the per-shard authority that
//!    enforces it. Identity is the node-authenticated sender NodeId, never the payload, so a client
//!    cannot vote as someone else or stuff the box under fake ids.
//! 2. **Chain-sealed result.** The reduced global tally is sealed against the PoW chain
//!    ([`crate::consensus`]) so the *count itself* is tamper-evident and verifiable by a stranger.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

/// Why a vote was not accepted. Returned by [`BallotBox::vote`] so the host can answer the voter and
/// the tests can assert the exact rule that fired.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reject {
    /// The option index is outside the poll's option range.
    BadOption,
    /// The voter already holds exactly this option — a no-op re-vote (no tally change).
    NoOp,
}

/// One identity's authoritative ballot: the option it currently holds, the monotonic write sequence
/// of its latest accepted (re)vote, and the authoritative tick at which it last changed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ballot {
    /// The option index this identity currently votes for.
    pub option: u32,
    /// Monotonic write sequence the authority assigned to the latest accepted change. Higher = more
    /// recent; lets a client/standby ignore stale out-of-order frames.
    pub seq: u64,
    /// Authoritative tick at which this ballot last changed.
    pub at_tick: u64,
}

/// The authoritative ballot box for one shard: every voter NodeId mapped to its single [`Ballot`],
/// plus the shard's authoritative clock and write counter. Deterministic — equal boxes evolve
/// identically given the same vote stream — which is what makes a re-host (failover) seamless and the
/// reduced tally reproducible.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct BallotBox {
    /// Which shard of the electorate this box is the authority for.
    pub shard: u32,
    /// Total number of shards the electorate is split into (so a box can self-check its assignment).
    pub shard_count: u32,
    /// Number of options in the poll — the width of every emitted tally vector.
    pub options: u32,
    /// Authoritative tick counter, advanced once per host loop tick.
    pub tick: u64,
    /// Next write sequence to assign; strictly increasing across every accepted (re)vote.
    pub next_seq: u64,
    /// Each voter NodeId -> its single current ballot. THE one-vote-per-identity invariant: at most
    /// one entry per identity, in this shard, and a voter maps to exactly one shard globally.
    pub ballots: HashMap<String, Ballot>,
}

impl BallotBox {
    /// A fresh, empty ballot box for shard `shard` of `shard_count`, over a poll with `options`.
    pub fn new(shard: u32, shard_count: u32, options: u32) -> Self {
        BallotBox { shard, shard_count, options, ..Default::default() }
    }

    /// Advance the authoritative clock by one tick.
    pub fn advance(&mut self) {
        self.tick = self.tick.saturating_add(1);
    }

    /// Cast or switch `voter`'s vote to `option`, enforcing the poll's option range and the
    /// **single-vote** invariant: an identity already present simply has its one ballot moved to the
    /// new option (the old option implicitly loses a count when the tally is recomputed), never a
    /// second ballot. Returns the assigned write sequence on a real change.
    ///
    /// Identity is the caller-supplied authenticated NodeId, so a client cannot stuff the box.
    pub fn vote(&mut self, voter: &str, option: u32) -> Result<u64, Reject> {
        if option >= self.options {
            return Err(Reject::BadOption);
        }
        if let Some(existing) = self.ballots.get(voter)
            && existing.option == option
        {
            return Err(Reject::NoOp);
        }
        let seq = self.next_seq;
        self.next_seq += 1;
        self.ballots.insert(voter.to_string(), Ballot { option, seq, at_tick: self.tick });
        Ok(seq)
    }

    /// Drop `voter`'s ballot entirely (they left and asked to be uncounted). Returns true if a ballot
    /// was removed. Most polls keep votes after a voter disconnects; this exists for explicit
    /// withdrawal and is exercised by the wire's `withdraw` message.
    pub fn withdraw(&mut self, voter: &str) -> bool {
        self.ballots.remove(voter).is_some()
    }

    /// The current option a voter holds, if any.
    pub fn current(&self, voter: &str) -> Option<u32> {
        self.ballots.get(voter).map(|b| b.option)
    }

    /// Number of distinct identities that have voted in this shard.
    pub fn voter_count(&self) -> usize {
        self.ballots.len()
    }

    /// **Map step:** reduce this shard's ballots to a partial [`Tally`] — a per-option count vector.
    /// Each identity contributes exactly one to its current option, so the partial tally's sum equals
    /// [`voter_count`](Self::voter_count): the one-vote-per-identity invariant is visible in the math.
    pub fn partial_tally(&self) -> Tally {
        let mut counts = vec![0u64; self.options as usize];
        for b in self.ballots.values() {
            if let Some(slot) = counts.get_mut(b.option as usize) {
                *slot += 1;
            }
        }
        Tally { options: self.options, counts }
    }
}

/// A per-option count vector — the unit of the map/reduce. A shard emits a **partial** tally over its
/// slice of voters; the reducer **sums** partials slot-wise into the **global** tally. Summation is
/// associative and commutative, so partials may be reduced in any order and in parallel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tally {
    /// Number of options (length of `counts`).
    pub options: u32,
    /// Count per option index.
    pub counts: Vec<u64>,
}

impl Tally {
    /// A zeroed tally of `options` slots — the reduce identity element.
    pub fn empty(options: u32) -> Self {
        Tally { options, counts: vec![0u64; options as usize] }
    }

    /// Total votes across all options (the global voter count once fully reduced).
    pub fn total(&self) -> u64 {
        self.counts.iter().sum()
    }

    /// **Reduce step:** fold another partial tally into this one, slot-wise. Associative and
    /// commutative — the property that lets shard partials be summed in any order / in parallel.
    /// Tallies of differing width are reconciled to the wider one (defensive; honest shards match).
    pub fn merge(&mut self, other: &Tally) {
        if other.counts.len() > self.counts.len() {
            self.counts.resize(other.counts.len(), 0);
            self.options = other.options.max(self.options);
        }
        for (i, c) in other.counts.iter().enumerate() {
            self.counts[i] = self.counts[i].saturating_add(*c);
        }
    }

    /// The leading option index (highest count; ties broken by lowest index), or `None` if no votes.
    pub fn leader(&self) -> Option<u32> {
        self.counts
            .iter()
            .enumerate()
            .filter(|&(_, &c)| c > 0)
            .max_by(|a, b| a.1.cmp(b.1).then_with(|| b.0.cmp(&a.0)))
            .map(|(i, _)| i as u32)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_vote_is_counted_once() {
        let mut bb = BallotBox::new(0, 1, 4);
        assert_eq!(bb.vote("alice", 2).unwrap(), 0);
        assert_eq!(bb.current("alice"), Some(2));
        assert_eq!(bb.voter_count(), 1);
        let t = bb.partial_tally();
        assert_eq!(t.counts, vec![0, 0, 1, 0]);
        assert_eq!(t.total(), 1);
    }

    #[test]
    fn switching_moves_the_single_vote_never_adds_one() {
        // The defining poll guarantee, and the CRDT-impossible part: an identity always counts once.
        let mut bb = BallotBox::new(0, 1, 4);
        bb.vote("alice", 0).unwrap();
        bb.vote("alice", 3).unwrap(); // switch
        assert_eq!(bb.voter_count(), 1, "still ONE ballot for alice");
        let t = bb.partial_tally();
        assert_eq!(t.counts, vec![0, 0, 0, 1], "the single vote moved to option 3");
        assert_eq!(t.total(), 1, "total never grew");
    }

    #[test]
    fn re_voting_the_same_option_is_a_noop() {
        let mut bb = BallotBox::new(0, 1, 4);
        bb.vote("alice", 1).unwrap();
        assert_eq!(bb.vote("alice", 1), Err(Reject::NoOp));
        assert_eq!(bb.next_seq, 1, "a no-op consumes no sequence number");
    }

    #[test]
    fn bad_option_is_rejected_and_mutates_nothing() {
        let mut bb = BallotBox::new(0, 1, 4);
        assert_eq!(bb.vote("alice", 4), Err(Reject::BadOption));
        assert_eq!(bb.voter_count(), 0);
        assert_eq!(bb.next_seq, 0);
    }

    #[test]
    fn seq_is_monotonic_across_voters_and_switches() {
        let mut bb = BallotBox::new(0, 1, 4);
        let s0 = bb.vote("alice", 0).unwrap();
        let s1 = bb.vote("bob", 1).unwrap();
        let s2 = bb.vote("alice", 2).unwrap(); // switch
        assert!(s0 < s1 && s1 < s2, "monotonic write order across the shard");
    }

    #[test]
    fn many_identities_each_count_exactly_once() {
        let mut bb = BallotBox::new(0, 1, 3);
        for i in 0..100u32 {
            bb.vote(&format!("voter{i}"), i % 3).unwrap();
        }
        let t = bb.partial_tally();
        assert_eq!(t.total(), 100, "100 identities -> exactly 100 votes");
        // 34 voters -> option 0, 33 -> 1, 33 -> 2 (i%3 over 0..100).
        assert_eq!(t.counts, vec![34, 33, 33]);
    }

    #[test]
    fn withdraw_uncounts_a_voter() {
        let mut bb = BallotBox::new(0, 1, 4);
        bb.vote("alice", 1).unwrap();
        assert!(bb.withdraw("alice"));
        assert!(!bb.withdraw("alice"), "second withdraw is a no-op");
        assert_eq!(bb.partial_tally().total(), 0);
    }

    #[test]
    fn merge_sums_partials_slotwise() {
        let mut g = Tally::empty(3);
        let a = Tally { options: 3, counts: vec![1, 2, 0] };
        let b = Tally { options: 3, counts: vec![0, 5, 4] };
        g.merge(&a);
        g.merge(&b);
        assert_eq!(g.counts, vec![1, 7, 4]);
        assert_eq!(g.total(), 12);
    }

    #[test]
    fn reduce_is_order_independent() {
        // Associativity/commutativity: partials may be reduced in any order (the parallel property).
        let p: Vec<Tally> = vec![
            Tally { options: 3, counts: vec![3, 1, 0] },
            Tally { options: 3, counts: vec![0, 2, 6] },
            Tally { options: 3, counts: vec![4, 0, 1] },
        ];
        let mut fwd = Tally::empty(3);
        for t in &p {
            fwd.merge(t);
        }
        let mut rev = Tally::empty(3);
        for t in p.iter().rev() {
            rev.merge(t);
        }
        assert_eq!(fwd, rev);
        assert_eq!(fwd.counts, vec![7, 3, 7]);
    }

    #[test]
    fn leader_breaks_ties_by_lowest_index() {
        let t = Tally { options: 3, counts: vec![5, 5, 2] };
        assert_eq!(t.leader(), Some(0));
        assert_eq!(Tally::empty(3).leader(), None);
    }
}
