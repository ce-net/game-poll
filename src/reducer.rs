//! The **reduce** stage — the pure aggregator that folds shard partials into the global result.
//!
//! Each shard cell emits a [`ShardPartial`](crate::wire::ShardPartial) (the map output) on its
//! partial topic. The reducer keeps the **latest** partial per shard (keyed by shard index, so a
//! re-broadcast replaces the stale one rather than double-counting) and, on each reduce round, sums
//! them slot-wise into a global [`Tally`]. Summation is associative and commutative, so:
//!
//! * partials can arrive in any order and be reduced at any time (eventual but correct);
//! * the work is embarrassingly parallel — N shards tally N disjoint slices of the electorate
//!   concurrently on N nodes, and the reduce is a cheap fan-in.
//!
//! Keeping only the latest partial per shard is what makes the reduce **idempotent** under
//! re-broadcasts: a shard that re-announces its tally (e.g. after a vote, or on a timer) does not
//! inflate the total. This module is pure and unit-tested; the subscribe/collect/publish I/O is in
//! [`crate::director`] and [`crate::lib`].

use std::collections::HashMap;

use crate::ballot::Tally;
use crate::wire::ShardPartial;

/// Accumulates the latest partial per shard and reduces them to the global tally.
#[derive(Debug, Clone)]
pub struct Reducer {
    /// Poll id this reducer aggregates.
    pub poll: String,
    /// Expected number of shards (for coverage reporting).
    pub shard_count: u32,
    /// Number of options (tally width).
    pub options: u32,
    /// Latest partial per shard index. Replacing (not adding) is what keeps the reduce idempotent.
    latest: HashMap<u32, ShardPartial>,
    /// Monotonic reduce round, bumped on every [`reduce`](Self::reduce).
    pub round: u64,
}

impl Reducer {
    /// A fresh reducer for `poll` over `shard_count` shards and `options` options.
    pub fn new(poll: impl Into<String>, shard_count: u32, options: u32) -> Self {
        Reducer { poll: poll.into(), shard_count, options, latest: HashMap::new(), round: 0 }
    }

    /// Ingest a shard's partial. Keeps it only if it is for this poll and is at least as fresh as the
    /// partial already held for that shard (monotonic `tick`), so an out-of-order/stale re-broadcast
    /// never regresses or double-counts. Returns true if it updated the held state.
    pub fn ingest(&mut self, p: ShardPartial) -> bool {
        if p.poll != self.poll {
            return false;
        }
        match self.latest.get(&p.shard) {
            Some(prev) if prev.tick > p.tick => false, // stale; ignore
            _ => {
                self.latest.insert(p.shard, p);
                true
            }
        }
    }

    /// Number of distinct shards that have reported a partial so far (reduce coverage).
    pub fn shards_reduced(&self) -> u32 {
        self.latest.len() as u32
    }

    /// True once every expected shard has reported at least one partial.
    pub fn is_complete(&self) -> bool {
        self.shard_count > 0 && self.shards_reduced() >= self.shard_count
    }

    /// **Reduce:** sum the latest partial of every shard slot-wise into one global [`Tally`], and bump
    /// the reduce round. Order-independent by construction (sum is commutative/associative).
    pub fn reduce(&mut self) -> Tally {
        let mut global = Tally::empty(self.options);
        for p in self.latest.values() {
            global.merge(&p.tally());
        }
        self.round += 1;
        global
    }

    /// A read-only reduce that does not bump the round — for a peek without advancing state.
    pub fn peek(&self) -> Tally {
        let mut global = Tally::empty(self.options);
        for p in self.latest.values() {
            global.merge(&p.tally());
        }
        global
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn partial(poll: &str, shard: u32, tick: u64, counts: Vec<u64>) -> ShardPartial {
        let t = Tally { options: counts.len() as u32, counts };
        ShardPartial::new(poll, shard, 4, tick, &t, "host", 0)
    }

    #[test]
    fn reduce_sums_partials_across_shards() {
        let mut r = Reducer::new("main", 4, 3);
        r.ingest(partial("main", 0, 1, vec![3, 1, 0]));
        r.ingest(partial("main", 1, 1, vec![0, 2, 6]));
        r.ingest(partial("main", 2, 1, vec![4, 0, 1]));
        assert_eq!(r.shards_reduced(), 3);
        let g = r.reduce();
        assert_eq!(g.counts, vec![7, 3, 7]);
        assert_eq!(g.total(), 17);
        assert_eq!(r.round, 1);
    }

    #[test]
    fn latest_partial_per_shard_replaces_not_adds() {
        // A shard re-broadcasting a fresher partial must REPLACE its old one (idempotent reduce).
        let mut r = Reducer::new("main", 4, 3);
        r.ingest(partial("main", 0, 1, vec![5, 0, 0]));
        r.ingest(partial("main", 0, 2, vec![0, 5, 0])); // same shard, fresher tick
        assert_eq!(r.shards_reduced(), 1, "still one shard reporting");
        assert_eq!(r.peek().counts, vec![0, 5, 0], "fresher partial replaced the stale one");
    }

    #[test]
    fn stale_partial_is_ignored() {
        let mut r = Reducer::new("main", 4, 3);
        r.ingest(partial("main", 0, 5, vec![0, 0, 9]));
        assert!(!r.ingest(partial("main", 0, 3, vec![9, 0, 0])), "older tick rejected");
        assert_eq!(r.peek().counts, vec![0, 0, 9]);
    }

    #[test]
    fn ingest_rejects_other_polls() {
        let mut r = Reducer::new("main", 4, 3);
        assert!(!r.ingest(partial("other", 0, 1, vec![1, 1, 1])));
        assert_eq!(r.shards_reduced(), 0);
    }

    #[test]
    fn completeness_tracks_coverage() {
        let mut r = Reducer::new("main", 3, 2);
        assert!(!r.is_complete());
        r.ingest(partial("main", 0, 1, vec![1, 0]));
        r.ingest(partial("main", 1, 1, vec![0, 1]));
        assert!(!r.is_complete());
        r.ingest(partial("main", 2, 1, vec![1, 1]));
        assert!(r.is_complete());
        // partials [1,0] + [0,1] + [1,1] sum to [2,2] -> 4 total votes.
        assert_eq!(r.reduce().counts, vec![2, 2]);
        assert_eq!(r.reduce().total(), 4);
    }

    #[test]
    fn reduce_is_order_independent() {
        let mut a = Reducer::new("main", 3, 3);
        let mut b = Reducer::new("main", 3, 3);
        let ps = [
            partial("main", 0, 1, vec![3, 1, 0]),
            partial("main", 1, 1, vec![0, 2, 6]),
            partial("main", 2, 1, vec![4, 0, 1]),
        ];
        for p in ps.iter() {
            a.ingest(p.clone());
        }
        for p in ps.iter().rev() {
            b.ingest(p.clone());
        }
        assert_eq!(a.peek(), b.peek(), "reduce independent of partial arrival order");
    }
}
