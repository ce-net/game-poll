//! Sharding & placement — how CE Live Poll spreads one electorate across **many nodes** and picks
//! where each authoritative cell runs.
//!
//! The electorate (all voter NodeIds) is split into `shard_count` **shards**. A voter is assigned to
//! a shard purely from its NodeId ([`voter_shard`]); each shard's authoritative cell is rendezvous-
//! hashed to an owner node ([`shard_owner`]). Two coordinator-free decisions, both pure and unit-
//! tested here:
//!
//! * **Which shard does a voter belong to?** [`voter_shard`] — a stable hash of the NodeId modulo
//!   `shard_count`. Because every participant computes the same answer, a voter always reaches the
//!   one shard that authoritatively owns its single ballot. This is what makes one-vote-per-identity
//!   hold globally with no cross-shard chatter (see [`crate::ballot`]).
//!
//! * **Which node hosts a shard's cell?** [`shard_owner`] is a **rendezvous hash** (highest-random-
//!   weight) of the shard id over the candidate hosts, so the shards of a busy poll spread evenly
//!   across the mesh and only `~1/N` shards move when a node joins/leaves. This is the
//!   **distribution + concurrency** substrate: each shard tallies independently and in parallel.
//!
//! * **Where, latency-first, should a cell be placed?** [`best_host`] folds measured RTT and capacity
//!   into one score and prefers the lowest-latency capable host; a client uses [`nearest_owner`] to
//!   send its vote to the closest live owner of its shard.

use std::collections::HashMap;

/// FNV-1a/64 — the crate's one hash family, so voter-sharding and rendezvous placement hash
/// consistently across backend and (mirrored) frontend.
pub fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in bytes {
        h ^= *b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// **Map assignment:** the shard index a voter NodeId belongs to, given `shard_count` shards. Stable
/// and coordinator-free: every participant maps a given voter to the same shard, so the voter's
/// single ballot has exactly one authoritative home. `shard_count` of 0 is treated as 1.
pub fn voter_shard(voter: &str, shard_count: u32) -> u32 {
    let n = shard_count.max(1) as u64;
    (fnv1a64(voter.as_bytes()) % n) as u32
}

/// The room/topic name a shard maps to — the unit a backend cell hosts and a client subscribes to.
pub fn shard_name(shard: u32) -> String {
    format!("s{shard}")
}

/// Parse a [`shard_name`] back into a shard index.
pub fn shard_from_name(name: &str) -> Option<u32> {
    name.strip_prefix('s')?.parse().ok()
}

/// Rendezvous weight of placing shard `shard` on `node_id`. The node with the highest weight owns the
/// shard's authoritative cell. The shard id and node id are hashed separately then mixed, so nearby
/// ids do not produce nearby weights (good spread).
pub fn rendezvous_weight(shard: u32, node_id: &str) -> u64 {
    let a = fnv1a64(&shard.to_le_bytes());
    let b = fnv1a64(node_id.as_bytes());
    let mut h = a ^ b.wrapping_mul(0x9e3779b97f4a7c15);
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    h
}

/// **Concurrency / distribution:** rendezvous-hash shard assignment — of `candidates`, the node id
/// that should own shard `shard`'s authoritative cell. Deterministic and coordinator-free; `None`
/// only if `candidates` is empty.
pub fn shard_owner(shard: u32, candidates: &[String]) -> Option<&str> {
    candidates
        .iter()
        .max_by(|x, y| {
            rendezvous_weight(shard, x)
                .cmp(&rendezvous_weight(shard, y))
                // Deterministic tie-break by smaller id, so all nodes agree on exact ties.
                .then_with(|| y.as_str().cmp(x.as_str()))
        })
        .map(String::as_str)
}

/// A candidate host with the inputs that decide placement: capacity and distance.
#[derive(Debug, Clone, PartialEq)]
pub struct HostCandidate {
    pub node_id: String,
    pub cpu_cores: u32,
    pub mem_mb: u32,
    pub running_jobs: u32,
    /// Round-trip latency in ms, if the local node has a measurement; `None` = unknown.
    pub rtt_ms: Option<f64>,
    /// True if the node advertises it can host a poll cell.
    pub can_host: bool,
}

impl HostCandidate {
    pub fn is_capable(&self, min_cores: u32, min_mem_mb: u32) -> bool {
        self.can_host && self.cpu_cores >= min_cores && self.mem_mb >= min_mem_mb
    }

    /// Placement score — **higher is better**, latency-first. A shard's authoritative cell should run
    /// where voters feel it least, so latency dominates; spare capacity and idleness break ties.
    pub fn score(&self) -> f64 {
        let rtt = self.rtt_ms.unwrap_or(120.0).max(0.0);
        let latency = 1000.0 / (40.0 + rtt);
        let capacity = 1.0 + (self.cpu_cores as f64).min(32.0) / 32.0;
        let idle = 1.0 / (1.0 + self.running_jobs as f64 * 0.25);
        latency * capacity * idle
    }
}

/// **Distribution + latency:** of capable candidates, the highest-scoring (latency-first) host to
/// place a cell on; ties broken by lexicographically smallest id. `None` if none is capable.
pub fn best_host(candidates: &[HostCandidate], min_cores: u32, min_mem_mb: u32) -> Option<&HostCandidate> {
    candidates
        .iter()
        .filter(|c| c.is_capable(min_cores, min_mem_mb))
        .max_by(|a, b| a.score().total_cmp(&b.score()).then_with(|| b.node_id.cmp(&a.node_id)))
}

/// A client's view: of the nodes currently advertising a shard, the **nearest** one to send a vote
/// to (lowest measured RTT); unmeasured hosts fall back to the smallest id. `None` if `owners` empty.
pub fn nearest_owner<'a>(owners: &'a [String], rtt: &HashMap<String, f64>) -> Option<&'a str> {
    if owners.is_empty() {
        return None;
    }
    if let Some((h, _)) = owners
        .iter()
        .filter_map(|h| rtt.get(h).map(|r| (h, *r)))
        .min_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(b.0)))
    {
        return Some(h.as_str());
    }
    owners.iter().min().map(String::as_str)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cand(id: &str, cores: u32, mem: u32, jobs: u32, rtt: Option<f64>, host: bool) -> HostCandidate {
        HostCandidate { node_id: id.into(), cpu_cores: cores, mem_mb: mem, running_jobs: jobs, rtt_ms: rtt, can_host: host }
    }

    #[test]
    fn shard_name_roundtrips() {
        assert_eq!(shard_name(7), "s7");
        assert_eq!(shard_from_name("s7"), Some(7));
        assert_eq!(shard_from_name("nope"), None);
    }

    #[test]
    fn voter_shard_is_stable_and_bounded() {
        let s = voter_shard("deadbeefnode", 8);
        assert_eq!(s, voter_shard("deadbeefnode", 8), "stable for a voter");
        assert!(s < 8, "within shard range");
        // shard_count 0 collapses to a single shard.
        assert_eq!(voter_shard("anyone", 0), 0);
    }

    #[test]
    fn a_voter_belongs_to_exactly_one_shard() {
        // The keystone of global uniqueness: a voter maps to one shard, deterministically.
        let voter = "12d3kooabc";
        let s = voter_shard(voter, 16);
        for _ in 0..100 {
            assert_eq!(voter_shard(voter, 16), s);
        }
    }

    #[test]
    fn voters_spread_across_shards() {
        // The electorate should distribute across shards, not pile into one — the parallel-tally story.
        let mut used = std::collections::HashSet::new();
        for i in 0..2000u32 {
            used.insert(voter_shard(&format!("voter-node-{i}"), 16));
        }
        assert!(used.len() >= 14, "voters should use most of the 16 shards, used {}", used.len());
    }

    #[test]
    fn voters_distribute_roughly_evenly() {
        let mut counts: HashMap<u32, u32> = HashMap::new();
        let total = 4000u32;
        for i in 0..total {
            *counts.entry(voter_shard(&format!("n{i}"), 8)).or_default() += 1;
        }
        let ideal = total / 8;
        for (s, c) in &counts {
            assert!(*c > ideal / 2 && *c < ideal * 2, "shard {s} got {c}, ideal ~{ideal}");
        }
    }

    #[test]
    fn rendezvous_is_deterministic_and_key_sensitive() {
        assert_eq!(rendezvous_weight(3, "nodeA"), rendezvous_weight(3, "nodeA"));
        assert_ne!(rendezvous_weight(3, "nodeA"), rendezvous_weight(3, "nodeB"));
        assert_ne!(rendezvous_weight(3, "nodeA"), rendezvous_weight(4, "nodeA"));
    }

    #[test]
    fn shards_spread_across_nodes() {
        let nodes: Vec<String> = (0..6).map(|i| format!("node{i}")).collect();
        let mut used = std::collections::HashSet::new();
        for s in 0..32 {
            used.insert(shard_owner(s, &nodes).unwrap().to_string());
        }
        assert!(used.len() >= 5, "shards should spread across most nodes, used {}", used.len());
    }

    #[test]
    fn shard_is_minimally_disruptive_on_node_removal() {
        // Removing one node only reassigns shards that lived on it — HRW's whole point.
        let full: Vec<String> = (0..8).map(|i| format!("n{i}")).collect();
        let removed = "n3";
        let reduced: Vec<String> = full.iter().filter(|n| *n != removed).cloned().collect();
        let mut moved = 0;
        let total = 256;
        for s in 0..total {
            let before = shard_owner(s, &full).unwrap().to_string();
            let after = shard_owner(s, &reduced).unwrap().to_string();
            if before != after {
                moved += 1;
                assert_eq!(before, removed, "only shards on the removed node move");
            }
        }
        assert!(moved < total / 3, "HRW should move ~1/N shards, moved {moved}/{total}");
    }

    #[test]
    fn best_host_prefers_low_latency_capable_node() {
        let cands = vec![
            cand("fardc", 32, 64000, 0, Some(220.0), true),
            cand("nearby", 4, 8000, 1, Some(15.0), true),
            cand("tiny", 1, 256, 0, Some(10.0), true),
        ];
        assert_eq!(best_host(&cands, 2, 1000).unwrap().node_id, "nearby");
    }

    #[test]
    fn best_host_excludes_incapable_and_non_hosts() {
        let cands = vec![
            cand("nothost", 32, 64000, 0, Some(5.0), false),
            cand("ok", 2, 2000, 0, Some(80.0), true),
        ];
        assert_eq!(best_host(&cands, 2, 1000).unwrap().node_id, "ok");
        assert!(best_host(&[cand("x", 1, 100, 0, Some(1.0), true)], 4, 8000).is_none());
    }

    #[test]
    fn nearest_owner_picks_closest_then_falls_back() {
        let owners: Vec<String> = ["h1", "h2", "h3"].iter().map(|s| s.to_string()).collect();
        let mut rtt = HashMap::new();
        rtt.insert("h1".to_string(), 90.0);
        rtt.insert("h2".to_string(), 12.0);
        rtt.insert("h3".to_string(), 45.0);
        assert_eq!(nearest_owner(&owners, &rtt), Some("h2"));
        let unmeasured: Vec<String> = ["zeta", "alpha"].iter().map(|s| s.to_string()).collect();
        assert_eq!(nearest_owner(&unmeasured, &HashMap::new()), Some("alpha"));
        assert_eq!(nearest_owner(&[], &HashMap::new()), None);
    }
}
