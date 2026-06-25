//! Replication — deterministic, content-addressed snapshots of authoritative state, for failover.
//!
//! Two things are replicated to CE's content-addressed object store ([`ce_rs::CeClient::put_object`]
//! / [`get_object`](ce_rs::CeClient::get_object)):
//!
//! * a **shard's [`BallotBox`]** ([`ShardSnapshot`]) — so if a shard cell crashes or the shard is
//!   re-sharded onto another node, the new owner restores every voter's single ballot (and the write
//!   counter / cooldown clock) instead of starting empty. Crucially this preserves the
//!   one-vote-per-identity invariant across failover: a re-host cannot let an identity vote twice.
//! * the **reducer's global [`PollResult`]** ([`ResultSnapshot`]) — the verifiable, pinnable result
//!   object whose CID goes into the chain seal.
//!
//! Both captures are deterministic (all maps serialized in sorted order), so identical state yields
//! identical bytes and therefore the same CID — content addressing makes every holder a CDN edge and
//! the restore trustless. Pure; the put/get I/O lives in [`crate::director`].

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::ballot::{Ballot, BallotBox};

/// Format version so a future field change can be migrated rather than mis-read.
pub const SNAPSHOT_VERSION: u32 = 1;

/// A serializable ballot entry: the voter id plus its single ballot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BallotEntry {
    pub voter: String,
    pub option: u32,
    pub seq: u64,
    pub at_tick: u64,
}

/// A full, deterministic snapshot of one shard's [`BallotBox`]. Stored as a content-addressed object;
/// its CID is the failover handle. Round-trips faithfully so a new owner resumes the exact state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardSnapshot {
    pub version: u32,
    pub shard: u32,
    pub shard_count: u32,
    pub options: u32,
    pub tick: u64,
    pub next_seq: u64,
    /// Ballots, sorted by voter id for reproducible bytes (hence reproducible CID).
    pub ballots: Vec<BallotEntry>,
}

impl ShardSnapshot {
    /// Capture the full authoritative state of a shard's ballot box. Ballots are sorted so identical
    /// state yields identical bytes (and thus the same `put_object` CID).
    pub fn capture(bb: &BallotBox) -> Self {
        let mut ballots: Vec<BallotEntry> = bb
            .ballots
            .iter()
            .map(|(voter, b)| BallotEntry { voter: voter.clone(), option: b.option, seq: b.seq, at_tick: b.at_tick })
            .collect();
        ballots.sort_by(|a, b| a.voter.cmp(&b.voter));
        ShardSnapshot {
            version: SNAPSHOT_VERSION,
            shard: bb.shard,
            shard_count: bb.shard_count,
            options: bb.options,
            tick: bb.tick,
            next_seq: bb.next_seq,
            ballots,
        }
    }

    /// Rebuild a [`BallotBox`] from this snapshot — what a new owner calls after fetching the latest
    /// CID, so the shard resumes from replicated state with the one-vote-per-identity invariant intact.
    pub fn restore(&self) -> BallotBox {
        let mut bb = BallotBox::new(self.shard, self.shard_count, self.options);
        bb.tick = self.tick;
        bb.next_seq = self.next_seq;
        let mut ballots: HashMap<String, Ballot> = HashMap::new();
        for e in &self.ballots {
            ballots.insert(e.voter.clone(), Ballot { option: e.option, seq: e.seq, at_tick: e.at_tick });
        }
        bb.ballots = ballots;
        bb
    }

    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        let snap: ShardSnapshot = serde_json::from_slice(bytes)?;
        if snap.version != SNAPSHOT_VERSION {
            anyhow::bail!("unsupported shard snapshot version {}", snap.version);
        }
        Ok(snap)
    }
}

/// A deterministic, content-addressed snapshot of the reducer's reduced global result. Its CID is the
/// **replication handle** that goes into the chain seal, so the sealed result can be re-fetched and
/// re-verified by anyone. Canonical (counts in fixed index order) so identical results share a CID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResultSnapshot {
    pub version: u32,
    pub poll: String,
    /// Poll fingerprint — binds the result to a specific poll definition (see [`crate::poll::Poll`]).
    pub poll_fingerprint: u64,
    pub shard_count: u32,
    pub shards_reduced: u32,
    pub round: u64,
    /// Global per-option counts, in canonical index order.
    pub counts: Vec<u64>,
    pub total: u64,
}

impl ResultSnapshot {
    pub fn new(poll: &str, poll_fingerprint: u64, shard_count: u32, shards_reduced: u32, round: u64, counts: Vec<u64>) -> Self {
        let total = counts.iter().sum();
        ResultSnapshot {
            version: SNAPSHOT_VERSION,
            poll: poll.to_string(),
            poll_fingerprint,
            shard_count,
            shards_reduced,
            round,
            counts,
            total,
        }
    }

    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        let snap: ResultSnapshot = serde_json::from_slice(bytes)?;
        if snap.version != SNAPSHOT_VERSION {
            anyhow::bail!("unsupported result snapshot version {}", snap.version);
        }
        Ok(snap)
    }

    /// A cheap, stable FNV-1a/64 digest of the canonical bytes — a human fingerprint two parties can
    /// compare without fetching the whole object. The CID is the cryptographic commitment.
    pub fn digest(&self) -> u64 {
        let bytes = self.encode().unwrap_or_default();
        let mut h: u64 = 0xcbf29ce484222325;
        for b in &bytes {
            h ^= *b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        h
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn busy_box() -> BallotBox {
        let mut bb = BallotBox::new(2, 8, 4);
        bb.vote("alice", 1).unwrap();
        bb.vote("bob", 2).unwrap();
        bb.advance();
        bb.vote("alice", 3).unwrap(); // switch
        bb.vote("carol", 0).unwrap();
        bb
    }

    #[test]
    fn shard_capture_then_restore_is_faithful() {
        let original = busy_box();
        let restored = ShardSnapshot::capture(&original).restore();
        assert_eq!(restored, original, "restore reproduces the exact ballot box");
        assert_eq!(restored.current("alice"), Some(3));
        assert_eq!(restored.next_seq, original.next_seq);
    }

    #[test]
    fn restore_preserves_one_vote_per_identity_across_failover() {
        // The keystone: a re-host must NOT let an identity gain a second ballot.
        let original = busy_box();
        let mut restored = ShardSnapshot::capture(&original).restore();
        assert_eq!(restored.voter_count(), 3);
        // alice re-voting the SAME option she held is still a no-op after failover.
        assert!(restored.vote("alice", 3).is_err());
        // and switching still moves her single vote, not adds one.
        restored.vote("alice", 0).unwrap();
        assert_eq!(restored.voter_count(), 3);
    }

    #[test]
    fn shard_snapshot_bytes_are_stable() {
        let snap = ShardSnapshot::capture(&busy_box());
        let bytes = snap.encode().unwrap();
        assert_eq!(ShardSnapshot::decode(&bytes).unwrap(), snap);
        // Same state -> same bytes -> same put_object CID.
        let again = ShardSnapshot::capture(&snap.restore());
        assert_eq!(again.encode().unwrap(), bytes);
    }

    #[test]
    fn shard_decode_rejects_wrong_version() {
        let mut snap = ShardSnapshot::capture(&busy_box());
        snap.version = 999;
        assert!(ShardSnapshot::decode(&snap.encode().unwrap()).is_err());
    }

    #[test]
    fn result_snapshot_is_canonical_and_digest_sensitive() {
        let a = ResultSnapshot::new("main", 42, 8, 8, 3, vec![10, 5, 7, 1]);
        let b = ResultSnapshot::new("main", 42, 8, 8, 3, vec![10, 5, 7, 1]);
        assert_eq!(a.encode().unwrap(), b.encode().unwrap(), "same result -> same bytes -> same CID");
        assert_eq!(a.digest(), b.digest());
        assert_eq!(a.total, 23);

        let mut tampered = a.clone();
        tampered.counts[0] += 100; // inflate a count
        assert_ne!(a.digest(), tampered.digest(), "count tampering must change the digest");
    }

    #[test]
    fn result_snapshot_roundtrips() {
        let r = ResultSnapshot::new("main", 7, 4, 4, 1, vec![1, 2, 3, 4]);
        let bytes = r.encode().unwrap();
        assert_eq!(ResultSnapshot::decode(&bytes).unwrap(), r);
    }
}
