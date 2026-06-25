//! Consensus — a **tamper-proof poll result anchored to the PoW chain**.
//!
//! The per-shard authoritative ballot box already makes the *count* honest with respect to its
//! inputs (one ballot per identity, switchable, no client can stuff it). What it does **not** give a
//! stranger is a way to verify "this `[10, 5, 7, 1]` is the real reduced result of poll `main` and a
//! dishonest reducer did not just publish whatever it liked". A CRDT cannot fill that gap either: a
//! merged counter converges, but any writer can fabricate counts and there is no single agreed,
//! tamper-evident truth.
//!
//! That is exactly what CE's PoW chain provides — global ordering and tamper-evidence. The mechanism
//! is a **content-addressed, beacon-anchored commitment**:
//!
//! 1. Reduce the poll to a canonical [`ResultSnapshot`](crate::snapshot::ResultSnapshot) (counts in
//!    fixed index order + the poll fingerprint). Its CID (sha256, via
//!    [`ce_rs::CeClient::put_object`]) *is* a tamper-evident fingerprint — change one count and the
//!    CID changes.
//! 2. Bind that CID to the current **PoW beacon** ([`ce_rs::CeClient::beacon`] — tip height + hash,
//!    globally agreed and unpredictable) to form a [`ResultSeal`].
//!
//! A [`ResultSeal`] is published on the poll's `seal` topic. Anyone re-fetches the result object by
//! CID, recomputes the digest, and checks the height/hash against the chain — so the result is
//! **verifiable by a stranger and unforgeable by the reducer**. Pure and unit-tested; the I/O is in
//! [`crate::director`].

use serde::{Deserialize, Serialize};

use crate::snapshot::ResultSnapshot;

/// A reduced poll result **sealed against the PoW chain**: the object CID of the canonical result,
/// bound to the chain tip it was sealed at. Published so anyone can verify the result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResultSeal {
    #[serde(rename = "t")]
    pub t: SealTag,
    pub poll: String,
    /// Poll fingerprint the sealed result is for (binds the seal to a poll definition).
    pub poll_fingerprint: u64,
    pub round: u64,
    /// Total votes in the sealed result.
    pub total: u64,
    /// Content id (sha256) of the canonical [`ResultSnapshot`] bytes — the tamper-evident fingerprint.
    pub cid: String,
    /// Cheap FNV digest of the same bytes (display / quick mismatch detection).
    pub digest: u64,
    /// PoW chain tip height the result was sealed at (the global ordering anchor).
    pub height: u64,
    /// PoW tip block hash (64 hex) — proves *which* global chain state sealed it.
    pub beacon_hash: String,
    /// Reducer NodeId that produced the seal (authenticated by the mesh on delivery).
    pub host: String,
}

/// The single seal tag value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum SealTag {
    #[serde(rename = "seal")]
    #[default]
    Seal,
}

impl ResultSeal {
    /// Seal `result` against a beacon `(height, hash)` and the object `cid` it was stored under.
    #[allow(clippy::self_named_constructors)]
    pub fn seal(result: &ResultSnapshot, cid: &str, height: u64, beacon_hash: &str, host: &str) -> Self {
        ResultSeal {
            t: SealTag::Seal,
            poll: result.poll.clone(),
            poll_fingerprint: result.poll_fingerprint,
            round: result.round,
            total: result.total,
            cid: cid.to_string(),
            digest: result.digest(),
            height,
            beacon_hash: beacon_hash.to_string(),
            host: host.to_string(),
        }
    }

    /// Verify that `result` is the one this seal commits to: same poll, same round, byte-identical
    /// (same digest). A mismatching digest means a count was altered after sealing — tamper detected.
    pub fn verifies(&self, result: &ResultSnapshot) -> bool {
        self.poll == result.poll
            && self.poll_fingerprint == result.poll_fingerprint
            && self.round == result.round
            && self.digest == result.digest()
    }

    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn result() -> ResultSnapshot {
        ResultSnapshot::new("main", 42, 8, 8, 5, vec![10, 5, 7, 1])
    }

    #[test]
    fn seal_verifies_only_the_sealed_result() {
        let r = result();
        let s = ResultSeal::seal(&r, "cid_abc", 1000, &"ff".repeat(32), "reducer1");
        assert!(s.verifies(&r));
        assert_eq!(s.height, 1000);
        assert_eq!(s.total, 23);

        // One count changed -> does not verify.
        let mut bad = r.clone();
        bad.counts[0] += 1;
        bad.total += 1;
        assert!(!s.verifies(&bad), "count tampering must break the seal");

        // Different poll -> does not verify.
        let other = ResultSnapshot::new("other", 99, 8, 8, 5, vec![10, 5, 7, 1]);
        assert!(!s.verifies(&other));
    }

    #[test]
    fn seal_roundtrips_and_tags() {
        let s = ResultSeal::seal(&result(), "cidZ", 77, &"ab".repeat(32), "h");
        let bytes = s.encode().unwrap();
        assert_eq!(ResultSeal::decode(&bytes).unwrap(), s);
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["t"], "seal", "frontend switches on t === 'seal'");
        assert_eq!(v["height"], 77);
    }

    #[test]
    fn round_mismatch_does_not_verify() {
        let r = result();
        let s = ResultSeal::seal(&r, "cid", 1, &"00".repeat(32), "h");
        let mut later = r.clone();
        later.round += 1;
        assert!(!s.verifies(&later), "a later reduce round is a different result");
    }
}
