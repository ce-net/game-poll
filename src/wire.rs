//! JSON wire types exchanged over the mesh (gossipsub pubsub via the local node) between three
//! roles: voting **clients**, per-shard **ballot cells**, and the **reducer** cell.
//!
//! Three topic flows (topic naming in [`crate::room::topics`]):
//!
//! * client -> shard cell on `ce-game/poll/<poll>/s<shard>/in`: [`ClientMsg`] (a vote / hello /
//!   withdraw). The wire **never carries the voter's id** — the node delivers the authenticated
//!   sender NodeId with every message, so the cell trusts identity from the mesh, not the payload.
//! * shard cell -> all on `ce-game/poll/<poll>/s<shard>/partial`: a [`ShardPartial`] — that shard's
//!   partial tally (the **map** output). The reducer consumes these; a client may too for a fast view.
//! * reducer -> all on `ce-game/poll/<poll>/result`: a [`PollResult`] — the reduced global tally (the
//!   **reduce** output) plus replication/seal metadata. Clients render this as the live result.

use serde::{Deserialize, Serialize};

use crate::ballot::Tally;

/// A message a client publishes to its shard's input topic. Tagged by `t` so the cell can switch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum ClientMsg {
    /// "I'm here" — lets the cell count live voters and re-send its partial to a new joiner.
    #[serde(rename = "hello")]
    Hello,
    /// Cast or switch my single vote to option `option`.
    #[serde(rename = "vote")]
    Vote { option: u32 },
    /// Withdraw my ballot (uncount me).
    #[serde(rename = "withdraw")]
    Withdraw,
}

impl ClientMsg {
    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }
}

/// The **map output** of one shard: its partial tally, broadcast by the shard's authoritative cell.
/// Tagged `t:"partial"`. The reducer sums these slot-wise; a client may also fold partials for a
/// snappier-but-unsealed view between reducer broadcasts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardPartial {
    #[serde(rename = "t")]
    pub tag: PartialTag,
    /// Poll id this partial is for.
    pub poll: String,
    /// Which shard of the electorate produced it.
    pub shard: u32,
    /// Total shards (so a reducer knows how many partials make a complete reduce).
    pub shard_count: u32,
    /// Authoritative tick at which the partial was taken (monotonic per shard — drop stale frames).
    pub tick: u64,
    /// The partial per-option counts over this shard's voters.
    pub counts: Vec<u64>,
    /// Distinct voters in this shard (== sum of counts; one vote per identity).
    pub voters: u64,
    /// The shard cell's host NodeId (the shard's current authority).
    pub host: String,
    /// Host wall-clock ms, so a client can estimate RTT to the cell.
    pub ts: u64,
}

/// The single partial-frame tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum PartialTag {
    #[serde(rename = "partial")]
    #[default]
    Partial,
}

impl ShardPartial {
    /// Build a partial frame from a shard's tally.
    pub fn new(poll: &str, shard: u32, shard_count: u32, tick: u64, tally: &Tally, host: &str, ts: u64) -> Self {
        ShardPartial {
            tag: PartialTag::Partial,
            poll: poll.to_string(),
            shard,
            shard_count,
            tick,
            counts: tally.counts.clone(),
            voters: tally.total(),
            host: host.to_string(),
            ts,
        }
    }

    /// The partial as a [`Tally`] for the reducer's slot-wise sum.
    pub fn tally(&self) -> Tally {
        Tally { options: self.counts.len() as u32, counts: self.counts.clone() }
    }

    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }
    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

/// The **reduce output**: the global tally the reducer broadcasts as the live result. Tagged
/// `t:"result"`. Carries the replication CID (the reduced result pinned as a content-addressed
/// object) and, when a seal has been taken, the chain anchor — so a client shows a tamper-proof,
/// verifiable result and a stranger can re-check it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PollResult {
    #[serde(rename = "t")]
    pub tag: ResultTag,
    pub poll: String,
    /// Total shards expected; `shards_reduced` of them contributed to this result.
    pub shard_count: u32,
    /// How many distinct shard partials were folded into this result (coverage indicator).
    pub shards_reduced: u32,
    /// Reducer's monotonic reduce round.
    pub round: u64,
    /// Global per-option counts (the reduced sum of all shard partials).
    pub counts: Vec<u64>,
    /// Global voter total (sum of counts).
    pub total: u64,
    /// The leading option index, or `null` if no votes yet.
    pub leader: Option<u32>,
    /// **Replication:** content id of the canonical reduced result object (`put_object`), or empty
    /// until the first replication. Any node can re-fetch and verify it.
    #[serde(default)]
    pub cid: String,
    /// **Consensus:** PoW tip height the result was sealed at (0 = not sealed yet).
    #[serde(default)]
    pub seal_height: u64,
    /// **Consensus:** PoW tip block hash (64 hex) the result was sealed against, or empty.
    #[serde(default)]
    pub seal_hash: String,
    /// The reducer's host NodeId.
    pub host: String,
    /// Reducer wall-clock ms.
    pub ts: u64,
}

/// The single result-frame tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum ResultTag {
    #[serde(rename = "result")]
    #[default]
    Result,
}

impl PollResult {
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

    #[test]
    fn client_msg_roundtrips_and_tags() {
        for m in [ClientMsg::Hello, ClientMsg::Vote { option: 2 }, ClientMsg::Withdraw] {
            let bytes = m.encode().unwrap();
            assert_eq!(ClientMsg::decode(&bytes).unwrap(), m);
        }
        let v: serde_json::Value =
            serde_json::from_slice(&ClientMsg::Vote { option: 3 }.encode().unwrap()).unwrap();
        assert_eq!(v["t"], "vote");
        assert_eq!(v["option"], 3);
    }

    #[test]
    fn shard_partial_roundtrips_and_tags() {
        let t = Tally { options: 3, counts: vec![2, 5, 1] };
        let p = ShardPartial::new("main", 4, 8, 99, &t, "hostX", 123);
        assert_eq!(p.voters, 8);
        let bytes = p.encode().unwrap();
        assert_eq!(ShardPartial::decode(&bytes).unwrap(), p);
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["t"], "partial", "frontend/reducer switch on t === 'partial'");
        assert_eq!(p.tally().counts, vec![2, 5, 1]);
    }

    #[test]
    fn poll_result_roundtrips_with_optional_seal() {
        let r = PollResult {
            tag: ResultTag::Result,
            poll: "main".into(),
            shard_count: 8,
            shards_reduced: 8,
            round: 12,
            counts: vec![10, 3, 7, 1],
            total: 21,
            leader: Some(0),
            cid: "abc".into(),
            seal_height: 4321,
            seal_hash: "ff".repeat(32),
            host: "reducer1".into(),
            ts: 555,
        };
        let bytes = r.encode().unwrap();
        assert_eq!(PollResult::decode(&bytes).unwrap(), r);
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["t"], "result", "frontend switches on t === 'result'");
    }

    #[test]
    fn poll_result_tolerates_absent_seal_fields() {
        // Older/unsealed frames omit cid/seal_*; serde defaults keep them decodable.
        let j = r#"{"t":"result","poll":"main","shard_count":4,"shards_reduced":2,"round":1,
                    "counts":[1,0,0,0],"total":1,"leader":0,"host":"h","ts":1}"#;
        let r = PollResult::decode(j.as_bytes()).unwrap();
        assert_eq!(r.cid, "");
        assert_eq!(r.seal_height, 0);
        assert_eq!(r.seal_hash, "");
    }
}
