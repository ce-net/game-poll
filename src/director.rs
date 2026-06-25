//! Director — the thin **mesh I/O** layer that turns the pure decision modules ([`crate::shard`],
//! [`crate::snapshot`], [`crate::consensus`], [`crate::reducer`]) into real CE SDK calls. Everything
//! testable lives in those pure modules; this is the only place that touches the network, so each
//! showcased capability maps to a concrete `ce-rs` call:
//!
//! | Showcase | What the director does | SDK call |
//! |---|---|---|
//! | **Distribution** | place a shard / reducer cell on a chosen node | [`CeClient::mesh_deploy`] |
//! | **Latency** | gather capacity + measured RTT, score, pick the closest capable host | [`CeClient::atlas`], [`CeClient::netgraph`] |
//! | **Concurrency** | rendezvous-hash a shard to an owner so many shards spread across the mesh | (pure: [`crate::shard::shard_owner`]) |
//! | **Replication** | snapshot shard / result state to a content-addressed object, advertise + announce the CID | [`CeClient::put_object`], [`CeClient::advertise_service`], [`CeClient::publish`] |
//! | **Consensus** | seal the reduced result's CID against the PoW beacon, broadcast the seal | [`CeClient::put_object`], [`CeClient::beacon`], [`CeClient::publish`] |
//! | **Economy** | open a payment channel to a hosting node and sign per-result receipts | [`CeClient::channel_open`], [`CeClient::sign_receipt`] |
//!
//! These are `async` and hit the local node, so they are not unit-tested here (the deterministic
//! logic they wrap is). Failures are returned to the caller, which logs and continues.

use std::collections::HashMap;

use anyhow::{Context, Result};
use ce_rs::{Amount, BidSpec, CeClient};

use crate::ballot::BallotBox;
use crate::consensus::ResultSeal;
use crate::poll::Poll;
use crate::room::topics;
use crate::shard::{best_host, nearest_owner, shard_owner, HostCandidate};
use crate::snapshot::{ResultSnapshot, ShardSnapshot};

/// Minimum capacity the director requires of a host before placing a poll cell.
pub const MIN_CORES: u32 = 1;
/// Minimum memory (MB) the director requires of a host before placing a poll cell.
pub const MIN_MEM_MB: u32 = 64;

/// Build the [`HostCandidate`] set from the live node view: the capacity atlas joined with the
/// latency graph. This is the **latency + distribution** input that `best_host`/`nearest_owner`/
/// `shard_owner` consume.
pub async fn gather_candidates(ce: &CeClient) -> Result<Vec<HostCandidate>> {
    let atlas = ce.atlas().await.context("atlas")?;
    let rtt: HashMap<String, f64> = match ce.netgraph().await {
        Ok(edges) => edges.into_iter().map(|e| (e.peer, e.rtt_ms)).collect(),
        Err(e) => {
            tracing::debug!(error = %e, "netgraph unavailable; placing without measured latency");
            HashMap::new()
        }
    };
    Ok(atlas
        .into_iter()
        .map(|a| HostCandidate {
            rtt_ms: rtt.get(&a.node_id).copied(),
            can_host: a.has_tag("poll") || a.has_tag("docker") || a.has_tag("linux") || a.tags.is_empty(),
            node_id: a.node_id,
            cpu_cores: a.cpu_cores,
            mem_mb: a.mem_mb,
            running_jobs: a.running_jobs,
        })
        .collect())
}

/// **Concurrency / distribution:** coordinator-free shard assignment — of the currently-capable
/// hosts, which one owns shard `shard`'s authoritative cell by rendezvous hash. `None` if none.
pub async fn shard_owner_node(ce: &CeClient, shard: u32) -> Result<Option<String>> {
    let cands = gather_candidates(ce).await?;
    let ids: Vec<String> = cands
        .into_iter()
        .filter(|c| c.is_capable(MIN_CORES, MIN_MEM_MB))
        .map(|c| c.node_id)
        .collect();
    Ok(shard_owner(shard, &ids).map(|s| s.to_string()))
}

/// **Distribution + latency:** decide where a cell *should* run, latency-first. Returns the chosen
/// host NodeId, or `None` if no candidate is capable.
pub async fn choose_host(ce: &CeClient) -> Result<Option<String>> {
    let cands = gather_candidates(ce).await?;
    Ok(best_host(&cands, MIN_CORES, MIN_MEM_MB).map(|c| c.node_id.clone()))
}

/// **Distribution:** place a shard cell on `node_id` over the mesh (`mesh_deploy`). The deployed cell
/// runs `game-poll shard --poll <poll> --shard <shard> --shards <n>` — the very binary this crate
/// builds — so the authoritative single-writer for that slice of the electorate runs on the chosen
/// node, not on a client.
#[allow(clippy::too_many_arguments)]
pub async fn deploy_shard_cell(
    ce: &CeClient,
    node_id: &str,
    poll: &str,
    shard: u32,
    shard_count: u32,
    image: &str,
    duration_secs: u64,
    bid: Amount,
    grant: Option<&str>,
) -> Result<String> {
    let spec = BidSpec {
        image: image.to_string(),
        cmd: vec![
            "game-poll".into(),
            "shard".into(),
            "--poll".into(),
            poll.to_string(),
            "--shard".into(),
            shard.to_string(),
            "--shards".into(),
            shard_count.to_string(),
        ],
        cpu_cores: MIN_CORES,
        mem_mb: MIN_MEM_MB as u64,
        duration_secs,
        bid,
    };
    let job_id = ce
        .mesh_deploy(node_id, &spec, grant)
        .await
        .with_context(|| format!("mesh_deploy shard {shard} of poll {poll} on {node_id}"))?;
    tracing::info!(poll, shard, node_id, job_id, "deployed authoritative shard cell on chosen host");
    Ok(job_id)
}

/// **Distribution:** place the reducer cell on `node_id` over the mesh. The cell runs
/// `game-poll reduce --poll <poll> --shards <n>` and fans in every shard's partials.
#[allow(clippy::too_many_arguments)]
pub async fn deploy_reducer_cell(
    ce: &CeClient,
    node_id: &str,
    poll: &str,
    shard_count: u32,
    image: &str,
    duration_secs: u64,
    bid: Amount,
    grant: Option<&str>,
) -> Result<String> {
    let spec = BidSpec {
        image: image.to_string(),
        cmd: vec![
            "game-poll".into(),
            "reduce".into(),
            "--poll".into(),
            poll.to_string(),
            "--shards".into(),
            shard_count.to_string(),
        ],
        cpu_cores: MIN_CORES,
        mem_mb: MIN_MEM_MB as u64,
        duration_secs,
        bid,
    };
    let job_id = ce
        .mesh_deploy(node_id, &spec, grant)
        .await
        .with_context(|| format!("mesh_deploy reducer for poll {poll} on {node_id}"))?;
    tracing::info!(poll, node_id, job_id, "deployed reducer cell on chosen host");
    Ok(job_id)
}

/// A client's latency-aware pick: of the nodes currently advertising a shard, the **nearest** one to
/// send a vote to (lowest measured RTT). `None` if nobody hosts the shard.
pub async fn nearest_shard_owner(ce: &CeClient, poll: &str, shard: u32) -> Result<Option<String>> {
    let owners = ce.find_service(&topics::shard_service(poll, shard)).await.context("find_service")?;
    if owners.is_empty() {
        return Ok(None);
    }
    let rtt: HashMap<String, f64> = match ce.netgraph().await {
        Ok(edges) => edges.into_iter().map(|e| (e.peer, e.rtt_ms)).collect(),
        Err(_) => HashMap::new(),
    };
    Ok(nearest_owner(&owners, &rtt).map(|s| s.to_string()))
}

/// An announcement that a fresh snapshot exists: its content id and the tick/round it captures.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct SnapshotAnnounce {
    pub cid: String,
    /// The shard `tick` (shard snapshots) or the reduce `round` (result snapshots).
    pub at: u64,
}

/// **Replication:** snapshot a shard's ballot box to a content-addressed object, advertise that this
/// node holds a recent replica, and announce the fresh CID on the shard's snapshot topic. Returns the
/// CID. Preserves the one-vote-per-identity invariant across failover.
pub async fn replicate_shard(ce: &CeClient, poll: &str, bb: &BallotBox) -> Result<String> {
    let snap = ShardSnapshot::capture(bb);
    let bytes = snap.encode().context("encode shard snapshot")?;
    let cid = ce.put_object(&bytes).await.context("put_object shard snapshot")?;
    let svc = topics::shard_snapshot(poll, bb.shard);
    if let Err(e) = ce.advertise_service(&svc).await {
        tracing::debug!(error = %e, "shard snapshot advertise failed (continuing)");
    }
    let ann = SnapshotAnnounce { cid: cid.clone(), at: snap.tick };
    if let Ok(b) = serde_json::to_vec(&ann)
        && let Err(e) = ce.publish(&svc, &b).await
    {
        tracing::debug!(error = %e, "shard snapshot CID announce failed (continuing)");
    }
    tracing::debug!(poll, shard = bb.shard, cid, tick = snap.tick, "replicated shard ballot box to blob store");
    Ok(cid)
}

/// Restore a [`BallotBox`] from a replicated shard snapshot object by CID — what a new owner calls
/// after taking over a shard so it resumes with the single-vote invariant intact.
pub async fn restore_shard(ce: &CeClient, cid: &str) -> Result<BallotBox> {
    let bytes = ce.get_object(cid).await.with_context(|| format!("get_object {cid}"))?;
    let snap = ShardSnapshot::decode(&bytes).context("decode shard snapshot")?;
    tracing::info!(cid, shard = snap.shard, ballots = snap.ballots.len(), "restored shard from replicated snapshot");
    Ok(snap.restore())
}

/// **Replication:** snapshot the reducer's reduced global result to a content-addressed object and
/// announce its CID. Returns the CID — the verifiable, pinnable handle that goes into the chain seal.
pub async fn replicate_result(ce: &CeClient, poll: &Poll, snap: &ResultSnapshot) -> Result<String> {
    let bytes = snap.encode().context("encode result snapshot")?;
    let cid = ce.put_object(&bytes).await.context("put_object result snapshot")?;
    let svc = topics::result_snapshot(&poll.id);
    if let Err(e) = ce.advertise_service(&svc).await {
        tracing::debug!(error = %e, "result snapshot advertise failed (continuing)");
    }
    let ann = SnapshotAnnounce { cid: cid.clone(), at: snap.round };
    if let Ok(b) = serde_json::to_vec(&ann)
        && let Err(e) = ce.publish(&svc, &b).await
    {
        tracing::debug!(error = %e, "result snapshot CID announce failed (continuing)");
    }
    tracing::debug!(poll = %poll.id, cid, round = snap.round, total = snap.total, "replicated reduced result to blob store");
    Ok(cid)
}

/// **Consensus:** seal the reduced result against the PoW chain and broadcast the [`ResultSeal`], so
/// the result + counts are verifiable by a stranger and unforgeable by the reducer.
///
/// 1. `put_object` the canonical [`ResultSnapshot`] — the CID is a tamper-evident fingerprint.
/// 2. Bind the CID to the current PoW [`beacon`](CeClient::beacon) to form a [`ResultSeal`].
/// 3. Publish it on the poll's `seal` topic for clients to display and verify.
pub async fn seal_result(ce: &CeClient, poll: &str, snap: &ResultSnapshot, cid: &str, host: &str) -> Result<ResultSeal> {
    let beacon = ce.beacon().await.context("beacon")?;
    let seal = ResultSeal::seal(snap, cid, beacon.height, &beacon.hash, host);
    let frame = seal.encode().context("encode seal")?;
    ce.publish(&topics::seal(poll), &frame).await.context("publish seal")?;
    tracing::info!(poll, cid, height = beacon.height, digest = seal.digest, total = snap.total, "sealed tamper-proof poll result against the PoW chain");
    Ok(seal)
}

/// **Economy / marketplace:** open a payment channel from the poll operator to the `host` running a
/// cell, funding `capacity` credits with an `expiry_height` deadline. Returns the channel id — the
/// operator then [`sign_hosting_receipt`]s incrementally, paying the host for hosting a cell.
pub async fn open_hosting_channel(ce: &CeClient, host: &str, capacity: Amount, expiry_height: u64) -> Result<String> {
    let id = ce
        .channel_open(host, capacity, expiry_height)
        .await
        .with_context(|| format!("channel_open to poll cell host {host}"))?;
    tracing::info!(host, channel_id = %id, "opened hosting payment channel for a poll cell");
    Ok(id)
}

/// **Economy:** sign an off-chain receipt authorizing `cumulative` total credits to `host` on
/// `channel_id` — called per reduce round / per hosting interval, so the operator pays the cell host
/// per unit of work. The host redeems the highest receipt with `channel_close` at the end.
pub async fn sign_hosting_receipt(ce: &CeClient, channel_id: &str, host: &str, cumulative: Amount) -> Result<()> {
    let r = ce.sign_receipt(channel_id, host, cumulative).await.context("sign_receipt for hosting")?;
    tracing::debug!(channel_id, host, cumulative = %r.cumulative, "signed hosting payment receipt");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // The director is wired SDK I/O; its deterministic decisions are tested in shard/snapshot/
    // consensus/reducer. These pin the SnapshotAnnounce wire shape standby owners must agree on.

    #[test]
    fn snapshot_announce_roundtrips() {
        let a = SnapshotAnnounce { cid: "bafy".into(), at: 42 };
        let bytes = serde_json::to_vec(&a).unwrap();
        let b: SnapshotAnnounce = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(a, b);
    }
}
