//! game-poll — an authoritative, distributed mesh backend for **CE Live Poll**, a live voting demo
//! built to prove **CE is a global supercomputer**, not one shallow server.
//!
//! ## How a poll becomes a global supercomputer
//!
//! The electorate (all voter NodeIds) is split into shards. A voter is rendezvous-hashed to exactly
//! one **shard** ([`shard::voter_shard`]); each shard's authoritative cell ([`run_shard`]) is the
//! **single writer** of that slice's ballots and enforces the rule a CRDT provably cannot — **one
//! counted vote per CE identity**, switchable (switching *moves* the single vote). Because a voter
//! maps to one shard globally, uniqueness holds with no cross-shard coordination.
//!
//! Shards run **concurrently** across the mesh (each tallies a disjoint slice). Every shard emits a
//! partial tally (the **map** output); a **reducer** cell ([`run_reducer`]) fans them in and **sums**
//! them slot-wise into the global result (the **reduce**) — an associative/commutative reduce, so the
//! work is embarrassingly parallel. The reducer **replicates** the result to a content-addressed blob
//! and **seals** it against the PoW chain (tamper-proof, stranger-verifiable). Clients render the
//! live result over SSE pushed pubsub — never polling.
//!
//! The library half (`poll`, `ballot`, `shard`, `wire`, `room`, `snapshot`, `consensus`, `reducer`)
//! is pure and fully unit-tested; this module adds the thin mesh I/O loops the binary drives.

pub mod ballot;
pub mod consensus;
pub mod director;
pub mod poll;
pub mod reducer;
pub mod room;
pub mod shard;
pub mod snapshot;
pub mod wire;

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Result};
use ce_rs::CeClient;

pub use ballot::{BallotBox, Tally};
pub use poll::Poll;
pub use reducer::Reducer;
pub use room::topics;

/// Configuration for hosting one shard's authoritative cell.
#[derive(Debug, Clone)]
pub struct ShardConfig {
    /// Poll id.
    pub poll: String,
    /// Which shard of the electorate this cell owns.
    pub shard: u32,
    /// Total shards the electorate is split into.
    pub shard_count: u32,
    /// Number of poll options (tally width).
    pub options: u32,
    /// Authoritative tick rate (Hz) — paces the clock and partial re-broadcasts.
    pub hz: u32,
    /// How often (ticks) to re-advertise the shard service in the DHT.
    pub advertise_every: u64,
    /// **Replication:** how often (ticks) to snapshot the shard to a content-addressed object. `0`
    /// disables.
    pub snapshot_every: u64,
    /// How often (ticks) to re-broadcast the partial even with no new vote (so the reducer/new joiners
    /// always have a recent partial). `0` disables idle re-broadcast.
    pub heartbeat_every: u64,
    /// How long (ms) a voter is considered "live" after its last message, for the live count.
    pub liveness_ms: u64,
}

impl ShardConfig {
    pub fn new(poll: impl Into<String>, shard: u32, shard_count: u32, options: u32) -> Self {
        ShardConfig {
            poll: poll.into(),
            shard,
            shard_count,
            options,
            hz: 10,
            advertise_every: 50,
            snapshot_every: 50,
            heartbeat_every: 100,
            liveness_ms: 12_000,
        }
    }
}

/// Configuration for hosting the reducer cell.
#[derive(Debug, Clone)]
pub struct ReducerConfig {
    /// The poll being reduced.
    pub poll: Poll,
    /// Total shards to fan in.
    pub shard_count: u32,
    /// Authoritative tick rate (Hz).
    pub hz: u32,
    /// How often (ticks) to re-advertise the reducer service.
    pub advertise_every: u64,
    /// How often (ticks) to reduce + broadcast the global result.
    pub reduce_every: u64,
    /// **Replication:** how often (ticks) to snapshot the reduced result to a blob. `0` disables.
    pub snapshot_every: u64,
    /// **Consensus:** how often (ticks) to seal the result against the chain. `0` disables.
    pub seal_every: u64,
}

impl ReducerConfig {
    pub fn new(poll: Poll, shard_count: u32) -> Self {
        ReducerConfig {
            poll,
            shard_count,
            hz: 10,
            advertise_every: 50,
            reduce_every: 10,   // ~1s at 10Hz
            snapshot_every: 50, // ~5s
            seal_every: 300,    // ~30s
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Count entities seen within `liveness_ms` of now.
fn live_count(seen: &HashMap<String, u64>, liveness_ms: u64) -> u32 {
    let now = now_ms();
    seen.values().filter(|&&t| now.saturating_sub(t) <= liveness_ms).count() as u32
}

/// Host a shard's authoritative cell until `shutdown` resolves.
///
/// The real single-writer loop: subscribe to the shard's input topic, advertise the shard for
/// discovery, drain the node's inbound stream applying each authenticated vote to the [`BallotBox`]
/// (the only place one-vote-per-identity is decided), broadcast a fresh partial tally when it
/// changes, and on timers replicate. Reconnects with backoff; I/O failures are logged, never fatal.
pub async fn run_shard(
    ce: &CeClient,
    cfg: ShardConfig,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<()> {
    use futures_util::StreamExt as _;

    let host_id = ce.status().await.map(|s| s.node_id).unwrap_or_else(|_| "local".to_string());
    let in_topic = topics::input(&cfg.poll, cfg.shard);
    let partial_topic = topics::partial(&cfg.poll, cfg.shard);
    let service = topics::shard_service(&cfg.poll, cfg.shard);

    ce.subscribe(&in_topic).await?;
    if let Err(e) = ce.advertise_service(&service).await {
        tracing::warn!(error = %e, "initial advertise_service failed (continuing)");
    }

    let hz = cfg.hz.max(1);
    let dt_ms = (1000 / hz as u64).max(1);

    // REPLICATION / FAILOVER: adopt a prior owner's latest replicated ballot box, so the shard
    // resumes with the single-vote invariant intact instead of empty. Best-effort.
    let mut bb = match adopt_latest_shard(ce, &cfg.poll, cfg.shard).await {
        Ok(Some(b)) => {
            tracing::info!(poll = %cfg.poll, shard = cfg.shard, ballots = b.voter_count(), "adopted replicated shard snapshot on startup");
            b
        }
        _ => BallotBox::new(cfg.shard, cfg.shard_count, cfg.options),
    };
    // Reconcile config in case the adopted snapshot predates a reshard.
    bb.shard = cfg.shard;
    bb.shard_count = cfg.shard_count;
    bb.options = cfg.options;

    let mut seen: HashMap<String, u64> = HashMap::new();

    let mut tick_timer = tokio::time::interval(Duration::from_millis(dt_ms));
    tick_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let mut backoff = Duration::from_millis(250);
    tokio::pin!(shutdown);

    tracing::info!(poll = %cfg.poll, shard = cfg.shard, shards = cfg.shard_count, host = %host_id, hz, "poll shard cell hosting started");

    loop {
        let stream = match ce.messages_stream().await {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(error = %e, "messages_stream open failed; backing off");
                tokio::select! {
                    _ = &mut shutdown => return Ok(()),
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(10));
                continue;
            }
        };
        backoff = Duration::from_millis(250);
        tokio::pin!(stream);

        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    tracing::info!(poll = %cfg.poll, shard = cfg.shard, "shutdown requested; stopping shard");
                    return Ok(());
                }

                _ = tick_timer.tick() => {
                    bb.advance();

                    if bb.tick.is_multiple_of(cfg.advertise_every)
                        && let Err(e) = ce.advertise_service(&service).await
                    {
                        tracing::debug!(error = %e, "re-advertise failed (transient)");
                    }

                    // Idle heartbeat: re-broadcast the partial so the reducer always has a recent one.
                    if cfg.heartbeat_every > 0 && bb.tick.is_multiple_of(cfg.heartbeat_every) {
                        broadcast_partial(ce, &cfg.poll, &partial_topic, &bb, &host_id).await;
                    }

                    // REPLICATION: snapshot off the tick on a clone so blob I/O never stalls the loop.
                    if cfg.snapshot_every > 0 && bb.tick.is_multiple_of(cfg.snapshot_every) && bb.voter_count() > 0 {
                        let ce2 = ce.clone();
                        let poll2 = cfg.poll.clone();
                        let snap_bb = bb.clone();
                        tokio::spawn(async move {
                            if let Err(e) = director::replicate_shard(&ce2, &poll2, &snap_bb).await {
                                tracing::debug!(error = %e, "shard replication failed (transient)");
                            }
                        });
                    }
                }

                item = stream.next() => match item {
                    Some(Ok(m)) => {
                        if m.topic != in_topic {
                            continue;
                        }
                        let payload = match m.payload() {
                            Ok(p) => p,
                            Err(e) => { tracing::debug!(error = %e, "bad payload hex"); continue; }
                        };
                        let msg = match wire::ClientMsg::decode(&payload) {
                            Ok(msg) => msg,
                            Err(e) => { tracing::debug!(error = %e, from = %m.from, "undecodable client msg"); continue; }
                        };
                        seen.insert(m.from.clone(), now_ms());
                        match room::apply_client_msg(&mut bb, &m.from, msg) {
                            room::Applied::Voted(seq) => {
                                tracing::debug!(from = %m.from, seq, shard = cfg.shard, "accepted vote; broadcasting partial");
                                broadcast_partial(ce, &cfg.poll, &partial_topic, &bb, &host_id).await;
                            }
                            room::Applied::Withdrawn(true) => {
                                seen.remove(&m.from);
                                broadcast_partial(ce, &cfg.poll, &partial_topic, &bb, &host_id).await;
                            }
                            // Hello / no-op / nothing-to-withdraw -> still re-send the partial so a new
                            // joiner (or a rejected voter) sees authoritative state immediately.
                            _ => broadcast_partial(ce, &cfg.poll, &partial_topic, &bb, &host_id).await,
                        }
                        let _ = live_count(&seen, cfg.liveness_ms);
                    }
                    Some(Err(e)) => { tracing::warn!(error = %e, "message stream error; reconnecting"); break; }
                    None => { tracing::warn!("message stream ended; reconnecting"); break; }
                }
            }
        }
    }
}

/// Build and publish the shard's current partial tally (best-effort).
async fn broadcast_partial(ce: &CeClient, poll: &str, partial_topic: &str, bb: &BallotBox, host: &str) {
    let p = room::build_partial(poll, bb, host, now_ms());
    match p.encode() {
        Ok(bytes) => {
            if let Err(e) = ce.publish(partial_topic, &bytes).await {
                tracing::debug!(error = %e, "partial publish failed (transient)");
            }
        }
        Err(e) => tracing::warn!(error = %e, "partial encode failed"),
    }
}

/// Host the reducer cell until `shutdown` resolves.
///
/// Subscribes to every shard's partial topic, ingests partials into a [`Reducer`], and on a timer
/// reduces them into the global result, broadcasts it (the live result clients render), and
/// periodically replicates + seals it against the chain.
pub async fn run_reducer(
    ce: &CeClient,
    cfg: ReducerConfig,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<()> {
    use futures_util::StreamExt as _;

    let host_id = ce.status().await.map(|s| s.node_id).unwrap_or_else(|_| "local".to_string());
    let poll = cfg.poll.clone();
    let options = poll.option_count() as u32;
    let result_topic = topics::result(&poll.id);
    let reducer_service = topics::reducer_service(&poll.id);

    // Subscribe to every shard's partial topic — the map outputs we fan in.
    let mut partial_topics = Vec::with_capacity(cfg.shard_count as usize);
    for s in 0..cfg.shard_count {
        let t = topics::partial(&poll.id, s);
        ce.subscribe(&t).await?;
        partial_topics.push(t);
    }
    if let Err(e) = ce.advertise_service(&reducer_service).await {
        tracing::warn!(error = %e, "initial reducer advertise failed (continuing)");
    }

    let mut reducer = Reducer::new(poll.id.clone(), cfg.shard_count, options);
    let mut last_cid = String::new();

    let hz = cfg.hz.max(1);
    let dt_ms = (1000 / hz as u64).max(1);
    let mut tick: u64 = 0;
    let mut tick_timer = tokio::time::interval(Duration::from_millis(dt_ms));
    tick_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let mut backoff = Duration::from_millis(250);
    tokio::pin!(shutdown);

    tracing::info!(poll = %poll.id, shards = cfg.shard_count, host = %host_id, hz, "poll reducer cell hosting started");

    loop {
        let stream = match ce.messages_stream().await {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(error = %e, "messages_stream open failed; backing off");
                tokio::select! {
                    _ = &mut shutdown => return Ok(()),
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(10));
                continue;
            }
        };
        backoff = Duration::from_millis(250);
        tokio::pin!(stream);

        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    tracing::info!(poll = %poll.id, "shutdown requested; stopping reducer");
                    return Ok(());
                }

                _ = tick_timer.tick() => {
                    tick += 1;

                    if tick.is_multiple_of(cfg.advertise_every)
                        && let Err(e) = ce.advertise_service(&reducer_service).await
                    {
                        tracing::debug!(error = %e, "reducer re-advertise failed (transient)");
                    }

                    // REDUCE + broadcast the live global result.
                    if tick.is_multiple_of(cfg.reduce_every) {
                        let global = reducer.reduce();
                        let snap = snapshot::ResultSnapshot::new(
                            &poll.id, poll.fingerprint(), cfg.shard_count, reducer.shards_reduced(), reducer.round, global.counts.clone(),
                        );

                        // REPLICATION: pin the reduced result and keep the CID for the next result frame.
                        if cfg.snapshot_every > 0 && tick.is_multiple_of(cfg.snapshot_every) && global.total() > 0 {
                            match director::replicate_result(ce, &poll, &snap).await {
                                Ok(cid) => last_cid = cid,
                                Err(e) => tracing::debug!(error = %e, "result replication failed (transient)"),
                            }
                        }

                        let result = wire::PollResult {
                            tag: wire::ResultTag::Result,
                            poll: poll.id.clone(),
                            shard_count: cfg.shard_count,
                            shards_reduced: reducer.shards_reduced(),
                            round: reducer.round,
                            counts: global.counts.clone(),
                            total: global.total(),
                            leader: global.leader(),
                            cid: last_cid.clone(),
                            seal_height: 0,
                            seal_hash: String::new(),
                            host: host_id.clone(),
                            ts: now_ms(),
                        };
                        if let Ok(bytes) = result.encode()
                            && let Err(e) = ce.publish(&result_topic, &bytes).await
                        {
                            tracing::debug!(error = %e, "result publish failed (transient)");
                        }

                        // CONSENSUS: periodically seal the reduced result against the PoW chain. We
                        // re-pin THIS round's snapshot first so the seal's CID and digest commit to
                        // the exact bytes a verifier will re-fetch (the CID is content-addressed, so
                        // re-pinning identical state is a no-op that just returns the same CID).
                        if cfg.seal_every > 0 && tick.is_multiple_of(cfg.seal_every) && global.total() > 0 {
                            let ce2 = ce.clone();
                            let poll2 = poll.clone();
                            let snap2 = snap.clone();
                            let host2 = host_id.clone();
                            tokio::spawn(async move {
                                match director::replicate_result(&ce2, &poll2, &snap2).await {
                                    Ok(cid) => {
                                        if let Err(e) = director::seal_result(&ce2, &poll2.id, &snap2, &cid, &host2).await {
                                            tracing::debug!(error = %e, "result seal failed (transient)");
                                        }
                                    }
                                    Err(e) => tracing::debug!(error = %e, "seal pre-pin failed (transient)"),
                                }
                            });
                        }
                    }
                }

                item = stream.next() => match item {
                    Some(Ok(m)) => {
                        if !partial_topics.iter().any(|t| t == &m.topic) {
                            continue;
                        }
                        if let Ok(payload) = m.payload()
                            && let Ok(p) = wire::ShardPartial::decode(&payload)
                        {
                            reducer.ingest(p);
                        }
                    }
                    Some(Err(e)) => { tracing::warn!(error = %e, "reducer stream error; reconnecting"); break; }
                    None => { tracing::warn!("reducer stream ended; reconnecting"); break; }
                }
            }
        }
    }
}

/// **Replication / failover:** find the freshest replicated snapshot for a shard and restore its
/// [`BallotBox`], or `None` if no replica is announced in a short listening window.
pub async fn adopt_latest_shard(ce: &CeClient, poll: &str, shard: u32) -> Result<Option<BallotBox>> {
    use futures_util::StreamExt as _;

    let topic = topics::shard_snapshot(poll, shard);
    ce.subscribe(&topic).await?;

    let mut best: Option<director::SnapshotAnnounce> = None;
    let listen = async {
        if let Ok(stream) = ce.messages_stream().await {
            tokio::pin!(stream);
            while let Some(Ok(m)) = stream.next().await {
                if m.topic != topic {
                    continue;
                }
                if let Ok(bytes) = m.payload()
                    && let Ok(ann) = serde_json::from_slice::<director::SnapshotAnnounce>(&bytes)
                    && best.as_ref().map(|b| ann.at > b.at).unwrap_or(true)
                {
                    best = Some(ann);
                }
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(6), listen).await;

    match best {
        Some(ann) => Ok(Some(director::restore_shard(ce, &ann.cid).await?)),
        None => Ok(None),
    }
}

/// Discover the NodeId of a backend currently owning a shard, if any (via the DHT service record).
pub async fn discover_shard_owner(ce: &CeClient, poll: &str, shard: u32) -> Result<Option<String>> {
    let owners = ce.find_service(&topics::shard_service(poll, shard)).await?;
    Ok(owners.into_iter().next())
}

/// Convenience: connect to the local node and host a shard forever (until ctrl-c).
pub async fn host_shard_local(poll: &str, shard: u32, shard_count: u32, options: u32, hz: u32) -> Result<()> {
    let ce = CeClient::local();
    if !ce.health().await.unwrap_or(false) {
        return Err(anyhow!("local CE node is not reachable at {} — start it with `ce start`", ce.base_url()));
    }
    let mut cfg = ShardConfig::new(poll, shard, shard_count, options);
    cfg.hz = hz;
    run_shard(&ce, cfg, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shard_config_defaults_are_sane() {
        let c = ShardConfig::new("main", 0, 8, 4);
        assert_eq!(c.hz, 10);
        assert!(c.advertise_every > 0);
        assert_eq!(c.shard_count, 8);
        assert_eq!(c.options, 4);
    }

    #[test]
    fn reducer_config_defaults_are_sane() {
        let c = ReducerConfig::new(Poll::default_demo(), 8);
        assert_eq!(c.shard_count, 8);
        assert!(c.reduce_every > 0);
        assert!(c.seal_every > 0);
    }

    #[test]
    fn live_count_respects_window() {
        let mut seen = HashMap::new();
        let now = now_ms();
        seen.insert("fresh".to_string(), now);
        seen.insert("stale".to_string(), now.saturating_sub(60_000));
        assert_eq!(live_count(&seen, 12_000), 1);
    }

    #[test]
    fn now_ms_is_nonzero() {
        assert!(now_ms() > 0);
    }

    // An end-to-end check of the deterministic map/reduce pipeline WITHOUT a mesh: many voters across
    // shards, each shard reduced to a partial, partials reduced to the global result — exactly what
    // the cells do over the network, but in-process so it's a unit test.
    #[test]
    fn sharded_map_reduce_matches_a_single_tally() {
        let shard_count = 8u32;
        let options = 4u32;
        let mut shards: Vec<BallotBox> = (0..shard_count).map(|s| BallotBox::new(s, shard_count, options)).collect();

        // 1000 voters, each routed to its shard and voting deterministically; some switch.
        let mut reference = vec![0u64; options as usize];
        for i in 0..1000u32 {
            let voter = format!("voter-node-{i}");
            let s = shard::voter_shard(&voter, shard_count);
            let opt = i % options;
            shards[s as usize].vote(&voter, opt).unwrap();
            // every 7th voter switches once.
            let final_opt = if i.is_multiple_of(7) {
                let alt = (opt + 1) % options;
                shards[s as usize].vote(&voter, alt).unwrap();
                alt
            } else {
                opt
            };
            reference[final_opt as usize] += 1;
        }

        // MAP: each shard -> partial. REDUCE: sum partials.
        let mut red = Reducer::new("main", shard_count, options);
        for bb in &shards {
            let p = room::build_partial("main", bb, "h", 0);
            red.ingest(p);
        }
        let global = red.peek();

        assert_eq!(global.counts, reference, "sharded map/reduce equals a single global tally");
        assert_eq!(global.total(), 1000, "exactly one vote per identity, globally");
    }
}
