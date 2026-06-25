//! game-poll binary — host CE Live Poll cells over the mesh, or **place** them on the best nodes.
//! Connects to the local CE node (`http://127.0.0.1:8844`, the libp2p mesh).
//!
//! ```text
//! ce start                                         # the local node must be running
//! game-poll host                                    # all-in-one: every shard + the reducer here (demo)
//! game-poll shard --poll main --shard 0 --shards 8  # host one electorate shard (authoritative)
//! game-poll reduce --poll main --shards 8           # host the map/reduce aggregator
//! game-poll place --poll main --shards 8 --image ce-net/game-poll:latest
//!                                                   # atlas-guided: deploy every shard + reducer on the mesh
//! game-poll owner --poll main --shard 3             # which node rendezvous-hash assigns this shard to
//! game-poll nearest --poll main --shard 3           # nearest live owner of this shard (client view)
//! ```

use anyhow::{anyhow, Result};
use ce_rs::{Amount, CeClient};
use clap::{Parser, Subcommand};
use game_poll::{director, run_reducer, run_shard, Poll, ReducerConfig, ShardConfig};

/// Default shard count for the demo electorate.
const DEFAULT_SHARDS: u32 = 8;

#[derive(Parser, Debug)]
#[command(name = "game-poll", about = "Authoritative, distributed mesh backend for CE Live Poll")]
struct Args {
    /// Override the local node base URL (defaults to the SDK's 127.0.0.1:8844).
    #[arg(long, env = "CE_BASE_URL", global = true)]
    base_url: Option<String>,

    #[command(subcommand)]
    cmd: Option<Cmd>,
}

#[derive(Subcommand, Debug)]
enum Cmd {
    /// All-in-one local demo: host every shard cell AND the reducer in this one process. Lets a
    /// single node run the whole sharded map/reduce locally; on a real mesh you would `place` instead.
    Host {
        /// Poll id.
        #[arg(long, default_value = "main")]
        poll: String,
        /// Number of electorate shards.
        #[arg(long, default_value_t = DEFAULT_SHARDS)]
        shards: u32,
        /// Authoritative tick rate (Hz).
        #[arg(long, default_value_t = 10)]
        hz: u32,
    },
    /// Host one electorate shard's authoritative cell (the single writer enforcing one-vote-per-id).
    Shard {
        #[arg(long, default_value = "main")]
        poll: String,
        #[arg(long)]
        shard: u32,
        #[arg(long, default_value_t = DEFAULT_SHARDS)]
        shards: u32,
        #[arg(long, default_value_t = 10)]
        hz: u32,
    },
    /// Host the reducer cell: fan in every shard's partials, reduce to the global result, replicate +
    /// seal it against the chain.
    Reduce {
        #[arg(long, default_value = "main")]
        poll: String,
        #[arg(long, default_value_t = DEFAULT_SHARDS)]
        shards: u32,
        #[arg(long, default_value_t = 10)]
        hz: u32,
    },
    /// DISTRIBUTION + LATENCY: pick the best mesh host per shard (and the reducer) and deploy each
    /// cell there over the mesh.
    Place {
        #[arg(long, default_value = "main")]
        poll: String,
        #[arg(long, default_value_t = DEFAULT_SHARDS)]
        shards: u32,
        /// Container image carrying the `game-poll` binary to run as each cell.
        #[arg(long, default_value = "ce-net/game-poll:latest")]
        image: String,
        /// How long each deployed cell should run (seconds).
        #[arg(long, default_value_t = 3600)]
        duration_secs: u64,
        /// Credits to fund each deploy with.
        #[arg(long, default_value_t = 100)]
        bid: u64,
        /// Optional CE capability token authorizing the deploys on the targets.
        #[arg(long)]
        grant: Option<String>,
    },
    /// CONCURRENCY: print the node that rendezvous-hash assigns this shard's cell to.
    Owner {
        #[arg(long, default_value = "main")]
        poll: String,
        #[arg(long)]
        shard: u32,
    },
    /// LATENCY (client view): print the nearest live owner of this shard.
    Nearest {
        #[arg(long, default_value = "main")]
        poll: String,
        #[arg(long)]
        shard: u32,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let ce = match &args.base_url {
        Some(url) => CeClient::new(url.clone()),
        None => CeClient::local(),
    };

    if !ce.health().await.unwrap_or(false) {
        return Err(anyhow!(
            "local CE node is not reachable at {} — start it with `ce start` first",
            ce.base_url()
        ));
    }

    match args.cmd.unwrap_or(Cmd::Host { poll: "main".into(), shards: DEFAULT_SHARDS, hz: 10 }) {
        Cmd::Host { poll, shards, hz } => host_all(&ce, &poll, shards, hz).await,
        Cmd::Shard { poll, shard, shards, hz } => {
            let mut cfg = ShardConfig::new(&poll, shard, shards, Poll::default_demo().option_count() as u32);
            cfg.hz = hz;
            run_shard(&ce, cfg, ctrl_c()).await
        }
        Cmd::Reduce { poll, shards, hz } => {
            let mut p = Poll::default_demo();
            p.id = poll;
            let mut cfg = ReducerConfig::new(p, shards);
            cfg.hz = hz;
            run_reducer(&ce, cfg, ctrl_c()).await
        }
        Cmd::Place { poll, shards, image, duration_secs, bid, grant } => {
            place_all(&ce, &poll, shards, &image, duration_secs, Amount::from_credits(bid), grant.as_deref()).await
        }
        Cmd::Owner { poll, shard } => {
            match director::shard_owner_node(&ce, shard).await? {
                Some(owner) => println!("poll {poll} shard {shard} -> owner {owner}"),
                None => println!("poll {poll} shard {shard}: no capable host in the atlas"),
            }
            Ok(())
        }
        Cmd::Nearest { poll, shard } => {
            match director::nearest_shard_owner(&ce, &poll, shard).await? {
                Some(owner) => println!("poll {poll} shard {shard}: nearest live owner {owner}"),
                None => println!("poll {poll} shard {shard}: no live owner advertising the shard"),
            }
            Ok(())
        }
    }
}

/// All-in-one: run every shard cell and the reducer concurrently in this process. ctrl-c stops all.
async fn host_all(ce: &CeClient, poll: &str, shards: u32, hz: u32) -> Result<()> {
    let options = Poll::default_demo().option_count() as u32;
    let shutdown = tokio_shutdown();
    let mut handles = Vec::new();

    for shard in 0..shards {
        let ce = ce.clone();
        let mut sd = shutdown.clone();
        let poll = poll.to_string();
        handles.push(tokio::spawn(async move {
            let mut cfg = ShardConfig::new(&poll, shard, shards, options);
            cfg.hz = hz;
            if let Err(e) = run_shard(&ce, cfg, async move { sd.changed().await.ok(); }).await {
                tracing::error!(shard, error = %e, "shard cell exited with error");
            }
        }));
    }

    // The reducer.
    {
        let ce = ce.clone();
        let mut sd = shutdown.clone();
        let mut p = Poll::default_demo();
        p.id = poll.to_string();
        handles.push(tokio::spawn(async move {
            let mut cfg = ReducerConfig::new(p, shards);
            cfg.hz = hz;
            if let Err(e) = run_reducer(&ce, cfg, async move { sd.changed().await.ok(); }).await {
                tracing::error!(error = %e, "reducer cell exited with error");
            }
        }));
    }

    for h in handles {
        let _ = h.await;
    }
    Ok(())
}

/// DISTRIBUTION: deploy every shard cell on its rendezvous-hash owner (atlas/latency-guided) and the
/// reducer on the best host, all over the mesh.
async fn place_all(
    ce: &CeClient,
    poll: &str,
    shards: u32,
    image: &str,
    duration_secs: u64,
    bid: Amount,
    grant: Option<&str>,
) -> Result<()> {
    for shard in 0..shards {
        let host = director::shard_owner_node(ce, shard)
            .await?
            .ok_or_else(|| anyhow!("no capable host for shard {shard} of poll {poll}"))?;
        let job_id = director::deploy_shard_cell(ce, &host, poll, shard, shards, image, duration_secs, bid, grant).await?;
        println!("placed poll {poll} shard {shard} on host {host} (job {job_id})");
    }

    let reducer_host = director::choose_host(ce)
        .await?
        .ok_or_else(|| anyhow!("no capable host for the reducer of poll {poll}"))?;
    let job_id = director::deploy_reducer_cell(ce, &reducer_host, poll, shards, image, duration_secs, bid, grant).await?;
    println!("placed poll {poll} reducer on host {reducer_host} (job {job_id})");
    Ok(())
}

async fn ctrl_c() {
    let _ = tokio::signal::ctrl_c().await;
}

/// A broadcast that fires once on ctrl-c, so every cell task can await its own receiver.
fn tokio_shutdown() -> tokio::sync::watch::Receiver<bool> {
    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = tx.send(true);
    });
    rx
}
