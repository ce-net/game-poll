# game-poll — flagship distributed mesh backend for CE Live Poll

A real, distributed, scalable backend for **CE Live Poll**, a live voting demo built to
**demonstrate that CE is a global supercomputer** — not one shallow vote server. The electorate (all
voters) is **sharded across the mesh**: each voter is rendezvous-hashed to exactly one shard cell
that authoritatively owns that voter's **single ballot** (the one-vote-per-CE-identity rule a CRDT
provably cannot enforce). Shards run **concurrently** across many nodes, each emitting a partial
tally (the **map**); a **reducer** cell sums the partials slot-wise (the **reduce**), **replicates**
the global result to content-addressed blobs, and **seals** it against the PoW chain so the result is
tamper-proof and **verifiable by a stranger**. Results stream live over **SSE**.

It is a CE **mesh app**: it talks to the world only through the local CE node's libp2p mesh
(`ce-rs` -> `CeClient::local()` -> `http://127.0.0.1:8844`), never a central server. The frontend
(`web/demos/poll/`) talks to the backend **only** over the same-origin node bridge
(`window.__ceNode` or `/ce`) via `/mesh/publish`, `/mesh/subscribe`, and the
`/mesh/messages/stream` SSE — it never contacts `ce-net.com`, `/db`, `/rt`, or any remote origin
(the page's CSP `connect-src 'self'` enforces this). The old version cheated through a central HTTP
`/db` + `/rt`; that is gone.

## Why a poll is the sharpest demo of the CRDT-impossible case

The defining rule of a live poll is **one counted vote per identity**, changeable (switching options
*moves* your single vote, never adds one). That is precisely the property a CRDT cannot give:

- A grow-only counter per option converges, but nothing stops one identity incrementing two options,
  or being double-counted after a partition heals — there is no global "this identity already voted"
  invariant a merge can preserve.
- A per-voter last-write-wins register gives switchable single votes *only* if every voter has one
  register it alone writes — but then the tally (a sum over voters) is not a mergeable CRDT, and a
  malicious peer can fabricate registers for identities that never voted.

Uniqueness across the *whole* electorate is a **global-agreement** property, not a convergence
property. CE supplies the missing piece two ways, both wired here: an **authoritative single writer**
per shard (a voter maps to one shard globally, so "at most one ballot per identity" holds with no
cross-shard coordination) and a **chain-sealed result** (the count itself is tamper-evident).

## What each CE capability buys, and where it is wired

| Showcase | Where (module / fn) | SDK call(s) | What a live multi-node mesh shows |
|---|---|---|---|
| **CONSENSUS** — one-vote-per-CE-identity (the un-CRDT-able part) | `ballot::BallotBox::{vote,partial_tally}` (single authoritative writer per shard); identity is `AppMessage.from` | (authority is the shard-owner host) | Each voter NodeId maps to one shard (`shard::voter_shard`); that shard's cell is the sole writer of the voter's single ballot. Switching moves the one ballot; a second vote from the same identity never adds a count. A client cannot vote as another or stuff the box — identity is the node-authenticated sender. |
| **CONSENSUS** — tamper-proof, stranger-verifiable result on-chain | `consensus::{ResultSeal}` + `director::seal_result` | `put_object`, `beacon`, `publish` | Every ~30s the reducer seals the canonical reduced result: its content-id is bound to the PoW tip (height+hash). Anyone re-fetches by CID and re-checks the chain; a reducer that flips one count produces a different CID and breaks the published seal. |
| **DISTRIBUTION** — the electorate is sharded; each shard's authority runs on *another* node | `shard::shard_owner` (rendezvous hash on shard id) + `director::{shard_owner_node, choose_host, deploy_shard_cell, deploy_reducer_cell}`; CLI `game-poll place` | `atlas`, `netgraph`, `mesh_deploy` | `place --poll main --shards 8` selects a host per shard and deploys `game-poll shard --shard k` there, plus the reducer on the best host. Different shards land on different nodes — one logical poll tallied by the whole mesh. |
| **CONCURRENCY** — parallel map/reduce across many shard cells | `shard::shard_owner` + `ballot::Tally::merge` + `reducer::Reducer` | `atlas`, `subscribe`, `publish` | N shards tally N disjoint slices of the electorate at once on N nodes (the **map**); the reducer fans in their partials and sums them slot-wise (the **reduce**). The sum is associative/commutative, so partials reduce in any order; tests assert the sharded map/reduce equals a single global tally. Shards spread evenly (HRW) and only `~1/N` move on a node change. |
| **REPLICATION** — verifiable result + shard state pinned to blobs | `snapshot::{ShardSnapshot, ResultSnapshot}` + `director::{replicate_shard, restore_shard, replicate_result}`; `adopt_latest_shard` on startup | `put_object`, `get_object`, `advertise_service`, `publish` | Every ~5s each shard `put_object`s a faithful ballot-box snapshot (preserving one-vote-per-identity across failover) and the reducer pins the reduced result; the result CID is what the seal commits to. A new shard owner adopts the latest CID on startup and resumes with bounded loss. Content-addressed = every holder is a CDN edge. |
| **LATENCY** — vote to the *nearest* shard owner; atlas-guided placement; SSE not polling | `shard::{best_host, nearest_owner}` + `director::nearest_shard_owner`; reducer/shards broadcast over SSE | `atlas`, `netgraph`, `find_service`, `messages_stream` | Among capable hosts the closest (by measured RTT) wins placement; a client sends its vote to the nearest live owner of its shard and renders the result over `/mesh/messages/stream` push, never polling. |
| **AUTH** — voters are CE NodeIds | `room::apply_client_msg` / `wire` | (pubsub `AppMessage.from`) | The node delivers the authenticated sender NodeId with every vote; the wire payload never carries a voter id, so a client cannot vote as another or dodge the single-vote rule. No central auth server. |
| **ECONOMY** — pay the hosting node per work unit | `director::{open_hosting_channel, sign_hosting_receipt}` | `channel_open`, `sign_receipt` | The poll operator opens a payment channel to a cell's host and signs an incremental receipt per hosting interval — the marketplace angle that makes hosting a poll cell a paid service. (Wired in the director; the frontend does not yet drive it — see Deferred.) |

## Architecture

```
  browsers (web/demos/poll)            shard cells (game-poll shard, one per slice, on chosen nodes)
  ─────────────────────────            ───────────────────────────────────────────────────────────
  same-origin node bridge              ce-rs -> CeClient::local()  (= the libp2p mesh)
   my NodeId -> voterShard()            BallotBox: one ballot per identity (the CONSENSUS guarantee)
   publish {t:vote} to s<k>/in   ─────► run_shard: apply vote, broadcast partial tally (the MAP)
   subscribe .../result, .../seal           │ replicate ballot box to a blob (REPLICATION)
                                             ▼
                                      reducer cell (game-poll reduce, on the best node)
                                       run_reducer: ingest every shard partial,
                                         sum slot-wise (the REDUCE), broadcast PollResult,
                                         pin the result (REPLICATION), seal vs PoW chain (CONSENSUS)
```

The pure, deterministic cores — the authoritative ballot logic (`ballot`), voter/shard rendezvous
hashing (`shard`), the map/reduce aggregator (`reducer`), snapshot capture/restore determinism incl.
one-vote-per-identity survival across failover (`snapshot`), and the canonical result + chain-seal
tamper detection (`consensus`) — are **really implemented and unit-tested**. The mesh I/O in
`director`, `run_shard`, and `run_reducer` is real `ce-rs` against the local node.

## Running

```bash
ce start                                              # the local CE node (the mesh) must be up

# All-in-one local demo (every shard + the reducer in one process on this node):
game-poll host --poll main --shards 8

# Or, on a real mesh, place each cell on its best/owner node over the mesh:
game-poll place --poll main --shards 8 --image ce-net/game-poll:latest

# Run individual cells by hand:
game-poll shard --poll main --shard 0 --shards 8       # one authoritative electorate shard
game-poll reduce --poll main --shards 8                # the map/reduce aggregator

game-poll owner   --poll main --shard 3                # which node rendezvous-hash assigns shard 3 to
game-poll nearest --poll main --shard 3                # nearest live owner of shard 3 (client view)
```

## Testing

Built and tested on Hetzner (the dev laptop disk is tiny — never `cargo` locally):

```bash
cd ~/ce-net && tools/remote-test.sh game-poll --clippy
```

The end-to-end multi-node behavior (a shard cell actually placed on a second box, a voter writing to
the nearest owner, the reducer fanning in partials from cells on different nodes, a standby adopting a
shard snapshot after the owner vanishes, the sealed result verified by a stranger across the mesh)
**requires a running multi-node mesh to observe** — the code paths exist and are exercised against the
local node, but the cross-node demo needs two-plus nodes. The all-in-one `game-poll host` exercises
the full map/reduce + replication + seal pipeline on a single node.

## Deferred (documented, not faked)

- **Frontend-driven payment channels**: `director::{open_hosting_channel, sign_hosting_receipt}` wire
  the per-interval hosting fee (`channel_open` / `sign_receipt`) on the backend, but the browser does
  not yet open a channel or sign receipts. Driving the economy from the operator (or from the deploy
  `bid`) is the clean follow-up; the `place` path already routes a funded `bid` through `mesh_deploy`.
- **Explicit multi-node pinning (`ce-pin`)**: replication uses `put_object` + holder
  `advertise_service` + a CID announcement on the `/snap` topic, so any node that fetches a snapshot
  caches it and a standby can discover and restore the freshest one. A *directed* "pin this CID on N
  named nodes" API is not yet in the `ce-rs` SDK; when it lands, `director::{replicate_shard,
  replicate_result}` are the one place to add the explicit pin call.
- **On-chain ballot anchoring**: uniqueness is enforced by the per-shard single writer and the
  result is chain-sealed; recording *each ballot* as a chain transaction (so the per-identity vote
  set is itself globally ordered on-chain, not only the reduced result) is a heavier consensus mode
  the `beacon`/seal substrate already points at.
- **Capability-gated polls**: `place` accepts a `--grant` CE capability token for the deploys; gating
  *who may vote* in a poll behind `ce-cap` is the next hardening step.
- **Reducer redundancy / election**: one reducer is placed on the best host; a standby reducer that
  takes over from the latest result snapshot (mirroring the shard failover path) is the follow-up for
  reducer high-availability.
```
