//! Room glue: topic naming, and the authenticated-message -> ballot pipeline. Pure (no mesh I/O) so
//! the whole `vote -> authority -> partial tally` path is unit-tested.

use crate::ballot::{BallotBox, Reject};
use crate::wire::{ClientMsg, ShardPartial};

/// Topic naming. A shard is the unit a cell hosts and a client subscribes to; the reducer owns one
/// poll-wide result topic. All topics are poll-scoped so multiple polls coexist on the mesh.
pub mod topics {
    /// The game namespace (also the frontend's app id).
    pub const GAME: &str = "poll";

    /// Input topic a client publishes votes on, for one shard of one poll.
    pub fn input(poll: &str, shard: u32) -> String {
        format!("ce-game/{GAME}/{poll}/s{shard}/in")
    }

    /// Partial-tally topic a shard cell broadcasts its map output on.
    pub fn partial(poll: &str, shard: u32) -> String {
        format!("ce-game/{GAME}/{poll}/s{shard}/partial")
    }

    /// DHT service name a shard cell advertises so clients/the reducer can discover the live owner.
    pub fn shard_service(poll: &str, shard: u32) -> String {
        format!("ce-game/{GAME}/{poll}/s{shard}")
    }

    /// Topic the reducer broadcasts the reduced global [`crate::wire::PollResult`] on.
    pub fn result(poll: &str) -> String {
        format!("ce-game/{GAME}/{poll}/result")
    }

    /// Topic the reducer broadcasts the chain [`crate::consensus::ResultSeal`] on.
    pub fn seal(poll: &str) -> String {
        format!("ce-game/{GAME}/{poll}/seal")
    }

    /// DHT service name the reducer advertises (poll-wide), so clients discover where to read results.
    pub fn reducer_service(poll: &str) -> String {
        format!("ce-game/{GAME}/{poll}/reducer")
    }

    /// DHT service / pubsub suffix a shard's latest replica is announced under.
    pub fn shard_snapshot(poll: &str, shard: u32) -> String {
        format!("{}/snap", shard_service(poll, shard))
    }

    /// DHT service / pubsub suffix the reducer's latest result replica is announced under.
    pub fn result_snapshot(poll: &str) -> String {
        format!("{}/snap", reducer_service(poll))
    }
}

/// Derive a stable hue (0..360) from a NodeId — matches the frontend so a voter's color agrees
/// everywhere. (Display only; the count is the authoritative thing.)
pub fn hue_for(node_id: &str) -> u32 {
    (crate::shard::fnv1a64(node_id.as_bytes()) % 360) as u32
}

/// The outcome of applying one client message to a shard's ballot box.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Applied {
    /// A vote was accepted at this write sequence; the cell should rebroadcast its partial.
    Voted(u64),
    /// A vote was rejected (bad option / no-op) — nothing changed.
    Rejected(Reject),
    /// A liveness ping (`Hello`): the voter should be counted live, and re-sent the partial.
    Hello,
    /// A withdrawal that removed a ballot (the cell should rebroadcast); `false` if nothing to drop.
    Withdrawn(bool),
}

/// Apply one authenticated client message from `from` (the verified sender NodeId) to `bb`. Identity
/// is taken from `from`, never the payload, so a client cannot vote as another or stuff the box.
pub fn apply_client_msg(bb: &mut BallotBox, from: &str, msg: ClientMsg) -> Applied {
    match msg {
        ClientMsg::Hello => Applied::Hello,
        ClientMsg::Withdraw => Applied::Withdrawn(bb.withdraw(from)),
        ClientMsg::Vote { option } => match bb.vote(from, option) {
            Ok(seq) => Applied::Voted(seq),
            Err(r) => Applied::Rejected(r),
        },
    }
}

/// Build the partial-tally wire frame for a shard's current authoritative state.
pub fn build_partial(poll: &str, bb: &BallotBox, host: &str, now_ms: u64) -> ShardPartial {
    ShardPartial::new(poll, bb.shard, bb.shard_count, bb.tick, &bb.partial_tally(), host, now_ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_names_are_poll_and_shard_keyed() {
        assert_eq!(topics::input("main", 3), "ce-game/poll/main/s3/in");
        assert_eq!(topics::partial("main", 3), "ce-game/poll/main/s3/partial");
        assert_eq!(topics::shard_service("main", 3), "ce-game/poll/main/s3");
        assert_eq!(topics::result("main"), "ce-game/poll/main/result");
        assert_eq!(topics::seal("main"), "ce-game/poll/main/seal");
        assert_ne!(topics::input("main", 3), topics::input("main", 4));
        assert_ne!(topics::input("main", 3), topics::input("other", 3));
    }

    #[test]
    fn apply_vote_uses_authenticated_identity() {
        let mut bb = BallotBox::new(0, 1, 4);
        // payload carries no id; identity is the `from` arg.
        assert_eq!(apply_client_msg(&mut bb, "alice", ClientMsg::Vote { option: 2 }), Applied::Voted(0));
        assert_eq!(bb.current("alice"), Some(2));
        // alice switching is still one ballot.
        assert_eq!(apply_client_msg(&mut bb, "alice", ClientMsg::Vote { option: 1 }), Applied::Voted(1));
        assert_eq!(bb.voter_count(), 1);
        // bad option rejected.
        assert!(matches!(
            apply_client_msg(&mut bb, "alice", ClientMsg::Vote { option: 9 }),
            Applied::Rejected(Reject::BadOption)
        ));
    }

    #[test]
    fn hello_and_withdraw_behaviour() {
        let mut bb = BallotBox::new(0, 1, 4);
        assert_eq!(apply_client_msg(&mut bb, "a", ClientMsg::Hello), Applied::Hello);
        apply_client_msg(&mut bb, "a", ClientMsg::Vote { option: 0 });
        assert_eq!(apply_client_msg(&mut bb, "a", ClientMsg::Withdraw), Applied::Withdrawn(true));
        assert_eq!(apply_client_msg(&mut bb, "a", ClientMsg::Withdraw), Applied::Withdrawn(false));
        assert_eq!(bb.voter_count(), 0);
    }

    #[test]
    fn build_partial_reflects_authority() {
        let mut bb = BallotBox::new(2, 8, 4);
        apply_client_msg(&mut bb, "x", ClientMsg::Vote { option: 1 });
        apply_client_msg(&mut bb, "y", ClientMsg::Vote { option: 1 });
        let p = build_partial("main", &bb, "hostX", 777);
        assert_eq!(p.shard, 2);
        assert_eq!(p.shard_count, 8);
        assert_eq!(p.counts, vec![0, 2, 0, 0]);
        assert_eq!(p.voters, 2);
        assert_eq!(p.host, "hostX");
        assert_eq!(p.ts, 777);
    }

    #[test]
    fn hue_is_stable_and_bounded() {
        let a = hue_for("deadbeef");
        assert_eq!(a, hue_for("deadbeef"));
        assert!(a < 360);
        assert_ne!(hue_for("aaaa"), hue_for("bbbb"));
    }
}
