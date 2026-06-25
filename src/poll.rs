//! The poll definition — its question and options — and the **deterministic option keying** every
//! participant must agree on.
//!
//! A poll is content-addressed by its options: the canonical option order is fixed (the order the
//! poll was authored), so a vote carries an option **index** and every shard / reducer / client maps
//! that index to the same option. This is the small shared contract under the whole map/reduce: a
//! tally is a vector of counts, one slot per option, and slot `i` always means option `i`.

use serde::{Deserialize, Serialize};

/// The default poll this demo ships — mirrors the frontend's question/options exactly, so the
/// backend and the browser agree on option indices without any negotiation.
pub const DEFAULT_QUESTION: &str = "Best way to run compute?";

/// Default option labels, in canonical index order. Index `i` in a [`Tally`] counts option `i`.
pub const DEFAULT_OPTIONS: &[&str] = &[
    "A peer-to-peer mesh",
    "The big cloud",
    "My own box under the desk",
    "Whoever has spare GPUs",
];

/// A poll: a question and a fixed, ordered set of options. The order is canonical — it defines the
/// index space every tally is taken over, so it must never be reordered for a live poll.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Poll {
    /// Stable poll id (also the room/shard namespace). Distinct polls use distinct ids.
    pub id: String,
    /// The question shown to voters.
    pub question: String,
    /// Options in canonical order; a vote is an index into this vector.
    pub options: Vec<String>,
}

impl Poll {
    /// Construct a poll from a question and option labels.
    pub fn new(id: impl Into<String>, question: impl Into<String>, options: &[&str]) -> Self {
        Poll {
            id: id.into(),
            question: question.into(),
            options: options.iter().map(|s| s.to_string()).collect(),
        }
    }

    /// The default demo poll (`id = "main"`).
    pub fn default_demo() -> Self {
        Poll::new("main", DEFAULT_QUESTION, DEFAULT_OPTIONS)
    }

    /// Number of options (the width of every tally vector).
    pub fn option_count(&self) -> usize {
        self.options.len()
    }

    /// True if `idx` is a valid option index for this poll. A vote outside this range is rejected by
    /// the authoritative shard — the wire can never inject a phantom option.
    pub fn is_valid_option(&self, idx: u32) -> bool {
        (idx as usize) < self.options.len()
    }

    /// A canonical, stable fingerprint of the poll (FNV-1a/64 over `id`, `question`, and each option
    /// with an index + length prefix so reordering or relabeling changes it). Two participants agree
    /// on it iff they hold the same poll definition; it goes into a result seal so a stranger can
    /// confirm *which* poll a sealed tally is for.
    pub fn fingerprint(&self) -> u64 {
        let mut h: u64 = 0xcbf29ce484222325;
        fn fold(h: &mut u64, bytes: &[u8]) {
            for b in bytes {
                *h ^= *b as u64;
                *h = h.wrapping_mul(0x100000001b3);
            }
        }
        fold(&mut h, b"id:");
        fold(&mut h, self.id.as_bytes());
        fold(&mut h, b"|q:");
        fold(&mut h, self.question.as_bytes());
        for (i, opt) in self.options.iter().enumerate() {
            // Bind each option to its index AND its length, so a swap or a relabel both change h.
            fold(&mut h, b"|opt:");
            fold(&mut h, &(i as u32).to_le_bytes());
            fold(&mut h, &(opt.len() as u32).to_le_bytes());
            fold(&mut h, opt.as_bytes());
        }
        h
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_poll_has_four_options() {
        let p = Poll::default_demo();
        assert_eq!(p.id, "main");
        assert_eq!(p.option_count(), 4);
        assert!(p.is_valid_option(0));
        assert!(p.is_valid_option(3));
        assert!(!p.is_valid_option(4));
        assert_eq!(p.question, DEFAULT_QUESTION);
    }

    #[test]
    fn fingerprint_is_stable_and_sensitive() {
        let a = Poll::default_demo();
        let b = Poll::default_demo();
        assert_eq!(a.fingerprint(), b.fingerprint(), "same poll -> same fingerprint");

        let mut reordered = a.clone();
        reordered.options.swap(0, 1);
        assert_ne!(a.fingerprint(), reordered.fingerprint(), "reordering options changes the fingerprint");

        let other_q = Poll::new("main", "Different?", DEFAULT_OPTIONS);
        assert_ne!(a.fingerprint(), other_q.fingerprint());

        let other_id = Poll::new("other", DEFAULT_QUESTION, DEFAULT_OPTIONS);
        assert_ne!(a.fingerprint(), other_id.fingerprint());
    }
}
