//! The unique keys that every client must compute, whatever its language.
//!
//! Each line of `fixtures/unique_key_vectors.jsonl` (generated cases) and
//! `fixtures/unique_key_edge_cases.jsonl` (one for each rule, with its `why`)
//! has `args`, as JSON text that a caller might write; `canonical`, the text
//! that is hashed; `kind`, `queue` and `bucket`; `by_args`, whether the args
//! are part of the key; and the `key` in hex. ADR-002 has the rules.
//!
//! These keys are fixed. One that changes no longer matches the key that a
//! stored job holds, or that another version or language computes, so a test
//! that fails here is a bug in the code and not in the file.
//!
//! CI also runs this with the `serde_json` features that change what it prints:
//!
//! ```sh
//! cargo test -p awa-model --test unique_key_vectors_test \
//!     --features serde_json/preserve_order,serde_json/arbitrary_precision
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_model::unique::compute_unique_key;
use serde::Deserialize;

const GENERATED: &str = include_str!("fixtures/unique_key_vectors.jsonl");
const EDGE_CASES: &str = include_str!("fixtures/unique_key_edge_cases.jsonl");

#[derive(Debug, Deserialize)]
struct Vector {
    args: String,
    canonical: String,
    kind: String,
    queue: Option<String>,
    by_args: bool,
    bucket: Option<i64>,
    key: String,
}

fn vectors() -> impl Iterator<Item = Vector> {
    GENERATED
        .lines()
        .chain(EDGE_CASES.lines())
        .map(|line| serde_json::from_str(line).unwrap())
}

#[test]
fn unique_keys_match_the_shared_vectors() {
    for vector in vectors() {
        let args = serde_json::from_str(&vector.args).unwrap();
        let key = compute_unique_key(
            &vector.kind,
            vector.queue.as_deref(),
            vector.by_args.then_some(&args),
            vector.bucket,
        );
        assert_eq!(hex::encode(key), vector.key, "{vector:?}");
    }
    assert_eq!(GENERATED.lines().count(), 300);
}

/// The `canonical` text is the one hashed, so a client whose key is wrong can
/// compare its own text with it.
#[test]
fn each_key_is_the_hash_of_its_canonical_text() {
    for vector in vectors() {
        let mut bytes = vector.kind.clone().into_bytes();
        let args = vector.by_args.then_some(&vector.canonical);
        for text in [vector.queue.as_ref(), args].into_iter().flatten() {
            bytes.push(0);
            bytes.extend_from_slice(text.as_bytes());
        }
        if let Some(bucket) = vector.bucket {
            bytes.push(0);
            bytes.extend_from_slice(&bucket.to_le_bytes());
        }
        let hash = blake3::hash(&bytes);
        assert_eq!(
            hex::encode(&hash.as_bytes()[..16]),
            vector.key,
            "{vector:?}"
        );
    }
}
