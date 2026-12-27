//! Fixed vectors for what a client in another language computes besides the hash in
//! `unique_key_vectors_test.rs`.
//!
//! - `fixtures/typed_args_vectors.jsonl` starts from typed values. The other vectors start from JSON
//!   text, so they can't show a client whose own types print differently from Rust's. Each line has
//!   `rust_type` (of the arguments' one field, `v`), `value` (as text), `canonical` (the text that is
//!   hashed) and `key` (in hex, for the kind `typed_args` and the arguments alone).
//! - `fixtures/ordering_key_vectors.jsonl` has ordering keys in hex (`key`), the `hash` that
//!   `awa.insert_jobs_compat_batch` takes, and the `shard` it gives out of 64.
//!
//! A changed line stops clients from recognising each other's jobs, so regenerate the files only
//! for a deliberate change of contract:
//!
//! ```sh
//! AWA_UPDATE_VECTORS=1 cargo test -p awa-model --test client_vectors_test
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_model::queue_storage::ordering_key_hash64;
use awa_model::unique::compute_unique_key;
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::json;
use std::collections::BTreeMap;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn check(file: &str, actual: &str) {
    let path = format!("{}/tests/fixtures/{file}", env!("CARGO_MANIFEST_DIR"));
    if std::env::var_os("AWA_UPDATE_VECTORS").is_some() {
        std::fs::write(&path, actual).unwrap();
    }
    let expected = std::fs::read_to_string(&path).unwrap();
    for (n, (actual, expected)) in actual.lines().zip(expected.lines()).enumerate() {
        assert_eq!(actual, expected, "{file} line {}", n + 1);
    }
    assert_eq!(actual.lines().count(), expected.lines().count(), "{file}");
}

struct Typed(String);

impl Typed {
    fn args(&mut self, rust_type: &str, value: &str, args: impl Serialize) {
        let args = serde_json::to_value(args).unwrap();
        let key = compute_unique_key("typed_args", None, Some(&args), None);
        let line = json!({
            "rust_type": rust_type, "value": value, "canonical": args.to_string(), "key": hex(&key),
        });
        self.0.push_str(&line.to_string());
        self.0.push('\n');
    }

    fn field(&mut self, rust_type: &str, value: &str, v: impl Serialize) {
        #[derive(Serialize)]
        struct Args<T> {
            v: T,
        }
        self.args(rust_type, value, Args { v });
    }
}

#[test]
fn typed_arguments_match_the_shared_vectors() {
    #[derive(Serialize)]
    struct Skips {
        #[serde(skip_serializing_if = "Option::is_none")]
        v: Option<i64>,
    }

    let mut typed = Typed(String::new());
    for value in ["0.1", "0.5", "1", "16777216"] {
        typed.field("f32", value, value.parse::<f32>().unwrap());
    }
    for value in [
        "0",
        "-0",
        "1",
        "100",
        "0.1",
        "0.00001",
        "0.000001",
        "123456789012345680",
        "1e15",
        "1e16",
        "1e20",
        "1e21",
        "5e-324",
        "1.7976931348623157e308",
        "NaN",
        "inf",
        "-inf",
    ] {
        typed.field("f64", value, value.parse::<f64>().unwrap());
    }
    for value in [
        "0",
        "-1",
        "9007199254740993",
        "9223372036854775807",
        "-9223372036854775808",
    ] {
        typed.field("i64", value, value.parse::<i64>().unwrap());
    }
    typed.field("u64", "18446744073709551615", u64::MAX);
    typed.field("bool", "true", true);
    for value in [
        "",
        "a/b",
        "\u{8}\t\n\u{c}\r\u{1b}\u{7f}",
        "\u{2028}",
        "é",
        "e\u{301}",
        "😀",
    ] {
        typed.field("String", value, value);
    }
    typed.field("Option<i64>", "None", None::<i64>);
    typed.field("Option<i64>", "Some(1)", Some(1_i64));
    typed.args(
        "Option<i64>, skip_serializing_if",
        "None",
        Skips { v: None },
    );
    typed.field("Vec<u8>", "[0, 255]", vec![0_u8, 255]);
    typed.field("(i64, String)", "(1, \"a\")", (1_i64, "a"));
    typed.field("()", "()", ());
    // JavaScript walks integer-like keys in numeric order, whatever order they were set in.
    typed.field(
        "BTreeMap<i64, bool>",
        "{2: true, 10: true}",
        BTreeMap::from([(2_i64, true), (10, true)]),
    );
    // In UTF-16, which JavaScript and Java compare by, these two are the other way round.
    typed.field(
        "BTreeMap<String, bool>",
        "{\"😀\": true, \"！\": true}",
        BTreeMap::from([("😀", true), ("！", true)]),
    );
    for value in [
        "2026-01-01T00:00:00Z",
        "2026-01-01T00:00:00.500Z",
        "2026-01-01T00:00:00.000001Z",
    ] {
        typed.field(
            "DateTime<Utc>",
            value,
            value.parse::<DateTime<Utc>>().unwrap(),
        );
    }
    let id = uuid::Uuid::from_u128(0xa1a2a3a4_b1b2_c1c2_d1d2_d3d4d5d6d7d8);
    typed.field("Uuid", &id.to_string(), id);

    check("typed_args_vectors.jsonl", &typed.0);
}

#[test]
fn ordering_keys_match_the_shared_vectors() {
    let long: Vec<u8> = (0..=255).collect();
    let mut lines = String::new();
    for key in [
        b"".as_slice(),
        b"\0",
        b"\xff",
        b"\0\0",
        b"a",
        b"ab",
        b"ba",
        b"customer-42",
        "é😀".as_bytes(),
        &long,
    ] {
        let hash = ordering_key_hash64(key);
        // The hash is text because it needs all 64 bits, more than a JSON number keeps everywhere.
        let line = json!({ "key": hex(key), "hash": hash.to_string(), "shard": hash % 64 });
        lines.push_str(&line.to_string());
        lines.push('\n');
    }
    check("ordering_key_vectors.jsonl", &lines);
}
