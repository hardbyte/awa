//! Fixed `unique_key` vectors, which every client must reproduce byte for byte.
//!
//! `fixtures/unique_key_vectors.jsonl` is shared: a client in another language reads the same file,
//! so a change to the hash, or to how `serde_json` prints a value, fails here first. A key that
//! changes stops matching the ones jobs already hold, so regenerate the file only for a deliberate
//! change of contract:
//!
//! ```sh
//! AWA_UPDATE_VECTORS=1 cargo test -p awa-model --test unique_key_vectors_test
//! ```
//!
//! Each line has `args` (JSON text as a caller may write it), `canonical` (the text that is hashed),
//! `by_args` (whether it is), `kind`, `queue`, `bucket` and the `key` in hex.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_model::unique::compute_unique_key;
use serde_json::{json, Value};

const PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/unique_key_vectors.jsonl"
);
const COUNT: usize = 300;

/// SplitMix64, so every run makes the same cases.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn text(rng: &mut Rng) -> String {
    const PIECES: [&str; 14] = [
        "a", "B", "z", "0", " ", "\"", "\\", "/", "\n", "\u{1}", "\u{7f}", "é", "\u{2028}", "🩸",
    ];
    (0..rng.below(6))
        .map(|_| PIECES[rng.below(14) as usize])
        .collect()
}

/// JSON text rather than a `Value`, so number spellings and repeated keys reach each parser.
fn args_text(rng: &mut Rng, depth: u64) -> String {
    match rng.below(if depth == 0 { 8 } else { 10 }) {
        0 => "null".into(),
        1 => "true".into(),
        2 => (rng.next() as i64).to_string(),
        3 => rng.next().to_string(),
        4 => format!(
            "{}.{}e{}",
            rng.below(10),
            rng.below(100_000),
            rng.below(60) as i64 - 30
        ),
        5 => {
            let float = f64::from_bits(rng.next());
            if float.is_finite() {
                format!("{float:e}")
            } else {
                "-0".into()
            }
        }
        6 => format!("{}{}", rng.next(), rng.below(1000)),
        7 => Value::from(text(rng)).to_string(),
        8 => {
            let items: Vec<_> = (0..rng.below(4))
                .map(|_| args_text(rng, depth - 1))
                .collect();
            format!("[{}]", items.join(","))
        }
        _ => {
            let fields: Vec<_> = (0..rng.below(5))
                .map(|_| {
                    let key = Value::from(text(rng));
                    format!("{key}: {}", args_text(rng, depth - 1))
                })
                .collect();
            format!("{{{}}}", fields.join(","))
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn vectors() -> String {
    let mut rng = Rng(42);
    let mut lines = String::new();
    for _ in 0..COUNT {
        let args_text = args_text(&mut rng, 3);
        let args: Value = serde_json::from_str(&args_text).unwrap();
        let kind = format!("k{}", text(&mut rng));
        let queue = (rng.below(2) == 0).then(|| text(&mut rng));
        let by_args = rng.below(4) != 0;
        let bucket = (rng.below(2) == 0).then(|| rng.next() as i64 >> rng.below(60));
        let key = compute_unique_key(&kind, queue.as_deref(), by_args.then_some(&args), bucket);
        let line = json!({
            "args": args_text, "canonical": args.to_string(), "kind": kind, "queue": queue,
            "by_args": by_args, "bucket": bucket, "key": hex(&key),
        });
        lines.push_str(&line.to_string());
        lines.push('\n');
    }
    lines
}

#[test]
fn unique_keys_match_the_shared_vectors() {
    let actual = vectors();
    if std::env::var_os("AWA_UPDATE_VECTORS").is_some() {
        std::fs::write(PATH, &actual).unwrap();
    }
    let expected = std::fs::read_to_string(PATH).unwrap();
    for (n, (actual, expected)) in actual.lines().zip(expected.lines()).enumerate() {
        assert_eq!(actual, expected, "line {}", n + 1);
    }
    assert_eq!(expected.lines().count(), COUNT);
}
