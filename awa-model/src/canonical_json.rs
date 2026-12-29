//! JSON text whose bytes awa defines, for hashes that every client must agree on.
//!
//! What `serde_json` prints is not a contract. Its `preserve_order` feature
//! keeps object keys in insertion order, `arbitrary_precision` keeps numbers
//! as they were written, any crate in an application's build can turn either
//! on, and 1.0.147 changed how large floats print. ADR-002 has the rules in
//! full, and `tests/fixtures/unique_key_*.jsonl` the vectors that hold every
//! client to them.

use serde_json::{Number, Value};
use std::io::Write;

/// `value` as canonical JSON.
pub(crate) fn canonical_json(value: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    push_value(&mut out, value);
    out
}

fn push_value(out: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(true) => out.extend_from_slice(b"true"),
        Value::Bool(false) => out.extend_from_slice(b"false"),
        Value::Number(number) => push_number(out, number),
        Value::String(text) => push_string(out, text),
        Value::Array(items) => {
            out.push(b'[');
            for (n, item) in items.iter().enumerate() {
                if n > 0 {
                    out.push(b',');
                }
                push_value(out, item);
            }
            out.push(b']');
        }
        Value::Object(map) => {
            let mut members: Vec<_> = map.iter().collect();
            members.sort_unstable_by(|a, b| a.0.cmp(b.0));
            out.push(b'{');
            for (n, (key, member)) in members.into_iter().enumerate() {
                if n > 0 {
                    out.push(b',');
                }
                push_string(out, key);
                out.push(b':');
                push_value(out, member);
            }
            out.push(b'}');
        }
    }
}

fn push_string(out: &mut Vec<u8>, text: &str) {
    out.push(b'"');
    for byte in text.bytes() {
        match byte {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            0x08 => out.extend_from_slice(b"\\b"),
            0x09 => out.extend_from_slice(b"\\t"),
            0x0a => out.extend_from_slice(b"\\n"),
            0x0c => out.extend_from_slice(b"\\f"),
            0x0d => out.extend_from_slice(b"\\r"),
            0x00..=0x1f => push_text(out, format_args!("\\u{byte:04x}")),
            _ => out.push(byte),
        }
    }
    out.push(b'"');
}

fn push_number(out: &mut Vec<u8>, number: &Number) {
    if let Some(integer) = number.as_u64() {
        push_text(out, format_args!("{integer}"));
    } else if let Some(integer) = number.as_i64() {
        push_text(out, format_args!("{integer}"));
    } else if let Some(float) = number.as_f64() {
        push_float(out, float);
    } else {
        // Past the range of f64, which only `arbitrary_precision` can hold.
        push_text(out, format_args!("{number}"));
    }
}

fn push_float(out: &mut Vec<u8>, float: f64) {
    // `{:e}` prints the fewest digits that read back as the same float, such
    // as `-1.25e-7`. Two spellings can be equally close, as for
    // 1658206780088562.25, and the key takes the one that ends in an even
    // digit. Rounding the float to that many digits does that, but next to a
    // power of two it can give a different float.
    let shortest = format!("{float:e}");
    let places = shortest
        .bytes()
        .skip_while(|byte| *byte != b'.')
        .skip(1)
        .take_while(u8::is_ascii_digit)
        .count();
    let rounded = format!("{float:.places$e}");
    let text = if rounded.parse() == Ok(float) {
        rounded
    } else {
        shortest
    };
    #[expect(
        clippy::expect_used,
        reason = "`{:e}` prints a finite float as a mantissa, `e` and an integer"
    )]
    let (mantissa, exponent) = text
        .split_once('e')
        .and_then(|(mantissa, exponent)| Some((mantissa, exponent.parse::<i32>().ok()?)))
        .expect("a finite float has an exponent");
    let digits = match mantissa.strip_prefix('-') {
        Some(digits) => {
            out.push(b'-');
            digits
        }
        None => mantissa,
    };
    let (first, rest) = digits.split_once('.').unwrap_or((digits, ""));

    match exponent {
        -5..=-1 => {
            let zeros = "0".repeat(exponent.unsigned_abs() as usize - 1);
            push_text(out, format_args!("0.{zeros}{first}{rest}"));
        }
        0..=15 => {
            let places = exponent as usize;
            let (whole, fraction) = rest.split_at(places.min(rest.len()));
            let zeros = "0".repeat(places - whole.len());
            let fraction = if fraction.is_empty() { "0" } else { fraction };
            push_text(out, format_args!("{first}{whole}{zeros}.{fraction}"));
        }
        _ => {
            let point = if rest.is_empty() { "" } else { "." };
            push_text(out, format_args!("{first}{point}{rest}e{exponent:+}"));
        }
    }
}

fn push_text(out: &mut Vec<u8>, text: std::fmt::Arguments<'_>) {
    #[expect(clippy::expect_used, reason = "a Vec takes every write")]
    out.write_fmt(text).expect("write to a Vec");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn canonical(json: &str) -> String {
        String::from_utf8(canonical_json(&serde_json::from_str(json).unwrap())).unwrap()
    }

    #[test]
    fn a_number_out_of_range_never_panics() {
        for json in ["1e400", "-1e400"] {
            if let Ok(value) = serde_json::from_str(json) {
                assert!(!canonical_json(&value).is_empty());
            }
        }
        assert_eq!(canonical("1e-400"), "0.0");
    }

    /// An `f32` prints as the `f64` it widens to. `serde_json::to_value` widens
    /// it too, but not with `arbitrary_precision`, which keeps `0.1`.
    #[test]
    fn a_32_bit_float_is_widened_first() {
        let value = Value::from(f64::from(0.1f32));
        assert_eq!(canonical_json(&value), b"0.10000000149011612");
    }

    /// Canonical JSON parses back to the value it came from.
    #[test]
    fn canonical_json_keeps_the_value() {
        for json in [
            r#"{"b":[1,-1,1.5,{}],"a":{"d":"\u0001\"\\","c":null}}"#,
            r#"[true,false,18446744073709551615,-9223372036854775808]"#,
        ] {
            let value: Value = serde_json::from_str(json).unwrap();
            let again: Value = serde_json::from_str(&canonical(json)).unwrap();
            assert_eq!(value, again);
        }
    }

    /// Every power of two and of ten, their neighbours, and a spread of other
    /// floats read back as the same float.
    #[test]
    fn floats_round_trip() {
        let near = |float: f64| {
            (-2i64..=2).map(move |n| f64::from_bits(float.to_bits().wrapping_add_signed(n)))
        };
        let powers = (-1074..=1023)
            .map(|n| 2f64.powi(n))
            .chain((-323..=308).map(|n| format!("1e{n}").parse().unwrap()))
            .flat_map(near);
        let mut bits = 42u64;
        let spread = std::iter::repeat_with(move || {
            bits = bits.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
            f64::from_bits(bits ^ (bits >> 29))
        })
        .take(100_000);
        for float in powers.chain(spread).filter(|float| float.is_finite()) {
            let mut out = Vec::new();
            push_float(&mut out, float);
            let text = String::from_utf8(out).unwrap();
            assert_eq!(text.parse::<f64>().unwrap().to_bits(), float.to_bits());
        }
    }
}
