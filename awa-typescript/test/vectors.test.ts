/**
 * The vectors that Awa's Rust tests (`awa-model/tests/*_vectors_test.rs`) hold its own code to, so
 * neither side can change how it prints JSON or hashes without a test failing.
 */
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { canonicalJson, float } from "../src/canonical.ts";
import { computeUniqueKey, hex, orderingHash } from "../src/job.ts";

const readLines = (file: string) =>
  readFileSync(new URL(`../../awa-model/tests/fixtures/${file}`, import.meta.url), "utf8").trimEnd().split("\n");

type Reviver = (key: string, value: unknown, context: { source?: string }) => unknown;

/** Reads numbers as serde_json does: an integer that fits i64 or u64, and otherwise a float. */
const asRust: Reviver = (_key, value, { source }) => {
  if (typeof value !== "number") return value;
  if (/^-?\d+$/.test(source!) && source !== "-0") {
    const integer = BigInt(source!);
    if (integer >= -(2n ** 63n) && integer < 2n ** 64n) return integer;
  }
  return float(value);
};
/** Node passes the source text; TypeScript's types don't have it yet. */
const parse = (text: string) => JSON.parse(text, asRust as (key: string, value: unknown) => unknown);

test("keys and canonical JSON match Awa's", () => {
  const lines = [...readLines("unique_key_vectors.jsonl"), ...readLines("unique_key_edge_cases.jsonl")];
  assert.equal(lines.length, 328);
  for (const line of lines) {
    const vector = JSON.parse(line);
    // A bucket can be beyond what a number holds, so take its digits from the line.
    const bucket = /"bucket":(-?\d+)/.exec(line)?.[1];
    const canonical = canonicalJson(parse(vector.args), "args");
    assert.equal(canonical, vector.canonical, vector.why);
    const key = computeUniqueKey(
      vector.kind,
      vector.queue ?? undefined,
      vector.by_args ? canonical : undefined,
      bucket === undefined ? undefined : BigInt(bucket),
    );
    assert.equal(hex(key), vector.key);
  }
});

/** What a caller passes for a value of each Rust type, as the guide says to. */
const asCaller: Record<string, (text: string) => unknown> = {
  f32: (text) => float(Math.fround(Number(text))),
  // serde_json prints NaN and infinity as null, and float() refuses them.
  f64: (text) => (Number.isFinite(Number(text)) ? float(Number(text)) : null),
  i64: BigInt,
  u64: BigInt,
  bool: (text) => text === "true",
  String: (text) => text,
  "Option<i64>": (text) => (text === "None" ? null : 1),
  "Option<i64>, skip_serializing_if": () => undefined,
  "Vec<u8>": () => Array.from(Uint8Array.of(0, 255)),
  "(i64, String)": () => [1, "a"],
  "()": () => null,
  "BTreeMap<i64, bool>": () => ({ 2: true, 10: true }),
  "BTreeMap<String, bool>": () => ({ "\u{1f600}": true, "\uff01": true }),
  "DateTime<Utc>": (text) => text,
  Uuid: (text) => text,
};

test("typed arguments print as Rust's do", () => {
  const lines = readLines("typed_args_vectors.jsonl");
  assert.equal(lines.length, 47);
  for (const line of lines) {
    const vector = JSON.parse(line);
    const canonical = canonicalJson({ v: asCaller[vector.rust_type]!(vector.value) }, "args");
    assert.equal(canonical, vector.canonical);
    assert.equal(hex(computeUniqueKey("typed_args", undefined, canonical)), vector.key);
  }
});

test("ordering keys hash as Awa's do", () => {
  const lines = readLines("ordering_key_vectors.jsonl");
  assert.equal(lines.length, 10);
  for (const line of lines) {
    const vector = JSON.parse(line);
    assert.equal(String(orderingHash(Buffer.from(vector.key, "hex"))), vector.hash);
  }
});
