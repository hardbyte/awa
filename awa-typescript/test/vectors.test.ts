/**
 * The key vectors that `awa-model/tests/unique_key_vectors_test.rs` holds Awa's Rust code to, so
 * neither side can change how it prints JSON or hashes without a test failing.
 */
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { canonicalJson, float } from "../src/canonical.ts";
import { computeUniqueKey, hex } from "../src/job.ts";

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
  const path = new URL("../../awa-model/tests/fixtures/unique_key_vectors.jsonl", import.meta.url);
  const lines = readFileSync(path, "utf8").trimEnd().split("\n");
  assert.equal(lines.length, 300);
  for (const line of lines) {
    const vector = JSON.parse(line);
    // A bucket can be beyond what a number holds, so take its digits from the line.
    const bucket = /"bucket":(-?\d+)/.exec(line)?.[1];
    const canonical = canonicalJson(parse(vector.args), "args");
    assert.equal(canonical, vector.canonical);
    const key = computeUniqueKey(
      vector.kind,
      vector.queue ?? undefined,
      vector.by_args ? canonical : undefined,
      bucket === undefined ? undefined : BigInt(bucket),
    );
    assert.equal(hex(key), vector.key);
  }
});
