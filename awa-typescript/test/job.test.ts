/** Checks that need no database. The expected keys come from Awa's own Rust code. */
import assert from "node:assert/strict";
import { test } from "node:test";
import { canonicalJson, float } from "../src/canonical.ts";
import { InvalidJobError } from "../src/index.ts";
import { encodeJob, type Job, orderingHash } from "../src/job.ts";

const encode = (job: Partial<Job>) => JSON.parse(encodeJob({ kind: "k", args: {}, ...job }));
const json = (value: unknown) => canonicalJson(value, "args");

test("numbers print as serde_json prints them", () => {
  const cases: [unknown, string][] = [
    [0, "0"], [-0, "0"], [-7, "-7"], [1.5, "1.5"], [Number.MAX_SAFE_INTEGER, "9007199254740991"],
    [2n ** 64n - 1n, "18446744073709551615"], [-(2n ** 63n), "-9223372036854775808"],
    [float(0), "0.0"], [float(-0), "-0.0"], [float(5), "5.0"], [float(1e15), "1000000000000000.0"],
    [float(1e16), "1e+16"], [float(1.5e300), "1.5e+300"], [0.00001, "0.00001"], [0.000001, "1e-6"],
    [Math.fround(0.1), "0.10000000149011612"], [5e-324, "5e-324"],
  ];
  for (const [value, text] of cases) assert.equal(json(value), text);
});

test("keys sort by UTF-8 bytes, and unset fields are left out", () => {
  assert.equal(json({ "\u{1f600}": 1, "\uff01": 2, b: undefined, a: [null] }), '{"a":[null],"\uff01":2,"\u{1f600}":1}');
});

test("toJSON as a plain field is data", () => {
  assert.equal(json({ toJSON: "data" }), '{"toJSON":"data"}');
});

test("values that would change on the way are refused", () => {
  class Money { toJSON() { return "1.00"; } }
  const cases: [unknown, RegExp][] = [
    [{ id: 2 ** 53 }, /^args\.id is an integer too large/],
    [{ at: [new Date(0)] }, /^args\.at\[0\] is \[object Date\]/],
    [new Map([["a", 1]]), /\[object Map\]/],
    [new Money(), /toJSON/],
    [NaN, /NaN/], [float(Infinity), /Infinity/], [2n ** 64n, /bigint/],
    [undefined, /undefined/], [[undefined], /args\[0\] is undefined/], [[, 1], /args\[0\] is undefined/],
    [() => 1, /function/], ["a\0", /null byte/], [{ "a\0": 1 }, /a key of args contains a null byte/],
    ["\ud800", /surrogate/],
  ];
  for (const [value, message] of cases) {
    assert.throws(() => json(value), (e) => e instanceof InvalidJobError && message.test(e.message), String(message));
  }
  const cycle: Record<string, unknown> = {};
  cycle.self = cycle;
  assert.throws(() => json(cycle), /100 levels/);
});

test("jobs outside Awa's limits are refused", () => {
  const nested = (levels: number): unknown => (levels === 0 ? 0 : [nested(levels - 1)]);
  encode({ kind: "\u{1f600}".repeat(200), args: nested(100), tags: Array(20).fill("t") });
  const cases: [Partial<Job>, RegExp][] = [
    [{ kind: "k".repeat(201) }, /job kind must be at most 200 characters, got 201/],
    [{ queue: "q\0" }, /null byte/],
    [{ priority: 5 }, /priority/], [{ priority: 1.5 }, /priority/],
    [{ maxAttempts: 0 }, /maxAttempts/], [{ maxAttempts: 1001 }, /maxAttempts/],
    [{ tags: Array(21).fill("t") }, /20 tags/],
    [{ metadata: [] }, /metadata must be an object/],
    [{ metadata: new Map(), unique: { periodSeconds: 1 } }, /metadata is \[object Map\]/],
    [{ args: nested(101) }, /100 levels/],
    [{ runAt: new Date(NaN) }, /runAt/], [{ runAt: new Date(Date.UTC(10000, 0)) }, /runAt/],
    [{ unique: { periodSeconds: 0 } }, /periodSeconds/],
    [{ unique: { states: ["done" as "completed"] } }, /unknown job state "done"/],
  ];
  for (const [job, message] of cases) {
    assert.throws(() => encode(job), (e) => e instanceof InvalidJobError && message.test(e.message), String(message));
  }
});

test("a unique key does not depend on field order", () => {
  // What Awa's Rust client gives the same job.
  const job = encode({ kind: "charge_card", args: { order_id: 42, amount: 1999 }, unique: {} });
  assert.equal(job.unique_key, "580451decc8b6bd2860e2b8dba02a3ca");
  assert.equal(job.unique_states, "11111000");
  assert.equal(encode({ unique: { states: ["waiting_external"] } }).unique_states, "00000001");
});

test("a period fixes the window and records when it ends", (t) => {
  t.mock.timers.enable({ apis: ["Date"], now: 7_199_999 });
  const hourly = () => encode({ metadata: { a: 1 }, unique: { periodSeconds: 3600 } });
  const before = hourly();
  assert.deepEqual(before.metadata, { a: 1, "awa:unique_until": 7200 });
  t.mock.timers.setTime(7_200_000);
  const after = hourly();
  assert.equal(after.metadata["awa:unique_until"], 10800);
  assert.notEqual(after.unique_key, before.unique_key);
});

test("the ordering hash takes text as UTF-8", () => {
  assert.equal(orderingHash(""), 14_695_981_039_346_656_037n);
  assert.equal(orderingHash("é"), orderingHash(Uint8Array.of(0xc3, 0xa9)));
});
