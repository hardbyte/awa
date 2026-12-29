/** What a job is before it reaches PostgreSQL: options, limits and the values Awa derives from them. */
import { blake3 } from "@noble/hashes/blake3.js";
import { canonicalJson, checkText } from "./canonical.ts";
import { InvalidJobError } from "./errors.ts";

/** In the order of Awa's bitmask, lowest bit first. */
const STATES = [
  "scheduled", "available", "running", "completed", "retryable", "failed", "cancelled", "waiting_external",
] as const;
export type JobState = (typeof STATES)[number];

/** The metadata key that keeps a period's unique key claimed until the period ends. */
const UNIQUE_UNTIL = "awa:unique_until";

/** Refuses a job while an equal one holds the key. */
export interface Unique {
  /** Count jobs on different queues as different. Default false. */
  byQueue?: boolean;
  /** Count jobs with different arguments as different. Default true. */
  byArgs?: boolean;
  /**
   * Fixed windows of this many seconds, counted from the Unix epoch. The key stays claimed until the
   * window ends, even once the job is finished and pruned.
   */
  periodSeconds?: number;
  /** The states in which a job holds its key. Default: every state up to `retryable`. */
  states?: readonly JobState[];
}

/** Defaults match Rust's `awa::InsertOpts`. */
export interface JobOptions {
  /** Default `"default"`. */
  queue?: string;
  /** 1 runs first, 4 last. Default 2. */
  priority?: number;
  /** From 1 to 1000. Default 25. */
  maxAttempts?: number;
  /** Unset means as soon as a worker is free. */
  runAt?: Date;
  /** Keys that start with `awa:` belong to Awa. */
  metadata?: object;
  /** At most 20. */
  tags?: readonly string[];
  unique?: Unique;
  /**
   * Jobs that share this and a priority are claimed in the order they were added, even when the queue
   * is sharded, unless they are scheduled or retried. A string means its UTF-8 bytes.
   */
  orderingKey?: string | Uint8Array;
}

export interface Job extends JobOptions {
  /** Picks the handler, so it must match the worker's name for the job. */
  kind: string;
  /** Plain data: null, booleans, strings, numbers, bigints, `float()`, arrays and objects of these. */
  args: unknown;
}

/** One job as an element of the JSON array that the insert statement reads. */
export function encodeJob(job: Job): string {
  const { kind, queue = "default", priority = 2, maxAttempts = 25, runAt, tags = [], unique, orderingKey } = job;
  checkName(kind, "job kind");
  checkName(queue, "queue name");
  checkInteger(priority, "priority", 1, 4);
  checkInteger(maxAttempts, "maxAttempts", 1, 1000);
  if (tags.length > 20) throw new InvalidJobError(`a job must have at most 20 tags, got ${tags.length}`);
  for (const tag of tags) checkString(tag, "a job tag");

  const args = canonicalJson(job.args, "args");
  const metadata = job.metadata ?? {};
  let metadataJson = canonicalJson(metadata, "metadata");
  if (!metadataJson.startsWith("{")) throw new InvalidJobError("metadata must be an object");
  let uniqueKey: string | null = null;
  let uniqueStates: string | null = null;
  if (unique) {
    let bucket: bigint | undefined;
    if (unique.periodSeconds !== undefined) {
      const period = unique.periodSeconds;
      checkInteger(period, "unique.periodSeconds", 1, Number.MAX_SAFE_INTEGER);
      bucket = BigInt(Math.floor(Date.now() / 1000)) / BigInt(period);
      metadataJson = canonicalJson({ ...metadata, [UNIQUE_UNTIL]: (bucket + 1n) * BigInt(period) }, "metadata");
    }
    const key = computeUniqueKey(
      kind,
      unique.byQueue ? queue : undefined,
      (unique.byArgs ?? true) ? args : undefined,
      bucket,
    );
    uniqueKey = hex(key);
    uniqueStates = stateBits(unique.states ?? STATES.slice(0, 5));
  }

  const row = JSON.stringify({
    kind,
    queue,
    state: runAt ? "scheduled" : "available",
    priority,
    max_attempts: maxAttempts,
    run_at: runAt ? timestamp(runAt) : null,
    tags,
    unique_key: uniqueKey,
    unique_states: uniqueStates,
    ordering_hash: orderingKey === undefined ? null : String(orderingHash(orderingKey)),
  });
  // Spliced in as text, because JSON.stringify can't write bigints or a float's `.0`.
  return `${row.slice(0, -1)},"args":${args},"metadata":${metadataJson}}`;
}

/**
 * The key two jobs share when Awa should treat them as duplicates. Mirrors `awa-model/src/unique.rs`;
 * the vectors in `awa-model/tests/fixtures` hold the two together.
 */
export function computeUniqueKey(kind: string, queue?: string, argsJson?: string, bucket?: bigint): Uint8Array {
  const zero = Uint8Array.of(0);
  const hash = blake3.create().update(utf8(kind));
  if (queue !== undefined) hash.update(zero).update(utf8(queue));
  if (argsJson !== undefined) hash.update(zero).update(utf8(argsJson));
  if (bucket !== undefined) {
    const bytes = new Uint8Array(8);
    new DataView(bytes.buffer).setBigInt64(0, bucket, true);
    hash.update(zero).update(bytes);
  }
  return hash.digest().slice(0, 16);
}

/** Mirrors `ordering_key_hash64` in `awa-model/src/queue_storage.rs`, which picks the enqueue shard. */
export function orderingHash(key: string | Uint8Array): bigint {
  if (typeof key === "string") checkText(key, "orderingKey");
  let hash = 14_695_981_039_346_656_037n;
  for (const byte of typeof key === "string" ? utf8(key) : key) {
    hash = BigInt.asUintN(64, hash * 1_099_511_628_211n + BigInt(byte));
  }
  return hash;
}

export function hex(bytes: Uint8Array): string {
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

function utf8(text: string): Uint8Array {
  return new TextEncoder().encode(text);
}

/** PostgreSQL reads `bit(8)` from the left, and Awa gives `scheduled` the first bit. */
function stateBits(states: readonly JobState[]): string {
  for (const state of states) {
    if (!STATES.includes(state)) throw new InvalidJobError(`unknown job state ${JSON.stringify(state)}`);
  }
  return STATES.map((state) => (states.includes(state) ? "1" : "0")).join("");
}

function timestamp(at: Date): string {
  const year = at.getUTCFullYear();
  // Outside these years toISOString writes a form that PostgreSQL doesn't read. NaN fails too.
  if (!(year >= 1 && year <= 9999)) throw new InvalidJobError("runAt must be a valid date from year 1 to 9999");
  return at.toISOString();
}

function checkName(name: string, what: string): void {
  checkString(name, what);
  const length = [...name].length;
  if (length > 200) throw new InvalidJobError(`${what} must be at most 200 characters, got ${length}`);
}

function checkString(text: string, what: string): void {
  if (typeof text !== "string") throw new InvalidJobError(`${what} must be a string`);
  checkText(text, what);
}

function checkInteger(n: number, what: string, min: number, max: number): void {
  if (!Number.isInteger(n) || n < min || n > max) {
    throw new InvalidJobError(`${what} must be a whole number between ${min} and ${max}, got ${n}`);
  }
}
