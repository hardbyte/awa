/**
 * The JSON text of a job's arguments, byte for byte as Rust's `serde_json` prints a
 * `serde_json::Value`, because Awa hashes those bytes into the job's `unique_key`.
 *
 * Values that JavaScript would change without saying so are refused: a key computed from them would
 * silently differ from the one another client computes.
 */
import { InvalidJobError } from "./errors.ts";

/** Workers can't read back JSON nested deeper than this. */
const MAX_DEPTH = 100;
const I64_MIN = -(2n ** 63n);
const U64_MAX = 2n ** 64n - 1n;

class Float {
  readonly value: number;
  constructor(value: number) {
    this.value = value;
  }

  /** Lets JSON.stringify print it, and makes a second copy of this package refuse it, not store an object. */
  toJSON(): number {
    return this.value;
  }
}
export type { Float };

/**
 * Marks a number as floating point, for a field that is `f64` in Rust or `float` in Python.
 *
 * JavaScript has one number type, so `5` could be either. Rust hashes an `f64` of 5 as `5.0`, and a
 * unique job sent as plain `5` would get a different key. For an `f32` field pass
 * `float(Math.fround(x))`.
 */
export function float(value: number): Float {
  return new Float(value);
}

export function canonicalJson(value: unknown, what: string): string {
  return write(value, what, 0);
}

function write(value: unknown, path: string, depth: number): string {
  if (value === null) return "null";
  switch (typeof value) {
    case "boolean":
      return String(value);
    case "string":
      checkText(value, path);
      return JSON.stringify(value);
    case "bigint":
      if (value < I64_MIN || value > U64_MAX) refuse(path, "is a bigint outside the range of i64 and u64");
      return String(value);
    case "number":
      if (!Number.isInteger(value)) return floatText(value, path);
      if (!Number.isSafeInteger(value)) {
        refuse(path, "is an integer too large for a number to hold exactly; use a bigint, or float() if it is a float");
      }
      return String(value);
    case "object":
      break;
    default:
      refuse(path, `is ${value === undefined ? "undefined" : `a ${typeof value}`}, which JSON can't hold`);
  }
  if (value instanceof Float) return floatText(value.value, path);
  if (depth === MAX_DEPTH) refuse(path, `nests more than ${MAX_DEPTH} levels deep`);
  if (Array.isArray(value)) {
    // Array.from also visits the holes of a sparse array, which map would skip.
    return `[${Array.from(value, (item, i) => write(item, `${path}[${i}]`, depth + 1)).join(",")}]`;
  }
  // The tag rather than the prototype, which differs for objects from another realm.
  const tag = Object.prototype.toString.call(value);
  if (tag !== "[object Object]" || typeof (value as { toJSON?: unknown }).toJSON === "function") {
    refuse(path, `is ${tag === "[object Object]" ? "an object with toJSON" : tag}, not plain data; convert it to the JSON the worker expects`);
  }
  const fields = Object.entries(value)
    .filter(([, field]) => field !== undefined)
    .sort(([a], [b]) => compareUtf8(a, b))
    .map(([key, field]) => {
      checkText(key, `a key of ${path}`);
      return `${JSON.stringify(key)}:${write(field, `${path}.${key}`, depth + 1)}`;
    });
  return `{${fields.join(",")}}`;
}

function floatText(n: number, path: string): string {
  if (!Number.isFinite(n)) refuse(path, `is ${n}, which JSON can't hold`);
  if (n === 0) return Object.is(n, -0) ? "-0.0" : "0.0";
  const size = Math.abs(n);
  // Both languages print the shortest digits that read back as the same number. They differ only in
  // where the exponent starts and in Rust's trailing `.0`.
  const text = size >= 1e-5 && size < 1e16 ? String(n) : n.toExponential();
  return /[.e]/.test(text) ? text : `${text}.0`;
}

/** Refuses text that PostgreSQL can't store. */
export function checkText(text: string, what: string): void {
  if (text.includes("\0")) refuse(what, "contains a null byte");
  if (!text.isWellFormed()) refuse(what, "contains half of a surrogate pair");
}

/**
 * Orders strings by their UTF-8 bytes, as Rust does. JavaScript's own order is by UTF-16 unit, which
 * puts characters above U+FFFF before those from U+E000 to U+FFFF.
 */
function compareUtf8(a: string, b: string): number {
  const end = Math.min(a.length, b.length);
  for (let i = 0; i < end; i++) {
    const x = a.charCodeAt(i);
    const y = b.charCodeAt(i);
    if (x !== y) return surrogatesLast(x) - surrogatesLast(y);
  }
  return a.length - b.length;
}

function surrogatesLast(unit: number): number {
  return unit >= 0xd800 && unit < 0xe000 ? unit + 0x10000 : unit;
}

function refuse(what: string, why: string): never {
  throw new InvalidJobError(`${what} ${why}`);
}
