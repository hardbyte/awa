import { describe, expect, it } from "vitest";
import type { QueueOverview, QueueRuntimeSummary } from "@/lib/api";
import {
  DEFAULT_QUEUE_SORT,
  formatQueueSort,
  listQueues,
  nextQueueSort,
  parseQueueSort,
  parseQueueView,
  queueRows,
} from "@/lib/queue-list";

function queue(name: string, overrides: Partial<QueueOverview> = {}): QueueOverview {
  return {
    queue: name, display_name: null, description: null, owner: null, docs_url: null, tags: [], extra: null,
    descriptor_last_seen_at: null, descriptor_stale: false, descriptor_mismatch: false,
    total_queued: 0, scheduled: 0, available: 0, retryable: 0, running: 0, failed: 0,
    waiting_external: 0, completed_last_hour: 0, lag_seconds: null, paused: false,
    ...overrides,
  };
}
function served(name: string, live: number, mismatch = false): QueueRuntimeSummary {
  return {
    queue: name, instance_count: 1, live_instances: live, stale_instances: 0, healthy_instances: live,
    total_in_flight: 0, overflow_held_total: null, config_mismatch: mismatch, config: null,
  };
}
const names = (list: ReturnType<typeof listQueues>) => list.rows.map((row) => row.queue.queue);
const everything = { view: "all", text: "", sort: DEFAULT_QUEUE_SORT } as const;

describe("queueRows", () => {
  it("knows a queue is unserved only once the runtime read answers", () => {
    const queues = [queue("a"), queue("b"), queue("c")];
    expect(queueRows(queues, null, null).map((r) => r.unserved)).toEqual([false, false, false]);
    const runtime = new Map([["a", served("a", 1)], ["b", served("b", 0)]]);
    expect(queueRows(queues, runtime, null).map((r) => r.unserved)).toEqual([false, true, true]);
  });

  it("takes dead letters out of the failed count, and has neither while they are unknown", () => {
    const queues = [queue("a", { failed: 5 })];
    expect(queueRows(queues, null, new Map([["a", 2]]))[0]).toMatchObject({ failed: 3, deadLetters: 2 });
    expect(queueRows(queues, null, null)[0]).toMatchObject({ failed: null, deadLetters: null });
  });
});

describe("listQueues", () => {
  const rows = queueRows(
    [
      queue("mail.10", { available: 5, lag_seconds: 10, tags: ["critical"] }),
      queue("mail.9", { available: 50, lag_seconds: 600, owner: "Growth" }),
      queue("held", { display_name: "Archive", paused: true }),
      queue("drifting"),
    ],
    new Map([["drifting", served("drifting", 1, true)]]),
    new Map()
  );

  it("sorts by name by default, reading numbers as numbers", () => {
    expect(names(listQueues(rows, everything))).toEqual(["held", "drifting", "mail.9", "mail.10"]);
  });

  it("filters by name, key, owner or tag, and counts each view under the filter", () => {
    const find = (text: string) => names(listQueues(rows, { ...everything, text }));
    expect(find("ARCHIVE")).toEqual(["held"]);
    expect(find("held")).toEqual(["held"]);
    expect(find("growth")).toEqual(["mail.9"]);
    expect(find("critical")).toEqual(["mail.10"]);
    expect(listQueues(rows, { ...everything, text: "mail" }).counts).toEqual({ all: 2, attention: 1, paused: 0 });
  });

  it("keeps lagging and mismatched queues under Needs attention", () => {
    expect(names(listQueues(rows, { ...everything, view: "attention" }))).toEqual(["drifting", "mail.9"]);
    expect(names(listQueues(rows, { ...everything, view: "paused" }))).toEqual(["held"]);
  });

  it("puts unknown figures last in both directions", () => {
    const by = (descending: boolean) => names(listQueues(rows, { ...everything, sort: { column: "oldest", descending } }));
    expect(by(true)).toEqual(["mail.9", "mail.10", "held", "drifting"]);
    expect(by(false)).toEqual(["mail.10", "mail.9", "held", "drifting"]);
  });
});

describe("the URL's sort and view", () => {
  it("round-trips a sort and falls back to the default for anything else", () => {
    expect(parseQueueSort("-ready")).toEqual({ column: "ready", descending: true });
    expect(formatQueueSort({ column: "ready", descending: true })).toBe("-ready");
    expect(formatQueueSort(DEFAULT_QUEUE_SORT)).toBeUndefined();
    for (const bad of [undefined, 3, "toString", "-"]) expect(parseQueueSort(bad)).toEqual(DEFAULT_QUEUE_SORT);
    expect(parseQueueView("nope")).toBe("all");
  });

  it("sorts a number biggest first on its first press", () => {
    const first = nextQueueSort(DEFAULT_QUEUE_SORT, "ready");
    expect(first).toEqual({ column: "ready", descending: true });
    expect(nextQueueSort(first, "ready").descending).toBe(false);
    expect(nextQueueSort(first, "name")).toEqual(DEFAULT_QUEUE_SORT);
  });
});
