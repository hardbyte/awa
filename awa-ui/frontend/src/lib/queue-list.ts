/** The Queues page's list: which rows a view and filter keep, and their order. */
import type { QueueOverview, QueueRuntimeSummary } from "@/lib/api";
import { liveFailedCount, queueAttentionScore } from "@/lib/attention";

export type QueueView = "all" | "attention" | "paused";

export interface QueueRow {
  queue: QueueOverview;
  /** The display name, or the queue's key without one. */
  label: string;
  runtime: QueueRuntimeSummary | undefined;
  /** Null while the dead-letter depth is unknown. */
  deadLetters: number | null;
  /** Failed jobs less dead letters; null while those are unknown. */
  failed: number | null;
  /** Whether no live worker serves the queue; false while that is unknown. */
  unserved: boolean;
  attention: boolean;
}

/** Sortable columns. A numeric column sorts biggest first on its first press. */
const SORT_VALUES = {
  name: null,
  ready: (r: QueueRow) => r.queue.available,
  oldest: (r: QueueRow) => (r.queue.available > 0 ? r.queue.lag_seconds : null),
  running: (r: QueueRow) => r.queue.running,
  retrying: (r: QueueRow) => r.queue.retryable,
  failed: (r: QueueRow) => r.failed,
  dead: (r: QueueRow) => r.deadLetters,
  deferred: (r: QueueRow) => r.queue.scheduled + r.queue.waiting_external,
  completed: (r: QueueRow) => r.queue.completed_last_hour,
} as const;

export type QueueSortColumn = keyof typeof SORT_VALUES;
export interface QueueSort {
  column: QueueSortColumn;
  descending: boolean;
}
export const DEFAULT_QUEUE_SORT: QueueSort = { column: "name", descending: false };

/** Reads the `sort` search parameter: a column, with "-" for descending. */
export function parseQueueSort(value: unknown): QueueSort {
  if (typeof value !== "string") return DEFAULT_QUEUE_SORT;
  const descending = value.startsWith("-");
  const column = descending ? value.slice(1) : value;
  return Object.prototype.hasOwnProperty.call(SORT_VALUES, column) ? { column: column as QueueSortColumn, descending } : DEFAULT_QUEUE_SORT;
}

/** The `sort` search parameter; undefined for the default order. */
export function formatQueueSort({ column, descending }: QueueSort): string | undefined {
  if (column === DEFAULT_QUEUE_SORT.column && !descending) return undefined;
  return `${descending ? "-" : ""}${column}`;
}

/** The order after pressing a column's header. */
export function nextQueueSort(current: QueueSort, column: QueueSortColumn): QueueSort {
  if (current.column === column) return { column, descending: !current.descending };
  return { column, descending: SORT_VALUES[column] !== null };
}

export function parseQueueView(value: unknown): QueueView {
  return value === "attention" || value === "paused" ? value : "all";
}

/** `runtime` and `deadLetters` are null while their reads have no answer. */
export function queueRows(
  queues: QueueOverview[],
  runtime: Map<string, QueueRuntimeSummary> | null,
  deadLetters: Map<string, number> | null
): QueueRow[] {
  return queues.map((queue) => {
    const served = runtime?.get(queue.queue);
    const dead = deadLetters ? deadLetters.get(queue.queue) ?? 0 : null;
    return {
      queue,
      // An empty display name counts as none.
      label: queue.display_name?.trim() || queue.queue,
      runtime: served,
      deadLetters: dead,
      failed: dead === null ? null : liveFailedCount(queue.failed, dead),
      unserved: runtime !== null && !served?.live_instances,
      attention:
        queueAttentionScore(queue, dead) > 0 || queue.descriptor_mismatch || served?.config_mismatch === true,
    };
  });
}

function inView(row: QueueRow, view: QueueView): boolean {
  return view === "all" || (view === "paused" ? row.queue.paused : row.attention);
}

/** Case-insensitive match on the name, key, description, owner or a tag. */
function matches({ queue, label }: QueueRow, needle: string): boolean {
  return [label, queue.queue, queue.description, queue.owner, ...queue.tags].some((text) =>
    text?.toLowerCase().includes(needle)
  );
}

export interface QueueList {
  rows: QueueRow[];
  /** Rows each view would show under the same text filter. */
  counts: Record<QueueView, number>;
}

export function listQueues(all: QueueRow[], options: { view: QueueView; text: string; sort: QueueSort }): QueueList {
  const needle = options.text.trim().toLowerCase();
  const matching = needle ? all.filter((row) => matches(row, needle)) : all;
  const { column, descending } = options.sort;
  const value = SORT_VALUES[column];
  const sign = descending ? -1 : 1;
  const byName = (a: QueueRow, b: QueueRow) => a.label.localeCompare(b.label, undefined, { numeric: true });
  const rows = matching
    .filter((row) => inView(row, options.view))
    .sort((a, b) => {
      if (!value) return sign * byName(a, b);
      const x = value(a);
      const y = value(b);
      // An unknown figure goes last whichever way the column is sorted.
      if (x === null || y === null) return x === y ? byName(a, b) : x === null ? 1 : -1;
      return sign * (x - y) || byName(a, b);
    });
  return {
    rows,
    counts: {
      all: matching.length,
      attention: matching.filter((row) => inView(row, "attention")).length,
      paused: matching.filter((row) => inView(row, "paused")).length,
    },
  };
}
