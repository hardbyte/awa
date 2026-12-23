import { useManagedQuery } from "@/hooks/use-managed-query";
import { useState } from "react";
import { Link, useNavigate, useSearch } from "@tanstack/react-router";
import {
  fetchQueues,
  fetchQueueRuntime,
} from "@/lib/api";
import { useQueueActions } from "@/hooks/use-queue-actions";
import { AvailableCount } from "@/components/AvailableCount";
import { AdminButton, DisabledReason, useAdminGate } from "@/components/AdminAction";
import { DrainDialog } from "@/components/DrainDialog";
import type { QueueRuntimeSummary, QueueStats } from "@/lib/api";
import { Page, PageHeader } from "@/components/Page";
import { Badge } from "@/components/ui/badge";
import { PausedBadge } from "@/components/PausedBadge";
import { Menu, MenuContent, MenuItem, MenuTrigger } from "@/components/ui/menu";
import {
  Table,
  TableHeader,
  TableBody,
  TableRow,
  TableCell,
  TableColumn,
} from "@/components/ui/table";
import { LagValue } from "@/components/LagValue";
import { dlqDepthQuery } from "@/lib/shared-queries";
import {
  formatQueueSort,
  listQueues,
  nextQueueSort,
  parseQueueSort,
  parseQueueView,
  queueRows,
  type QueueRow,
  type QueueSortColumn,
  type QueueView,
} from "@/lib/queue-list";
import { Segmented } from "@/components/Segmented";
import { ShowMore, useSteppedList } from "@/components/ShowMore";
import { SearchField, SearchInput } from "@/components/ui/search-field";
import { formatCount, formatNumber } from "@/lib/number";
import { timeAgo } from "@/lib/time";
import { DlqOnBadge } from "@/components/RuntimeDisplay";
import { RowCards } from "@/components/RowCards";
import { formatDuration } from "@/lib/time";

/** A queue's dead-letter count as a link to its Dead letters tab. */
function DlqCount({ queue, count }: { queue: string; count: number | null }) {
  if (count === null) return <span className="text-muted-fg">—</span>;
  if (count === 0) return <span className="text-muted-fg">0</span>;
  return (
    <Link
      to="/queues/$name/dlq"
      params={{ name: queue }}
      className="text-warning-subtle-fg no-underline hover:underline"
      aria-label={`${count} dead letters in ${queue}`}
    >
      {formatNumber(count)}
    </Link>
  );
}

/** Badges for the exceptions only: paused, DLQ on, descriptor trouble and config drift. */
function QueueStatusBadges({ queue, runtime }: { queue: QueueStats; runtime: QueueRuntimeSummary | undefined }) {
  const any =
    queue.paused || runtime?.config?.dlq_enabled === true || queue.descriptor_stale || queue.descriptor_mismatch || runtime?.config_mismatch;
  if (!any) return null;
  return (
    <span className="inline-flex flex-wrap gap-1">
      {queue.paused && <PausedBadge queue={queue} />}
      <DlqOnBadge config={runtime?.config} />
      {queue.descriptor_stale && (
        <Badge
          intent="secondary"
          title={queue.descriptor_last_seen_at ? `Last declared ${timeAgo(queue.descriptor_last_seen_at)}` : undefined}
        >
          Descriptor stale
        </Badge>
      )}
      {queue.descriptor_mismatch && <Badge intent="warning">Descriptor drift</Badge>}
      {runtime?.config_mismatch && <Badge intent="warning">Config mismatch</Badge>}
    </span>
  );
}

/** The one fact a phone card leads with. */
function queueWhy({ queue: q, failed, deadLetters }: QueueRow): string {
  const parts = [
    failed === null ? q.failed > 0 && "failed: —" : failed > 0 && `${formatNumber(failed)} failed`,
    deadLetters !== null && deadLetters > 0 && `${formatNumber(deadLetters)} dead letters`,
    q.retryable > 0 && `${formatNumber(q.retryable)} retrying`,
    q.available > 0 &&
      `${formatCount(q.available, q.available_is_estimate)} ready${q.lag_seconds !== null ? `, oldest ${formatDuration(q.lag_seconds)}` : ""}`,
  ].filter(Boolean);
  return parts.length > 0 ? parts.join(" · ") : "Nothing waiting";
}

/** The capacity each worker gives the queue, its rate limit, and how many serve it. */
function Capacity({ row: { queue, runtime, unserved } }: { row: QueueRow }) {
  if (unserved) {
    return <span className={queue.available > 0 ? "text-warning-subtle-fg" : "text-muted-fg"}>No live worker</span>;
  }
  const config = runtime?.config;
  if (!runtime || !config) return <span className="text-muted-fg">—</span>;
  const weighted = config.mode === "weighted";
  return (
    <span className="text-muted-fg">
      <span className="text-fg" title={weighted ? "Weighted share of the worker's capacity" : "Reserved capacity per worker"}>
        {weighted ? `min ${config.min_workers ?? 0} / weight ${config.weight ?? 1}` : `max ${config.max_workers ?? 0}`}
      </span>
      {" · "}
      <span
        className={runtime.healthy_instances < runtime.live_instances ? "text-warning-subtle-fg" : undefined}
      >
        {runtime.healthy_instances}/{runtime.live_instances} healthy
      </span>
      {config.rate_limit && (
        <span title={`Burst ${config.rate_limit.burst}`}> · {config.rate_limit.max_rate}/s</span>
      )}
    </span>
  );
}

interface QueuesSearch {
  q?: unknown;
  view?: unknown;
  sort?: unknown;
}

export function QueuesPage() {
  const [drainTarget, setDrainTarget] = useState<string | null>(null);
  // Kept while the dialog animates out, so its title doesn't go blank.
  const [lastDrainTarget, setLastDrainTarget] = useState("");
  const openDrain = (queue: string) => {
    setLastDrainTarget(queue);
    setDrainTarget(queue);
  };

  const queuesQuery = useManagedQuery<QueueStats[]>({
    queryKey: ["queues"],
    queryFn: fetchQueues,
  });

  const runtimeQuery = useManagedQuery<QueueRuntimeSummary[]>({
    queryKey: ["queue-runtime"],
    queryFn: fetchQueueRuntime,
  });

  const actions = useQueueActions();
  const gate = useAdminGate();

  const depthQuery = useManagedQuery(dlqDepthQuery);
  // Null until the dead-letter depth loads, and while its read fails: the
  // server's failed counts include dead letters, so they can't be shown as
  // live failures without it.
  const dlqByQueue = depthQuery.data && !depthQuery.isError
    ? new Map(depthQuery.data.by_queue.map((entry) => [entry.queue, entry.count]))
    : null;
  const failedUnknownReason = depthQuery.isError
    ? `Failed to load dead letters: ${depthQuery.error.message}`
    : "Waiting for the dead-letter count";

  const navigate = useNavigate();
  const search = useSearch({ strict: false }) as QueuesSearch;
  // The router reads a bare number in the URL as one.
  const text = search.q === undefined ? "" : String(search.q);
  const view = parseQueueView(search.view);
  const sort = parseQueueSort(search.sort);
  const setSearch = (next: { q?: string; view?: QueueView; sort?: string }) => {
    void navigate({
      to: "/queues",
      search: (prev: Record<string, unknown>) => ({ ...prev, ...next }),
      replace: true,
    });
  };

  const runtimeByQueue = runtimeQuery.data
    ? new Map(runtimeQuery.data.map((summary) => [summary.queue, summary]))
    : null;
  const { rows, counts } = listQueues(queueRows(queuesQuery.data ?? [], runtimeByQueue, dlqByQueue), { view, text, sort });
  const list = useSteppedList(rows, JSON.stringify([view, text, sort]));
  const emptyText = queuesQuery.isLoading
    ? "Loading queues…"
    : queuesQuery.isError
      ? "Failed to load queues."
      : queuesQuery.data?.length
        ? "No queue matches this filter."
        : "No queues found.";

  return (
    <Page className="space-y-4">
      <PageHeader title="Queues" />
      {depthQuery.isError && (
        <p className="text-sm text-warning-subtle-fg" role="alert" data-testid="queues-dlq-error">
          Failed and dead-letter counts are unknown: {failedUnknownReason}.
        </p>
      )}

      <div className="flex flex-wrap items-center gap-3">
        <SearchField
          aria-label="Filter queues"
          value={text}
          onChange={(value) => setSearch({ q: value || undefined })}
          className="w-full sm:w-72"
        >
          <SearchInput placeholder="Filter by name, owner or tag" />
        </SearchField>
        <Segmented
          label="Queues shown"
          value={view}
          onChange={(next) => setSearch({ view: next === "all" ? undefined : next })}
          options={[
            { value: "all", label: "All", count: counts.all },
            { value: "attention", label: "Needs attention", count: counts.attention },
            { value: "paused", label: "Paused", count: counts.paused },
          ]}
        />
      </div>

      <RowCards
        label="Queues"
        placeholder={
          <span className={queuesQuery.isError ? "text-danger-subtle-fg" : undefined}>{emptyText}</span>
        }
        items={list.shown.map((row) => {
          const { queue: q, runtime } = row;
          return {
            key: q.queue,
            title: row.label,
            link: { to: "/queues/$name", params: { name: q.queue } },
            status: <QueueStatusBadges queue={q} runtime={runtime} />,
            why: queueWhy(row),
            meta: (
              <>
                <span>{formatNumber(q.running)} running</span>
                <span>{formatNumber(q.completed_last_hour)} completed/hr</span>
              </>
            ),
            actions: (
              <>
                {q.paused ? (
                  <AdminButton intent="outline" size="xs" onPress={() => actions.resume.mutate({ queue: q.queue })}>
                    Resume
                  </AdminButton>
                ) : (
                  <AdminButton intent="outline" size="xs" onPress={() => actions.pause.mutate({ queue: q.queue })}>
                    Pause
                  </AdminButton>
                )}
                <AdminButton intent="outline" size="xs" onPress={() => openDrain(q.queue)}>
                  Drain…
                </AdminButton>
              </>
            ),
          };
        })}
      />

      {/* Desktop table layout */}
      <Table
        aria-label="Queues"
        className="hidden sm:block"
        sortDescriptor={{ column: sort.column, direction: sort.descending ? "descending" : "ascending" }}
        onSortChange={({ column }) =>
          setSearch({ sort: formatQueueSort(nextQueueSort(sort, column as QueueSortColumn)) })
        }
      >
        <TableHeader>
          <TableColumn id="name" allowsSorting isRowHeader>Queue</TableColumn>
          <TableColumn id="ready" allowsSorting className="text-right">Ready</TableColumn>
          <TableColumn id="oldest" allowsSorting className="text-right">Oldest ready</TableColumn>
          <TableColumn id="running" allowsSorting className="text-right">Running</TableColumn>
          <TableColumn id="retrying" allowsSorting className="text-right">Retrying</TableColumn>
          <TableColumn id="failed" allowsSorting className="text-right">Failed</TableColumn>
          <TableColumn id="dead" allowsSorting className="text-right">Dead letters</TableColumn>
          <TableColumn id="deferred" allowsSorting className="text-right">Deferred</TableColumn>
          <TableColumn id="completed" allowsSorting className="text-right">Completed/hr</TableColumn>
          <TableColumn id="capacity">Capacity</TableColumn>
          <TableColumn id="actions">Actions</TableColumn>
        </TableHeader>
        <TableBody
          renderEmptyState={() => (
            <div
              className={`p-6 text-center text-sm ${queuesQuery.isError ? "text-danger-subtle-fg" : "text-muted-fg"}`}
            >
              {emptyText}
            </div>
          )}
        >
          {list.shown.map((row) => {
              const { queue: q, runtime, failed } = row;
              return (
                <TableRow key={q.queue} id={q.queue}>
                  <TableCell className="max-w-[17rem] font-medium min-[1800px]:max-w-[32rem]">
                    <div className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-0.5">
                      <Link
                        to="/queues/$name"
                        params={{ name: q.queue }}
                        className="truncate text-link no-underline hover:underline"
                        title={q.display_name?.trim() ? q.queue : undefined}
                      >
                        {row.label}
                      </Link>
                      <QueueStatusBadges queue={q} runtime={runtime} />
                    </div>
                    {q.description && (
                      <div className="truncate text-xs font-normal text-muted-fg" title={q.description}>
                        {q.description}
                      </div>
                    )}
                    {q.descriptor_mismatch && (
                      <div className="truncate text-xs font-normal text-muted-fg">
                        Descriptor drift across live runtimes
                      </div>
                    )}
                  </TableCell>
                  <TableCell className={`text-right tabular-nums ${q.available === 0 ? "text-muted-fg" : ""}`}>
                    <AvailableCount count={q.available} isEstimate={q.available_is_estimate} />
                  </TableCell>
                  <TableCell className="text-right tabular-nums text-muted-fg">
                    {q.available > 0 ? <LagValue seconds={q.lag_seconds} /> : "—"}
                  </TableCell>
                  <TableCell className={`text-right tabular-nums ${q.running === 0 ? "text-muted-fg" : ""}`}>
                    {formatNumber(q.running)}
                  </TableCell>
                  <TableCell className={`text-right tabular-nums ${q.retryable === 0 ? "text-muted-fg" : ""}`}>
                    {formatNumber(q.retryable)}
                  </TableCell>
                  <TableCell
                    className={`text-right tabular-nums ${failed === null || failed === 0 ? "text-muted-fg" : "text-danger-subtle-fg"}`}
                  >
                    {failed === null ? (
                      <span title={failedUnknownReason} data-testid="queue-failed-unknown">—</span>
                    ) : (
                      formatNumber(failed)
                    )}
                  </TableCell>
                  <TableCell className="text-right tabular-nums">
                    <DlqCount queue={q.queue} count={row.deadLetters} />
                  </TableCell>
                  <TableCell className="text-right tabular-nums text-muted-fg">
                    {formatNumber(q.scheduled)}
                    {q.waiting_external > 0 && (
                      <span className="text-xs"> +{formatNumber(q.waiting_external)} waiting</span>
                    )}
                  </TableCell>
                  <TableCell className="text-right tabular-nums text-muted-fg">
                    {formatNumber(q.completed_last_hour)}
                  </TableCell>
                  <TableCell>
                    <Capacity row={row} />
                  </TableCell>
                  <TableCell>
                    <div className="flex justify-end">
                      <DisabledReason reason={gate.reason}>
                      {(describedBy) => (
                      <Menu>
                        <MenuTrigger
                          isDisabled={gate.disabled}
                          aria-describedby={describedBy}
                          aria-label={`Actions for ${q.queue}`}
                          className="inline-flex size-7 items-center justify-center rounded text-muted-fg hover:bg-muted hover:text-fg disabled:opacity-40"
                        >
                          <svg
                            viewBox="0 0 20 20"
                            fill="currentColor"
                            aria-hidden="true"
                            className="size-4"
                          >
                            <path d="M10 6a1.5 1.5 0 1 1 0-3 1.5 1.5 0 0 1 0 3zm0 5.5a1.5 1.5 0 1 1 0-3 1.5 1.5 0 0 1 0 3zm0 5.5a1.5 1.5 0 1 1 0-3 1.5 1.5 0 0 1 0 3z" />
                          </svg>
                        </MenuTrigger>
                        <MenuContent placement="bottom end">
                          {q.paused ? (
                            <MenuItem onAction={() => actions.resume.mutate({ queue: q.queue })}>
                              Resume queue
                            </MenuItem>
                          ) : (
                            <MenuItem onAction={() => actions.pause.mutate({ queue: q.queue })}>
                              Pause queue
                            </MenuItem>
                          )}
                          <MenuItem
                            intent="danger"
                            onAction={() => openDrain(q.queue)}
                          >
                            Drain queue…
                          </MenuItem>
                        </MenuContent>
                      </Menu>
                      )}
                      </DisabledReason>
                    </div>
                  </TableCell>
                </TableRow>
              );
            })}
        </TableBody>
      </Table>
      <ShowMore list={list} noun="queues" />

      <DrainDialog
        queue={drainTarget ?? lastDrainTarget}
        isOpen={drainTarget !== null}
        onOpenChange={(open) => {
          if (!open) setDrainTarget(null);
        }}
        drain={actions.drain}
      />
    </Page>
  );
}
