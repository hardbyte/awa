import { useManagedQuery } from "@/hooks/use-managed-query";
import { Time } from "@/components/Time";
import { Link, useNavigate, useSearch } from "@tanstack/react-router";
import {
  effectiveEngine,
  fetchQueueRuntime,
  fetchRuntime,
  fetchRuntimeControls,
  fetchStorage,
} from "@/lib/api";
import type {
  QueueRuntimeSummary,
  RuntimeControls,
  RuntimeInstance,
  RuntimeOverview,
  StorageStatusReport,
} from "@/lib/api";
import {
  shouldShowStorageTransitionCard,
  StorageTransitionCard,
} from "@/components/StorageTransition";
import { pruneSummary } from "@/lib/controls";
import { plural } from "@/lib/number";
import { CopyButton } from "@/components/CopyButton";
import { Segmented } from "@/components/Segmented";
import { ShowMore, useSteppedList } from "@/components/ShowMore";
import { Page, PageHeader } from "@/components/Page";
import { InstanceLink } from "@/components/links";
import { Badge } from "@/components/ui/badge";
import { Card, CardAction, CardContent, CardHeader } from "@/components/ui/card";
import {
  Table,
  TableBody,
  TableCell,
  TableColumn,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import {
  formatSnapshotInterval,
  instanceLabel,
  LoopStatus,
  PostgresBadge,
  dlqPolicyLabel,
  queueCapacityLabel,
  queueConfigDetails,
  queueListLabel,
  rateLimitLabel,
  RuntimeHealthBadge,
  shortInstanceId,
  ShutdownBadge,
} from "@/components/RuntimeDisplay";

type LifecycleFilter = "live" | "all";

// The engine the instance is executing on — the operational fact the old
// capability caption misrepresented (a canonical-executing worker reports
// `queue_storage` capability). Capability is shown only when it adds
// information beyond the engine.
function EngineCaption({
  instance,
  storage,
}: {
  instance: RuntimeInstance;
  storage: StorageStatusReport | null | undefined;
}) {
  const engine = effectiveEngine(instance, storage);
  if (!engine) return null;
  const capability = instance.storage_capability ?? "canonical";
  const note =
    engine === "canonical" && capability === "queue_storage"
      ? " (queue-storage capable)"
      : capability === "canonical_drain_only"
        ? " (drain only)"
        : "";
  return (
    <span className="text-xs text-muted-fg">
      {engine === "queue_storage" ? "queue storage" : "canonical"} engine
      {note}
    </span>
  );
}

/** One figure of the strip at the top of the page. */
function FleetFigure({
  label,
  value,
  note,
  warn = false,
  testId,
  className = "",
}: {
  label: string;
  value: React.ReactNode;
  note?: React.ReactNode;
  warn?: boolean;
  testId: string;
  className?: string;
}) {
  return (
    <div className={`min-w-0 bg-bg px-4 py-3 ${className}`} data-testid={testId}>
      <dt className="text-xs font-medium text-muted-fg">{label}</dt>
      <dd className={`mt-0.5 truncate text-lg font-semibold tabular-nums ${warn ? "text-warning-subtle-fg" : ""}`}>
        {value}
      </dd>
      {note && <dd className="text-xs text-muted-fg">{note}</dd>}
    </div>
  );
}

/** Who halted pruning and why, which workers haven't confirmed it, and how to resume. */
function PruneHaltCard({ controls }: { controls: RuntimeControls }) {
  const summary = pruneSummary(controls);
  const { prune } = controls;
  if (!prune || !summary?.halted) return null;
  const { requested, unobserving_runtimes: unobserving } = prune;
  const resume = `awa control resume --scope maintenance.prune --halt ${requested.halt_id}`;
  return (
    <Card data-testid="prune-halt">
      <CardHeader
        title="Pruning is halted"
        description="Finished jobs are not reclaimed and storage grows until an operator resumes it. Jobs keep running."
      />
      <CardContent className="space-y-3 text-sm">
        <dl className="grid gap-x-6 gap-y-1 sm:grid-cols-[max-content_1fr]">
          <dt className="text-muted-fg">Reason</dt>
          <dd className="break-words">{requested.reason ?? "—"}</dd>
          <dt className="text-muted-fg">Halted</dt>
          <dd>
            <Time value={requested.updated_at} />
            {requested.actor && ` by ${requested.actor}`}
          </dd>
          <dt className="text-muted-fg">Status</dt>
          <dd className={prune.state === "halted" ? undefined : "text-warning-subtle-fg"}>
            {summary.label}
            {summary.note && `: ${summary.note}`}
          </dd>
          {unobserving.length > 0 && (
            <>
              <dt className="text-muted-fg">Not confirmed by</dt>
              <dd>
                {unobserving
                  .slice(0, 5)
                  .map((r) => `${instanceLabel(r)} (${r.version}, ${r.observation_status.replace(/_/g, " ")})`)
                  .join(", ")}
                {unobserving.length > 5 && ` and ${unobserving.length - 5} more`}
              </dd>
            </>
          )}
          <dt className="text-muted-fg">Resume with</dt>
          <dd className="group flex min-w-0 items-start gap-2">
            <code className="min-w-0 break-all rounded bg-muted px-1.5 py-0.5 text-xs">{resume}</code>
            <CopyButton value={resume} />
          </dd>
        </dl>
      </CardContent>
    </Card>
  );
}

export function RuntimePage() {
  const navigate = useNavigate();
  const search = useSearch({ strict: false }) as { lifecycle?: string };
  const lifecycle: LifecycleFilter =
    search.lifecycle === "all" ? "all" : "live";
  const setLifecycle = (next: LifecycleFilter) => {
    void navigate({
      to: "/runtime",
      search: (prev: Record<string, unknown>) => ({
        ...prev,
        lifecycle: next === "live" ? undefined : next,
      }),
      replace: true,
    });
  };
  const runtimeQuery = useManagedQuery<RuntimeOverview>({
    queryKey: ["runtime"],
    queryFn: fetchRuntime,
  });

  const queueRuntimeQuery = useManagedQuery<QueueRuntimeSummary[]>({
    queryKey: ["queue-runtime"],
    queryFn: fetchQueueRuntime,
  });

  // Optional: backends before 0.5.5-alpha return 404 for /storage, in which
  // case fetchStorage resolves to null and the card simply doesn't render.
  // Once we've seen a null response the endpoint is known-absent for this
  // session — stop polling so we don't hammer it with 404s every interval.
  const storageQuery = useManagedQuery<StorageStatusReport | null>({
    queryKey: ["storage", "with-history"],
    // The card accumulates per-epoch backlog history client-side (Option
    // A from issue #297). The `?history=true` query param is still set
    // so the server-side contract is engaged — it makes future server
    // ring-buffer rollouts a no-op for clients that already opted in.
    queryFn: () => fetchStorage({ history: true }),

    retry: false,
  });

  const controlsQuery = useManagedQuery<RuntimeControls | null>({
    queryKey: ["runtime-controls"],
    queryFn: fetchRuntimeControls,
  });
  const pruning = pruneSummary(controlsQuery.data);

  const runtime = runtimeQuery.data;
  const queues = queueRuntimeQuery.data ?? [];
  const allInstances = runtime?.instances ?? [];
  const staleInstances = allInstances.filter((instance) => instance.stale);
  const liveInstances = allInstances.filter((instance) => !instance.stale);
  const degradedInstances =
    allInstances.filter((instance) => !instance.stale && !instance.healthy);
  const mismatchQueues = queues.filter((queue) => queue.config_mismatch);
  // Stale instances alone don't warrant attention — they're expected during
  // rolling deploys and pod reschedules, and the runtime-instances GC ages
  // them out on the normal cleanup cycle. Surface them in the strip of
  // figures and the Live/All filter below instead. The actionable
  // conditions are: zero live workers (no one is processing jobs), leader
  // drift (maintenance not running on exactly one node), degraded instances
  // (alive but with an unhealthy loop), and queue config mismatch.
  const hasLiveInstances = runtime ? runtime.live_instances > 0 : true;
  // Only compute attention once runtime data is loaded — otherwise the
  // default `leader_instances ?? 0 !== 1` flashes the Attention card in
  // for one frame on every refresh.
  const hasAttention =
    runtime !== undefined &&
    (!hasLiveInstances ||
      runtime.leader_instances !== 1 ||
      degradedInstances.length > 0 ||
      mismatchQueues.length > 0);

  // Live filter: hide stale instances unless the user explicitly asked
  // for them via lifecycle=all in the URL.
  const visibleInstances = lifecycle === "all" ? allInstances : liveInstances;
  const stoppedCount = runtime?.stale_instances ?? 0;
  const hiddenStoppedCount = lifecycle === "all" ? 0 : stoppedCount;
  // The server lists only the instances that stopped last.
  const unlistedStoppedCount =
    lifecycle === "all" ? stoppedCount - staleInstances.length : 0;

  const instanceList = useSteppedList(visibleInstances, lifecycle);
  // A config mismatch needs a decision, so it is never past the first step.
  const queueList = useSteppedList([...mismatchQueues, ...queues.filter((queue) => !queue.config_mismatch)]);
  const leader = liveInstances.find((instance) => instance.leader);
  const unhealthy = degradedInstances.length;

  const navigateToInstance = (instanceId: string) => {
    void navigate({
      to: "/runtime/$instanceId",
      params: { instanceId },
    });
  };

  return (
    <Page className="space-y-4">
      <PageHeader title="Fleet" />

      <dl
        aria-label="Fleet summary"
        className="grid grid-cols-2 gap-px overflow-hidden rounded-lg border bg-border shadow-xs sm:grid-cols-3 xl:grid-cols-5"
      >
        <FleetFigure testId="fleet-live" label="Live" value={runtime?.live_instances ?? "—"} />
        <FleetFigure
          testId="fleet-healthy"
          label="Healthy"
          value={runtime?.healthy_instances ?? "—"}
          note={unhealthy > 0 ? `${unhealthy} unhealthy` : undefined}
          warn={unhealthy > 0}
        />
        <FleetFigure
          testId="fleet-leader"
          label="Maintenance leader"
          value={!runtime ? "—" : leader ? instanceLabel(leader) : "None"}
          note={
            runtime && runtime.leader_instances > 1
              ? `${runtime.leader_instances} instances claim to lead`
              : controlsQuery.data?.prune
                ? `${plural(controlsQuery.data.prune.leader_eligible_runtimes, "worker")} can lead`
                : undefined
          }
          warn={runtime !== undefined && runtime.leader_instances !== 1}
        />
        <FleetFigure testId="fleet-stale" label="Recently stopped" value={runtime?.stale_instances ?? "—"} />
        <FleetFigure
          testId="fleet-pruning"
          className="col-span-2 xl:col-span-1"
          label="Pruning"
          value={pruning?.label ?? "—"}
          note={controlsQuery.isError ? "Failed to load" : pruning?.note}
          warn={pruning?.tone === "warning"}
        />
      </dl>

      {controlsQuery.data && <PruneHaltCard controls={controlsQuery.data} />}

      {hasAttention && (
        <Card>
          <CardHeader
            title="Attention Needed"
            description="These states usually need an operator decision rather than passive observation"
          />
          <CardContent className="space-y-3">
            {!hasLiveInstances && (
              <div className="rounded-lg border border-danger/40 bg-danger-subtle px-4 py-3 text-sm">
                <div className="font-medium text-danger-subtle-fg">
                  No live worker instances
                </div>
                <div className="mt-1 text-danger-subtle-fg/80">
                  No instance has reported a snapshot within the live window, so
                  no one is claiming or executing jobs right now. Check that
                  your worker fleet is running and connected to this database.
                </div>
              </div>
            )}
            {hasLiveInstances && (runtime?.leader_instances ?? 0) !== 1 && (
              <div className="rounded-lg border border-warning/40 bg-warning-subtle px-4 py-3 text-sm">
                <div className="font-medium text-warning-subtle-fg">
                  Leader status is unexpected
                </div>
                <div className="mt-1 text-warning-subtle-fg/80">
                  Expected exactly one maintenance leader, found {runtime?.leader_instances ?? 0}.
                  {liveInstances.every((instance) => instance.maintenance_leader === false) &&
                    " Every live runtime opted out of maintenance leadership, so none will take it until a runtime that may lead starts."}
                </div>
              </div>
            )}
            {degradedInstances.length > 0 && (
              <div className="rounded-lg border border-danger/40 bg-danger-subtle px-4 py-3 text-sm">
                <div className="font-medium text-danger-subtle-fg">
                  {degradedInstances.length} degraded instance{degradedInstances.length === 1 ? "" : "s"}
                </div>
                <div className="mt-1 text-danger-subtle-fg/80">
                  {degradedInstances
                    .slice(0, 3)
                    .map((instance) => instanceLabel(instance))
                    .join(", ")}
                </div>
              </div>
            )}
            {mismatchQueues.length > 0 && (
              <div className="rounded-lg border border-warning/40 bg-warning-subtle px-4 py-3 text-sm">
                <div className="font-medium text-warning-subtle-fg">
                  Queue config mismatch detected
                </div>
                <div className="mt-1 flex flex-wrap gap-2 text-warning-subtle-fg/80">
                  {mismatchQueues.slice(0, 10).map((queue) => (
                    <Link
                      key={queue.queue}
                      to="/queues/$name/config"
                      params={{ name: queue.queue }}
                      className="text-link no-underline hover:underline"
                    >
                      {queue.queue}
                    </Link>
                  ))}
                  {mismatchQueues.length > 10 && <span>and {mismatchQueues.length - 10} more</span>}
                </div>
              </div>
            )}
          </CardContent>
        </Card>
      )}

      {/* fetchStorage returns null on a 404 (backend predates /api/storage),
          so those deployments stay quiet. Any other failure surfaces as a
          small error card so operators don't lose rollout-readiness
          visibility when the endpoint is broken rather than absent. A failed
          refresh keeps the last report below the error card, marked out of
          date; the report card keeps its position so its backlog samples
          survive the failure. */}
      {storageQuery.error && (
        <Card>
          <CardHeader
            title="Storage transition"
            description="Readiness gates for rolling forward a prepared storage engine"
          />
          <CardContent>
            <div className="rounded-lg border border-danger/40 bg-danger-subtle px-4 py-3 text-sm text-danger-subtle-fg" role="alert">
              {storageQuery.data
                ? "Couldn't refresh storage transition state from /api/storage. The last report below is out of date; rollout-readiness gates can't be evaluated until the endpoint responds successfully."
                : "Couldn't load storage transition state from /api/storage. Rollout-readiness gates can't be evaluated until the endpoint responds successfully."}
            </div>
          </CardContent>
        </Card>
      )}
      {shouldShowStorageTransitionCard(storageQuery.data) && storageQuery.data && (
        <StorageTransitionCard report={storageQuery.data} />
      )}

      <Card>
        <CardHeader
          title="Instances"
          description="Per-worker loop health and leadership status"
        >
          <CardAction>
            <Segmented
              label="Instance lifecycle filter"
              value={lifecycle}
              onChange={setLifecycle}
              options={[
                { value: "live", label: "Live", count: liveInstances.length },
                { value: "all", label: "All", count: allInstances.length },
              ]}
            />
          </CardAction>
        </CardHeader>
        <CardContent>
          {visibleInstances.length === 0 ? (
            <div
              className={`rounded-lg border p-6 text-center text-sm sm:hidden ${runtimeQuery.isError ? "text-danger-subtle-fg" : "text-muted-fg"}`}
            >
              {runtimeQuery.isLoading
                ? "Loading instances…"
                : runtimeQuery.isError
                  ? "Failed to load runtime snapshots."
                  : lifecycle === "live" && stoppedCount > 0
                    ? `Switch to All to include ${stoppedCount} recently stopped instance${stoppedCount === 1 ? "" : "s"}.`
                    : "No worker instances recorded."}
            </div>
          ) : (
            <div className="space-y-3 sm:hidden">
              {instanceList.shown.map((instance) => (
                <Link
                  key={instance.instance_id}
                  to="/runtime/$instanceId"
                  params={{ instanceId: instance.instance_id }}
                  className="block w-full rounded-lg border p-4 text-left text-fg no-underline transition hover:bg-secondary/40"
                >
                  <div className="flex items-start justify-between gap-3">
                    <div>
                      <div className="font-medium">{instanceLabel(instance)}</div>
                      <div className="text-xs text-muted-fg">
                        {instance.version} · pid {instance.pid}
                      </div>
                      <div className="text-xs text-muted-fg">
                        instance {shortInstanceId(instance.instance_id)}
                      </div>
                    </div>
                    <div className="flex flex-wrap gap-1">
                      <RuntimeHealthBadge instance={instance} />
                      {instance.leader && <Badge intent="primary">Leader</Badge>}
                      {instance.maintenance_leader === false && (
                        <Badge intent="secondary">Never leads</Badge>
                      )}
                      <PostgresBadge connected={instance.postgres_connected} />
                      <ShutdownBadge shuttingDown={instance.shutting_down} />
                    </div>
                  </div>
                  <div className="mt-3">
                    <LoopStatus instance={instance} />
                  </div>
                  <div className="mt-3 grid grid-cols-2 gap-x-4 gap-y-1 text-sm">
                    <span className="text-muted-fg">Snapshot</span>
                    <Time value={instance.last_seen_at} />
                    <span className="text-muted-fg">Interval</span>
                    <span>{formatSnapshotInterval(instance.snapshot_interval_ms)}</span>
                    <span className="text-muted-fg">Started</span>
                    <Time value={instance.started_at} />
                    <span className="text-muted-fg">DB</span>
                    <span>{instance.postgres_connected ? "Connected" : "Disconnected"}</span>
                    <span className="text-muted-fg">Global max</span>
                    <span>{instance.global_max_workers ?? "—"}</span>
                    <span className="text-muted-fg">Queues</span>
                    <span>{queueListLabel(instance)}</span>
                  </div>
                </Link>
              ))}
            </div>
          )}
          <Table bleed aria-label="Runtime instances" className="hidden sm:block">
            <TableHeader>
              <TableColumn isRowHeader>Instance</TableColumn>
              <TableColumn>Health</TableColumn>
              <TableColumn>Loops</TableColumn>
              <TableColumn>Role</TableColumn>
              <TableColumn>Snapshot</TableColumn>
              <TableColumn>Started</TableColumn>
              <TableColumn>Queues</TableColumn>
            </TableHeader>
            <TableBody
              renderEmptyState={() => {
                if (runtimeQuery.isLoading) {
                  return (
                    <div className="p-6 text-center text-sm text-muted-fg">
                      Loading instances…
                    </div>
                  );
                }
                if (runtimeQuery.isError) {
                  return (
                    <div className="p-6 text-center text-sm text-danger-subtle-fg">
                      Failed to load runtime snapshots.
                    </div>
                  );
                }
                // The "no live workers" problem is already surfaced by the
                // Attention card above; this empty state only talks about
                // the Live/All filter.
                const hasStale = stoppedCount > 0;
                return (
                  <div className="p-6 text-center text-sm text-muted-fg">
                    {lifecycle === "live" && hasStale
                      ? `Switch to All to include ${stoppedCount} recently stopped instance${stoppedCount === 1 ? "" : "s"}.`
                      : "No worker instances recorded."}
                  </div>
                );
              }}
            >
              {instanceList.shown.map((instance) => (
                    <TableRow
                      key={instance.instance_id}
                      id={instance.instance_id}
                      onAction={() => navigateToInstance(instance.instance_id)}
                      className="cursor-pointer"
                    >
                      <TableCell className="font-medium">
                        <InstanceLink instanceId={instance.instance_id}>{instanceLabel(instance)}</InstanceLink>
                      <div className="text-xs font-normal text-muted-fg">
                        {instance.version} · pid {instance.pid} ·{" "}
                        <span>instance {shortInstanceId(instance.instance_id)}</span>
                      </div>
                    </TableCell>
                    <TableCell>
                      <div className="flex flex-wrap gap-1">
                        <RuntimeHealthBadge instance={instance} />
                        <PostgresBadge connected={instance.postgres_connected} />
                        <ShutdownBadge shuttingDown={instance.shutting_down} />
                      </div>
                    </TableCell>
                    <TableCell>
                      <LoopStatus instance={instance} />
                    </TableCell>
                    <TableCell>
                      <div className="flex flex-col gap-0.5">
                        {instance.leader ? (
                          <Badge intent="primary" className="w-fit">Leader</Badge>
                        ) : (
                          <span className="text-sm text-muted-fg">
                            {instance.maintenance_leader === false
                              ? "Worker · never leads"
                              : "Worker"}
                          </span>
                        )}
                        <EngineCaption
                          instance={instance}
                          storage={storageQuery.data}
                        />
                      </div>
                    </TableCell>
                    <TableCell>
                      <div><Time value={instance.last_seen_at} /></div>
                      <div className="text-xs text-muted-fg">
                        every {formatSnapshotInterval(instance.snapshot_interval_ms)}
                      </div>
                    </TableCell>
                    <TableCell>
                      <div><Time value={instance.started_at} /></div>
                      <div className="text-xs text-muted-fg">
                        <Time value={instance.started_at} format="absolute" />
                      </div>
                    </TableCell>
                    <TableCell>
                      <div className="max-w-[12rem]">
                        <div className="flex items-baseline gap-1.5">
                          <span className="tabular-nums">{instance.queues.length}</span>
                          {instance.global_max_workers !== null && (
                            <span className="text-xs text-muted-fg">
                              / {instance.global_max_workers} global
                            </span>
                          )}
                        </div>
                        <div
                          className="truncate text-xs text-muted-fg"
                          title={queueListLabel(instance)}
                        >
                          {queueListLabel(instance)}
                        </div>
                      </div>
                    </TableCell>
                  </TableRow>
                ))}
            </TableBody>
          </Table>
          <ShowMore list={instanceList} noun="instances" />
          {unlistedStoppedCount > 0 && (
            <p className="mt-3 text-sm text-muted-fg">
              Of {stoppedCount} recently stopped instances, only the last {staleInstances.length} to stop are listed.
            </p>
          )}
          {hiddenStoppedCount > 0 && (
            <div className="mt-3 flex items-center justify-between rounded-md border border-dashed bg-secondary/30 px-4 py-2 text-sm text-muted-fg">
              <span>
                {hiddenStoppedCount} recently stopped instance
                {hiddenStoppedCount === 1 ? "" : "s"} hidden
              </span>
              <button
                type="button"
                onClick={() => setLifecycle("all")}
                className="text-link no-underline hover:underline"
              >
                Show all
              </button>
            </div>
          )}
        </CardContent>
      </Card>

      <Card>
        <CardHeader
          title="Queue Runtime"
          description="Configured capacity model, rate limits, and per-queue node coverage"
        >
          <CardAction>
            <Link to="/queues" className="text-sm text-link no-underline hover:underline">
              Queue controls
            </Link>
          </CardAction>
        </CardHeader>
        <CardContent>
          {queues.length === 0 ? (
            <div
              className={`rounded-lg border p-6 text-center text-sm sm:hidden ${queueRuntimeQuery.isError ? "text-danger-subtle-fg" : "text-muted-fg"}`}
            >
              {queueRuntimeQuery.isLoading
                ? "Loading queue runtime…"
                : queueRuntimeQuery.isError
                  ? "Failed to load queue runtime snapshots."
                  : "No queue runtime snapshots yet."}
            </div>
          ) : (
            <div className="space-y-3 sm:hidden">
              {queueList.shown.map((queue) => (
                <div key={queue.queue} className="rounded-lg border bg-bg p-4">
                  <div className="flex items-center justify-between gap-3">
                    <Link
                      to="/queues/$name"
                      params={{ name: queue.queue }}
                      className="font-medium text-link no-underline hover:underline"
                    >
                      {queue.queue}
                    </Link>
                    {queue.config ? (
                      <span className="text-sm">{queue.config.mode === "weighted" ? "Weighted" : "Reserved"}</span>
                    ) : (
                      <span className="text-sm text-muted-fg">Unknown mode</span>
                    )}
                  </div>
                  <div className="mt-3 grid grid-cols-2 gap-x-4 gap-y-1 text-sm">
                    <span className="text-muted-fg">Capacity</span>
                    <span>{queueCapacityLabel(queue.config)}</span>
                    <span className="text-muted-fg">Global max</span>
                    <span>{queue.config?.global_max_workers ?? "—"}</span>
                    <span className="text-muted-fg">Rate limit</span>
                    <span>{rateLimitLabel(queue.config)}</span>
                    <span className="text-muted-fg">DLQ</span>
                    <span>
                      {queue.config ? (
                        <span>{dlqPolicyLabel(queue.config)}</span>
                      ) : (
                        "—"
                      )}
                    </span>
                    <span className="text-muted-fg">In flight</span>
                    <span>{queue.total_in_flight}</span>
                    <span className="text-muted-fg">Nodes</span>
                    <span>{queue.healthy_instances}/{queue.live_instances || queue.instance_count} healthy</span>
                    <span className="text-muted-fg">Config</span>
                    <span>
                      {queue.config_mismatch
                        ? "Mismatch"
                        : queue.config
                          ? "Synced"
                          : "Unknown"}
                    </span>
                  </div>
                  <div className="mt-3 text-sm text-muted-fg">
                    {queueConfigDetails(queue.config)}
                  </div>
                  <div className="mt-1 text-sm text-muted-fg">
                    {queue.stale_instances > 0
                      ? `${queue.stale_instances} stale node snapshot(s)`
                      : queue.overflow_held_total != null
                        ? `Overflow held ${queue.overflow_held_total}`
                        : "No additional runtime notes"}
                  </div>
                </div>
              ))}
            </div>
          )}
          <Table bleed aria-label="Queue runtime summary" className="hidden sm:block">
            <TableHeader>
              <TableColumn isRowHeader>Queue</TableColumn>
              <TableColumn>Mode</TableColumn>
              <TableColumn>Capacity</TableColumn>
              <TableColumn>Rate limit</TableColumn>
              <TableColumn>DLQ</TableColumn>
              <TableColumn className="text-right">In flight</TableColumn>
              <TableColumn>Nodes</TableColumn>
              <TableColumn>Notes</TableColumn>
            </TableHeader>
            <TableBody
              renderEmptyState={() => (
                <div className="p-6 text-center text-sm text-muted-fg">
                  {queueRuntimeQuery.isLoading
                    ? "Loading queue runtime…"
                    : queueRuntimeQuery.isError
                      ? "Failed to load queue runtime snapshots."
                      : "No queue runtime snapshots yet."}
                </div>
              )}
            >
              {queueList.shown.map((queue) => (
                  <TableRow key={queue.queue} id={queue.queue}>
                    <TableCell className="font-medium">
                      <Link
                        to="/queues/$name"
                        params={{ name: queue.queue }}
                        className="text-link no-underline hover:underline"
                      >
                        {queue.queue}
                      </Link>
                    </TableCell>
                    <TableCell>
                      {queue.config ? (
                        <span className="text-sm">{queue.config.mode === "weighted" ? "Weighted" : "Reserved"}</span>
                      ) : (
                        "—"
                      )}
                    </TableCell>
                    <TableCell>
                      <div>{queueCapacityLabel(queue.config)}</div>
                      <div className="text-xs text-muted-fg">
                        global {queue.config?.global_max_workers ?? "—"}
                      </div>
                    </TableCell>
                    <TableCell>
                      <div>{rateLimitLabel(queue.config)}</div>
                      <div className="text-xs text-muted-fg">{queueConfigDetails(queue.config)}</div>
                    </TableCell>
                    <TableCell>
                      {queue.config ? (
                        <span>{dlqPolicyLabel(queue.config)}</span>
                      ) : (
                        "—"
                      )}
                    </TableCell>
                    <TableCell className="text-right tabular-nums">
                      {queue.total_in_flight}
                    </TableCell>
                    <TableCell>
                      <div>{queue.healthy_instances}/{queue.live_instances || queue.instance_count} healthy</div>
                      <div className="text-xs text-muted-fg">
                        {queue.stale_instances > 0
                          ? `${queue.stale_instances} stale`
                          : `${queue.instance_count} nodes`}
                      </div>
                    </TableCell>
                    <TableCell>
                      {queue.config_mismatch ? (
                        <Badge intent="warning">Config mismatch</Badge>
                      ) : queue.overflow_held_total != null ? (
                        <span className="text-sm text-muted-fg">
                          overflow held {queue.overflow_held_total}
                        </span>
                      ) : (
                        <span className="text-sm text-muted-fg">—</span>
                      )}
                    </TableCell>
                  </TableRow>
                ))}
            </TableBody>
          </Table>
          <ShowMore list={queueList} noun="queues" />
        </CardContent>
      </Card>
    </Page>
  );
}
