import { test, expect } from "@playwright/test";

test.describe("Runtime page", () => {
  test("navigate to /runtime, heading visible", async ({ page }) => {
    await page.goto("/runtime");
    await expect(page.getByRole("heading", { name: "Fleet", exact: true })).toBeVisible();
  });

  test("renders empty states when no runtime snapshots exist", async ({ page }) => {
    await page.route("**/api/runtime", async (route) => {
      await route.fulfill({
        contentType: "application/json",
        body: JSON.stringify({
          total_instances: 0,
          live_instances: 0,
          stale_instances: 0,
          healthy_instances: 0,
          leader_instances: 0,
          instances: [],
        }),
      });
    });

    await page.route("**/api/queues/runtime", async (route) => {
      await route.fulfill({
        contentType: "application/json",
        body: JSON.stringify([]),
      });
    });

    await page.goto("/runtime");

    // The "no live workers" problem is surfaced by the Attention card.
    // With zero total instances, the table's empty state falls through
    // to the "No worker instances recorded." copy (no stale to offer).
    // The same copy renders in the mobile sm:hidden fallback too, so
    // scope to the runtime-instances grid to avoid strict-mode matches.
    await expect(
      page.getByText("No live worker instances").first()
    ).toBeVisible();
    await expect(
      page.getByRole("grid", { name: "Runtime instances" })
        .getByText("No worker instances recorded.")
    ).toBeVisible();
    await expect(
      page.getByRole("grid", { name: "Queue runtime summary" })
        .getByText("No queue runtime snapshots yet.")
    ).toBeVisible();
  });

  test("says when not every stopped instance is listed", async ({ page }) => {
    const instance = {
      instance_id: "00000000-0000-0000-0000-000000000001",
      hostname: "stopped-worker",
      pid: 1,
      version: "0.7.0",
      storage_capability: "queue_storage",
      started_at: new Date().toISOString(),
      last_seen_at: new Date().toISOString(),
      snapshot_interval_ms: 10_000,
      stale: true,
      healthy: true,
      postgres_connected: true,
      poll_loop_alive: true,
      heartbeat_alive: true,
      maintenance_alive: true,
      shutting_down: false,
      leader: false,
      global_max_workers: 1,
      queues: [],
    };
    await page.route("**/api/runtime", (route) =>
      route.fulfill({
        json: {
          total_instances: 2_865,
          live_instances: 0,
          stale_instances: 2_865,
          healthy_instances: 0,
          leader_instances: 0,
          instances: [instance],
        },
      })
    );

    await page.goto("/runtime");
    await expect(page.getByText("2865 recently stopped instances hidden")).toBeVisible();
    await page.getByRole("button", { name: "Show all" }).click();
    await expect(
      page.getByText("Of 2865 recently stopped instances, only the last 1 to stop are listed.")
    ).toBeVisible();
  });

  test("renders instance and queue runtime details from API data", async ({ page }) => {
    await page.route("**/api/runtime", async (route) => {
      await route.fulfill({
        contentType: "application/json",
        body: JSON.stringify({
          total_instances: 2,
          live_instances: 2,
          stale_instances: 0,
          healthy_instances: 1,
          leader_instances: 1,
          instances: [
            {
              instance_id: "11111111-1111-4111-8111-111111111111",
              hostname: "worker-a",
              pid: 101,
              version: "0.4.0-dev",
              started_at: "2026-03-23T00:00:00Z",
              last_seen_at: "2026-03-23T00:00:05Z",
              snapshot_interval_ms: 10000,
              stale: false,
              healthy: true,
              postgres_connected: true,
              poll_loop_alive: true,
              heartbeat_alive: true,
              maintenance_alive: true,
              shutting_down: false,
              leader: true,
              global_max_workers: 16,
              queues: [
                {
                  queue: "email",
                  in_flight: 3,
                  overflow_held: 1,
                  config: {
                    mode: "weighted",
                    max_workers: null,
                    min_workers: 2,
                    weight: 3,
                    global_max_workers: 16,
                    poll_interval_ms: 200,
                    deadline_duration_secs: 300,
                    priority_aging_interval_secs: 60,
                    dlq_enabled: true,
                    rate_limit: { max_rate: 5.5, burst: 10 },
                  },
                },
              ],
            },
            {
              instance_id: "22222222-2222-4222-8222-222222222222",
              hostname: "worker-b",
              pid: 202,
              version: "0.4.0-dev",
              started_at: "2026-03-23T00:01:00Z",
              last_seen_at: "2026-03-23T00:00:04Z",
              snapshot_interval_ms: 10000,
              stale: false,
              healthy: false,
              postgres_connected: true,
              poll_loop_alive: true,
              heartbeat_alive: false,
              maintenance_alive: true,
              shutting_down: false,
              leader: false,
              global_max_workers: 16,
              queues: [
                {
                  queue: "email",
                  in_flight: 1,
                  overflow_held: 0,
                  config: {
                    mode: "weighted",
                    max_workers: null,
                    min_workers: 2,
                    weight: 3,
                    global_max_workers: 16,
                    poll_interval_ms: 200,
                    deadline_duration_secs: 300,
                    priority_aging_interval_secs: 60,
                    dlq_enabled: true,
                    rate_limit: { max_rate: 5.5, burst: 10 },
                  },
                },
              ],
            },
          ],
        }),
      });
    });

    await page.route("**/api/queues/runtime", async (route) => {
      await route.fulfill({
        contentType: "application/json",
        body: JSON.stringify([
          {
            queue: "email",
            instance_count: 2,
            live_instances: 2,
            stale_instances: 0,
            healthy_instances: 1,
            total_in_flight: 4,
            overflow_held_total: 1,
            config_mismatch: false,
            config: {
              mode: "weighted",
              max_workers: null,
              min_workers: 2,
              weight: 3,
              global_max_workers: 16,
              poll_interval_ms: 200,
              deadline_duration_secs: 300,
              priority_aging_interval_secs: 60,
              dlq_enabled: true,
              rate_limit: { max_rate: 5.5, burst: 10 },
            },
          },
        ]),
      });
    });

    await page.goto("/runtime");

    await expect(page.getByTestId("fleet-live")).toContainText("2");
    await expect(page.getByTestId("fleet-healthy")).toContainText("1 unhealthy");
    await expect(page.getByTestId("fleet-leader")).toContainText("worker-a");
    const instancesGrid = page.getByRole("grid", { name: "Runtime instances" });
    await expect(instancesGrid).toBeVisible();
    await expect(instancesGrid.getByRole("rowheader", { name: /worker-a/ })).toBeVisible();
    await expect(instancesGrid.getByRole("rowheader", { name: /worker-b/ })).toBeVisible();
    await expect(instancesGrid.getByText("instance 11111111")).toBeVisible();
    await expect(instancesGrid.getByText("Leader", { exact: true })).toBeVisible();
    await expect(instancesGrid.getByText("Unhealthy", { exact: true })).toBeVisible();
    await expect(instancesGrid.getByText("Healthy", { exact: true })).toHaveCount(0);
    const queueGrid = page.getByRole("grid", { name: "Queue runtime summary" });
    await expect(queueGrid).toBeVisible();
    await expect(queueGrid.getByRole("rowheader", { name: "email" })).toBeVisible();
    await expect(queueGrid.getByRole("gridcell", { name: "min 2 / weight 3" })).toBeVisible();
    await expect(queueGrid.getByRole("gridcell", { name: /5\.5\/s · burst 10/ })).toBeVisible();
    await expect(queueGrid.getByText("global 16")).toBeVisible();
    await expect(queueGrid.getByText("DLQ on", { exact: true })).toBeVisible();
    await expect(queueGrid.getByText("poll 200ms · deadline 300s · aging 60s · DLQ on")).toBeVisible();
    await expect(queueGrid.getByRole("gridcell", { name: "overflow held 1" })).toBeVisible();
  });

  test("a prune halt shows who, why and how to resume, and nothing shows without one", async ({ page }) => {
    const halt = "33333333-3333-4333-8333-333333333333";
    let haltId: string | null = halt;
    await page.route("**/api/runtime/controls", (route) =>
      route.fulfill({
        json: {
          prune: {
            requested: {
              halt_id: haltId,
              reason: haltId && "lock pressure",
              actor: "ops",
              updated_at: new Date(Date.now() - 25 * 60_000).toISOString(),
            },
            state: haltId ? "unconfirmed" : "running",
            runtimes: [],
            unobserving_runtimes: haltId
              ? [{ instance_id: "i", hostname: "old-worker", pid: 7, version: "0.6.1", live: true, observation_status: "missing" }]
              : [],
            leader_eligible_runtimes: 2,
          },
          unavailable: null,
        },
      })
    );
    await page.goto("/runtime");
    await expect(page.getByTestId("fleet-pruning")).toContainText("Halt unconfirmed");
    const card = page.getByTestId("prune-halt");
    await expect(card).toContainText("lock pressure");
    await expect(card).toContainText("25m ago by ops");
    await expect(card).toContainText("old-worker (0.6.1, missing)");
    await expect(card).toContainText(`awa control resume --scope maintenance.prune --halt ${halt}`);

    haltId = null;
    await page.reload();
    await expect(page.getByTestId("fleet-pruning")).toContainText("Running");
    await expect(page.getByTestId("prune-halt")).toHaveCount(0);
  });

  test("an older server without the control endpoint leaves pruning a dash", async ({ page }) => {
    await page.route("**/api/runtime/controls", (route) => route.fulfill({ status: 404, json: { error: "not found" } }));
    await page.goto("/runtime");
    await expect(page.getByTestId("fleet-pruning")).toContainText("—");
    await expect(page.getByTestId("prune-halt")).toHaveCount(0);
  });

  test("navigates to runtime instance drilldown", async ({ page }) => {
    await page.route("**/api/runtime", async (route) => {
      await route.fulfill({
        contentType: "application/json",
        body: JSON.stringify({
          total_instances: 1,
          live_instances: 1,
          stale_instances: 0,
          healthy_instances: 1,
          leader_instances: 1,
          instances: [
            {
              instance_id: "11111111-1111-4111-8111-111111111111",
              hostname: "worker-a",
              pid: 101,
              version: "0.4.0-dev",
              started_at: "2026-03-23T00:00:00Z",
              last_seen_at: "2026-03-23T00:00:05Z",
              snapshot_interval_ms: 10000,
              stale: false,
              healthy: true,
              postgres_connected: true,
              poll_loop_alive: true,
              heartbeat_alive: true,
              maintenance_alive: true,
              shutting_down: false,
              leader: true,
              global_max_workers: 16,
              queues: [
                {
                  queue: "email",
                  in_flight: 3,
                  overflow_held: 1,
                  config: {
                    mode: "weighted",
                    max_workers: null,
                    min_workers: 2,
                    weight: 3,
                    global_max_workers: 16,
                    poll_interval_ms: 200,
                    deadline_duration_secs: 300,
                    priority_aging_interval_secs: 60,
                    dlq_enabled: true,
                    rate_limit: { max_rate: 5.5, burst: 10 },
                  },
                },
              ],
            },
          ],
        }),
      });
    });

    await page.route("**/api/queues/runtime", async (route) => {
      await route.fulfill({
        contentType: "application/json",
        body: JSON.stringify([
          {
            queue: "email",
            instance_count: 1,
            live_instances: 1,
            stale_instances: 0,
            healthy_instances: 1,
            total_in_flight: 3,
            overflow_held_total: 1,
            config_mismatch: false,
            config: {
              mode: "weighted",
              max_workers: null,
              min_workers: 2,
              weight: 3,
              global_max_workers: 16,
              poll_interval_ms: 200,
              deadline_duration_secs: 300,
              priority_aging_interval_secs: 60,
              dlq_enabled: true,
              rate_limit: { max_rate: 5.5, burst: 10 },
            },
          },
        ]),
      });
    });

    await page.goto("/runtime");
    const instancesGrid = page.getByRole("grid", { name: "Runtime instances" });
    await instancesGrid.getByRole("link", { name: "worker-a" }).click();

    await expect(page).toHaveURL(/\/runtime\/11111111-1111-4111-8111-111111111111$/);
    await expect(page.getByRole("heading", { name: "worker-a" })).toBeVisible();
    await expect(page.getByText("Instance Summary")).toBeVisible();
    await expect(page.getByText("11111111-1111-4111-8111-111111111111")).toBeVisible();
    await expect(page.getByText("Loop Health")).toBeVisible();
    await expect(page.getByText("Queues On This Instance")).toBeVisible();
    const assignmentsGrid = page.getByRole("grid", {
      name: "Runtime queue assignments",
    });
    await expect(assignmentsGrid).toBeVisible();
    await expect(
      assignmentsGrid.getByText("poll 200ms · deadline 300s · aging 60s · DLQ on")
    ).toBeVisible();
  });
});
