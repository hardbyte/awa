import { test, expect, type Page, type Response } from "@playwright/test";

function isQueuesListResponse(response: Response): boolean {
  const url = new URL(response.url());
  return response.ok() && response.request().method() === "GET" && url.pathname === "/api/queues";
}

async function loadQueuesPage(page: Page) {
  await Promise.all([
    page.waitForResponse(isQueuesListResponse),
    page.goto("/queues"),
  ]);
}

test.describe("Queues page", () => {
  test("navigate to /queues, heading visible", async ({ page }) => {
    await page.goto("/queues");
    await expect(page.getByRole("heading", { name: "Queues" })).toBeVisible();
  });

  test("queue table renders with seeded data", async ({ page }) => {
    await loadQueuesPage(page);

    // Desktop table (visible at default viewport)
    const queueTable = page.getByRole("grid", { name: "Queues" });
    await expect(queueTable).toBeVisible();

    // Ready work is split from work that isn't due yet; mode and rate limit
    // fold into Capacity.
    for (const header of [
      "Queue",
      "Ready",
      "Oldest ready",
      "Running",
      "Retrying",
      "Failed",
      "Dead letters",
      "Deferred",
      "Completed/hr",
      "Capacity",
      "Actions",
    ]) {
      await expect(
        queueTable.getByRole("columnheader", { name: header, exact: true })
      ).toBeVisible();
    }

    // A descriptor-backed queue shows its display name, with the key as its tooltip.
    await expect(queueTable.getByRole("link", { name: "E2E Queue" })).toHaveAttribute("title", "e2e_test");
    await expect(
      queueTable.getByRole("link", { name: "legacy_queue", exact: true })
    ).toBeVisible();
  });

  test("queue table shows descriptor description", async ({ page }) => {
    await loadQueuesPage(page);

    const queueTable = page.getByRole("grid", { name: "Queues" });
    await expect(
      queueTable.getByText("End-to-end queue used for UI coverage")
    ).toBeVisible();
  });

  test("queue table surfaces consolidated capacity and actions columns", async ({ page }) => {
    await loadQueuesPage(page);

    const queueTable = page.getByRole("grid", { name: "Queues" });
    await expect(queueTable).toBeVisible();

    // Mode / rate limit / waiting folded into the Capacity and Queue cells.
    for (const header of ["Capacity", "Actions"]) {
      await expect(
        queueTable.getByRole("columnheader", { name: header, exact: true })
      ).toBeVisible();
    }
  });

  test("queue table shows badges only for exceptions", async ({ page }) => {
    await page.route("**/api/queues", async (route) => {
      await route.fulfill({
        contentType: "application/json",
        body: JSON.stringify([
          {
            queue: "dlq_off_queue",
            display_name: "DLQ Off Queue",
            description: null,
            owner: null,
            docs_url: null,
            tags: [],
            extra: {},
            descriptor_last_seen_at: "2026-03-01T00:00:00Z",
            descriptor_stale: false,
            descriptor_mismatch: false,
            total_queued: 1,
            scheduled: 0,
            available: 1,
            retryable: 0,
            running: 0,
            failed: 1,
            waiting_external: 0,
            completed_last_hour: 0,
            lag_seconds: 1,
            paused: false,
          },
        ]),
      });
    });
    await page.route("**/api/queues/runtime", async (route) => {
      await route.fulfill({
        contentType: "application/json",
        body: JSON.stringify([
          {
            queue: "dlq_off_queue",
            instance_count: 1,
            live_instances: 1,
            stale_instances: 0,
            healthy_instances: 1,
            total_in_flight: 0,
            overflow_held_total: 0,
            config_mismatch: false,
            config: {
              mode: "weighted",
              max_workers: null,
              min_workers: 1,
              weight: 1,
              global_max_workers: 16,
              poll_interval_ms: 200,
              deadline_duration_secs: 300,
              priority_aging_interval_secs: 60,
              dlq_enabled: false,
              rate_limit: null,
            },
          },
        ]),
      });
    });

    await page.goto("/queues");

    const queueTable = page.getByRole("grid", { name: "Queues" });
    await expect(queueTable.getByRole("rowheader", { name: /DLQ Off Queue/ })).toBeVisible();
    await expect(queueTable.getByText("DLQ off", { exact: true })).toHaveCount(0);
    await expect(queueTable.getByText("Active", { exact: true })).toHaveCount(0);
    await expect(queueTable.getByText("Paused", { exact: true })).toHaveCount(0);
  });

  test("click queue navigates to queue detail", async ({ page }) => {
    await loadQueuesPage(page);

    const queueTable = page.getByRole("grid", { name: "Queues" });
    const queueLink = queueTable.getByRole("link", { name: "E2E Queue" });
    await expect(queueLink).toBeVisible();

    await queueLink.click();

    await page.waitForURL(/\/queues\/e2e_test/);
    await expect(page.getByRole("heading", { name: "E2E Queue" })).toBeVisible();
  });

  test("queue detail renders descriptor metadata", async ({ page }) => {
    await Promise.all([
      page.waitForResponse((r) => /\/api\/queues\/e2e_test$/.test(r.url()) && r.ok()),
      page.goto("/queues/e2e_test"),
    ]);

    await expect(page.getByRole("heading", { name: "E2E Queue" })).toBeVisible();
    await expect(page.getByText("e2e_test").first()).toBeVisible();
    await expect(page.getByText("End-to-end queue used for UI coverage")).toBeVisible();
    await page.getByRole("tab", { name: "Config" }).click();
    await expect(page).toHaveURL(/\/queues\/e2e_test\/config$/);
    await expect(page.getByText("qa-platform")).toBeVisible();
    await expect(page.getByText("critical")).toBeVisible();
  });

  test("the Dead letters tab shows rows whenever depth > 0", async ({ page }) => {
    await page.route("**/api/queues/payments", async (route) => {
      await route.fulfill({
        contentType: "application/json",
        body: JSON.stringify({
          queue: "payments",
          display_name: "Payments",
          description: "Customer payment processing",
          owner: "platform",
          docs_url: null,
          tags: ["critical"],
          extra: {},
          descriptor_last_seen_at: "2026-03-01T00:00:00Z",
          descriptor_stale: false,
          descriptor_mismatch: false,
          total_queued: 1,
          scheduled: 0,
          available: 1,
          retryable: 0,
          running: 0,
          failed: 1,
          waiting_external: 0,
          completed_last_hour: 0,
          lag_seconds: 1,
          paused: false,
        }),
      });
    });
    await page.route("**/api/queues/runtime", async (route) => {
      await route.fulfill({
        contentType: "application/json",
        body: JSON.stringify([
          {
            queue: "payments",
            instance_count: 1,
            live_instances: 1,
            stale_instances: 0,
            healthy_instances: 1,
            total_in_flight: 0,
            overflow_held_total: 0,
            config_mismatch: false,
            config: {
              mode: "weighted",
              max_workers: null,
              min_workers: 1,
              weight: 1,
              global_max_workers: 16,
              poll_interval_ms: 200,
              deadline_duration_secs: 300,
              priority_aging_interval_secs: 60,
              dlq_enabled: false,
              rate_limit: null,
            },
          },
        ]),
      });
    });
    await page.route("**/api/dlq/depth", async (route) => {
      await route.fulfill({
        contentType: "application/json",
        body: JSON.stringify({ total: 2, by_queue: [{ queue: "payments", count: 2 }] }),
      });
    });
    let listUrl = "";
    await page.route("**/api/dlq?*", async (route) => {
      listUrl = route.request().url();
      await route.fulfill({ contentType: "application/json", body: JSON.stringify([]) });
    });

    // Rows can reach the DLQ by `dlq move` even with the queue's DLQ off.
    await page.goto("/queues/payments");
    const dlqLink = page.getByTestId("queue-dlq-rows").getByRole("link");
    await expect(dlqLink).toHaveText("2 dead-lettered job(s)");
    await dlqLink.click();
    await expect(page).toHaveURL(/\/queues\/payments\/dlq$/);
    await expect(page.getByTestId("locked-filter")).toHaveText("queue:payments");
    await expect.poll(() => new URL(listUrl || "http://x/").searchParams.get("queue")).toBe("payments");
  });

  test("legacy queue still renders without descriptors", async ({ page }) => {
    await Promise.all([
      page.waitForResponse((r) => /\/api\/queues\/legacy_queue$/.test(r.url()) && r.ok()),
      page.goto("/queues/legacy_queue"),
    ]);

    await expect(page.getByRole("heading", { name: "legacy_queue" })).toBeVisible();
    await page.getByRole("tab", { name: "Config" }).click();
    await expect(page.getByText("Descriptor health")).toBeVisible();
    await expect(page.getByText("Not declared by a live worker")).toBeVisible();
  });

  test("route-mocked descriptor stale and drift badges render", async ({ page }) => {
    await page.route("**/api/queues", async (route) => {
      await route.fulfill({
        contentType: "application/json",
        body: JSON.stringify([
          {
            queue: "mock_queue",
            display_name: "Mock Queue",
            description: "Descriptor health coverage",
            owner: null,
            docs_url: null,
            tags: [],
            extra: {},
            descriptor_last_seen_at: "2026-03-01T00:00:00Z",
            descriptor_stale: true,
            descriptor_mismatch: true,
            total_queued: 1,
            scheduled: 0,
            available: 1,
            retryable: 0,
            running: 0,
            failed: 0,
            waiting_external: 0,
            completed_last_hour: 0,
            lag_seconds: 1,
            paused: false,
          },
        ]),
      });
    });
    await page.route("**/api/queues/runtime", async (route) => {
      await route.fulfill({
        contentType: "application/json",
        body: JSON.stringify([]),
      });
    });

    await page.goto("/queues");
    const queueTable = page.getByRole("grid", { name: "Queues" });
    await expect(queueTable.getByText("Descriptor stale", { exact: true })).toBeVisible();
    await expect(queueTable.getByText("Descriptor drift", { exact: true })).toBeVisible();
    await expect(queueTable.getByText("Descriptor drift across live runtimes")).toBeVisible();
  });

  async function openActionsMenu(page: Page, queueName: string) {
    const queueTable = page.getByRole("grid", { name: "Queues" });
    const row = queueTable.getByRole("row").filter({
      has: page.getByRole("button", { name: `Actions for ${queueName}`, exact: true }),
    });
    await expect(row).toBeVisible();
    await row
      .getByRole("button", { name: new RegExp(`Actions for ${queueName}`) })
      .click();
  }

  test("Pause/Resume and Drain appear in the Actions menu", async ({ page }) => {
    await loadQueuesPage(page);
    await openActionsMenu(page, "e2e_test");

    // Menu renders either "Pause queue" or "Resume queue" depending on state,
    // plus Drain. We just need one of pause/resume visible.
    const pauseItem = page.getByRole("menuitem", { name: "Pause queue" });
    const resumeItem = page.getByRole("menuitem", { name: "Resume queue" });
    const pauseVisible = await pauseItem.isVisible().catch(() => false);
    const resumeVisible = await resumeItem.isVisible().catch(() => false);
    expect(pauseVisible || resumeVisible).toBeTruthy();

    await expect(page.getByRole("menuitem", { name: /^Drain queue/ })).toBeVisible();
  });

  test("Pause executes mutation from the Actions menu", async ({ page }) => {
    await loadQueuesPage(page);

    // Ensure the queue is active so "Pause" is the available verb.
    await openActionsMenu(page, "e2e_test");
    const resumeItem = page.getByRole("menuitem", { name: "Resume queue" });
    const isCurrentlyPaused = await resumeItem.isVisible().catch(() => false);
    if (isCurrentlyPaused) {
      await Promise.all([
        page.waitForResponse(
          (r) => r.url().includes("/resume") && r.request().method() === "POST"
        ),
        resumeItem.click(),
      ]);
      await page.waitForResponse(isQueuesListResponse);
      await openActionsMenu(page, "e2e_test");
    } else {
      await page.keyboard.press("Escape");
      await openActionsMenu(page, "e2e_test");
    }

    const pauseItem = page.getByRole("menuitem", { name: "Pause queue" });
    await expect(pauseItem).toBeVisible();
    const [pauseResponse] = await Promise.all([
      page.waitForResponse(
        (r) => r.url().includes("/pause") && r.request().method() === "POST"
      ),
      pauseItem.click(),
    ]);
    expect(pauseResponse.ok()).toBeTruthy();

    // Its toast offers Undo, which resumes the queue.
    const toast = page.locator("[data-sonner-toast]").filter({ hasText: 'Queue "e2e_test" paused' });
    await expect(toast).toBeVisible();
    const [undoResponse] = await Promise.all([
      page.waitForResponse((r) => r.url().endsWith("/api/queues/e2e_test/resume") && r.request().method() === "POST"),
      toast.getByRole("button", { name: "Undo" }).click(),
    ]);
    expect(undoResponse.ok()).toBeTruthy();
  });

  test("Resume executes mutation from the Actions menu", async ({ page }) => {
    await loadQueuesPage(page);

    await openActionsMenu(page, "e2e_test");
    const pauseItem = page.getByRole("menuitem", { name: "Pause queue" });
    const isCurrentlyActive = await pauseItem.isVisible().catch(() => false);
    if (isCurrentlyActive) {
      await Promise.all([
        page.waitForResponse(
          (r) => r.url().includes("/pause") && r.request().method() === "POST"
        ),
        pauseItem.click(),
      ]);
      await page.waitForResponse(isQueuesListResponse);
      await openActionsMenu(page, "e2e_test");
    } else {
      await page.keyboard.press("Escape");
      await openActionsMenu(page, "e2e_test");
    }

    const resumeItem = page.getByRole("menuitem", { name: "Resume queue" });
    await expect(resumeItem).toBeVisible();
    const [resumeResponse] = await Promise.all([
      page.waitForResponse(
        (r) => r.url().includes("/resume") && r.request().method() === "POST"
      ),
      resumeItem.click(),
    ]);
    expect(resumeResponse.ok()).toBeTruthy();
    await page.waitForResponse(isQueuesListResponse);
  });

  test("Drain shows confirmation dialog from the Actions menu", async ({ page }) => {
    await loadQueuesPage(page);
    await openActionsMenu(page, "e2e_test");

    await page.getByRole("menuitem", { name: /^Drain queue/ }).click();

    const dialog = page.getByRole("alertdialog");
    await expect(dialog).toBeVisible();
    await expect(dialog.getByRole("heading", { name: 'Drain queue "e2e_test"?' })).toBeVisible();
    await expect(dialog.getByText(/Running jobs are not affected/)).toBeVisible();

    await dialog.getByRole("button", { name: "Keep", exact: true }).click();
    await expect(dialog).not.toBeVisible();
  });

  test("on a read-only server the Actions menu is disabled and says why", async ({ page }) => {
    await page.route("**/api/capabilities", async (route) => {
      const response = await route.fetch();
      await route.fulfill({ response, json: { ...(await response.json()), read_only: true } });
    });
    await loadQueuesPage(page);
    const trigger = page.getByRole("grid", { name: "Queues" }).getByRole("button", { name: "Actions for e2e_test" });
    await expect(trigger).toBeDisabled();
    await expect(trigger).toHaveAccessibleDescription("Read-only server — admin actions are off");
  });

  function mockQueue(overrides: Record<string, unknown> = {}) {
    return {
      queue: "mock_queue", display_name: null, description: null, owner: null, docs_url: null, tags: [], extra: {},
      descriptor_last_seen_at: null, descriptor_stale: false, descriptor_mismatch: false,
      total_queued: 0, scheduled: 0, available: 0, retryable: 0, running: 0, failed: 0,
      waiting_external: 0, completed_last_hour: 0, lag_seconds: null, paused: false,
      ...overrides,
    };
  }

  test("a paused queue's badge says when and by whom, and just Paused for an older server", async ({ page }) => {
    await page.route("**/api/queues", (route) =>
      route.fulfill({
        json: [
          mockQueue({ queue: "told", paused: true, paused_at: new Date(Date.now() - 25 * 60_000).toISOString(), paused_by: "ops" }),
          // A server before 0.7 sends neither field.
          mockQueue({ queue: "older", paused: true }),
        ],
      })
    );
    await page.route("**/api/queues/runtime", (route) => route.fulfill({ json: [] }));
    await page.goto("/queues");
    const table = page.getByRole("grid", { name: "Queues" });
    await expect(table.getByRole("row", { name: /told/ }).getByText("Paused 25m ago by ops", { exact: true })).toBeVisible();
    await expect(table.getByRole("row", { name: /older/ }).getByText("Paused", { exact: true })).toBeVisible();
  });

  test("failed counts are a dash with the error while the dead-letter count can't load", async ({ page }) => {
    await page.route("**/api/queues", (route) => route.fulfill({ json: [mockQueue({ failed: 5 })] }));
    await page.route("**/api/queues/runtime", (route) => route.fulfill({ json: [] }));
    await page.route("**/api/dlq/depth", (route) => route.fulfill({ status: 500, json: { error: "depth unavailable" } }));
    await page.goto("/queues");
    await expect(page.getByTestId("queues-dlq-error")).toContainText("Failed to load dead letters: depth unavailable");
    const row = page.getByRole("grid", { name: "Queues" }).getByRole("row", { name: /mock_queue/ });
    const unknown = row.getByTestId("queue-failed-unknown");
    await expect(unknown).toHaveText("—");
    await expect(unknown).toHaveAttribute("title", /depth unavailable/);
    await expect(row.getByRole("gridcell", { name: "5", exact: true })).toHaveCount(0);
  });

  test("hundreds of queues can be filtered, sorted and shown a step at a time", async ({ page }) => {
    const queues = Array.from({ length: 250 }, (_, i) =>
      mockQueue({
        queue: `team${i % 5}.queue${i}`,
        available: i,
        lag_seconds: i === 0 ? null : i < 200 ? 1 : i,
        paused: i === 249,
      })
    );
    await page.route("**/api/queues", (route) => route.fulfill({ json: queues }));
    await page.route("**/api/queues/runtime", (route) => route.fulfill({ json: [] }));
    await page.route("**/api/dlq/depth", (route) => route.fulfill({ json: { total: 0, by_queue: [] } }));
    await page.goto("/queues");
    const table = page.getByRole("grid", { name: "Queues" });
    const names = table.getByRole("rowheader");
    await expect(names).toHaveCount(100);
    await page.getByRole("button", { name: "Show 100 more" }).click();
    await expect(names).toHaveCount(200);

    // The first press of a number's header puts the biggest first.
    await table.getByRole("columnheader", { name: "Ready", exact: true }).click();
    await expect(page).toHaveURL(/sort=-ready/);
    await expect(names.first()).toContainText("team4.queue249");
    await expect(names).toHaveCount(100);

    const views = page.getByRole("group", { name: "Queues shown" });
    await views.getByRole("button", { name: "Needs attention 50" }).click();
    await expect(names).toHaveCount(50);
    await page.getByRole("searchbox", { name: "Filter queues" }).fill("team3");
    await expect(names).toHaveCount(10);

    // The URL carries all three, so the view survives a reload.
    await page.reload();
    await expect(names).toHaveCount(10);
    await expect(names.first()).toContainText("team3.queue248");
    await views.getByRole("button", { name: /^Paused/ }).click();
    await expect(table.getByText("No queue matches this filter.")).toBeVisible();
  });
});
