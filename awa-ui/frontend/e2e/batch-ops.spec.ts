import { test, expect } from "@playwright/test";

function operation(overrides = {}) {
  return {
    id: "11111111-1111-4111-8111-111111111111",
    op_kind: "set_priority",
    filter: { queue: "e2e_test" },
    spec: { priority: 1 },
    state: "pending",
    submitted_by: "ui",
    submitted_at: new Date().toISOString(),
    started_at: null,
    finalized_at: null,
    cursor: null,
    total_matched: null,
    processed: 0,
    skipped: 0,
    errored: 0,
    last_error: null,
    runner_instance: null,
    retention_until: null,
    updated_at: new Date().toISOString(),
    ...overrides,
  };
}

async function stubSharedApi(page, operations) {
  await page.route("**/api/runtime", (route) =>
    route.fulfill({ json: { total_instances: 0, live_instances: 0, stale_instances: 0, healthy_instances: 0, leader_instances: 0, instances: [] } })
  );
  await page.route("**/api/capabilities", (route) =>
    route.fulfill({ json: { read_only: false, poll_interval_ms: 2000 } })
  );
  await page.route("**/api/batch-ops*", (route) => {
    if (route.request().method() !== "GET") return route.fallback();
    const url = new URL(route.request().url());
    if (url.pathname !== "/api/batch-ops") return route.fallback();
    return route.fulfill({ json: operations });
  });
  await page.route("**/api/batch-ops/*", (route) => {
    if (route.request().method() !== "GET") return route.fallback();
    const id = new URL(route.request().url()).pathname.split("/").pop();
    const found = operations.find((op) => op.id === id);
    return found ? route.fulfill({ json: found }) : route.fallback();
  });
}

test.describe("Bulk operations form", () => {
  test("previews and submits a set-priority operation", async ({ page }) => {
    const operations = [];

    await stubSharedApi(page, operations);
    await page.route("**/api/batch-ops/preview", (route) =>
      route.fulfill({ json: { total_matched: 2, sample: [] } })
    );
    await page.route("**/api/batch-ops", async (route) => {
      if (route.request().method() === "POST") {
        const body = route.request().postDataJSON();
        expect(body).toMatchObject({
          op_kind: "set_priority",
          filter: { queue: "e2e_test" },
          spec: { priority: 1 },
        });
        const submitted = operation({
          filter: body.filter,
          spec: body.spec,
        });
        operations.push(submitted);
        await route.fulfill({
          json: submitted,
        });
        return;
      }
      await route.fallback();
    });

    await page.goto("/batch-ops");
    await expect(page.getByRole("heading", { name: "Bulk operations" })).toBeVisible();
    await page.getByRole("link", { name: "New operation" }).click();
    await expect(page).toHaveURL(/\/batch-ops\/new$/);
    await page.getByLabel("Queue filter").fill("e2e_test");
    await page.getByRole("textbox", { name: "Priority" }).fill("1");
    await page.getByRole("button", { name: "Preview" }).click();
    await expect(page.getByText("Preview matched 2 job(s)")).toBeVisible();
    await page.getByRole("button", { name: "Submit" }).click();
    const dialog = page.getByRole("alertdialog");
    await expect(dialog).toContainText(
      "Set priority to 1 on 2 available or scheduled jobs with queue e2e_test."
    );
    await dialog.getByRole("button", { name: "Set priority on 2 jobs" }).click();
    await expect(page).toHaveURL(/\/batch-ops\/11111111-1111-4111-8111-111111111111$/);
    await expect(page.getByRole("heading", { name: "Set priority" })).toBeVisible();
  });

  test("submits a move-queue operation with filters", async ({ page }) => {
    const operations = [];

    await stubSharedApi(page, operations);
    await page.route("**/api/batch-ops/preview", async (route) => {
      const body = route.request().postDataJSON();
      expect(body).toMatchObject({
        op_kind: "move_queue",
        filter: {
          queue: "e2e_test",
          kind: "e2e_job",
          ids: [800006],
        },
        spec: {
          queue: "escalations",
          priority: 2,
        },
      });
      await route.fulfill({ json: { total_matched: 1, sample: [] } });
    });
    await page.route("**/api/batch-ops", async (route) => {
      if (route.request().method() === "POST") {
        const body = route.request().postDataJSON();
        expect(body).toMatchObject({
          op_kind: "move_queue",
          filter: {
            queue: "e2e_test",
            kind: "e2e_job",
            ids: [800006],
          },
          spec: {
            queue: "escalations",
            priority: 2,
          },
        });
        const submitted = operation({
          op_kind: "move_queue",
          filter: body.filter,
          spec: body.spec,
        });
        operations.push(submitted);
        await route.fulfill({ json: submitted });
        return;
      }
      await route.fallback();
    });

    await page.goto("/batch-ops/new");
    await page.getByRole("combobox", { name: /^Operation/ }).selectOption("move_queue");
    await page.getByLabel("Queue filter").fill("e2e_test");
    await page.getByLabel("Kind filter").fill("e2e_job");
    await page.getByLabel("IDs filter").fill("800006");
    await page.getByRole("textbox", { name: "Priority" }).fill("2");
    await page.getByLabel("Destination queue").fill("escalations");
    await page.getByRole("button", { name: "Preview" }).click();
    await expect(page.getByText("Preview matched 1 job(s)")).toBeVisible();
    await page.getByRole("button", { name: "Submit" }).click();
    const dialog = page.getByRole("alertdialog");
    await expect(dialog).toContainText(
      "Move 1 available or scheduled jobs with queue e2e_test, kind e2e_job, id 800006 to queue escalations at priority 2."
    );
    await dialog.getByRole("button", { name: "Move 1 job" }).click();
    await expect(page.getByRole("heading", { name: "Move queue" })).toBeVisible();
    await expect(page.getByTestId("batch-op-spec")).toHaveText("To queue escalations, priority 2");
  });

  test("a prefilled link opens the form and the form lives in the URL", async ({ page }) => {
    await stubSharedApi(page, []);
    await page.goto("/batch-ops?queue=e2e_test&kind=e2e_job");
    await expect(page).toHaveURL(/\/batch-ops\/new\?/);
    await expect(page.getByLabel("Queue filter")).toHaveValue("e2e_test");
    await expect(page.getByLabel("Kind filter")).toHaveValue("e2e_job");

    await page.getByRole("combobox", { name: /^Operation/ }).selectOption("retry");
    await page.getByLabel("Tags filter").fill("e2e");
    await expect(page).toHaveURL(/op=retry/);
    await page.reload();
    await expect(page.getByRole("combobox", { name: /^Operation/ })).toHaveValue("retry");
    await expect(page.getByLabel("Tags filter")).toHaveValue("e2e");
    await expect(page.getByLabel("Queue filter")).toHaveValue("e2e_test");
  });

  test("sends tags, state and created bounds in the shared filter", async ({ page }) => {
    await stubSharedApi(page, []);
    await page.route("**/api/batch-ops/preview", async (route) => {
      const body = route.request().postDataJSON();
      expect(body.filter).toEqual({
        queue: "e2e_test",
        tag: ["e2e", "priority"],
        state: "scheduled",
        created_at_gte: "2026-10-01T00:00:00.000Z",
      });
      await route.fulfill({ json: { total_matched: 4, sample: [] } });
    });

    await page.goto("/batch-ops?queue=e2e_test&tags=e2e%2C%20priority&state=scheduled");
    await page.getByLabel("Created from").fill("2026-10-01T00:00:00Z");
    await page.getByRole("button", { name: "Preview" }).click();
    await expect(page.getByTestId("batch-preview-count")).toHaveText(
      "4 eligible job(s) would change."
    );
  });

  test("Submit waits for a preview of the form's current filter", async ({ page }) => {
    await stubSharedApi(page, []);
    await page.route("**/api/batch-ops/preview", (route) =>
      route.fulfill({ json: { total_matched: 3, sample: [] } })
    );

    await page.goto("/batch-ops?queue=e2e_test");
    const submit = page.getByRole("button", { name: "Submit" });
    await expect(submit).toBeDisabled();
    await expect(page.getByTestId("batch-submit-hint")).toHaveText("Preview first");

    await page.getByRole("button", { name: "Preview" }).click();
    await expect(page.getByTestId("batch-preview-count")).toHaveText(
      "3 eligible job(s) would change."
    );
    await expect(submit).toBeEnabled();
    await expect(page.getByTestId("batch-submit-hint")).toHaveCount(0);

    await page.getByLabel("Kind filter").fill("e2e_job");
    await expect(submit).toBeDisabled();
    await expect(page.getByTestId("batch-submit-hint")).toHaveText(
      "Operation or filter changed; preview again"
    );
    await expect(page.getByTestId("batch-preview-count")).toHaveCount(0);

    await page.getByLabel("State filter").selectOption("scheduled");
    await page.getByLabel("Kind filter").fill("");
    await expect(submit).toBeDisabled();

    // Back to the previewed filter, the preview stands for it again.
    await page.getByLabel("State filter").selectOption({ label: "Available or scheduled" });
    await expect(submit).toBeEnabled();
  });

  test("Submit waits for a preview of the form's current operation", async ({ page }) => {
    await stubSharedApi(page, []);
    await page.route("**/api/batch-ops/preview", (route) =>
      route.fulfill({ json: { total_matched: 3, sample: [] } })
    );

    await page.goto("/batch-ops?queue=e2e_test");
    const submit = page.getByRole("button", { name: "Submit" });
    await page.getByRole("combobox", { name: /^Operation/ }).selectOption("retry");
    await page.getByRole("button", { name: "Preview" }).click();
    await expect(submit).toBeEnabled();

    await page.getByRole("combobox", { name: /^Operation/ }).selectOption("purge_dlq");
    await expect(submit).toBeDisabled();
    await expect(page.getByTestId("batch-submit-hint")).toHaveText(
      "Operation or filter changed; preview again"
    );
    await expect(page.getByTestId("batch-preview-count")).toHaveCount(0);

    await page.getByRole("combobox", { name: /^Operation/ }).selectOption("retry");
    await expect(submit).toBeEnabled();
  });

  test("a state alone doesn't narrow the filter", async ({ page }) => {
    const previews: string[] = [];
    page.on("request", (r) => {
      if (r.url().includes("/api/batch-ops/preview")) previews.push(r.url());
    });
    await stubSharedApi(page, []);

    await page.goto("/batch-ops?state=available");
    await expect(page.getByTestId("batch-narrowing")).toHaveText(
      "Add a queue, kind, tag, schedule, ID or created bound."
    );
    await expect(page.getByRole("button", { name: "Preview" })).toBeDisabled();
    await expect(page.getByRole("button", { name: "Submit" })).toBeDisabled();

    await page.getByLabel("Tags filter").fill("e2e");
    await expect(page.getByTestId("batch-narrowing")).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Preview" })).toBeEnabled();
    expect(previews).toEqual([]);
  });

  test("the confirm step shows an at-least count and cancels without submitting", async ({ page }) => {
    const submits: string[] = [];
    page.on("request", (r) => {
      const url = new URL(r.url());
      if (r.method() === "POST" && url.pathname === "/api/batch-ops") submits.push(r.url());
    });
    await stubSharedApi(page, []);
    await page.route("**/api/batch-ops/preview", (route) =>
      route.fulfill({ json: { total_matched: { kind: "at_least", value: 10000 }, sample: [] } })
    );

    await page.goto("/batch-ops?kind=e2e_job&state=scheduled");
    await page.getByRole("button", { name: "Preview" }).click();
    await expect(page.getByTestId("batch-preview-count")).toHaveText(
      "At least 10,000 eligible job(s) would change."
    );
    await page.getByRole("button", { name: "Submit" }).click();
    const dialog = page.getByRole("alertdialog");
    await expect(dialog).toContainText(
      "Set priority to 1 on at least 10,000 scheduled jobs with kind e2e_job."
    );
    await dialog.getByRole("button", { name: "Keep", exact: true }).click();
    await expect(dialog).toHaveCount(0);
    expect(submits).toEqual([]);
  });

  test("cancelling an at-least count asks for the count to be typed", async ({ page }) => {
    await stubSharedApi(page, []);
    await page.route("**/api/batch-ops/preview", (route) =>
      route.fulfill({ json: { total_matched: { kind: "at_least", value: 10000 }, sample: [] } })
    );
    await page.goto("/batch-ops/new?op=cancel&kind=e2e_job");
    await page.getByRole("button", { name: "Preview" }).click();
    await page.getByRole("button", { name: "Submit" }).click();
    const dialog = page.getByRole("alertdialog");
    const confirm = dialog.getByRole("button", { name: "Cancel at least 10,000 jobs" });
    await expect(confirm).toBeDisabled();
    await expect(dialog).not.toContainText("undone");
    await dialog.getByRole("textbox", { name: /Type 10000/ }).fill("10000");
    await expect(confirm).toBeEnabled();
  });

  test("retrying an at-least count asks for the count to be typed", async ({ page }) => {
    await stubSharedApi(page, []);
    await page.route("**/api/batch-ops/preview", (route) =>
      route.fulfill({ json: { total_matched: { kind: "at_least", value: 10000 }, sample: [] } })
    );
    await page.goto("/batch-ops/new?op=retry&kind=e2e_job");
    await page.getByRole("button", { name: "Preview" }).click();
    await page.getByRole("button", { name: "Submit" }).click();
    const dialog = page.getByRole("alertdialog");
    const confirm = dialog.getByRole("button", { name: /^Retry at least 10,000/ });
    await expect(confirm).toBeDisabled();
    await dialog.getByRole("textbox", { name: /Type 10000/ }).fill("10000");
    await expect(confirm).toBeEnabled();
  });

  test("a created date that doesn't parse blocks preview and submit", async ({ page }) => {
    await stubSharedApi(page, []);
    await page.goto("/batch-ops?queue=e2e_test");
    await page.getByLabel("Created before").fill("2026-10-32");
    await expect(page.getByRole("alert")).toHaveText("Created before is not a date");
    await expect(page.getByRole("button", { name: "Preview" })).toBeDisabled();
    await expect(page.getByRole("button", { name: "Submit" })).toBeDisabled();
  });

  test("an id beyond the exact range blocks preview and submit", async ({ page }) => {
    await stubSharedApi(page, []);
    await page.goto("/batch-ops?queue=e2e_test");
    await page.getByLabel("IDs filter").fill("9007199254740993");
    await expect(page.getByRole("alert")).toHaveText("IDs must be whole job ids");
    await expect(page.getByRole("button", { name: "Preview" })).toBeDisabled();
    await expect(page.getByRole("button", { name: "Submit" })).toBeDisabled();
  });

});

test.describe("Bulk operations history", () => {
  test("requests cancellation for an active operation", async ({ page }) => {
    const operations = [
      operation({
        state: "running",
        total_matched: 10,
        processed: 3,
      }),
    ];

    await stubSharedApi(page, operations);
    await page.route("**/api/batch-ops/11111111-1111-4111-8111-111111111111", async (route) => {
      expect(route.request().method()).toBe("PATCH");
      expect(route.request().postDataJSON()).toMatchObject({ state: "cancelling" });
      operations[0] = {
        ...operations[0],
        state: "cancelling",
        updated_at: new Date().toISOString(),
      };
      await route.fulfill({ json: operations[0] });
    });

    await page.goto("/batch-ops");
    await expect(page.getByRole("gridcell", { name: "Running" })).toBeVisible();
    await page.getByRole("button", { name: "Cancel operation 11111111" }).click();
    const dialog = page.getByRole("alertdialog");
    await expect(dialog).toContainText("The 3 of 10 job(s) it has already changed stay changed.");
    await dialog.getByRole("button", { name: "Cancel operation 11111111" }).click();
    await expect(page.getByText("Cancellation of operation 11111111 requested")).toBeVisible();
    await expect(page.getByRole("gridcell", { name: "Cancelling" })).toBeVisible();
  });

  test("a row opens the operation's page", async ({ page }) => {
    await stubSharedApi(page, [operation({ state: "completed", total_matched: 2, processed: 2 })]);
    await page.goto("/batch-ops");
    await page.getByRole("link", { name: "11111111" }).click();
    await expect(page).toHaveURL(/\/batch-ops\/11111111-1111-4111-8111-111111111111$/);
    await expect(page.getByTestId("batch-op-outcome")).toHaveText("2 changed, 0 skipped");
  });

  test("pages to older operations by submitted time and id, and back", async ({ page }) => {
    const base = Date.parse("2026-03-01T12:00:00Z");
    const newest = Array.from({ length: 50 }, (_, n) =>
      operation({
        id: `aaaaaaaa-0000-4000-8000-${String(n).padStart(12, "0")}`,
        state: "completed",
        submitted_at: new Date(base - n * 60_000).toISOString(),
      })
    );
    const older = [
      operation({ id: "bbbbbbbb-0000-4000-8000-000000000001", state: "completed", submitted_at: new Date(base - 3_600_000).toISOString() }),
    ];
    const cursors: Array<string | null> = [];
    await stubSharedApi(page, newest);
    await page.route("**/api/batch-ops*", (route) => {
      const url = new URL(route.request().url());
      if (route.request().method() !== "GET" || url.pathname !== "/api/batch-ops") return route.fallback();
      const at = url.searchParams.get("before_submitted_at");
      const id = url.searchParams.get("before_id");
      cursors.push(at && id ? `${at}|${id}` : null);
      return route.fulfill({ json: at && id ? older : newest });
    });

    await page.goto("/batch-ops");
    const paging = page.getByTestId("batch-ops-paging");
    await expect(paging).toContainText("Showing the 50 most recent operations.");
    await expect(paging.getByRole("button", { name: "Newest operations" })).toHaveCount(0);
    await paging.getByRole("button", { name: "Older operations" }).click();

    const last = newest[49]!;
    await expect(page).toHaveURL((url) =>
      url.searchParams.get("before_id") === last.id && url.searchParams.get("before_submitted_at") === last.submitted_at
    );
    await expect(page.getByRole("link", { name: "bbbbbbbb" }).last()).toBeVisible();
    await expect(page.getByRole("link", { name: "aaaaaaaa" })).toHaveCount(0);
    expect(cursors).toContain(`${last.submitted_at}|${last.id}`);
    // A short page is the last one.
    await expect(paging.getByRole("button", { name: "Older operations" })).toHaveCount(0);

    await paging.getByRole("button", { name: "Newest operations" }).click();
    await expect(page).toHaveURL(/\/batch-ops$/);
    await expect(paging).toContainText("Showing the 50 most recent operations.");
  });

  test("an older page with no operations says so", async ({ page }) => {
    await stubSharedApi(page, []);
    await page.goto("/batch-ops?before_submitted_at=2026-01-01T00%3A00%3A00Z&before_id=cccccccc-0000-4000-8000-000000000000");
    await expect(page.getByText("No older operations.")).toBeVisible();
    await page.getByRole("button", { name: "Newest operations" }).click();
    await expect(page.getByText("No batch operations yet.")).toBeVisible();
  });
});
