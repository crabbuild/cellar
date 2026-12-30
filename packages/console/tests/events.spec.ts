// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import type { Page } from "@playwright/test"
import { expect, test } from "./fixtures"

const resource = {
  tenant: "team",
  application: "orders",
  id: "a".repeat(32),
  name: "order-events",
  family: "order.changed",
}
const revision = {
  source: "Order:one",
  incarnation: "b".repeat(32),
  lane: "c".repeat(64),
  dispatch_generation: "7",
  next_sequence: "9007199254740993",
  settled_through: "1",
}
const identity = {
  resource: resource.id,
  name: "projection",
  id: "d".repeat(32),
  generation: "e".repeat(32),
}
const subscription = {
  identity,
  state: "active",
  required: true,
  checkpoint: "1",
  earliest: "1",
  end: "9007199254740994",
  retry_at_ms: "0",
  lease: null,
  observation: {
    observed_ms: String(Date.now()),
    lag_records: "9007199254740992",
    retained_lag_records: "9007199254740992",
    oldest_retained_age_ms: "120000",
    history_expired: false,
    lease_active: false,
  },
}
const lane = {
  revision,
  resource,
  status: "blocked",
  pending_rows: "9007199254740993",
  pending_bytes: "18014398509481986",
  retry_at_ms: "0",
  attempts: "2",
  last_error: "Grant revoked",
  seal_state: null,
  blocked_reason: "Forbidden",
  oldest_pending_age_ms: "120000",
}
const app = (named = false) => ({
  name: "orders",
  revision: "r1",
  version: "v1",
  primary: true,
  crons: [],
  classes: ["Order"],
  bindings: [
    {
      name: "EVENTS",
      kind: "event_stream",
      identity: named ? "" : resource.id,
      scope: named ? null : "__EventStream:one",
      schedules: [],
      event: {
        resource: { ...resource, id: named ? null : resource.id },
        read: true,
        administer: true,
        publish: true,
        subscriptions: ["projection"],
      },
    },
  ],
})
const pageOf = (items: unknown[]) => ({
  items,
  next_cursor: null,
  coverage: "complete",
  warnings: [],
  observed_at: Date.now(),
})
const cell = {
  scope: "Order:one",
  class: "Order",
  kind: "application",
  owner: "node-one",
  epoch: 1,
  observed_at: Date.now(),
  error: null,
}
const observation = {
  observed_ms: String(Date.now()),
  retention_frontier: "0",
  protected_records: "1",
  protected_bytes: "128",
  retention_blocked_bytes: "0",
  active_leases: "0",
  expired_subscriptions: "0",
  oldest_retained_age_ms: "120000",
  sqlite_allocated_bytes: "4096",
  sqlite_used_bytes: "2048",
}
const node = {
  id: "node-one",
  generation: "gen-1",
  address: "127.0.0.1:9876",
  protocol: 1,
  lease_current: true,
  lease_expires_at: Date.now() + 60000,
  load: {
    sampled_ms: Date.now(),
    resident_cells: 1,
    owned_cells: 1,
    rss_bytes: 2048,
  },
}

type Action = { kind: string; [key: string]: unknown }
async function setup(
  page: Page,
  options: {
    named?: boolean
    grants?: string[]
    unknown?: boolean
    lost?: boolean
    sealOnly?: boolean
    staleCursor?: boolean
  } = {}
) {
  const requests: {
    path: string
    body: { operation_id: string; resource_id?: string; action: Action }
  }[] = []
  await page.route("**/api/v1/**", async (route) => {
    const url = new URL(route.request().url())
    const path = decodeURIComponent(url.pathname)
    // This fixture serves ordinary Fleet. A generic empty page here would
    // advertise a Raft backend and route the overview to the wrong inventory.
    if (path.endsWith("/raft/status"))
      return route.fulfill({ status: 501, json: { error: "Raft unavailable" } })
    let result: unknown
    if (path.endsWith("/session"))
      result = {
        user: "builder",
        fleets: [{ id: "main", name: "Events preview", environment: "Test" }],
        grants: {
          main: options.grants ?? [
            "metadata_read",
            "data_read",
            "data_write",
            "operate",
          ],
        },
      }
    else if (path.endsWith("/applications"))
      result = pageOf([app(options.named)])
    else if (path.endsWith("/applications/orders")) result = app(options.named)
    else if (path.endsWith("/resources"))
      result = { records: [{ resource, state: "active" }], cursor: null }
    else if (path.endsWith("/event-metrics"))
      result = {
        observed_at: Date.now(),
        generation: "gen-1",
        metrics: {
          active_waiters: "1",
          inflight_dispatches: "2",
          counters: [
            {
              name: "cellule_event_appended_records_total",
              value: "18446744073709551615",
            },
          ],
          histograms: [
            {
              name: "cellule_event_ack_duration_seconds",
              count: "5",
              sum_ms: "42",
              buckets: [
                { upper_ms: 10, count: "4" },
                { upper_ms: null, count: "5" },
              ],
            },
          ],
        },
      }
    else if (path.endsWith("/nodes/node-one")) result = node
    else if (path.endsWith("/cells")) result = pageOf([cell])
    else if (path.endsWith("/cells/Order:one")) result = cell
    else if (path.endsWith("/cells/__EventStream:one"))
      result = {
        ...cell,
        scope: "__EventStream:one",
        class: "__EventStream",
        kind: "event_stream",
      }
    else if (path.endsWith("/event-state"))
      result = {
        format: 1,
        scope: cell.scope,
        sampled_ms: String(Date.now()),
        gauges: Object.fromEntries(
          [
            "sources",
            "outbox_rows",
            "outbox_bytes",
            "outbox_oldest_age_ms",
            "streams",
            "retired_streams",
            "stream_rows",
            "stream_bytes",
            "protected_records",
            "protected_bytes",
            "retention_blocked_bytes",
            "active_leases",
            "subscriptions",
            "expired_subscriptions",
            "subscription_lag_records",
            "subscription_retained_lag_records",
            "subscription_oldest_age_ms",
          ].map((key) => [key, "0"])
        ),
      }
    else if (path.endsWith("/action") || path.endsWith("/outbox")) {
      const body = route.request().postDataJSON()
      requests.push({ path, body })
      const action = body.action
      if (options.staleCursor && action.kind === "inspect" && action.cursor) {
        await route.fulfill({
          status: 400,
          json: { error: "Cursor belongs to an old source incarnation" },
        })
        return
      }
      if (action.kind === "inspect")
        result = {
          result: {
            incarnation: revision.incarnation,
            pending_rows: options.sealOnly ? "0" : lane.pending_rows,
            pending_bytes: options.sealOnly ? "0" : lane.pending_bytes,
            lanes: [
              options.sealOnly
                ? {
                    ...lane,
                    pending_rows: "0",
                    pending_bytes: "0",
                    oldest_pending_age_ms: null,
                    status: "sealed",
                    seal_state: "blocked",
                  }
                : lane,
            ],
            next: action.cursor ? null : "lane-page-2",
            observation: {
              ...observation,
              oldest_pending_age_ms: options.sealOnly ? null : "120000",
              blocked_lanes: [{ reason: "Forbidden", lanes: "1" }],
            },
          },
        }
      else if (action.kind === "describe")
        result = {
          result: {
            resource,
            revision: "1",
            earliest: "1",
            end: "2",
            rows: "1",
            bytes: "128",
            observation,
          },
        }
      else if (action.kind === "subscriptions")
        result = {
          result: {
            resource: resource.id,
            records: [subscription],
            cursor: null,
          },
        }
      else if (action.kind === "sources")
        result = {
          result: {
            resource: resource.id,
            records: [{ ...revision, accepted_through: "1", sealed: false }],
            cursor: null,
          },
        }
      else if (action.kind === "read")
        result = {
          result: {
            resource: resource.id,
            records: [
              {
                offset: "1",
                ...(action.payload
                  ? {
                      payload_json: '{"amount":42,"large_id":9007199254740993}',
                    }
                  : {}),
                event: {
                  family: resource.family,
                  source: cell.scope,
                  id: "event-1",
                  key: "order-1",
                },
              },
            ],
            earliest: "1",
            end: "2",
            next: "2",
            cursor: "v1.cursor",
          },
        }
      else if (action.kind === "audit")
        result = {
          result: {
            records: [
              {
                sequence: "1",
                receipt: { action: "pause", reason: "maintenance" },
              },
            ],
            next: "1",
            has_more: false,
          },
        }
      else if (action.kind === "retry" || action.kind === "change") {
        if (options.lost) {
          await route.abort("connectionreset")
          return
        }
        result = {
          result: options.unknown
            ? undefined
            : { operation: body.operation_id, action },
          failure: options.unknown ? "Reply lost after dispatch" : undefined,
          operation: {
            id: body.operation_id,
            status: options.unknown ? "outcome_unknown" : "succeeded",
          },
        }
      } else if (action.kind === "status")
        result = {
          result: {
            operation: action.operation,
            state: "confirmed",
            operator: "dashboard-builder",
          },
        }
      else result = { result: {} }
    } else result = pageOf([])
    await route.fulfill({ json: result })
  })
  await page.goto("/")
  await page.getByLabel("Dashboard access token").fill("fixture-token")
  await page.getByRole("button", { name: "Connect to fleet console" }).click()
  return requests
}

async function open(page: Page, path: string) {
  await page.goto(path)
  await page.getByLabel("Dashboard access token").fill("fixture-token")
  await page.getByRole("button", { name: "Connect to fleet console" }).click()
}

test("event navigation resolves named bindings and opens subscriptions", async ({
  page,
}) => {
  await setup(page, { named: true })
  await page.getByRole("link", { name: "Subscriptions", exact: true }).click()
  await page.getByLabel("Filter resources on this page").fill("order-events")
  await page.getByRole("link", { name: "Open workspace" }).click()
  await expect(
    page.getByText("Resolve order-events", { exact: true })
  ).toBeVisible()
  await page
    .getByRole("button", { name: "Inspect stream", exact: true })
    .click()
  await expect(
    page.getByRole("tab", { name: "Subscriptions" })
  ).toHaveAttribute("data-state", "active")
  await expect(
    page.getByRole("button", { name: "projection", exact: true })
  ).toBeVisible()
  await expect(
    page.getByText("9,007,199,254,740,992 / 9,007,199,254,740,992")
  ).toBeVisible()
})

test("outbox retry pins the inspected revision and can reconcile an unknown result", async ({
  page,
}) => {
  const calls = await setup(page, { unknown: true })
  await open(page, "/fleets/main/cells/Order%3Aone?tab=outbox")
  await expect(
    page.getByText("9,007,199,254,740,993", { exact: true }).first()
  ).toBeVisible()
  await expect(page.getByRole("button", { name: "Retry lane" })).toBeVisible()
  await page.screenshot({
    path: "../../.cellule/event-console-outbox.png",
    fullPage: true,
  })
  await page.getByRole("button", { name: "Retry lane" }).click()
  await expect(
    page.getByRole("button", { name: "Apply change" })
  ).toBeDisabled()
  await page
    .getByLabel("Reason", { exact: true })
    .fill("Restore destination permissions")
  await page.getByRole("button", { name: "Apply change" }).click()
  await expect(page.getByText("Outcome needs verification")).toBeVisible()
  const writes = calls.filter((call) => call.body.action.kind === "retry")
  expect(writes).toHaveLength(1)
  expect(writes[0].body.action.expected).toEqual(revision)
  expect(writes[0].body.operation_id).toMatch(/^[a-f0-9]{32}$/)
  await page.getByRole("button", { name: "Check receipt" }).click()
  await expect(
    page.getByText("The owning cell confirmed the durable receipt.")
  ).toBeVisible()
  expect(
    calls.filter((call) => call.body.action.kind === "retry")
  ).toHaveLength(1)
})

test("lost browser response retains the operation ID and never resends", async ({
  page,
}) => {
  const calls = await setup(page, { lost: true })
  await open(page, "/fleets/main/cells/Order%3Aone?tab=outbox")
  await page.getByRole("button", { name: "Retry lane" }).click()
  await page.getByLabel("Reason", { exact: true }).fill("Check a blocked lane")
  await page.getByRole("button", { name: "Apply change" }).click()
  await expect(page.getByText("Outcome needs verification")).toBeVisible()
  await page.getByRole("button", { name: "Check receipt" }).click()
  await expect(
    page.getByText("The owning cell confirmed the durable receipt.")
  ).toBeVisible()
  const write = calls.find((call) => call.body.action.kind === "retry")!
  expect(
    calls.find((call) => call.body.action.kind === "status")!.body.action
      .operation
  ).toBe(write.body.operation_id)
  expect(
    calls.filter((call) => call.body.action.kind === "retry")
  ).toHaveLength(1)
})

test("event payloads require an explicit request and browsing is non-consuming", async ({
  page,
}) => {
  const calls = await setup(page)
  await open(page, "/fleets/main/streams/orders/EVENTS?view=events")
  await page.getByRole("button", { name: "Inspect event" }).click()
  await expect(
    page.getByText("Metadata only. Request payloads", { exact: false })
  ).toBeVisible()
  await expect(page.getByText('"amount"', { exact: false })).toHaveCount(0)
  await page.keyboard.press("Escape")
  expect(
    calls
      .filter((call) => call.body.action.kind === "read")
      .every((call) => call.body.action.payload === false)
  ).toBeTruthy()
  await page
    .getByRole("button", { name: "Include payloads for this page" })
    .click()
  await page.getByRole("button", { name: "Inspect event" }).click()
  await expect(page.getByText('"amount"', { exact: false })).toBeVisible()
  await expect(page.getByLabel("Event payload JSON")).toContainText(
    "9007199254740993"
  )
  const reads = calls.filter((call) => call.body.action.kind === "read")
  expect(reads.at(-1)?.body.action.payload).toBe(true)
  expect(
    reads.every(
      (call) =>
        call.body.action.limit === 25 && call.body.action.max_bytes === 262144
    )
  ).toBeTruthy()
  expect(
    calls.some((call) =>
      ["consume", "ack", "publish"].includes(call.body.action.kind)
    )
  ).toBeFalsy()
})

test("subscription reset validates exact offsets and pins generation", async ({
  page,
}) => {
  const calls = await setup(page)
  await open(page, "/fleets/main/streams/orders/EVENTS?view=subscriptions")
  await expect(
    page.getByRole("combobox", { name: "Manage projection" })
  ).toBeVisible()
  await page.screenshot({
    path: "../../.cellule/event-console-subscriptions.png",
    fullPage: true,
  })
  await page.getByRole("combobox", { name: "Manage projection" }).click()
  await page.getByRole("option", { name: "Reset checkpoint…" }).click()
  await page.getByLabel("Next event offset").fill("9223372036854775808")
  await page
    .getByLabel("Reason", { exact: true })
    .fill("Replay retained events")
  await expect(
    page.getByRole("button", { name: "Apply change" })
  ).toBeDisabled()
  await page.getByLabel("Next event offset").fill("9007199254740993")
  await page.getByRole("button", { name: "Apply change" }).click()
  await expect(page.getByText("Change confirmed")).toBeVisible()
  const write = calls.find((call) => call.body.action.kind === "change")!
  expect(write.body.resource_id).toBe(resource.id)
  expect(write.body.action.expected).toEqual(identity)
  expect(write.body.action.action).toEqual({
    kind: "reset",
    cursor: { resource: resource.id, partition: 0, next: "9007199254740993" },
  })
})

test("read-only inspectors cannot change subscriptions or retry lanes", async ({
  page,
}) => {
  const calls = await setup(page, { grants: ["metadata_read", "data_read"] })
  await open(page, "/fleets/main/streams/orders/EVENTS?view=subscriptions")
  await expect(
    page.getByRole("combobox", { name: "Manage projection" })
  ).toBeDisabled()
  await open(page, "/fleets/main/cells/Order%3Aone?tab=outbox")
  await expect(page.getByRole("button", { name: "Retry lane" })).toBeDisabled()
  expect(
    calls.some((call) => ["retry", "change"].includes(call.body.action.kind))
  ).toBeFalsy()
})

test("node metrics pin generation and preserve u64 precision", async ({
  page,
}) => {
  await setup(page)
  const observed = page.waitForRequest((request) =>
    request.url().includes("event-metrics?generation=gen-1")
  )
  await open(page, "/fleets/main/nodes/node-one?tab=events")
  await observed
  await expect(
    page.getByText("18,446,744,073,709,551,615", { exact: true })
  ).toBeVisible()
  await expect(
    page.getByText("Host-lifetime counters reset", { exact: false })
  ).toBeVisible()
})

test("outbox pages stay bounded and mobile layouts do not overflow", async ({
  page,
}) => {
  const calls = await setup(page)
  await page.setViewportSize({ width: 390, height: 844 })
  await open(page, "/fleets/main/cells/Order%3Aone?tab=outbox")
  await page.getByRole("button", { name: "Next lanes" }).click()
  await expect
    .poll(
      () =>
        calls.filter((call) => call.body.action.kind === "inspect").at(-1)?.body
          .action.cursor
    )
    .toBe("lane-page-2")
  expect(
    calls
      .filter((call) => call.body.action.kind === "inspect")
      .every((call) => call.body.action.limit === 25)
  ).toBeTruthy()
  await expect(page.getByRole("button", { name: "Retry lane" })).toBeVisible()
  await page.screenshot({
    path: "../../.cellule/event-console-mobile.png",
    fullPage: true,
  })
  const overflow = await page.evaluate(
    () => document.documentElement.scrollWidth > window.innerWidth
  )
  expect(overflow).toBeFalsy()
})

test("stream workspace remains usable in dark mode on narrow screens", async ({
  page,
}) => {
  await setup(page)
  await open(page, "/fleets/main/streams/orders/EVENTS?view=subscriptions")
  await page.getByRole("radio", { name: "Dark theme" }).click()
  await page.setViewportSize({ width: 390, height: 844 })
  await expect(
    page.getByRole("combobox", { name: "Manage projection" })
  ).toBeVisible()
  await expect(page.locator("html")).toHaveClass(/dark/)
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)
  ).toBeFalsy()
  await page.screenshot({
    path: "../../.cellule/event-console-dark-mobile.png",
    fullPage: true,
  })
})

test("seal-only outbox work can be retried without pending event rows", async ({
  page,
}) => {
  const calls = await setup(page, { sealOnly: true })
  await open(page, "/fleets/main/cells/Order%3Aone?tab=outbox")
  await expect(page.getByRole("button", { name: "Retry lane" })).toBeEnabled()
  await page.getByRole("button", { name: "Retry lane" }).click()
  await expect(
    page.getByText("Seal delivery is blocked; this retry includes the seal.")
  ).toBeVisible()
  await page
    .getByLabel("Reason", { exact: true })
    .fill("Retry seal delivery after restoring grant")
  await page.getByRole("button", { name: "Apply change" }).click()
  await expect(page.getByText("Change confirmed")).toBeVisible()
  expect(
    calls.filter((call) => call.body.action.kind === "retry")
  ).toHaveLength(1)
})

test("receipt recovery survives a workspace reload without replaying writes", async ({
  page,
}) => {
  const calls = await setup(page)
  const operation = "f".repeat(32)
  await open(
    page,
    `/fleets/main/cells/Order%3Aone?tab=outbox&operation=${operation}`
  )
  await expect(page.getByLabel("Operation ID", { exact: true })).toHaveValue(
    operation
  )
  await page.getByRole("button", { name: "Look up receipt" }).click()
  await expect(
    page.getByText("Durable receipt confirmed", { exact: true })
  ).toBeVisible()
  expect(
    calls.find((call) => call.body.action.kind === "status")!.body.action
      .operation
  ).toBe(operation)
  expect(calls.every((call) => call.body.action.kind === "status")).toBeTruthy()
})

test("an expired outbox cursor has a first-page recovery action", async ({
  page,
}) => {
  const calls = await setup(page, { staleCursor: true })
  await open(page, "/fleets/main/cells/Order%3Aone?tab=outbox")
  await page.getByRole("button", { name: "Next lanes" }).click()
  await expect(
    page.getByText("Cursor belongs to an old source incarnation", {
      exact: false,
    })
  ).toBeVisible()
  await page.getByRole("button", { name: "Reload first lane page" }).click()
  await expect(page.getByRole("button", { name: "Retry lane" })).toBeVisible()
  expect(
    calls.filter((call) => call.body.action.cursor === "lane-page-2")
  ).toHaveLength(1)
})

test("a later page that fails keeps the way back to the first one", async ({
  page,
}) => {
  await setup(page)
  await page.route("**/streams/orders/EVENTS/action", async (route) => {
    const { action } = route.request().postDataJSON()
    if (!["subscriptions", "sources", "read"].includes(action.kind))
      await route.fallback()
    else if (action.cursor)
      await route.fulfill({ status: 400, json: { error: "Expired cursor" } })
    else
      await route.fulfill({
        json: { result: { records: [], cursor: "later", next: "2", end: "9" } },
      })
  })
  const failed = page.getByRole("alert").filter({ hasText: "Expired cursor" })
  for (const [view, next, first] of [
    ["subscriptions", "Next subscriptions", "First page"],
    ["sources", "Next producers", "First page"],
    ["events", "Next events", "Earliest page"],
  ]) {
    await open(page, `/fleets/main/streams/orders/EVENTS?view=${view}`)
    await page.getByRole("button", { name: next }).click()
    await expect(failed).toBeVisible()
    await page.getByRole("button", { name: first }).click()
    await expect(failed).toHaveCount(0)
    await expect(page.getByRole("button", { name: next })).toBeEnabled()
  }
})

test("a refused event change is not called unknown, and one that fails unseen is reported", async ({
  page,
}) => {
  await setup(page)
  let answer = () => {}
  let tries = 0
  await page.route("**/cells/Order%3Aone/outbox", async (route) => {
    const body = route.request().postDataJSON()
    if (body.action.kind !== "retry") return route.fallback()
    if (++tries === 1)
      return route.fulfill({ status: 403, json: { error: "Not permitted." } })
    if (tries === 3) await new Promise<void>((resolve) => (answer = resolve))
    // The cell proved that nothing changed, so the console recorded a refusal.
    await route.fulfill({
      json: {
        failure: "The lane has moved on.",
        operation: { id: body.operation_id, status: "rejected" },
      },
    })
  })
  await open(page, "/fleets/main/outboxes")
  await page.getByRole("link", { name: "Order:one", exact: true }).click()
  const retry = async () => {
    await page.getByRole("button", { name: "Retry lane" }).click()
    await page.getByLabel("Reason", { exact: true }).fill("Grant restored")
    await page.getByRole("button", { name: "Apply change" }).click()
  }
  for (const reason of ["Not permitted.", "The lane has moved on."]) {
    await retry()
    await expect(
      page.getByRole("alert").filter({ hasText: reason })
    ).toContainText("The change was not made")
    // Nothing changed, so there is no receipt to look for.
    await expect(
      page.getByRole("button", { name: "Check receipt" })
    ).toHaveCount(0)
  }

  await retry()
  await expect.poll(() => tries).toBe(3)
  await page.goBack()
  await expect(page.getByRole("alert")).toHaveCount(0)
  answer()
  await expect(
    page.getByText(
      "Outbox of Order:one in fleet main: your change was not made"
    )
  ).toBeVisible()
})

test("stream backing cells expose event state without an unsupported source outbox", async ({
  page,
}) => {
  await setup(page)
  await open(page, "/fleets/main/cells/__EventStream%3Aone")
  await expect(
    page.getByRole("heading", { name: "__EventStream:one" })
  ).toBeVisible()
  await expect(
    page.getByRole("tab", { name: "Outbox", exact: true })
  ).toHaveCount(0)
  await expect(
    page.getByRole("tab", { name: "Event state", exact: true })
  ).toBeVisible()
})

test("missing receipts remain unknown instead of confirming a write", async ({
  page,
}) => {
  const calls = await setup(page, { unknown: true })
  await page.route("**/cells/Order%3Aone/outbox", async (route) => {
    const body = route.request().postDataJSON()
    if (body.action.kind === "status")
      await route.fulfill({ json: { failure: "Receipt unavailable" } })
    else await route.fallback()
  })
  await open(page, "/fleets/main/cells/Order%3Aone?tab=outbox")
  await page.getByRole("button", { name: "Retry lane" }).click()
  await page.getByLabel("Reason", { exact: true }).fill("retry blocked lane")
  await page.getByRole("button", { name: "Apply change" }).click()
  await page.getByRole("button", { name: "Check receipt" }).click()
  await expect(page.getByText("Outcome needs verification")).toBeVisible()
  await expect(
    page.getByRole("alert").filter({ hasText: "Receipt unavailable" })
  ).toBeVisible()
  await expect(
    page.getByText("The owning cell confirmed the durable receipt.")
  ).toHaveCount(0)
  expect(calls.filter((c) => c.body.action.kind === "retry")).toHaveLength(1)
})

test("source destruction pins incarnation and requires explicit loss acknowledgment", async ({
  page,
}) => {
  const calls = await setup(page)
  await page.route("**/cells/Order%3Aone/outbox", async (route) => {
    const body = route.request().postDataJSON()
    if (body.action.kind === "destroy") {
      calls.push({ path: "outbox", body })
      await route.fulfill({
        json: {
          result: { operation: body.operation_id, state: "checking" },
          operation: { id: body.operation_id, status: "accepted" },
        },
      })
    } else await route.fallback()
  })
  await open(page, "/fleets/main/cells/Order%3Aone?tab=outbox")
  await page.getByRole("tab", { name: "Source lifecycle" }).click()
  await page
    .getByRole("button", { name: "Destroy source…", exact: true })
    .click()
  await page
    .getByLabel("Reason", { exact: true })
    .fill("remove a retired source")
  await expect(
    page.getByRole("button", { name: "Apply change" })
  ).toBeDisabled()
  await page
    .getByLabel("Type the source incarnation to confirm")
    .fill(revision.incarnation)
  await page
    .getByLabel("Data loss acknowledgment", { exact: true })
    .fill("Discard this source’s test business state and obligations")
  await page.getByRole("button", { name: "Apply change" }).click()
  await expect(
    page.getByText("Change accepted · cleanup in progress")
  ).toBeVisible()
  const write = calls.find((c) => c.body.action.kind === "destroy")!
  expect(write.body.action.incarnation).toBe(revision.incarnation)
  expect(write.body.action.data_loss_acknowledgment).toContain("obligations")
  expect(calls.filter((c) => c.body.action.kind === "destroy")).toHaveLength(1)
})

test("stream retirement pins revision and terminal proof stays a read", async ({
  page,
}) => {
  const calls = await setup(page)
  await page.route("**/streams/orders/EVENTS/action", async (route) => {
    const body = route.request().postDataJSON()
    if (["retire", "retirement_proof"].includes(body.action.kind)) {
      calls.push({ path: "stream", body })
      await route.fulfill({
        json: {
          result: {
            resource: resource.id,
            operation: body.operation_id,
            state: body.action.kind === "retire" ? "retiring" : "deleted",
          },
          operation:
            body.action.kind === "retire"
              ? { id: body.operation_id, status: "accepted" }
              : null,
        },
      })
    } else await route.fallback()
  })
  await open(page, "/fleets/main/streams/orders/EVENTS?view=lifecycle")
  await page
    .getByRole("button", { name: "Retire stream…", exact: true })
    .click()
  await page.getByLabel("Reason", { exact: true }).fill("retire old stream")
  await page
    .getByLabel("Producer coordination procedure")
    .fill("All producers stopped and verified externally")
  await expect(
    page.getByRole("button", { name: "Apply change" })
  ).toBeDisabled()
  await page.getByLabel("Type the stream UUID to confirm").fill(resource.id)
  await page.getByRole("button", { name: "Apply change" }).click()
  await expect(
    page.getByText("Change accepted · cleanup in progress")
  ).toBeVisible()
  const write = calls.find((c) => c.body.action.kind === "retire")!
  expect(write.body.action.revision).toBe("1")
  expect(write.body.action.mode).toEqual({
    mode: "coordinated",
    procedure: "All producers stopped and verified externally",
  })
  await page.getByRole("button", { name: "Verify terminal retirement" }).click()
  await expect
    .poll(
      () =>
        calls.filter((c) => c.body.action.kind === "retirement_proof").length
    )
    .toBe(1)
  expect(calls.filter((c) => c.body.action.kind === "retire")).toHaveLength(1)
})

test("fleet inspection is explicit and unavailable roots never become empty", async ({
  page,
}) => {
  await setup(page)
  let inspections = 0
  await page.route("**/events/inventory?**", async (route) => {
    inspections++
    await route.fulfill({
      json: {
        records: [{ scope: "Order:missing", status: "unavailable" }],
        next: null,
        scanned_prefixes: 1,
        complete_probes: false,
        totals: {
          observed: 0,
          unavailable: 1,
          observed_gauges: { outbox_rows: "0", stream_rows: "0" },
        },
      },
    })
  })
  await open(page, "/fleets/main/outboxes")
  await page.getByRole("tab", { name: "Fleet inspection" }).click()
  expect(inspections).toBe(0)
  await page.getByRole("button", { name: "Inspect root page" }).click()
  await expect(
    page.getByText("Their state is unknown", { exact: false })
  ).toBeVisible()
  await expect(page.getByText("Unavailable", { exact: true })).toBeVisible()
  await expect(
    page.getByText("No current outbox", { exact: true })
  ).toHaveCount(0)
  expect(inspections).toBe(1)
})

test("subscription inspection refreshes owner state and explains expired history", async ({
  page,
}) => {
  const calls = await setup(page)
  await page.route("**/streams/orders/EVENTS/action", async (route) => {
    const body = route.request().postDataJSON()
    if (body.action.kind === "subscription") {
      calls.push({ path: "stream", body })
      await route.fulfill({
        json: {
          result: {
            ...subscription,
            observation: { ...subscription.observation, history_expired: true },
            earliest: "2",
          },
        },
      })
    } else await route.fallback()
  })
  await open(page, "/fleets/main/streams/orders/EVENTS?view=subscriptions")
  await page.getByRole("button", { name: "projection", exact: true }).click()
  await expect(
    page.getByText("Logical lag includes expired events", { exact: false })
  ).toBeVisible()
  await expect(
    page.getByRole("progressbar", { name: "Retained delivery progress" })
  ).toBeVisible()
  expect(
    calls.find((c) => c.body.action.kind === "subscription")?.body.action.name
  ).toBe("projection")
})

test("cleanup continuation is reviewed and reuses the exact saved operation", async ({
  page,
}) => {
  const calls = await setup(page)
  const operation = "f".repeat(32)
  const receipt = {
    operation,
    incarnation: revision.incarnation,
    reason: "original destruction reason",
    data_loss_acknowledgment: "original loss acknowledgment",
    state: "checking",
  }
  const accepted = { id: operation, status: "accepted" }
  const replies = [
    { json: { result: receipt, operation: accepted } },
    // The console sends nothing, because a grant is gone.
    { status: 403, json: { error: "Not permitted." } },
    // The cell refuses, and the record keeps what became of the first attempt.
    { json: { failure: "The source is closing.", operation: accepted } },
  ]
  await page.route("**/cells/Order%3Aone/outbox", async (route) => {
    const body = route.request().postDataJSON()
    if (body.action.kind === "status") {
      await route.fulfill({ json: { result: receipt } })
    } else if (body.action.kind === "destroy") {
      calls.push({ path: "outbox", body })
      await route.fulfill(replies.shift())
    } else await route.fallback()
  })
  await open(
    page,
    `/fleets/main/cells/Order%3Aone?tab=outbox&operation=${operation}`
  )
  await page.getByRole("button", { name: "Look up receipt" }).click()
  await page.getByRole("button", { name: "Resume source cleanup…" }).click()
  await page.getByRole("button", { name: "Cancel", exact: true }).click()
  expect(calls.filter((c) => c.body.action.kind === "destroy")).toHaveLength(0)
  await page.getByRole("button", { name: "Resume source cleanup…" }).click()
  await page
    .getByRole("button", { name: "Resume cleanup", exact: true })
    .click()
  await expect(
    page.getByText("Change accepted · cleanup in progress")
  ).toBeVisible()
  const write = calls.find((c) => c.body.action.kind === "destroy")!
  expect(write.body.operation_id).toBe(operation)
  expect(write.body.action).toEqual({
    kind: "destroy",
    incarnation: receipt.incarnation,
    reason: receipt.reason,
    data_loss_acknowledgment: receipt.data_loss_acknowledgment,
  })
  expect((write.body as unknown as { resume: boolean }).resume).toBe(true)

  // The destruction was accepted, whatever becomes of a later attempt.
  for (const reason of ["Not permitted.", "The source is closing."]) {
    await page.getByRole("button", { name: "Resume source cleanup…" }).click()
    await page
      .getByRole("button", { name: "Resume cleanup", exact: true })
      .click()
    const outcome = page.getByRole("alert").filter({ hasText: reason })
    await expect(outcome).toContainText("Outcome needs verification")
    await expect(
      outcome.getByRole("button", { name: "Check receipt" })
    ).toBeVisible()
  }
})

test("lifecycle permissions keep changes explicit", async ({ page }) => {
  const calls = await setup(page, { grants: ["metadata_read", "data_read"] })
  await open(page, "/fleets/main/streams/orders/EVENTS?view=lifecycle")
  await expect(
    page.getByRole("button", { name: "Retire stream…", exact: true })
  ).toBeDisabled()
  await expect(
    page.getByRole("button", { name: "Verify terminal retirement" })
  ).toBeEnabled()
  await open(page, "/fleets/main/cells/Order%3Aone?tab=outbox")
  await page.getByRole("tab", { name: "Source lifecycle" }).click()
  await expect(
    page.getByRole("button", { name: "Destroy source…", exact: true })
  ).toBeDisabled()
  await expect(
    page.getByRole("button", { name: "Recreate deleted source…", exact: true })
  ).toBeDisabled()
  expect(
    calls.some((c) =>
      ["destroy", "recreate", "retire"].includes(c.body.action.kind)
    )
  ).toBe(false)
})

test("destructive reviews remain reachable on short narrow screens", async ({
  page,
}) => {
  await setup(page)
  await page.setViewportSize({ width: 320, height: 568 })
  await open(page, "/fleets/main/streams/orders/EVENTS?view=lifecycle")
  await page
    .getByRole("button", { name: "Retire stream…", exact: true })
    .click()
  const dialog = page.getByRole("alertdialog")
  const box = await dialog.boundingBox()
  expect(box).not.toBeNull()
  expect(box!.y).toBeGreaterThanOrEqual(15)
  expect(box!.y + box!.height).toBeLessThanOrEqual(553)
  await page
    .getByRole("button", { name: "Cancel", exact: true })
    .scrollIntoViewIfNeeded()
  await page.getByRole("button", { name: "Cancel", exact: true }).click()
  await expect(dialog).toHaveCount(0)
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)
  ).toBe(false)
})

test("historic resource links cannot silently inspect a rebound stream", async ({
  page,
}) => {
  const calls = await setup(page)
  await open(
    page,
    `/fleets/main/streams/orders/EVENTS?resource=${"f".repeat(32)}&view=lifecycle&operation=${"e".repeat(32)}`
  )
  await expect(
    page.getByText("This binding now targets another stream", { exact: true })
  ).toBeVisible()
  expect(
    calls.filter((c) =>
      ["describe", "retirement_status", "retire"].includes(c.body.action.kind)
    )
  ).toHaveLength(0)
})
