// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

// What someone on call relies on: seeing what is wrong, knowing what became of a
// change, and not losing work to an expired token or a wrong click.

import { readFileSync } from "node:fs"
import { expect, test, type Page, type Request } from "@playwright/test"

const now = Date.now()
const minute = 60_000
const pageOf = (items: unknown[], next_cursor: string | null = null) => ({
  items,
  next_cursor,
  observed_at: now,
  coverage: next_cursor ? "partial" : "complete",
  warnings: [],
})
const binding = (name: string, kind: string) => ({
  name,
  kind,
  identity: `shop-${name.toLowerCase()}`,
  scope: null,
  schedules: [],
})
const shop = {
  name: "shop",
  version: "v1",
  revision: "r1",
  primary: true,
  classes: ["Customer", "Order"],
  crons: [],
  bindings: [
    binding("DATABASE", "sql"),
    binding("CACHE", "kv"),
    binding("EMAILS", "queue"),
    binding("CHECKOUT", "workflow"),
    binding("RECEIPTS", "blob_bucket"),
  ],
}
const node = (id: string, load = {}, lease_current = true) => ({
  id,
  generation: `${id}-boot`,
  address: `${id}.internal:9000`,
  lease_current,
  lease_expires_at: now + (lease_current ? minute : -minute),
  protocol: 7,
  load: {
    sampled_ms: now,
    owned_cells: 10,
    resident_cells: 5,
    rss_bytes: 100 << 20,
    in_use_bytes: null,
    cpu_percent_x100: 1000,
    pressured: false,
    restoring: 0,
    rebalance_paused: false,
    draining: false,
    ...load,
  },
})
const operation = (index: number, values = {}) => ({
  id: index.toString(16).padStart(32, "0"),
  fleet: "main",
  actor: "builder",
  target: "shop/EMAILS",
  action: "queue_purge",
  status: "succeeded",
  started_at: now - index * minute,
  finished_at: now - index * minute + 1500,
  ...values,
})
const session = {
  user: "builder",
  fleets: [
    { id: "main", name: "Shop", environment: "Production" },
    { id: "lab", name: "Shop lab", environment: "Staging" },
  ],
  grants: {
    main: ["metadata_read", "data_read", "data_write", "operate", "configure"],
    lab: ["metadata_read"],
  },
}

/** Any status other than 200. */
const refuse = (status: number, error: string) =>
  new Response(JSON.stringify({ error }), { status })

/**
 * Opens an address as a signed-in operator. `answers` maps a path inside the fleet
 * "main" to its reply, or to a function that makes one from the request.
 */
async function open(
  page: Page,
  address: string,
  answers: Record<string, unknown> = {}
) {
  const known: Record<string, unknown> = {
    "/session": session,
    "/nodes": pageOf([node("east-1"), node("west-1")]),
    "/applications": pageOf([shop]),
    "/applications/shop": shop,
    "/operations": pageOf([]),
    ...answers,
  }
  await page.route("**/api/v1/**", async (route) => {
    const request = route.request()
    const url = new URL(request.url())
    const path = decodeURIComponent(url.pathname).replace(
      /^\/api\/v1(\/fleets\/main)?/,
      ""
    )
    const answer = known[path] ?? refuse(404, `No test fixture for ${path}`)
    const reply =
      typeof answer === "function" ? await answer(request, url) : answer
    if (reply instanceof Response)
      await route.fulfill({
        status: reply.status,
        contentType: "application/json",
        body: await reply.clone().text(),
      })
    else await route.fulfill({ json: reply })
  })
  await page.goto(address)
  await page.getByLabel("Dashboard access token").fill("test-only-token")
  await page.getByRole("button", { name: "Connect to fleet console" }).click()
}

const heading = (page: Page, name: string) =>
  page.getByRole("heading", { level: 1, name, exact: true })
const token = (request: Request) => request.headers().authorization

test("the overview leads with what is wrong, and each problem opens its list", async ({
  page,
}) => {
  await open(page, "/", {
    "/nodes": pageOf([
      node("calm-1"),
      node("full-1", { pressured: true, rss_bytes: 900 << 20 }),
      node("full-2", { pressured: true, rss_bytes: 800 << 20 }),
      node("lost-1", {}, false),
    ]),
    "/operations": {
      ...pageOf([operation(1)]),
      counts: { succeeded: 40, failed: 2, outcome_unknown: 1 },
    },
  })
  const attention = page.getByRole("region", { name: "Needs attention" })
  // The worst comes first, and one line stands for every node with the problem.
  await expect(attention.getByRole("link")).toHaveText([
    /Lease expired\s*1/,
    /Memory pressure\s*2/,
    /Operations to review\s*3/,
  ])
  await attention.getByRole("link", { name: /Memory pressure/ }).click()
  await expect(heading(page, "Nodes")).toBeVisible()
  const rows = page.getByRole("row")
  await expect(rows).toHaveCount(4)
  await expect(page.getByRole("link", { name: /calm-1/ })).toHaveCount(0)
  await page.getByRole("button", { name: "Memory" }).click()
  await expect(rows.nth(1)).toContainText("full-1")
  await expect(rows.nth(2)).toContainText("full-2")
  await page.getByRole("radio", { name: /^All/ }).click()
  await expect(rows).toHaveCount(5)
  await page.getByLabel("Filter this page").fill("lease expired")
  await expect(rows).toHaveCount(2)
  await expect(rows.nth(1)).toContainText("lost-1")
})

test("a failed read never looks like an empty fleet", async ({ page }) => {
  let healthy = false
  await open(page, "/", {
    "/nodes": () =>
      healthy
        ? pageOf([node("east-1")])
        : refuse(400, "The bucket did not answer."),
  })
  const alert = page.getByRole("alert")
  await expect(alert).toContainText("Could not load this view")
  await expect(alert).toContainText("The bucket did not answer.")
  await expect(page.getByText("Nothing needs attention")).toHaveCount(0)
  await expect(page.getByText("Ready for the first node")).toHaveCount(0)
  await expect(page.getByText("Owned cells")).toHaveCount(0)
  healthy = true
  await alert.getByRole("button", { name: "Try again" }).click()
  await expect(page.getByText("Nothing needs attention")).toBeVisible()

  // Once there is something to show, a failure keeps it and says that it is old.
  healthy = false
  await page.getByRole("button", { name: "Refresh", exact: true }).click()
  await expect(alert).toContainText("Could not refresh this view")
  await expect(alert).toContainText("The data below is from")
  await expect(page.getByRole("link", { name: /east-1/ })).toBeVisible()
})

test("the server filters operations, and the address keeps the filters", async ({
  page,
}) => {
  const asked: Record<string, string>[] = []
  await open(page, "/fleets/main/operations", {
    "/operations": (_: Request, url: URL) => {
      asked.push(Object.fromEntries(url.searchParams))
      return {
        ...pageOf([operation(1, { status: "failed" })]),
        counts: { succeeded: 1200, failed: 2, outcome_unknown: 1, accepted: 4 },
      }
    },
  })
  await expect(page.getByRole("radio", { name: "All 1,207" })).toBeChecked()
  await page.getByRole("radio", { name: "Needs review 3" }).click()
  await page.getByLabel("Search", { exact: true }).fill("Queue purge")
  await page.getByLabel("Started", { exact: true }).click()
  await page.getByRole("option", { name: "Last 24 hours" }).click()
  await expect
    .poll(() => asked.at(-1))
    .toEqual({
      status: "outcome_unknown,incomplete,failed",
      search: "Queue purge",
      within_ms: String(24 * 60 * minute),
      limit: "50",
    })
  await expect(page.getByRole("row").nth(1)).toContainText("Failed")

  await page.getByRole("link", { name: "shop/EMAILS" }).click()
  await expect(page).toHaveURL(/\/queues\/shop\/EMAILS$/)
  await page.goBack()
  await expect(page.getByLabel("Search", { exact: true })).toHaveValue(
    "Queue purge"
  )
  await expect(page.getByRole("radio", { name: /Needs review/ })).toBeChecked()
})

test("operation pages go both ways, and another filter starts over", async ({
  page,
}) => {
  await open(page, "/fleets/main/operations", {
    "/operations": (_: Request, url: URL) => {
      const older = url.searchParams.get("cursor") === "older"
      const target = older ? "shop/OLDER" : "shop/NEWER"
      return {
        ...pageOf([operation(1, { target })], older ? null : "older"),
        counts: { succeeded: 51 },
      }
    },
  })
  const previous = page.getByRole("button", { name: "Previous page" })
  const next = page.getByRole("button", { name: "Next page" })
  await expect(page.getByText("page 1, more follow")).toBeVisible()
  await expect(previous).toBeDisabled()
  await next.click()
  await expect(page.getByText("shop/OLDER")).toBeVisible()
  await expect(page.getByText("page 2, the last one")).toBeVisible()
  await expect(next).toBeDisabled()
  await previous.click()
  await expect(page.getByText("shop/NEWER")).toBeVisible()
  await next.click()
  await expect(page).toHaveURL(/cursor=older/)
  await page.getByRole("radio", { name: /^Succeeded/ }).click()
  await expect(page).not.toHaveURL(/cursor=/)
  await expect(page.getByText("shop/NEWER")).toBeVisible()
})

test("an exported log holds every page and no live formula", async ({
  page,
}) => {
  await open(page, "/fleets/main/operations?view=review", {
    "/operations": (_: Request, url: URL) => {
      expect(url.searchParams.get("status")).toContain("outcome_unknown")
      const second = url.searchParams.get("cursor") === "second"
      return {
        ...pageOf(
          second
            ? [operation(2, { finished_at: null })]
            : [operation(1, { target: '=HYPERLINK("http://example.test")' })],
          second ? null : "second"
        ),
        counts: { outcome_unknown: 2 },
      }
    },
  })
  const saved = page.waitForEvent("download")
  await page.getByRole("button", { name: "Export CSV" }).click()
  const file = await saved
  expect(file.suggestedFilename()).toBe("main-operations.csv")
  const lines = readFileSync(await file.path(), "utf8")
    .trim()
    .split("\r\n")
  expect(lines[0]).toBe("started_at,finished_at,action,target,status,actor,id")
  expect(lines).toHaveLength(3)
  expect(lines[1]).toContain(`"'=HYPERLINK(""http://example.test"")"`)
  expect(lines[2]).toMatch(
    /^\d{4}-\d\d-\d\dT[\d:.]+Z,,queue_purge,shop\/EMAILS/
  )
})

test("an unknown outcome is explained and leads to the exact instance", async ({
  page,
}) => {
  const record = operation(1, {
    action: "workflow_terminate",
    target: "shop/CHECKOUT/order-42",
    status: "outcome_unknown",
    finished_at: null,
  })
  await open(page, "/fleets/main/operations", {
    "/operations": { ...pageOf([record]), counts: { outcome_unknown: 1 } },
  })
  await page
    .getByRole("button", {
      name: "Details of Workflow terminate on shop/CHECKOUT/order-42",
    })
    .press("Enter")
  const details = page.getByRole("dialog", { name: "Workflow terminate" })
  await expect(details).toContainText("It may or may not have happened")
  await expect(details).toContainText(record.id)
  await expect(
    details.getByRole("link", { name: "Open the target" })
  ).toHaveAttribute(
    "href",
    "/fleets/main/workflows/shop/CHECKOUT?instance=order-42"
  )
})

test("signing in again keeps the page and the draft, and repeats no change", async ({
  page,
}) => {
  const changes: string[] = []
  await open(page, "/fleets/main/kv/shop/CACHE", {
    "/session": (request: Request) =>
      token(request) === "Bearer wrong"
        ? refuse(401, "invalid token")
        : session,
    "/resources/action": (request: Request) => {
      if (token(request) !== "Bearer renewed")
        return refuse(401, "invalid token")
      changes.push(request.postDataJSON().command.action)
      return { result: { keys: [], complete: true }, operation: null }
    },
  })
  await page.getByRole("button", { name: "New key", exact: true }).click()
  await page.getByLabel("Key", { exact: true }).fill("banner")
  await page.getByLabel("Value", { exact: true }).fill("Back soon")
  await page.getByRole("button", { name: "Review changes" }).click()
  await page.getByRole("button", { name: "Save changes" }).click()

  const dialog = page.getByRole("dialog", { name: "Sign in again" })
  await expect(dialog).toContainText("builder")
  await dialog.getByLabel("Dashboard access token").fill("wrong")
  await dialog.getByRole("button", { name: "Continue" }).click()
  await expect(dialog).toContainText("does not know this token")
  await dialog.getByLabel("Dashboard access token").fill("renewed")
  await dialog.getByRole("button", { name: "Continue" }).click()
  await expect(dialog).toHaveCount(0)
  await expect(page.getByLabel("Key", { exact: true })).toHaveValue("banner")
  await expect(page.getByLabel("Value", { exact: true })).toContainText(
    "Back soon"
  )
  // The refused save waits for the operator to send it again.
  expect(changes).toEqual([])
})

test("another person who signs in starts from a clean page", async ({
  page,
}) => {
  await open(page, "/fleets/main/kv/shop/CACHE", {
    "/session": (request: Request) =>
      token(request) === "Bearer second-person"
        ? { ...session, user: "second" }
        : session,
    "/resources/action": () => refuse(401, "invalid token"),
  })
  await page.getByRole("button", { name: "New key", exact: true }).click()
  await page.getByLabel("Key", { exact: true }).fill("private-draft")
  await page.getByRole("button", { name: "List keys" }).click()
  const dialog = page.getByRole("dialog", { name: "Sign in again" })
  await dialog.getByLabel("Dashboard access token").fill("second-person")
  await dialog.getByRole("button", { name: "Continue" }).click()
  await expect(page.locator(".user-row")).toContainText("second")
  await expect(page.getByLabel("Key", { exact: true })).toHaveCount(0)
})

test("the keyboard reaches any page, resource and cell", async ({ page }) => {
  await open(page, "/", {
    "/cells/Order:order-42": {
      scope: "Order:order-42",
      class: "Order",
      kind: "application",
      owner: null,
      epoch: null,
      observed_at: now,
      error: "This cell has no current owner.",
    },
  })
  await expect(heading(page, "Fleet overview")).toBeVisible()
  const search = page.getByRole("combobox", { name: "Search the console" })
  await page.keyboard.press("ControlOrMeta+k")
  await expect(search).toBeFocused()
  await search.fill("cach")
  await expect(page.getByRole("option", { selected: true })).toContainText(
    "CACHE"
  )
  await page.keyboard.press("Enter")
  await expect(page).toHaveURL(/\/fleets\/main\/kv\/shop\/CACHE$/)
  // The page starts at its top, and the keyboard is on it.
  await expect(page.locator("#main")).toBeFocused()

  await page.keyboard.press("ControlOrMeta+k")
  await search.fill("Order:order-42")
  await page.keyboard.press("Enter")
  await expect(page).toHaveURL(/\/cells\/Order%3Aorder-42$/)
  // A cell that nobody owns is still a cell, and not a failed request.
  await expect(page.getByText("This cell has no current owner.")).toBeVisible()
  await expect(page.getByText("Could not refresh this view")).toHaveCount(0)

  await page.keyboard.press("ControlOrMeta+k")
  await search.fill("no such thing")
  await expect(page.getByText("Nothing matches.")).toBeVisible()
  await page.keyboard.press("Escape")
  await expect(search).toHaveCount(0)
})

test("an unsaved draft is not lost to a link or the back button", async ({
  page,
}) => {
  await open(page, "/fleets/main/kv")
  await page.getByRole("link", { name: "Open workspace" }).click()
  await page.getByRole("button", { name: "New key", exact: true }).click()
  await page.getByLabel("Key", { exact: true }).fill("banner")
  const ask = page.getByRole("alertdialog", { name: "Leave without saving?" })
  await page.getByRole("link", { name: "Queues", exact: true }).click()
  await ask.getByRole("button", { name: "Stay on this page" }).click()
  await expect(page.getByLabel("Key", { exact: true })).toHaveValue("banner")
  await page.goBack()
  await expect(ask).toBeVisible()
  await ask.getByRole("button", { name: "Discard and leave" }).click()
  await expect(page).toHaveURL(/\/fleets\/main\/kv$/)
})

test("SQL tabs and a late result are there when the operator comes back", async ({
  page,
}) => {
  let answer = () => {}
  const answered = new Promise<void>((resolve) => (answer = resolve))
  await open(page, "/fleets/main/sql/shop/DATABASE", {
    "/resources/action": async (request: Request) => {
      if (/late_report/.test(request.postData() ?? "")) await answered
      return {
        result: { results: [{ columns: ["total"], rows: [["ninety-nine"]] }] },
        operation: { status: "succeeded" },
      }
    },
  })
  await page.getByRole("button", { name: "New query tab" }).click()
  await page
    .getByLabel("SQL statement", { exact: true })
    .fill("SELECT * FROM late_report")
  await page.getByRole("button", { name: "Run statement" }).click()
  await expect(page.getByRole("button", { name: "Running…" })).toBeVisible()
  await page.getByRole("link", { name: "Queues", exact: true }).click()
  await expect(heading(page, "Queues")).toBeVisible()
  answer()
  await page.goBack()
  await expect(page.getByLabel("SQL statement", { exact: true })).toContainText(
    "late_report"
  )
  await expect(page.getByLabel("Query results")).toContainText("ninety-nine")
})

test("blob folders follow the back button and stay out of the address", async ({
  page,
}) => {
  await open(page, "/fleets/main/blobs/shop/RECEIPTS", {
    "/resources/action": (request: Request) => ({
      result: {
        objects: [],
        prefixes:
          request.postDataJSON().command.prefix === ""
            ? ["customer-81/"]
            : ["customer-81/2026/"],
        truncated: false,
        cursor: null,
      },
      operation: null,
    }),
  })
  const address = page.url()
  await page.getByRole("button", { name: "customer-81/" }).click()
  await expect(page.getByRole("button", { name: "2026/" })).toBeVisible()
  expect(page.url()).toBe(address)
  await page.goBack()
  await expect(page.getByRole("button", { name: "customer-81/" })).toBeVisible()
  await expect(page.getByLabel("Prefix")).toHaveValue("")
})

test("purging a queue needs its name, and terminating can roll back", async ({
  page,
}) => {
  const commands: Record<string, unknown>[] = []
  await open(page, "/fleets/main/queues/shop/EMAILS", {
    "/resources/action": (request: Request) => {
      const { command } = request.postDataJSON()
      commands.push(command)
      if (command.operation === "info")
        return { result: { backlogCount: 7, backlogBytes: 900 } }
      return command.action === "queue"
        ? {
            result: { deleted: 5, leased: 2 },
            operation: { status: "succeeded" },
          }
        : command.command.operation === "status"
          ? {
              result: {
                instanceId: "order-42",
                generation: "run-1",
                status: "running",
              },
            }
          : { result: null, operation: { status: "succeeded" } }
    },
  })
  const dialog = page.getByRole("alertdialog")
  await page.getByRole("button", { name: "Purge…" }).click()
  await expect(dialog).toContainText("Production")
  await expect(dialog).toContainText("7 messages")
  const purge = dialog.getByRole("button", { name: "Purge messages" })
  await expect(purge).toBeDisabled()
  await dialog.getByLabel("Type EMAILS to confirm").fill("EMAIL")
  await expect(purge).toBeDisabled()
  await dialog.getByLabel("Type EMAILS to confirm").fill("EMAILS")
  await purge.click()
  await expect(page.getByText("5 messages deleted, and 2 more")).toBeVisible()
  expect(commands.filter((item) => item.operation === "purge")).toHaveLength(1)

  await page.getByRole("link", { name: "Workflows", exact: true }).click()
  await page.getByRole("link", { name: "Open workspace" }).click()
  await page.getByLabel("Instance ID").fill("order-42")
  await page.getByRole("button", { name: "Inspect instance" }).click()
  await page.getByRole("button", { name: "Terminate", exact: true }).click()
  await dialog.getByLabel("Roll back finished steps first").click()
  await dialog.getByRole("button", { name: "Terminate instance" }).click()
  await expect
    .poll(() => commands)
    .toContainEqual({
      action: "workflow",
      instance: "order-42",
      expected_generation: "run-1",
      command: { operation: "terminate", rollback: true },
    })
})

test("auto-refresh repeats fleet records and never a read inside a cell", async ({
  page,
}) => {
  const reads = { nodes: 0, cell: 0 }
  await page.clock.install()
  await open(page, "/fleets/main/nodes", {
    "/nodes": () => {
      reads.nodes += 1
      return pageOf([node("east-1")])
    },
    "/resources/action": () => {
      reads.cell += 1
      return { result: { backlogCount: 7, backlogBytes: 900 } }
    },
  })
  await expect(page.getByRole("link", { name: /east-1/ })).toBeVisible()
  const before = reads.nodes
  await page.clock.runFor(2 * minute)
  expect(reads.nodes).toBe(before)
  await page.getByRole("combobox", { name: "Auto-refresh" }).click()
  await page.getByRole("option", { name: "Every 10 s" }).click()
  await page.clock.runFor(11_000)
  await expect.poll(() => reads.nodes).toBeGreaterThan(before)

  await page.getByRole("link", { name: "Queues", exact: true }).click()
  await page.getByRole("link", { name: "Open workspace" }).click()
  await expect(page.getByText("Backlog size")).toBeVisible()
  const opened = reads.cell
  await page.clock.runFor(2 * minute)
  expect(reads.cell).toBe(opened)
})

test("resource lists page both ways, and files open from a cell's name", async ({
  page,
}) => {
  const entry = (name: string, kind: string) => ({
    name,
    kind,
    inode: "1",
    size: "2048",
    allocated_bytes: "4096",
    version: "1",
    mode: 0o644,
    mtime_ms: now,
  })
  let asked = 0
  await open(page, "/fleets/main/kv", {
    "/applications": (_: Request, url: URL) =>
      url.searchParams.get("cursor") === "more"
        ? pageOf([{ ...shop, name: "warehouse" }])
        : pageOf([shop], "more"),
    "/filesystem/cells": {
      scopes: ["Customer:beta"],
      next_cursor: null,
      warnings: [],
    },
    "/cells/Customer:alpha/filesystem/browse": (request: Request) => {
      asked++
      const { op, path } = request.postDataJSON()
      return op === "list"
        ? {
            op: "list",
            path,
            revision: "7",
            entry: entry("", "directory"),
            entries:
              path === "/"
                ? [entry("ada-lovelace", "directory")]
                : [entry("invoice.pdf", "file")],
            next: null,
          }
        : {
            op: "usage",
            quotas: {
              max_file_bytes: "1048576",
              max_logical_bytes: "4194304",
              max_allocated_bytes: "4194304",
              max_inodes: "100",
              max_handles: "10",
            },
            usage: {
              revision: "7",
              logical_bytes: "2048",
              allocated_bytes: "4096",
              inodes: "2",
              unlinked_inodes: "0",
              unlinked_logical_bytes: "0",
              unlinked_allocated_bytes: "0",
              discarded_ranges: "0",
              discarded_allocated_bytes: "0",
            },
          }
    },
  })
  await page.getByRole("button", { name: "Next page" }).click()
  await expect(page.getByText("warehouse")).toBeVisible()
  await page.getByRole("button", { name: "Previous page" }).click()
  await expect(page.getByText("shop", { exact: true })).toBeVisible()

  await page.getByRole("link", { name: "Filesystem", exact: true }).click()
  await page.getByLabel("Cell", { exact: true }).fill("Customer:alpha")
  expect(asked).toBe(0) // Looking inside a cell can start it.
  await page.getByRole("button", { name: "Open cell" }).click()
  await page.getByRole("button", { name: "ada-lovelace" }).click()
  await expect(page.getByText("invoice.pdf")).toBeVisible()
  // The address names the cell, but not the files, which can name a customer.
  await expect(page).toHaveURL(/\?cell=Customer%3Aalpha&class=Customer$/)
  await page.goBack()
  await expect(page.getByRole("button", { name: "ada-lovelace" })).toBeVisible()
})

test("an address that leads nowhere says so and offers a way on", async ({
  page,
}) => {
  await open(page, "/fleets/gone/overview")
  await expect(page.getByText("You cannot open “gone”")).toBeVisible()
  await page.getByRole("link", { name: /Shop lab/ }).click()
  await expect(page).toHaveURL(/\/fleets\/lab\/overview$/)
  await page.goBack()
  await page.getByRole("link", { name: /Shop Production/ }).click()
  await page.evaluate(() => {
    history.pushState(null, "", "/fleets/main/nowhere")
    dispatchEvent(new PopStateEvent("popstate"))
  })
  await expect(page.getByText("Page not found")).toBeVisible()
  await page.getByRole("link", { name: "Go to the fleet overview" }).click()
  await expect(heading(page, "Fleet overview")).toBeVisible()
})

test("a page that cannot load leaves the rest of the console usable", async ({
  page,
}) => {
  await page.route("**/pages/settings.tsx*", (route) => route.abort())
  await open(page, "/")
  await page.getByRole("link", { name: "Fleet settings" }).click()
  const alert = page.getByRole("alert")
  await expect(alert).toContainText("This page did not load")
  await expect(
    alert.getByRole("button", { name: "Reload the console" })
  ).toBeVisible()
  await page.getByRole("link", { name: "Nodes", exact: true }).click()
  await expect(page.getByRole("link", { name: /east-1/ })).toBeVisible()
})

const id = (digit: string) => digit.repeat(32)
const raftNode = (digit: string, values = {}) => ({
  node: id(digit),
  disk: id(digit),
  physical_host: id(digit),
  label: `voter-${digit}`,
  server_name: `voter-${digit}.internal`,
  state: "Active",
  epoch: 1,
  operation: null,
  process: id("f"),
  isolated: false,
  voters: 1,
  ...values,
})
const replica = (member: number, values = {}) => ({
  member,
  node: id(String(member)),
  voter: true,
  matched: 900,
  recent_active: true,
  ...values,
})
const raft = {
  "/raft/status": {
    catalog_id: id("c"),
    observed_revision: 12345,
    active: null,
    placement: null,
  },
  "/raft/inventory": {
    catalog_id: id("c"),
    observed_revision: 12345,
    replica_separation: "physical_hosts",
    namespaces: [
      {
        namespace_id: id("a"),
        class: "Order",
        schema_digest: id("d"),
        managed: true,
      },
    ],
    nodes: [
      raftNode("1"),
      raftNode("2"),
      raftNode("3", { isolated: true, state: "Draining" }),
    ],
    groups: [
      {
        cluster: id("c"),
        namespace_id: id("a"),
        group: id("b"),
        incarnation: id("e"),
        lower: null,
        upper: null,
        epoch: 4,
        state: "live",
        closed_by: null,
        managed: true,
        replicas: [
          replica(1),
          replica(2),
          replica(3, { recent_active: false, matched: 12 }),
        ],
        local: {
          member: 1,
          role: "leader",
          term: 3,
          leader: 1,
          ready: true,
          applied: 900,
          committed: 900,
          persisted: 900,
          membership_revision: 2,
          retained_entries: 40,
          cells: 640,
          logical_bytes: 5 << 20,
          largest_cell: "Order:big",
          largest_cell_bytes: 1 << 20,
          hot_cell: null,
          archive_lag_entries: 0,
        },
      },
    ],
    truncated: false,
    live_samples: true,
  },
}

test("a Raft fleet shows its groups and nodes, and both open from the keyboard", async ({
  page,
}) => {
  await open(page, "/", raft)
  const attention = page.getByRole("region", { name: "Needs attention" })
  // The isolated node is not also counted as one in maintenance.
  await expect(attention.getByRole("link")).toHaveText([/Isolated nodes\s*1/])
  await page.getByRole("link", { name: "Groups & replicas" }).click()
  await expect(page.getByText("voter-3 (not active)")).toBeVisible()
  await page.getByRole("button", { name: "Open group bbbbbbbb…" }).focus()
  await page.keyboard.press("Enter")
  const group = page.getByRole("dialog", { name: /^Order bbbbbbbb/ })
  await expect(group.getByRole("row", { name: /voter-1/ })).toContainText(
    "Leader"
  )
  await expect(group.getByRole("row", { name: /voter-3/ })).toContainText("No")
  await expect(page).toHaveURL(new RegExp(`group=${id("b")}`))
  await page.keyboard.press("Escape")
  await expect(group).toHaveCount(0)

  await page.getByRole("link", { name: "Raft nodes" }).click()
  await expect(page.getByText("Catalog revision 12,345.")).toBeVisible()
  await page.getByRole("button", { name: "voter-2", exact: true }).focus()
  await page.keyboard.press("Enter")
  await expect(page.getByRole("region", { name: "voter-2" })).toBeFocused()
  // Without the permission, a control explains itself instead of failing.
  await expect(
    page.getByRole("button", { name: "Register node" })
  ).toBeDisabled()
})

test("a failed Raft probe does not pass for a fleet without nodes", async ({
  page,
}) => {
  let answers = false
  await open(page, "/fleets/main/nodes", {
    ...raft,
    "/raft/status": () =>
      answers ? raft["/raft/status"] : refuse(503, "The root is unavailable."),
    "/nodes": pageOf([]),
  })
  const alert = page.getByRole("alert")
  await expect(alert).toContainText("The root is unavailable.")
  await expect(page.getByText("No nodes yet")).toHaveCount(0)
  answers = true
  await alert.getByRole("button", { name: "Try again" }).click()
  await expect(heading(page, "Raft nodes")).toBeVisible()
})
