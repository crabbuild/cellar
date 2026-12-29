// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// What someone on call relies on: seeing what is wrong, knowing what became of a
// change, and not losing work to an expired token or a wrong click.

import { readFileSync } from "node:fs"
import type { Page, Request } from "@playwright/test"
import { expect, test } from "./fixtures"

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
/** The connection breaks, so nobody knows what the server did. */
const lost = Symbol("lost")
/** Something that an answer waits for until the test calls `release`. */
function hold() {
  let release = () => {}
  const released = new Promise<void>((resolve) => (release = resolve))
  return { released, release }
}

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
    if (reply === lost) await route.abort()
    else if (reply instanceof Response)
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

/** Waits until the page has drawn what it got. */
const drawn = (page: Page) =>
  page.evaluate(
    () =>
      new Promise((done) =>
        requestAnimationFrame(() => requestAnimationFrame(done))
      )
  )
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
  await expect(page.getByText("page 1, more follow")).toBeVisible()

  // The browser's own buttons and these two agree on the place in the list.
  await next.click()
  await expect(page.getByText("page 2, the last one")).toBeVisible()
  await page.goBack()
  await expect(page.getByText("page 1, more follow")).toBeVisible()
  await expect(previous).toBeDisabled()
  await page.goForward()
  await expect(page.getByText("page 2, the last one")).toBeVisible()
  await previous.click()
  await expect(page.getByText("page 1, more follow")).toBeVisible()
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

test("an export ends at sign-out, and saves nothing for the next person", async ({
  page,
}) => {
  const answer = hold()
  const pages: (string | null)[] = []
  await open(page, "/fleets/main/operations", {
    "/operations": async (_: Request, url: URL) => {
      const reply = { ...pageOf([operation(1)], "second"), counts: {} }
      if (url.searchParams.get("limit") !== "100") return reply
      pages.push(url.searchParams.get("cursor"))
      await answer.released
      return reply
    },
  })
  const downloads: string[] = []
  page.on("download", (file) => downloads.push(file.suggestedFilename()))
  const asked = page.waitForRequest(/limit=100/)
  await page.getByRole("button", { name: "Export CSV" }).click()
  const late = await asked
  await page.getByRole("button", { name: "Sign out" }).click()
  await expect(page.getByLabel("Dashboard access token")).toBeVisible()
  answer.release()
  await (await late.response())!.finished()
  await drawn(page)
  expect(pages).toEqual([null])
  expect(downloads).toEqual([])
  expect(await page.getByText(/^Exported/).count()).toBe(0)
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
  const report = hold()
  await open(page, "/fleets/main/sql/shop/DATABASE", {
    "/resources/action": async (request: Request) => {
      if (/late_report/.test(request.postData() ?? "")) await report.released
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
  report.release()
  await page.goBack()
  await expect(page.getByLabel("SQL statement", { exact: true })).toContainText(
    "late_report"
  )
  await expect(page.getByLabel("Query results")).toContainText("ninety-nine")
})

test("a write that still runs is not offered again after coming back", async ({
  page,
}) => {
  const write = hold()
  let writes = 0
  await open(page, "/fleets/main/sql/shop/DATABASE", {
    "/resources/action": async (request: Request) => {
      if (request.postDataJSON().command.readonly)
        return { result: { results: [] } }
      writes++
      await write.released
      return lost
    },
  })
  await page.getByLabel("Query mode").click()
  await page.getByRole("option", { name: "Read and write" }).click()
  await page
    .getByLabel("SQL statement", { exact: true })
    .fill("UPDATE stock SET left = left - 1")
  await page.getByRole("button", { name: "Run statement" }).click()
  await page.getByRole("button", { name: "Confirm operation" }).click()
  const running = page.getByRole("button", { name: "Running…" })
  await expect(running).toBeDisabled()
  await page.getByRole("link", { name: "Queues", exact: true }).click()
  await expect(heading(page, "Queues")).toBeVisible()
  await page.goBack()
  await expect(running).toBeDisabled()
  // The keyboard does not offer it either, and says why.
  await page.getByLabel("Query mode").click()
  await page.getByRole("option", { name: "Read and write" }).click()
  await page
    .getByLabel("SQL statement", { exact: true })
    .press("ControlOrMeta+Enter")
  await expect(
    page.getByText("Another statement is still running.")
  ).toBeVisible()
  await expect(page.getByRole("alertdialog")).toHaveCount(0)
  write.release()
  // The database can have the change, so the console does not call it a failure.
  await expect(page.getByLabel("Query results")).toContainText(
    "The outcome is not known"
  )
  await expect(
    page.getByRole("button", { name: "Run statement" })
  ).toBeEnabled()
  expect(writes).toBe(1)
})

test("a key list follows a change, and a late answer never replaces a newer one", async ({
  page,
}) => {
  const names = ["demo"]
  const saving = hold()
  const late = hold()
  let lists = 0
  await open(page, "/fleets/main/kv/shop/CACHE", {
    "/resources/action": async (request: Request) => {
      const { command } = request.postDataJSON()
      if (command.action === "kv_list") {
        const keys = names.map((name) => ({
          name,
          metadata: null,
          expiration: null,
        }))
        if (++lists === 1) await late.released
        return { result: { keys, complete: true } }
      }
      if (command.action === "kv_get")
        return {
          result: {
            found: true,
            revision: "2",
            tag: "text",
            value: "Back at noon",
            metadata: "null",
            expiration: null,
          },
        }
      await saving.released
      names.push(command.key)
      return { result: { ok: true }, operation: operation(1) }
    },
  })
  await page.getByRole("button", { name: "New key", exact: true }).click()
  await page.getByLabel("Key", { exact: true }).fill("banner")
  await page.getByLabel("Value", { exact: true }).fill("Back at noon")
  await page.getByRole("button", { name: "Review changes" }).click()
  await page.getByRole("button", { name: "Save changes" }).click()
  await expect(page.getByText("The change is under way.")).toBeVisible()
  // Asked for while the save still runs, this list cannot know the new key.
  const asked = page.waitForRequest((request) =>
    Boolean(request.postData()?.includes("kv_list"))
  )
  await page.getByRole("button", { name: "List keys", exact: true }).click()
  const early = await asked
  saving.release()
  const explorer = page.getByLabel("Key explorer")
  await expect(explorer).toContainText("2 keys on this page")
  await expect(explorer).toContainText("banner")
  late.release()
  await (await early.response())!.finished()
  await drawn(page)
  await expect(explorer).toContainText("2 keys on this page")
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
  const folder = page.getByRole("button", { name: "customer-81/" })
  const inner = page.getByRole("button", { name: "2026/" })
  await folder.click()
  await expect(inner).toBeVisible()
  expect(page.url()).toBe(address)
  await page.goBack()
  await expect(folder).toBeVisible()
  await expect(page.getByLabel("Prefix")).toHaveValue("")

  // The browser keeps this tab's history after sign-out, so no name may be in it.
  await page.goForward()
  await expect(inner).toBeVisible()
  expect(
    await page.evaluate(() => JSON.stringify(history.state))
  ).not.toContain("customer-81")
  await page.getByRole("button", { name: "Sign out" }).click()
  await page.getByLabel("Dashboard access token").fill("test-only-token")
  await page.getByRole("button", { name: "Connect to fleet console" }).click()
  await expect(folder).toBeVisible()
  await expect(inner).toHaveCount(0)
})

test("a slow change says that it is under way, and then what to do about it", async ({
  page,
}) => {
  const address = `http://east-1.internal:9000/${"0123456789abcdef".repeat(6)}`
  let answer = hold()
  const fail = async (what: string) => {
    await answer.released
    return {
      error: `reach the ${what} at ${address}`,
      operation: operation(1, { status: "outcome_unknown" }),
    }
  }
  const receipt = { key: "receipt-1", size: 9, etag: "e1", version: "1" }
  await open(page, "/fleets/main/queues/shop/EMAILS", {
    "/resources/action": (request: Request) => {
      const { command } = request.postDataJSON()
      if (command.operation === "info")
        return { result: { backlogCount: 7, backlogBytes: 900 } }
      if (command.action === "blob_list")
        return { result: { objects: [receipt], prefixes: [] } }
      if (command.action === "blob_get")
        return { result: { ...receipt, data_base64: btoa("Paid") } }
      return fail(command.action)
    },
    "/applications/shop/cron": (request: Request) =>
      request.method() === "POST"
        ? fail("schedule")
        : {
            application: "shop",
            deployment_revision: "r1",
            prefix: "shop",
            revision: null,
            expressions: ["0 9 * * *"],
            primary: true,
          },
  })
  const waiting = page.getByText("The change is under way.")
  const alert = page.getByRole("alert")
  // The advice comes before an error that any layer can have worded.
  const settles = async (advice: string, error: string) => {
    await expect(waiting).toBeVisible()
    await expect(alert).toHaveCount(0)
    answer.release()
    await expect(alert).toHaveText(
      `The outcome is not known${advice} See the recordError: ${error}.`
    )
    await expect(waiting).toHaveCount(0)
    // Not even an address without a place to break makes a phone scroll sideways.
    await page.setViewportSize({ width: 390, height: 844 })
    expect(
      await page.evaluate(() => document.documentElement.scrollWidth)
    ).toBeLessThanOrEqual(390)
    await page.setViewportSize({ width: 1280, height: 720 })
    answer = hold()
  }
  const confirm = (name: string) =>
    page.getByRole("alertdialog").getByRole("button", { name }).click()
  const check =
    "The change may have happened anyway. Check the result before you repeat it."

  // On a phone, the button is far below the place that shows what became of it.
  await page.setViewportSize({ width: 390, height: 600 })
  await page.getByRole("button", { name: "Pause delivery" }).click()
  await confirm("Pause delivery")
  await expect(waiting).toBeInViewport()
  await settles(check, `reach the queue at ${address}`)

  await page.getByRole("link", { name: "Blob buckets", exact: true }).click()
  await page.getByRole("link", { name: "Open workspace" }).click()
  await page.getByRole("button", { name: "receipt-1" }).click()
  await page.getByRole("button", { name: "Delete", exact: true }).click()
  await confirm("Delete object")
  await settles(check, `reach the blob_delete at ${address}`)

  await page.getByRole("link", { name: "Cron schedules", exact: true }).click()
  await page.getByRole("link", { name: "Open workspace" }).click()
  await page.getByRole("button", { name: "Edit schedules" }).click()
  await page.getByRole("button", { name: "Save schedules" }).click()
  await confirm("Confirm schedule change")
  await settles(
    "Refresh the configuration to see what is saved now.",
    `reach the schedule at ${address}`
  )
})

test("a change that fails after the operator left is reported, but not after sign-out", async ({
  page,
}) => {
  const refusal = () => refuse(403, "The queue belongs to another team.")
  const replies = [
    refusal,
    () => ({
      error: "reach the queue at http://east-1.internal:9000",
      operation: operation(1, { status: "outcome_unknown" }),
    }),
    refusal,
  ]
  const answers = replies.map(() => hold())
  let changes = 0
  await open(page, "/fleets/main/queues/shop/EMAILS", {
    "/resources/action": async (request: Request) => {
      if (request.postDataJSON().command.operation === "info")
        return { result: { backlogCount: 7, backlogBytes: 900 } }
      const index = changes++
      await answers[index].released
      return replies[index]()
    },
  })
  const change = async () => {
    const pause = { name: "Pause delivery" }
    const sent = page.waitForRequest((request) =>
      Boolean(request.postData()?.includes('"pause"'))
    )
    await page.getByRole("button", pause).click()
    await page.getByRole("alertdialog").getByRole("button", pause).click()
    return sent
  }
  const report = page.getByText(
    "shop / EMAILS in fleet main: your change was not made"
  )
  await change()
  await page.getByRole("link", { name: "Nodes", exact: true }).click()
  await expect(heading(page, "Nodes")).toBeVisible()
  answers[0].release()
  await expect(report).toBeVisible()
  await expect(page.getByText("belongs to another team")).toBeVisible()

  // A node that did not answer can have made the change.
  await page.goBack()
  await change()
  await page.getByRole("link", { name: "Nodes", exact: true }).click()
  await expect(heading(page, "Nodes")).toBeVisible()
  answers[1].release()
  await expect(
    page.getByText(
      "shop / EMAILS in fleet main: the outcome of your change is not known"
    )
  ).toBeVisible()
  // Alone, these words would read like advice to open that address.
  await expect(
    page.getByText("Error: reach the queue at http://east-1.internal:9000.")
  ).toBeVisible()

  // Whoever uses this browser next learns nothing about it.
  await page.goBack()
  const late = await change()
  await page.getByRole("button", { name: "Sign out" }).click()
  await expect(page.getByLabel("Dashboard access token")).toBeVisible()
  // A message goes by itself after a while, so these do not wait for that.
  await expect(report).toHaveCount(0, { timeout: 1000 })
  answers[2].release()
  await (await late.response())!.finished()
  await drawn(page)
  expect(await report.count()).toBe(0)
})

test("a SQL write that fails unseen is reported, and its tab keeps the failure", async ({
  page,
}) => {
  const write = hold()
  await open(page, "/fleets/main/sql/shop/DATABASE", {
    "/resources/action": async (request: Request) => {
      if (request.postDataJSON().command.readonly)
        return { result: { results: [] } }
      await write.released
      return refuse(403, "This database takes no changes from you.")
    },
  })
  await page.getByLabel("Query mode").click()
  await page.getByRole("option", { name: "Read and write" }).click()
  await page.getByRole("button", { name: "Run statement" }).click()
  await page.getByRole("button", { name: "Confirm operation" }).click()
  await page.getByRole("link", { name: "Nodes", exact: true }).click()
  await expect(heading(page, "Nodes")).toBeVisible()
  write.release()
  await expect(
    page.getByText("shop / DATABASE in fleet main: your change was not made")
  ).toBeVisible()
  await page.goBack()
  await expect(page.getByLabel("Query results")).toContainText(
    "This database takes no changes from you."
  )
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
  expect(
    await page.evaluate(() => JSON.stringify(history.state))
  ).not.toContain("ada-lovelace")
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

test.describe("with a page that cannot load", () => {
  test.use({ breaks: true })
  test("the rest of the console stays usable", async ({ page }) => {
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
})

test("what could not be read is named, and never passes for good news", async ({
  page,
}) => {
  const gaps = (items: unknown[], warning: string) => ({
    ...pageOf(items),
    warnings: [warning],
  })
  await open(page, "/", {
    "/nodes": gaps([node("east-1")], "Node west-9 has an unreadable lease."),
    "/applications": gaps([], "Application shop has an unreadable release."),
    "/operations": () => refuse(400, "The log is locked."),
  })
  const attention = page.getByRole("region", { name: "Needs attention" })
  await expect(attention.getByRole("link")).toHaveText([
    /Nodes that could not be read\s*1/,
    /Operations could not be checked/,
  ])
  await expect(page.getByText("Not everything could be read")).toBeVisible()
  await expect(page.getByText("No applications found")).toHaveCount(0)

  await page.keyboard.press("ControlOrMeta+k")
  await page
    .getByRole("combobox", { name: "Search the console" })
    .fill("no such thing")
  await expect(
    page.getByText("Some applications and nodes could not be read.")
  ).toBeVisible()
  await page.keyboard.press("Escape")

  await attention.getByRole("link", { name: /Nodes that/ }).click()
  await expect(
    page.getByText("1 node · some records could not be read")
  ).toBeVisible()
  await expect(page.getByText("Node west-9 has an")).toBeVisible()
})

test("open files show a limit that exists, and nothing when no one counted", async ({
  page,
}) => {
  const nodes = [
    node("capped-1", { open_fds: 512, fd_limit: 1024 }),
    // What an unlimited process reports, and what a host that cannot count does.
    node("endless-1", { open_fds: 512, fd_limit: 2 ** 63 }),
    node("uncounted-1", { open_fds: 0, fd_limit: 2 ** 63 }),
  ]
  await open(page, "/fleets/main/nodes", {
    "/nodes": pageOf(nodes),
    ...Object.fromEntries(nodes.map((one) => [`/nodes/${one.id}`, one])),
  })
  for (const [id, files] of [
    ["capped-1", "512 of 1,024"],
    ["endless-1", "512 · no limit"],
    ["uncounted-1", null],
  ] as const) {
    await page.getByRole("link", { name: id }).click()
    await expect(heading(page, id)).toBeVisible()
    await expect(page.getByText("Memory · RSS")).toBeVisible()
    const row = page.getByText("Open files", { exact: true })
    if (files) {
      await expect(row).toBeVisible()
      await expect(page.getByText(files, { exact: true })).toBeVisible()
    } else await expect(row).toHaveCount(0)
    await page.getByRole("link", { name: "Nodes", exact: true }).first().click()
    await expect(heading(page, "Nodes")).toBeVisible()
  }
})

test("a fleet that answers slowly never shows what the last one had", async ({
  page,
}) => {
  const lab = hold()
  const logOf = (target: string) => ({
    ...pageOf([operation(1, { target })]),
    counts: { succeeded: 1 },
  })
  await open(page, "/fleets/main/operations", {
    "/operations": logOf("shop/PRODUCTION"),
    "/fleets/lab/operations": async () => {
      await lab.released
      return logOf("shop/STAGING")
    },
  })
  const last = page.getByText("shop/PRODUCTION")
  await expect(last).toBeVisible()
  await page.getByLabel("Select fleet").click()
  await page.getByRole("option", { name: /Shop lab/ }).click()
  await expect(page).toHaveURL(/\/fleets\/lab\/operations$/)
  await expect(page.getByRole("status", { name: "Loading" })).toBeVisible()
  await expect(last).toHaveCount(0)
  // An export now would put these records under the name of the other fleet.
  await expect(page.getByRole("button", { name: "Export CSV" })).toBeDisabled()
  lab.release()
  await expect(page.getByText("shop/STAGING")).toBeVisible()
})

test("a lost reply is no refusal, and the log is read again to find out", async ({
  page,
}) => {
  const log: unknown[] = []
  let answer: unknown = lost
  await open(page, "/fleets/main/operations", {
    "/operations": () => ({ ...pageOf(log), counts: {} }),
    "/nodes/east-1": node("east-1"),
    "/nodes/east-1/action": (request: Request) => {
      const { action, operation_id } = request.postDataJSON()
      if (action === "state")
        return {
          result: {
            generation: "east-1-boot",
            authoritative: true,
            fleet_ready: true,
            draining: false,
            observed_at: now,
            capabilities: { balancing: true, reload: true },
            deployment: null,
          },
        }
      log.push(operation(1, { id: operation_id, action, target: "east-1" }))
      return answer
    },
  })
  const alert = page.getByRole("alert")
  const reload = async () => {
    await page.getByRole("button", { name: "Reload deployment" }).click()
    await page.getByRole("button", { name: "Confirm node action" }).click()
  }
  await expect(heading(page, "Operations")).toBeVisible()
  await page.getByRole("link", { name: "Nodes", exact: true }).click()
  await page.getByRole("link", { name: /east-1/ }).click()
  await page.getByRole("button", { name: "Inspect live state" }).click()
  await reload()
  await expect(alert).toContainText("The outcome is not known")
  await alert.getByRole("link", { name: "Open Operations" }).click()
  await expect(page.getByRole("row", { name: /Reload.*east-1/ })).toBeVisible()

  answer = refuse(403, "This node belongs to another team.")
  await page.goBack()
  await page.getByRole("button", { name: "Inspect live state" }).click()
  await reload()
  await expect(alert).toContainText("The change was not made")
  await expect(alert).toContainText("This node belongs to another team.")

  answer = {
    result: { outcome: "unchanged", version: "v1" },
    operation: operation(1),
  }
  await reload()
  await expect(alert).toContainText("The node already runs deployment v1.")
  await alert.getByRole("link", { name: "See the record" }).click()
  await expect(page).toHaveURL(new RegExp(`search=${operation(1).id}`))
})

test("a cell is reread with its owner, and its eviction stays explained", async ({
  page,
}) => {
  const cell = {
    scope: "Order:order-42",
    class: "Order",
    kind: "application",
    owner: "east-1" as string | null,
    epoch: 3,
    observed_at: now,
  }
  let healthy = true
  await open(page, "/fleets/main/cells/Order%3Aorder-42", {
    "/cells/Order:order-42": () => cell,
    "/nodes/east-1": () =>
      healthy
        ? node("east-1", { pressured: true })
        : refuse(400, "The bucket did not answer."),
    "/nodes/east-1/action": () => {
      if (cell.epoch === 4)
        return { result: { completed: true, outcome: "already_absent" } }
      cell.owner = null
      return lost
    },
  })
  const refresh = page.getByRole("button", { name: "Refresh", exact: true })
  await expect(page.getByText("Memory pressure")).toBeVisible()
  healthy = false
  await refresh.click()
  await expect(page.getByText("Health not refreshed")).toBeVisible()
  healthy = true
  await refresh.click()
  await expect(page.getByText("Health not refreshed")).toHaveCount(0)

  await page.getByRole("button", { name: "Evict cell", exact: true }).click()
  await page.getByRole("button", { name: "Confirm eviction" }).click()
  await expect(page.getByText("None now. The next request")).toBeVisible()
  await expect(page.getByRole("alert")).toContainText(
    "The outcome is not known"
  )

  Object.assign(cell, { owner: "east-1", epoch: 4 })
  await refresh.click()
  await page.getByRole("button", { name: "Evict cell", exact: true }).click()
  await page.getByRole("button", { name: "Confirm eviction" }).click()
  await expect(page.getByRole("alert")).toHaveText(
    "The cell was not running, so there was nothing to evict."
  )
})

test("a cell never shows the bindings of the cell before", async ({ page }) => {
  const cell = (scope: string) => ({
    scope,
    class: scope.split(":")[0],
    kind: "application",
    owner: "east-1",
    epoch: 3,
    observed_at: now,
    error: null,
  })
  await open(page, "/fleets/main/cells/Order%3A1", {
    "/applications": pageOf([
      {
        ...shop,
        bindings: [
          { ...binding("ORDERS", "sql"), scope: "Order:1" },
          { ...binding("CUSTOMERS", "sql"), scope: "Customer:1" },
        ],
      },
    ]),
    "/nodes/east-1": node("east-1"),
    "/cells/Order:1": cell("Order:1"),
    "/cells/Customer:1": cell("Customer:1"),
  })
  const bindings = page.getByRole("region", { name: "Bindings for this cell" })
  await expect(heading(page, "Order:1")).toBeVisible()
  await expect(bindings).toContainText("ORDERS")
  await page.keyboard.press("ControlOrMeta+k")
  await page
    .getByRole("combobox", { name: "Search the console" })
    .fill("Customer:1")
  await page.keyboard.press("Enter")
  await expect(heading(page, "Customer:1")).toBeVisible()
  await expect(bindings).toContainText("CUSTOMERS")
  await page.goBack()
  await expect(heading(page, "Order:1")).toBeVisible()
  await expect(bindings).toHaveCount(1)
  await expect(bindings).toContainText("ORDERS")
})

test("a failed probe says so, and a late one says nothing on another node's page", async ({
  page,
}) => {
  const answer = hold()
  await open(page, "/fleets/main/nodes/east-1", {
    "/nodes/east-1": node("east-1"),
    "/nodes/west-1": node("west-1"),
    "/nodes/west-1/probe": refuse(400, "reach the node at http://west-1"),
    "/nodes/east-1/probe": async () => {
      await answer.released
      return {}
    },
  })
  const probe = page.getByRole("button", { name: "Run signed probe" })
  const visit = async (name: string) => {
    await page.keyboard.press("ControlOrMeta+k")
    await page.getByRole("combobox", { name: "Search the console" }).fill(name)
    await page.getByRole("option", { name }).click()
    await expect(heading(page, name)).toBeVisible()
  }
  await expect(heading(page, "east-1")).toBeVisible()
  // After this, the console knows both nodes and shows either at once.
  await visit("west-1")
  await probe.click()
  await expect(page.getByText("The signed probe failed")).toBeVisible()
  await expect(page.getByText("Error: reach the node at")).toBeVisible()

  await visit("east-1")
  const asked = page.waitForRequest(/east-1\/probe$/)
  await probe.click()
  const late = await asked
  await visit("west-1")
  await expect(probe).toBeEnabled()
  answer.release()
  await (await late.response())!.finished()
  await drawn(page)
  expect(await page.getByText(/confirmed this node/).count()).toBe(0)
})

test("a button in a search form does only what it says", async ({ page }) => {
  await open(page, "/fleets/main/outboxes?prefix=Order%3A&cursor=more", {
    "/cells": pageOf([]),
  })
  const prefix = page.getByLabel("Cell scope prefix")
  await prefix.fill("Customer:")
  await page.getByRole("button", { name: "First page" }).click()
  await expect(page).toHaveURL(/\/outboxes\?prefix=Order%3A$/)
  await prefix.press("Enter")
  await expect(page).toHaveURL(/\/outboxes\?prefix=Customer%3A$/)
})

/** Answers for the workflow CHECKOUT. `asked` holds every command. */
function workflow(
  asked: Record<string, unknown>[],
  answer: (instance: string, operation: string) => unknown
) {
  return async (request: Request) => {
    const { action, instance, command } = request.postDataJSON().command
    asked.push({ action, instance, ...command })
    const special = await answer(instance, command?.operation)
    if (special) return special
    if (action === "workflow_list")
      return {
        result: pageOf(
          ["order-1", "order-2"].map((instanceId) => ({
            instanceId,
            status: "running",
            createdMs: now,
            generation: "run-1",
          }))
        ),
      }
    if (command.operation === "history")
      return {
        result: {
          instanceId: instance,
          cursor: 0,
          done: true,
          definitions: {},
          events: [
            {
              eventId: 1,
              timestamp: now,
              instanceId: instance,
              generation: "run-1",
              type: "workflow_started",
            },
          ],
        },
      }
    return command.operation === "status"
      ? {
          result: {
            instanceId: instance,
            status: "running",
            generation: "run-1",
          },
        }
      : { result: null, operation: { id: "0".repeat(32), status: "succeeded" } }
  }
}

test("a workflow page shows the present state of what was asked for last", async ({
  page,
}) => {
  const asked: Record<string, unknown>[] = []
  const slow = hold()
  let status = "running"
  await open(page, "/fleets/main/workflows/shop/CHECKOUT", {
    "/resources/action": workflow(asked, async (instance, operation) => {
      if (instance === "order-1" && operation === "history") await slow.released
      if (operation === "status")
        return { result: { instanceId: instance, status, generation: "run-1" } }
    }),
  })
  const region = page.getByRole("region", { name: "Instance", exact: true })
  await page.getByRole("button", { name: "Load instances" }).click()
  await page.getByRole("button", { name: "order-1", exact: true }).click()
  await expect(region).toContainText("Running")
  await page.getByRole("button", { name: "order-2", exact: true }).click()
  await expect(page.getByLabel("Instance ID")).toHaveValue("order-2")
  await expect(region).toContainText("Running")
  // Back at the first one, only an answer from now will do.
  status = "complete"
  await page.getByRole("button", { name: "order-1", exact: true }).click()
  await expect(region).toContainText("Complete")

  // Two executions at once: the one that was asked for last stays on screen.
  const explorer = page.getByLabel("Workflow execution explorer")
  await page.getByRole("button", { name: "View execution of order-1" }).click()
  await page.getByRole("button", { name: "View execution of order-2" }).click()
  await expect(explorer).toContainText("order-2 · 1 loaded events")
  const late = page.waitForResponse((response) =>
    /"order-1".*"history"/.test(response.request().postData() ?? "")
  )
  slow.release()
  await late
  await expect(explorer).toContainText("order-2 · 1 loaded events")

  // The list of an earlier visit is not shown as the present one.
  await page.getByRole("link", { name: "Queues", exact: true }).click()
  await expect(heading(page, "Queues")).toBeVisible()
  await page.goBack()
  await page.getByRole("button", { name: "Load instances" }).click()
  await expect(page.getByText("2 loaded · the complete list")).toBeVisible()
  expect(asked.filter(({ action }) => action === "workflow_list")).toHaveLength(
    2
  )
})

test("starting an instance opens it, unless the operator has moved on", async ({
  page,
}) => {
  const asked: Record<string, unknown>[] = []
  const starts = [hold(), hold()]
  let started = 0
  await open(page, "/fleets/main/workflows/shop/CHECKOUT", {
    "/resources/action": workflow(asked, async (_, operation) => {
      if (operation === "start") await starts[started++].released
    }),
  })
  const instance = page.getByLabel("Instance ID")
  const start = async (id: string) => {
    await page.getByRole("button", { name: "Start instance…" }).click()
    const dialog = page.getByRole("dialog", { name: "Start an instance" })
    await dialog.getByLabel("ID", { exact: true }).fill(id)
    await dialog.getByRole("button", { name: "Start instance" }).click()
    await expect(dialog).toHaveCount(0)
  }
  await start("order-8")
  starts[0].release()
  await expect(page.getByText("order-8 was started")).toBeVisible()
  await expect(instance).toHaveValue("order-8")

  await start("order-9")
  await instance.fill("order-1")
  await page.getByRole("button", { name: "Inspect instance" }).click()
  starts[1].release()
  await expect(page.getByText("order-9 was started")).toBeVisible()
  await expect(instance).toHaveValue("order-1")
})

test("a refused payload is kept, and signing out asks before it is lost", async ({
  page,
}) => {
  await open(page, "/fleets/main/workflows/shop/CHECKOUT", {
    "/resources/action": workflow([], (_, operation) =>
      operation === "start"
        ? refuse(400, "The parameters do not fit this workflow.")
        : null
    ),
  })
  const form = page.getByRole("dialog", { name: "Start an instance" })
  const id = form.getByLabel("ID", { exact: true })
  const parameters = form.getByLabel("Parameters (JSON)")
  await page.getByRole("button", { name: "Start instance…" }).click()
  await id.fill("order-7")
  await parameters.fill('{"items": 3}')
  await form.getByRole("button", { name: "Start instance" }).click()
  await expect(page.getByText("The change was not made")).toBeVisible()

  await page.getByRole("button", { name: "Sign out" }).click()
  const ask = page.getByRole("alertdialog", {
    name: "Sign out without saving?",
  })
  await expect(ask).toContainText("A payload for a workflow is not sent.")
  await ask.getByRole("button", { name: "Stay signed in" }).click()
  await page.getByRole("button", { name: "Start instance…" }).click()
  await expect(id).toHaveValue("order-7")
  await expect(parameters).toHaveValue('{"items": 3}')
  await form.getByRole("button", { name: "Cancel" }).click()

  await page.getByRole("button", { name: "Sign out" }).click()
  await ask.getByRole("button", { name: "Discard and sign out" }).click()
  await expect(page.getByLabel("Dashboard access token")).toBeVisible()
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

/** The Raft fleet for someone who can change it. */
const operators = {
  ...raft,
  "/session": {
    ...session,
    grants: {
      ...session.grants,
      main: [
        ...session.grants.main,
        "fleet_maintenance",
        "fleet_capacity",
        "fleet_topology",
        "fleet_evacuate",
        "fleet_cancel",
      ],
    },
  },
}

test("a Raft change names its target, and keeps its request until it is settled", async ({
  page,
}) => {
  const sent: string[] = []
  await open(page, `/fleets/main/nodes?node=${id("2")}`, {
    ...operators,
    [`/raft/nodes/${id("2")}/prepare-maintenance`]: (request: Request) => {
      sent.push(request.postData() ?? "")
      return sent.length === 1 ? lost : { phase: "fenced" }
    },
  })
  const prepare = page.getByRole("button", { name: "Prepare maintenance" })
  const dialog = page.getByRole("dialog", {
    name: "Prepare planned maintenance",
  })
  await prepare.click()
  await expect(dialog).toContainText(/Fleet: main · Shop.*Production/)
  await expect(dialog).toContainText(`Node: voter-2 (${id("2")})`)
  await expect(dialog).toContainText(`Process: ${id("f")}`)
  await expect(dialog).toContainText("Catalog: cccccccc… at revision 12,345")
  await dialog.getByRole("button", { name: "Submit" }).click()
  await expect(dialog.getByRole("alert")).toContainText(
    "The outcome is not known"
  )

  // The request survives a closed dialog and another page, but not a sign-out.
  await page.keyboard.press("Escape")
  await page.getByRole("button", { name: "Sign out" }).click()
  const ask = page.getByRole("alertdialog", {
    name: "Sign out without saving?",
  })
  await expect(ask).toContainText("“Prepare planned maintenance” was sent")
  await ask.getByRole("button", { name: "Stay signed in" }).click()
  await page.getByRole("link", { name: "Groups & replicas" }).click()
  await expect(heading(page, "Cell groups")).toBeVisible()
  await page.goBack()
  await prepare.click()
  await dialog.getByRole("button", { name: "Retry unchanged" }).click()
  await expect(dialog).toContainText("fenced")
  expect(sent[1]).toBe(sent[0])

  // Once it is settled, the next request is a new one.
  await page.keyboard.press("Escape")
  await prepare.click()
  await dialog.getByRole("button", { name: "Submit" }).click()
  await expect(dialog).toContainText("fenced")
  const [, second, third] = sent.map((body) => JSON.parse(body))
  expect(third.operation.request_id).toMatch(/^[a-f0-9]{32}$/)
  expect(third.operation.request_id).not.toBe(second.operation.request_id)
})

test("a refused Raft request says so, and waking repeats the plan of the park", async ({
  page,
}) => {
  const base = `/raft/namespaces/${id("a")}/parks/${id("9")}`
  const parked: unknown[] = []
  await open(page, "/fleets/main/raft/operations", {
    ...operators,
    [`${base}/park`]: (request: Request) => {
      parked.push(request.postDataJSON())
      return parked.length === 1
        ? new Response(
            JSON.stringify({
              error: {
                code: "revision_changed",
                outcome: "not_submitted",
                message: "The catalog changed. Read it again.",
              },
            }),
            { status: 503 }
          )
        : { state: "parked" }
    },
    [`${base}/wake`]: (request: Request) => {
      expect(request.postDataJSON()).toEqual(parked[1])
      return { state: "live" }
    },
  })
  await page.getByLabel("Live group").click()
  await page.getByRole("option", { name: /^bbbbbbbb/ }).click()
  await page.getByLabel("Operation ID (blank for a new one)").fill(id("9"))
  const dialog = page.getByRole("dialog")
  await page.getByRole("button", { name: "Park", exact: true }).click()
  await expect(dialog).toContainText(`Group: ${id("b")}`)
  await expect(dialog).toContainText(`Operation: ${id("9")}`)
  await dialog.getByRole("button", { name: "Submit" }).click()
  await expect(dialog.getByRole("alert")).toContainText(
    "The change was not made"
  )
  await expect(dialog.getByRole("alert")).toContainText("revision_changed")
  // The log knows the request by its ID, and would refuse another text for it.
  const text = dialog.getByLabel("Request (JSON)")
  const built = await text.inputValue()
  await text.fill(built.replace("12345", "12346"))
  await expect(dialog).toContainText("it also needs a new request_id")
  await text.fill(built)
  // It is settled, so the next one is built from what the page shows by then.
  await page.keyboard.press("Escape")
  await page.getByRole("button", { name: "Park", exact: true }).click()
  await dialog.getByRole("button", { name: "Submit" }).click()
  await expect(dialog).toContainText("parked")
  expect(parked[1]).not.toEqual(parked[0])
  await page.keyboard.press("Escape")

  await page.getByRole("button", { name: "Wake", exact: true }).click()
  await dialog.getByRole("button", { name: "Submit" }).click()
  await expect(dialog).toContainText('"live"')
})

test("a later refusal does not settle a Raft request whose reply got lost", async ({
  page,
}) => {
  const sent: string[] = []
  await open(page, `/fleets/main/nodes?node=${id("2")}`, {
    ...operators,
    // The first try went through, so this node cannot be evacuated once more.
    "/raft/inventory": () => ({
      ...raft["/raft/inventory"],
      nodes: [
        raftNode("1"),
        raftNode("2", sent.length ? { state: "Draining" } : {}),
      ],
    }),
    [`/raft/nodes/${id("2")}/evacuate`]: (request: Request) => {
      sent.push(request.postData() ?? "")
      if (sent.length === 1) return lost
      return token(request) === "Bearer renewed"
        ? { phase: "draining" }
        : refuse(401, "invalid token")
    },
  })
  const evacuate = page.getByRole("button", { name: "Evacuate", exact: true })
  const dialog = page.getByRole("dialog", { name: "Evacuate node" })
  const failure = dialog.getByRole("alert")
  await evacuate.click()
  await dialog.getByRole("button", { name: "Submit" }).click()
  await expect(failure).toContainText("The outcome is not known")
  await dialog.getByRole("button", { name: "Retry unchanged" }).click()
  const again = page.getByRole("dialog", { name: "Sign in again" })
  await again.getByLabel("Dashboard access token").fill("renewed")
  await again.getByRole("button", { name: "Continue" }).click()
  await expect(again).toHaveCount(0)
  await expect(failure).toContainText("The outcome is not known")
  await expect(failure).toContainText("an earlier one may have gone through")
  // Another text under the same IDs could not find out what happened.
  await expect(dialog.getByLabel("Request (JSON)")).not.toBeEditable()
  await expect(dialog).toContainText("The request stays as you sent it")

  await page.keyboard.press("Escape")
  await expect(evacuate).toBeDisabled()
  await page.getByRole("button", { name: "Sign out" }).click()
  const ask = page.getByRole("alertdialog", {
    name: "Sign out without saving?",
  })
  await expect(ask).toContainText("“Evacuate node” was sent")
  await ask.getByRole("button", { name: "Stay signed in" }).click()
  await page
    .getByRole("button", { name: "Open the request “Evacuate node”" })
    .click()
  await dialog.getByRole("button", { name: "Retry unchanged" }).click()
  await expect(dialog).toContainText("draining")
  expect(sent).toEqual([sent[0], sent[0], sent[0]])
})

test("the outcome of a Raft change stays when the change takes its button away", async ({
  page,
}) => {
  let tries = 0
  await open(page, "/fleets/main/raft/operations", {
    ...operators,
    "/raft/status": () => ({
      ...raft["/raft/status"],
      active: tries
        ? null
        : {
            operation_id: id("7"),
            phase: "running",
            principal: "builder",
            keep: [id("1"), id("2")],
            converged: false,
            terminal: null,
            admitted_movements: 1,
            applied_revision: 12001,
            observed_revision: 12345,
          },
    }),
    [`/raft/operations/${id("7")}/cancel`]: () =>
      ++tries === 1 ? lost : { phase: "cancelled" },
  })
  const dialog = page.getByRole("dialog", { name: "Cancel topology operation" })
  await page.getByRole("button", { name: "Cancel operation" }).click()
  await dialog.getByRole("button", { name: "Submit" }).click()
  await expect(page.getByText("No active topology operation")).toBeVisible()
  await expect(dialog.getByRole("alert")).toContainText(
    "The outcome is not known"
  )
  await page.keyboard.press("Escape")
  await expect(dialog).toHaveCount(0)
  await expect(
    page.getByRole("button", { name: "Cancel operation" })
  ).toHaveCount(0)
  const notice = page
    .getByRole("alert")
    .filter({ hasText: "The outcome of a request is not known" })
  await expect(notice).toContainText(`Operation: ${id("7")}`)
  await notice.getByRole("button").click()
  await dialog.getByRole("button", { name: "Retry unchanged" }).click()
  await expect(dialog).toContainText("cancelled")
  await page.keyboard.press("Escape")
  await expect(dialog).toHaveCount(0)
  await expect(notice).toHaveCount(0)
})

test("a Raft change that ends unseen is reported, but not after sign-out", async ({
  page,
}) => {
  const answers = [hold(), hold()]
  let tries = 0
  await open(page, `/fleets/main/nodes?node=${id("2")}`, {
    ...operators,
    [`/raft/nodes/${id("2")}/evacuate`]: async () => {
      await answers[tries++].released
      return refuse(502, "The console got no answer.")
    },
  })
  const dialog = page.getByRole("dialog", { name: "Evacuate node" })
  const report = page.getByText(/^Evacuate node in fleet main: /)
  await page.getByRole("button", { name: "Evacuate", exact: true }).click()
  await dialog.getByRole("button", { name: "Submit" }).click()
  await page.keyboard.press("Escape")
  await page.getByRole("link", { name: "Groups & replicas" }).click()
  await expect(heading(page, "Cell groups")).toBeVisible()
  answers[0].release()
  await expect(report).toHaveText(/the outcome is not known$/)

  await page.goBack()
  await page
    .getByRole("button", { name: "Open the request “Evacuate node”" })
    .click()
  const asked = page.waitForRequest(/evacuate$/)
  await dialog.getByRole("button", { name: "Retry unchanged" }).click()
  const late = await asked
  await page.keyboard.press("Escape")
  await page.getByRole("button", { name: "Sign out" }).click()
  await page.getByRole("button", { name: "Discard and sign out" }).click()
  await expect(page.getByLabel("Dashboard access token")).toBeVisible()
  // A message goes by itself after a while, so these do not wait for that.
  await expect(report).toHaveCount(0, { timeout: 1000 })
  answers[1].release()
  await (await late.response())!.finished()
  await drawn(page)
  expect(await report.count()).toBe(0)
})
