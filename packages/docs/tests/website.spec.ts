// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { readFileSync } from "node:fs";
import { test, expect, type Page } from "@playwright/test";
import AxeBuilder from "@axe-core/playwright";

// WebKit on macOS uses Option-Tab to include links and buttons in the
// keyboard traversal order with the default system settings.
function tabKey(browserName: string) {
  return browserName === "webkit" && process.platform === "darwin"
    ? "Alt+Tab"
    : "Tab";
}

async function choose(page: Page, label: string, text: string) {
  const trigger = page.getByRole("combobox", { name: label });
  await trigger.click();
  const option = page.getByRole("option", { name: text, exact: true });
  await expect(option).toBeInViewport();
  await option.click();
  await expect(trigger).toHaveText(text);
}

test("home shows independent group failures and publication", async ({
  page,
}) => {
  await page.goto("/");
  const map = page.locator(".fleet-map");
  await map.getByRole("button", { name: "Server A" }).click();
  await expect(map).toContainText("All groups can reply");
  await map.getByRole("button", { name: "Server B" }).click();
  await expect(map).toContainText("2 of 3 groups can reply");
  await expect(map.getByRole("status")).toContainText(
    "Fewer than two voters remain for Carts",
  );
  await map.getByRole("switch").click();
  await expect(map).toContainText("Waiting for durable publication");
  await map.getByRole("button", { name: "Reset" }).click();
  await expect(map).toContainText("All groups can reply");
});

test("the quickstart keeps the theme selected on the homepage", async ({
  page,
}) => {
  await page.goto("/");
  await page.getByLabel("Toggle theme").click();
  await expect(page.locator("html")).toHaveClass(/dark/);
  await page.getByRole("link", { name: "Get started", exact: true }).click();
  await expect(page).toHaveURL(/#quickstart$/);
  await expect(page.locator("#quickstart h2")).toBeInViewport();
  await page.getByRole("link", { name: "Open the cart guide" }).click();
  await expect(page).toHaveURL(/\/docs\/examples\/bindings\/#shopping-cart$/);
  await expect(page.locator("#shopping-cart")).toBeInViewport();
  await expect(page.locator("html")).toHaveClass(/dark/);
  await page.goto("/docs/start/quickstart/");
  await expect(page).toHaveURL(/\/docs\/start\/quickstart\/$/);
  await expect(page.locator("h1")).toHaveText("Run your first cell");
  await expect(page.locator("html")).toHaveClass(/dark/);
  await expect(page.locator("pre").first()).toContainText(
    "dev examples/native-counter",
  );
});

test("homepage links the Cellule runtime to its guides and routing demo", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/");
  const search = page.getByRole("button", { name: "Search docs" });
  await expect(search).toBeEnabled();
  const network = page.getByRole("navigation", {
    name: "Explore Cellule architecture",
  });
  const hub = network.getByRole("link", { name: "Try routing requests" });
  const center = await hub.boundingBox();
  if (!center) throw Error("Missing center link");
  for (const [name, slug] of [
    ["HTTP", "primitives/http"],
    ["RPC", "primitives/rpc"],
    ["Routing", "architecture/routing-flow"],
    ["SQLite", "primitives/cell-storage"],
    ["KV", "primitives/kv"],
    ["Blobs", "primitives/blob"],
    ["Alarms", "primitives/alarms"],
    ["Queues", "primitives/queue"],
    ["Workflows", "primitives/workflow"],
    ["Multi-Raft", "architecture/multi-raft"],
    ["Durability", "durability"],
    ["Recovery", "operate/recovery"],
  ]) {
    const link = network.getByRole("link", { name, exact: true });
    await expect(link).toBeInViewport({ ratio: 0.95 });
    await expect(link).toHaveAttribute("href", "/docs/" + slug + "/");
    const target = await link.boundingBox();
    if (!target) throw Error("Missing " + name);
    expect(
      target.x + target.width <= center.x ||
        target.x >= center.x + center.width,
      name,
    ).toBe(true);
  }
  await hub.click();
  await expect(page).toHaveURL(/\/#cells$/);
  await expect(
    page.locator("#cells").getByRole("button", { name: "Add book" }),
  ).toBeInViewport();
  await page.goBack();
  await expect(page.locator("#use-cases")).toBeVisible();
  await network.getByRole("link", { name: "SQLite" }).click();
  await expect(page).toHaveURL(/\/docs\/primitives\/cell-storage\/$/);
});

test("hero guides mirror each other around the stack on both layouts", async ({
  page,
}) => {
  await page.goto("/");
  const network = page.getByRole("navigation", {
    name: "Explore Cellule architecture",
  });
  for (const width of [390, 840, 841, 1440]) {
    await page.setViewportSize({ width, height: 900 });
    const points = await network.getByRole("link").evaluateAll((links) =>
      links.map((link) => {
        const { x, y, width, height } = link.getBoundingClientRect();
        return { x: x + width / 2, y: y + height / 2 };
      }),
    );
    const [hub, ...guides] = points;
    expect(guides).toHaveLength(12);
    for (const { x, y } of guides) {
      // Allow for subpixel rounding of the mirrored grid tracks.
      expect(
        guides.some(
          (p) => Math.abs(p.x + x - 2 * hub.x) < 1 && Math.abs(p.y - y) < 1,
        ),
      ).toBe(true);
      expect(
        guides.some(
          (p) => Math.abs(p.y + y - 2 * hub.y) < 1 && Math.abs(p.x - x) < 1,
        ),
      ).toBe(true);
    }
  }
});

test("hero guides highlight one wire and explain the focused primitive", async ({
  page,
  browserName,
}) => {
  const tab = tabKey(browserName);
  await page.goto("/");
  const map = page.getByRole("navigation", {
    name: "Explore Cellule architecture",
  });
  const link = map.getByRole("link", { name: "HTTP", exact: true });
  const hubLink = map.getByRole("link", { name: "Try routing requests" });
  await expect(hubLink).toHaveAccessibleName(
    "Try routing requests to named cells",
  );
  await expect(hubLink).toHaveText("");
  await hubLink.focus();
  await page.keyboard.press(tab);
  await expect(link).toBeFocused();
  await expect(link).toHaveAccessibleDescription("Handle an HTTP request");
  await expect(map.locator(".guide-hint:visible")).toHaveText(
    "Handle an HTTP request",
  );
  await page.keyboard.press(tab);
  await expect(map.locator(".guide-hint:visible")).toHaveText(
    "Call a method on another cell",
  );
  await expect(
    map.locator(".guide-trace:has(a:focus) .wire:visible"),
  ).toHaveCSS("opacity", "1");
  const hub = await map.locator(".cell-hub svg").first().boundingBox();
  const hint = await map.locator(".guide-hint:visible").boundingBox();
  if (!hub || !hint) throw Error("Missing hub or guide hint");
  expect(hint.y).toBeGreaterThan(hub.y + hub.height);
});

test("homepage chapters stay in the document during keyboard navigation and scrolling", async ({
  page,
}) => {
  await page.goto("/");
  const index = page.getByRole("navigation", { name: "On this page" });
  const handlers = index.getByRole("link", { name: "Handlers" });
  await handlers.focus();
  await handlers.press("Enter");
  await expect(page).toHaveURL(/#handlers$/);
  await expect(handlers).toHaveAttribute("aria-current", "location");
  await expect(
    page.getByRole("heading", { name: "Write a cart handler." }),
  ).toBeInViewport();
  await page
    .locator("#handlers")
    .getByRole("button", { name: "Python" })
    .click();
  await expect(page).toHaveURL(/#example-code-1$/);
  await page.reload();
  await expect(page.locator("#handlers pre")).toContainText("except Conflict");
  await page.locator("#quickstart").evaluate((el) => el.scrollIntoView());
  await expect(index.getByRole("link", { name: "Quickstart" })).toHaveAttribute(
    "aria-current",
    "location",
  );
  await expect(page.locator("#quickstart pre:visible")).toHaveCount(3);
  await expect(page).toHaveURL(/#example-code-1$/);
  await expect(
    page
      .locator("main > section:visible")
      .evaluateAll((nodes) => nodes.map((n) => n.id)),
  ).resolves.toEqual([
    "overview",
    "cells",
    "handlers",
    "quickstart",
    "recipes",
    "alarms",
    "connections",
    "placement",
    "fleet",
    "durability",
    "use-cases",
    "guides",
  ]);
  await page.getByRole("link", { name: "Back to top" }).click();
  await expect(page.locator("h1")).toBeInViewport();
});

test("the walkthrough links to each chapter in reading order", async ({
  page,
}) => {
  await page.goto("/");
  const map = page.getByRole("navigation", { name: "Homepage walkthrough" });
  const chapters = await page
    .locator("main > section")
    .evaluateAll((rows) => rows.map((el) => "#" + el.id));
  await expect(
    map
      .locator("a")
      .evaluateAll((links) => links.map((a) => a.getAttribute("href"))),
  ).resolves.toEqual(chapters.slice(1, -2));
  await page.evaluate(() => document.fonts.ready);
  const linkTops = await map
    .getByRole("link")
    .evaluateAll((links) =>
      links.map((link) => link.getBoundingClientRect().top),
    );
  expect(Math.max(...linkTops) - Math.min(...linkTops)).toBeLessThan(1);
  await map.getByRole("link", { name: "Alarms" }).click();
  await expect(page.locator("#alarms h2")).toBeInViewport();
  const alarm = page.locator("#alarms");
  await expect(alarm.locator("pre")).toContainText('tx.put_json("done"');
  const state = alarm.getByRole("status");
  await alarm.getByRole("button", { name: "Restart host" }).click();
  await expect(state).toContainText("still holds");
  await alarm
    .getByRole("button", { name: "Deliver alarm", exact: true })
    .click();
  await expect(alarm).toContainText("done = 1");
  await alarm.getByRole("button", { name: "Redeliver alarm" }).click();
  await expect(state).toContainText("skips the update");
  await expect(alarm).toContainText("done = 1");
  await alarm.getByRole("button", { name: "Reset" }).click();
  await expect(alarm).toContainText("Pending");
});

test("the room keeps its count across a simulated restart and a change of SDK", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/#connections");
  const room = page.locator("#connections");
  const send = room.getByRole("button", { name: "Send message" });
  const echo = room.getByText("Echo", { exact: true });
  await expect(echo).toBeVisible();
  await send.click();
  await room.getByRole("button", { name: "Restart", exact: true }).click();
  await expect(send).toHaveCount(0);
  await expect(echo).toBeHidden();
  await expect(room.getByText("Offline")).toBeVisible();
  await expect(room).toContainText("count = 1");
  await room.getByRole("combobox", { name: "Language Rust" }).click();
  await page.getByRole("option", { name: "Python", exact: true }).click();
  await expect(room.locator("pre").first()).toContainText(
    "examples/streaming/project-python.json",
  );
  await room.getByRole("button", { name: "Reconnect" }).click();
  await expect(echo).toBeVisible();
  await expect(room).toContainText("count = 1");
  await send.click();
  await expect(room.getByRole("status")).toContainText('{"messages":2}');
  await expect(page.locator("#quickstart pre").first()).toContainText(
    "examples/bindings/project-python.json",
  );
});

test("directory and failover show the same cell and current leader", async ({
  page,
}) => {
  await page.setViewportSize({ width: 360, height: 800 });
  await page.goto("/#placement");
  const directory = page.locator("#placement");
  const map = page.locator("#fleet");
  await directory.getByRole("button", { name: /Cart 43/ }).click();
  await directory.getByRole("link", { name: "Trace this write" }).click();
  await expect(page).toHaveURL(/#fleet$/);
  await expect(map.locator(".cell-image").last()).toContainText(
    "Image v3 → v4",
  );
  await map.getByRole("button", { name: "Server A" }).click();
  await expect(directory.getByRole("status")).toContainText(
    "Cart · 43 → G1 → Server B",
  );
  await map.getByRole("button", { name: "Server B" }).click();
  await expect(directory.getByRole("status")).toContainText("No majority");
  await map.getByRole("button", { name: /Trace Rooms/ }).click();
  await expect(directory.getByRole("status")).toContainText(
    "Room · 7 → G2 → Server C",
  );
});

test("jump between homepage sections from the phone menu", async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 800 });
  await page.goto("/#handlers");
  await expect(page.locator("#handlers h2")).toBeInViewport();
  // Retrying a click during hydration can scroll the sticky button to the
  // bottom of the viewport and change the position saved for Back.
  const menu = page.getByRole("button", { name: "Navigation" });
  await expect(menu).toBeInViewport();
  await menu.click({ scroll: "none" });
  const index = page.getByRole("navigation", { name: "On this page" });
  await index.getByRole("link", { name: "Durability" }).click();
  await expect(page.getByRole("dialog")).toBeHidden();
  await expect(page).toHaveURL(/\/#durability$/);
  await expect(page.locator("#durability h2")).toBeInViewport();
  await page.goBack();
  await expect(page).toHaveURL(/\/#handlers$/);
  await expect(page.locator("#handlers h2")).toBeInViewport();
});

test("shared log publication changes only the selected image", async ({
  page,
}) => {
  await page.setViewportSize({ width: 360, height: 800 });
  await page.goto("/");
  const map = page.locator(".fleet-map");
  const tree = page.locator(".publication-tree");
  const images = tree.locator(".cell-image");
  await expect(images.first()).toContainText("Image v7 → v8");
  await map.getByRole("button", { name: /Write to Cart · 43/ }).click();
  await expect(images.first()).not.toContainText("v8");
  await expect(images.last()).toContainText("Image v3 → v4");
  await map.getByRole("button", { name: "Server B" }).click();
  await expect(
    map.locator(".map-row[aria-pressed=true] .replication-links path"),
  ).toHaveCount(1);
  await map.getByRole("button", { name: "Server A" }).click();
  await expect(tree).toContainText("No majority");
  await expect(tree).not.toContainText("v4");
  await map.getByRole("button", { name: /Trace Rooms/ }).click();
  await expect(images).toHaveCount(1);
  await expect(images).toContainText("Image v12 → v13");

  await page.goto("/docs/architecture/multi-raft/");
  await page.getByRole("button", { name: "Cart · 43" }).click();
  await expect(images.last()).toContainText("Image v3 → v4");
  await page.getByRole("switch", { name: "Publish durable image" }).click();
  await expect(tree).toContainText("Committed");
  await expect(tree).toContainText("Pending");
  await expect(tree).not.toContainText("v4");
  await expect(page.getByRole("status")).toContainText("previous root");
  for (const width of [320, 390, 768, 1280]) {
    await page.setViewportSize({ width, height: 840 });
    const log = await tree.locator(".group-log").boundingBox();
    const cell = await images.first().boundingBox();
    if (!log || !cell) throw Error("Missing log or image");
    expect(log.x + log.width <= cell.x || log.y + log.height <= cell.y).toBe(
      true,
    );
  }
});

test("Multi-Raft connections stay centered on live voters and cell images", async ({
  page,
}) => {
  async function checkColumns() {
    const errors = await page.evaluate(() => {
      const center = (element: Element) => {
        const box = element.getBoundingClientRect();
        return box.x + box.width / 2;
      };
      const controls = [
        ...document.querySelectorAll(".map-servers button, .switches button"),
      ].map(center);
      const offsets: number[] = [];
      const bands = document.querySelectorAll(".node-bands > span");
      if (
        document.querySelectorAll(".replica-row").length > 1 &&
        bands.length !== controls.length
      )
        throw Error("Each server must span every replication group");
      bands.forEach((band, i) => {
        offsets.push(center(band) - controls[i]);
        const box = band.getBoundingClientRect();
        if (getComputedStyle(band).borderStyle !== "dashed")
          throw Error("Missing host boundary");
        const button = document.querySelectorAll(
          ".map-servers button, .switches button",
        )[i];
        if (
          band.getAttribute("data-offline") !==
          String(button.getAttribute("aria-pressed") === "false")
        )
          throw Error("Server status and column disagree");
        for (const row of document.querySelectorAll(".replica-row")) {
          const cell = row
            .querySelectorAll(":scope > span.replica, :scope > .empty-slot")
            [i].getBoundingClientRect();
          if (cell.top < box.top || cell.bottom > box.bottom)
            throw Error("An incomplete server column");
        }
      });
      for (const row of document.querySelectorAll(".replica-row")) {
        const columns = row.querySelectorAll(
          ":scope > span.replica, :scope > .empty-slot",
        );
        columns.forEach((column, i) =>
          offsets.push(center(column) - controls[i]),
        );
        const leader = row.querySelector('[data-state="leader"]');
        const followers = [...row.querySelectorAll('[data-state="voter"]')].map(
          center,
        );
        const wires = row.querySelectorAll<SVGPathElement>(
          ".replication-links path",
        );
        if (wires.length !== (leader ? followers.length : 0))
          throw Error("Wrong number of replication links");
        if (!leader) continue;
        const source = center(leader);
        for (const wire of wires) {
          // A bounding box can include the stroke. Measure the actual endpoints.
          const screen = wire.getScreenCTM()!;
          const x = (at: number) =>
            wire.getPointAtLength(at).matrixTransform(screen).x;
          const start = x(0);
          const end = x(wire.getTotalLength());
          offsets.push(start - source);
          const index = followers.findIndex((x) => Math.abs(end - x) < 1);
          if (index === -1)
            throw Error("Link must end at a distinct, live follower");
          followers.splice(index, 1);
        }
      }
      const ports = document.querySelectorAll(".image-links circle");
      document
        .querySelectorAll(".cell-image")
        .forEach((image, i) => offsets.push(center(image) - center(ports[i])));
      return offsets.map(Math.abs);
    });
    expect(errors.length).toBeGreaterThan(0);
    expect(Math.max(...errors)).toBeLessThan(1);
  }
  for (const path of [
    "/",
    "/docs/architecture/multi-raft/",
    "/docs/durability/quorum/",
  ]) {
    await page.goto(path);
    if (path.endsWith("quorum/"))
      await page.getByRole("button", { name: "5 voters" }).click();
    for (const width of [1440, 320]) {
      await page.setViewportSize({ width, height: 850 });
      await checkColumns();
    }
    const servers = page.locator(".map-servers button, .switches button");
    await servers.first().click();
    await checkColumns();
    await servers.nth(1).click();
    await checkColumns();
  }
});

test("multi-raft election and loss of quorum", async ({ page }) => {
  await page.goto("/docs/architecture/multi-raft/");
  const status = page.getByRole("status");
  await expect(status).toContainText("routes to N1");
  await page.getByRole("button", { name: "Room · 7" }).click();
  await expect(status).toContainText("routes to N2");
  await page.getByRole("button", { name: "N2", exact: true }).click();
  await expect(status).toContainText("routes to N3");
  await page.getByRole("button", { name: "N3", exact: true }).click();
  await expect(status).toContainText("No group");
  await page.getByRole("button", { name: "Reset" }).click();
  await expect(status).toContainText("routes to N1");
});
test("proof before success, namespace minimum, lost reply and archive", async ({
  page,
}) => {
  await page.goto("/docs/durability/quorum/");
  const status = page.getByRole("status");
  await page.getByText("5 voters", { exact: true }).click();
  for (const n of [1, 3])
    await page.getByRole("button", { name: "N" + n, exact: true }).click();
  await expect(status).toContainText("Quorum proof satisfied");
  await page.getByRole("button", { name: "N4", exact: true }).click();
  await expect(status).toContainText("No majority");
  await page.getByRole("button", { name: "N4", exact: true }).click();
  await page.getByText("Publish durable image").click();
  await expect(status).toContainText("Waiting for publication");
  await page.getByText("Publish durable image").click();
  await page.getByText("S3 namespace minimum").click();
  await expect(status).toContainText("Waiting for S3 coverage");
  await page.getByText("Archive through 42").click();
  await expect(status).toContainText("S3 proof satisfied");
  await page.getByText("Lose the reply").click();
  await expect(status).toContainText("caller uncertain");
  await page.locator(".mode-links a").last().click();
  await expect(status).toContainText("Waiting for S3 coverage");
  await page.getByText("Archive through 42").click();
  await expect(status).toContainText("S3 proof satisfied");
});
test("local, bucket and fleet have different gates", async ({ page }) => {
  await page.goto("/docs/durability/local/");
  await page.getByText("POST +1").click();
  await page.getByText("Restart", { exact: true }).click();
  await expect(page.getByText("alpha · 1")).toBeVisible();
  await page.getByText("Simulate clean").click();
  await expect(page.getByText("alpha · 0")).toBeVisible();
  for (const mode of ["bucket", "fleet"]) {
    await page.goto("/docs/durability/" + mode + "/");
    if (mode === "fleet")
      await page.getByText("Peer proof", { exact: true }).click();
    await expect(page.getByRole("status")).toContainText("Waiting for proof");
    await page.getByText("Upload proven").click();
    await expect(page.getByRole("status")).toContainText(
      "Success can be released",
    );
    await page.getByText("Valid owner").click();
    await expect(page.getByRole("status")).toContainText("Owner fenced");
  }
});
test("search, example filters and portable deep links", async ({ page }) => {
  await page.goto("/docs/examples/");
  await choose(page, "Runtime or requirement", "Python");
  await page.getByLabel("Filter by topic or name").fill("FastAPI");
  await page.reload();
  await expect(page.locator(".directory .dir-grid a").first()).toContainText(
    "FastAPI",
  );
  await page.getByRole("button", { name: "Search docs" }).click();
  const dialog = page.getByRole("dialog");
  await dialog.locator("input").fill("tx.emit");
  await expect(dialog.locator("a").first()).toContainText("Outbox and inbox");
  await dialog.locator("input").press("Enter");
  await expect(page.locator("h1")).toHaveText("Outbox and inbox");
  await page.keyboard.press("Control+k");
  await choose(page, "Search in", "Durability · full text");
  await dialog.locator("input").fill("reconcile");
  await expect(dialog.locator("a").first()).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(dialog).toBeHidden();
});
test("flow failure branches and direct step links", async ({ page }) => {
  await page.goto("/docs/architecture/write-flow/#step-2");
  await expect(page.locator("#step-2")).toHaveAttribute("aria-pressed", "true");
  await page.getByText("Failure path", { exact: true }).click();
  await expect(page.locator(".step-description")).toContainText(
    "Cellule does not report success without proof",
  );
  await page.getByText("Normal path").click();
  await page.getByRole("button", { name: "Next", exact: true }).click();
  await expect(page.locator("#step-4")).toHaveAttribute("aria-pressed", "true");
  await page.locator(".flow-choices #step-1").press("Enter");
  await expect(page.locator(".flow-choices #step-1")).toHaveAttribute(
    "aria-pressed",
    "true",
  );
  await expect(page).toHaveURL(/#step-1$/);
});
test("missing paths and clean redirects", async ({ request }) => {
  expect((await request.get("/docs/does-not-exist/")).status()).toBe(404);
  expect((await request.get("/docs/durability/quorum")).url()).toMatch(
    /quorum\/$/,
  );
  expect((await request.get("/quickstart")).url()).toMatch(
    /start\/quickstart\/$/,
  );
});
test("phone, tablet, desktop and reduced motion", async ({ page }) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  for (const width of [360, 768, 1440]) {
    await page.setViewportSize({ width, height: 860 });
    for (const path of [
      "/",
      "/docs/",
      "/docs/architecture/multi-raft/",
      "/docs/durability/quorum/",
      "/docs/primitives/kv/",
      "/docs/examples/",
    ]) {
      await page.goto(path);
      expect(
        await page.evaluate(
          () => document.documentElement.scrollWidth <= innerWidth,
        ),
        path + " at " + width,
      ).toBe(true);
      await expect(page.locator("main [data-visual]").first()).toBeVisible();
    }
  }
});
test("read without scripts", async ({ browser, browserName, baseURL }) => {
  // Exercise native touch navigation in WebKit and mouse navigation in
  // Chromium and Firefox. No client handler can perform this navigation.
  const hasTouch = browserName === "webkit";
  const page = await browser.newPage({
    javaScriptEnabled: false,
    baseURL,
    hasTouch,
  });
  await page.goto("/#handlers");
  await expect(page.locator("#handlers h2")).toBeInViewport();
  await expect(page.locator("main > section:visible")).toHaveCount(12);
  await expect(page.locator("#alarms pre")).toContainText('tx.put_json("done"');
  await expect(page.locator("#connections pre:visible")).toHaveCount(3);
  await expect(
    page.locator("#placement .lookup-keys button:visible"),
  ).toHaveCount(5);
  await expect(page.locator("#handlers pre")).toContainText("transaction_sync");
  await expect(page.locator(".hero-languages a")).toHaveCount(4);
  const javascript = page
    .locator(".hero-languages")
    .getByText("JavaScript", { exact: true });
  const example = "/docs/languages/#example-code-3";
  await expect(javascript).toHaveAttribute("href", example);
  if (hasTouch) await javascript.tap();
  else await javascript.click();
  await expect(page).toHaveURL(example);
  await expect(page.locator("#example-code-3 .codebar a")).toContainText(
    "bindings/app.js",
  );
  await page.goto("/#quickstart");
  await expect(page.locator("#quickstart pre:visible")).toHaveCount(3);
  await page.goto("/docs/");
  await expect(page.locator(".quick-steps:visible")).toHaveCount(4);
  await expect(page.locator("#quickstart-counter .quick-steps")).toContainText(
    "dev examples/native-counter",
  );
  await expect(page.locator("#quickstart-counter .quick-steps")).toContainText(
    "counters/beta",
  );
  await page.goto("/docs/durability/quorum/");
  await expect(page.locator("article h2").first()).toContainText(
    "What two of three means",
  );
  await expect(page.locator("#example-code-0 pre")).toContainText(
    "x-command-id",
  );
  await expect(page.locator("#example-code-0 pre")).toBeVisible();
  await expect(page.locator("#example-code pre:visible")).toHaveCount(4);
  await expect(
    page.locator("#guide .guide-topic:visible").last(),
  ).toBeVisible();
  await page.goto("/docs/examples/");
  await expect(page.locator(".directory .dir-grid a").last()).toBeVisible();
  const { pages } = JSON.parse(
    readFileSync(".generated/index-data.json", "utf8"),
  );
  const examples = pages.filter(({ slug }: { slug: string }) =>
    slug.startsWith("examples/"),
  );
  await expect(page.locator(".directory .dir-grid a")).toHaveCount(
    examples.length,
  );
  await page.close();
});
// Give each axe scan its own timeout and failure trace on slower CI runners.
test.describe("accessibility scan", () => {
  for (const path of [
    "/",
    "/docs/",
    "/docs/start/quickstart/",
    "/docs/architecture/",
    "/docs/primitives/cells/#try-it-locally",
    "/docs/concepts/cellularization/",
    "/docs/primitives/rpc/",
    "/docs/durability/quorum/",
    "/docs/architecture/multi-raft/",
    "/docs/examples/",
  ]) {
    test(path, async ({ page }) => {
      await page.goto(path);
      const { violations } = await new AxeBuilder({ page })
        .withTags(["wcag2a", "wcag2aa", "wcag21a", "wcag21aa"])
        .analyze();
      expect(
        violations.map((v) => [v.id, v.nodes.map((n) => n.target).slice(0, 4)]),
        path,
      ).toEqual([]);
    });
  }
});

test("keyboard diagram expansion and counter example", async ({ page }) => {
  await page.goto("/docs/start/quickstart/");
  await page.getByText("POST +1").click();
  await page.getByText("Restart", { exact: true }).click();
  await expect(page.getByText("alpha · 1")).toBeVisible();
  await page.getByRole("link", { name: "Run this counter locally" }).click();
  await expect(page).toHaveURL(/#1-run-the-counter$/);
  await expect(page.locator("[id='3-see-how-it-works']")).toBeVisible();
  await expect(page.locator("#guide .diagram").first()).toBeVisible();
  const image = page.locator("[data-zoom]").first();
  await image.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("dialog").locator("img")).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(image).toBeFocused();
});
test("a bookmark below tables or diagrams keeps the right outline entry", async ({
  page,
}) => {
  await page.setViewportSize({ width: 1366, height: 900 });
  for (const [path, hash] of [
    ["reference/cli", "#sql"],
    ["primitives/cells", "#example-code"],
  ]) {
    await page.goto("/docs/" + path + "/" + hash);
    await expect(page.locator(".search-btn")).toBeEnabled();
    await expect(page.locator(hash)).toBeInViewport();
    await expect(
      page.locator(".outline-topics a[aria-current]"),
    ).toHaveAttribute("href", hash);
  }
});

test("the outline nests subsections and reveals the current branch on phones", async ({
  page,
}) => {
  await page.setViewportSize({ width: 1366, height: 900 });
  await page.goto("/docs/primitives/cell-workflow/");
  await expect(page.locator(".search-btn")).toBeEnabled();
  const guide = page.locator(".outline-topics a[href='#guide'] + ul");
  const steps = guide.locator("a[href='#try-it-locally'] + ul");
  const expected = steps.getByRole("link", { name: "Expected behavior" });
  await expect(steps.getByRole("link")).toHaveCount(1);
  await expect(
    guide.locator(":scope > li > a[href='#how-to-use-it']"),
  ).toBeVisible();
  await expect(
    page.locator(
      ".outline-topics a[href='#api-notes'] + ul > li > a[href='#troubleshooting']",
    ),
  ).toBeVisible();
  await expected.press("Enter");
  await expect(page.locator("#expected-behavior")).toBeInViewport();
  await expect(expected).toHaveAttribute("aria-current", "location");

  await page.setViewportSize({ width: 360, height: 620 });
  await page.goto("/docs/primitives/cell-workflow/#rust--cell-workflow");
  const menu = page.locator(".mobile-toc");
  const summary = menu.locator("summary");
  await expect(summary).toContainText("Rust · cell-workflow");
  await summary.press("Enter");
  const current = menu.locator(
    "a[href='#shared-group-contract'] + ul a[aria-current]",
  );
  await expect(current).toBeInViewport({ ratio: 1 });
  await page.keyboard.press("Escape");
  await expect(summary).toBeFocused();
});

test("the mobile outline follows consecutive examples taller than the screen", async ({
  page,
}) => {
  await page.setViewportSize({ width: 360, height: 720 });
  await page.goto("/docs/#quickstart-title");
  await expect(page.locator("#quickstart-title")).toBeInViewport();
  for (const id of ["counter", "retries", "queues", "streaming"]) {
    const target = "#quickstart-" + id;
    await page.locator(target).evaluate((section) => section.scrollIntoView());
    await expect(page.locator(".mobile-toc a[aria-current]")).toHaveAttribute(
      "href",
      target,
    );
  }
  await expect(page).toHaveURL(/#quickstart-title$/);
});

test("quickstarts share one page and have individual links for each project", async ({
  page,
}) => {
  await page.goto("/docs/");
  await page.locator(".outline-topics a[href='#quickstart']").click();
  const start = page.locator("#quickstart");
  await expect(start.locator(".quick-project:visible")).toHaveCount(4);
  await expect(start.locator("pre:visible")).toHaveCount(12);
  for (const [title, project, check, guide] of [
    ["Counter", "native-counter", "counters/alpha", "start/quickstart"],
    ["Safe retries", "multi-tenant", "credit1", "examples/multi-tenant"],
    ["Queues", "queues", "queue-effects", "examples/queues"],
    ["Streaming", "streaming", "rooms/demo/state", "examples/streaming"],
  ]) {
    const projectSection = start.getByRole("region", {
      name: title,
      exact: true,
    });
    const commands = projectSection.locator("pre:visible");
    await projectSection.locator("h2 a").click();
    await expect(projectSection.locator("h2")).toBeInViewport();
    await expect(commands).toHaveCount(3);
    await expect(commands.first()).toContainText(
      "dev examples/" + project + "/",
    );
    await expect(commands.last()).toContainText(check);
    await expect(projectSection.locator("a.text-link")).toHaveAttribute(
      "href",
      "/docs/" + guide + "/",
    );
  }
  await expect(page).toHaveURL(/#quickstart-streaming$/);
  await page.reload();
  const streaming = start.locator("#quickstart-streaming");
  await expect(streaming.locator("h2")).toBeInViewport();
  await expect(streaming.locator("pre").nth(1)).toContainText("curl -N");
  await streaming.locator("a.text-link").click();
  await expect(page).toHaveURL(/\/docs\/examples\/streaming\/$/);
  await page.goto("/docs/");
  await page
    .getByRole("link", { name: "Explore a three-voter Raft group" })
    .click();
  await expect(page.locator("h1")).toHaveText("Multi-Raft architecture");
});

test("copy exactly the displayed command", async ({ page }) => {
  // Intercept clipboard writes to leave the reviewer's system clipboard alone.
  await page.addInitScript(() => {
    Object.defineProperty(navigator, "clipboard", {
      value: {
        writeText: async (text: string) => {
          document.body.dataset.copied = text;
        },
      },
    });
  });
  await page.goto("/#quickstart");
  const steps = page.locator("#quickstart li");
  await expect(steps).toHaveCount(3);
  for (const step of await steps.all()) {
    await step.getByRole("button", { name: "Copy" }).click();
    await expect(page.locator("body")).toHaveAttribute(
      "data-copied",
      await step.locator("code").innerText(),
    );
  }
  await page.goto("/docs/#quickstart-retries");
  const credit = page.locator("#quickstart-retries .quick-command").nth(1);
  await expect(credit).toContainText("credit1");
  await credit.getByRole("button", { name: "Copy" }).click();
  await expect(page.locator("body")).toHaveAttribute(
    "data-copied",
    await credit.locator("code").innerText(),
  );
  await page.goto("/docs/start/quickstart/");
  await page.locator(".outline-topics a[href='#example-code']").click();
  const first = page.locator("#example-code .code").first();
  await first.getByRole("button", { name: "Copy" }).click();
  await expect(first.getByText("Copied")).toBeVisible();
  await expect(page.locator("body")).toHaveAttribute(
    "data-copied",
    await first.locator("code").innerText(),
  );
});
test("mobile navigation and search fallback", async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 800 });
  await page.route("**/search/index.json", (route) => route.abort());
  await page.goto("/");
  await page.getByRole("button", { name: "Navigation" }).click();
  await page
    .getByRole("navigation", { name: "Mobile" })
    .getByText("Durability")
    .click();
  await page.getByRole("button", { name: "Fleet", exact: true }).click();
  await expect(page.locator("[data-visual=modes]")).toContainText(
    "Peer or bucket",
  );
  await page.getByRole("button", { name: "Search docs" }).click();
  await page.getByText("Browse the directory").click();
  await expect(page.getByRole("dialog")).toBeHidden();
  await expect(page.locator("h1")).toHaveText("Cellule documentation");
  await expect(page.locator(".directory")).toBeVisible();
  await expect(page).toHaveURL(/\/docs\/#all-pages$/);
});
test("keyboard users can scroll a wide reference table when it overflows", async ({
  page,
}) => {
  await page.setViewportSize({ width: 360, height: 800 });
  await page.goto("/docs/build/transactions/#guide");
  const table = page.locator(".table-wrap:visible").first();
  await expect(table).toHaveAttribute("tabindex", "0");
  await table.focus();
  await page.keyboard.press("ArrowRight");
  await expect
    .poll(() => table.evaluate((el) => el.scrollLeft))
    .toBeGreaterThan(0);
  await page.setViewportSize({ width: 1440, height: 900 });
  await expect(table).toHaveAttribute("tabindex", "-1");
  await page.setViewportSize({ width: 360, height: 800 });
  await expect(table).toHaveAttribute("tabindex", "0");
});
test("separate experimental designs from decision records", async ({
  page,
}) => {
  await page.goto("/docs/design/");
  const kind = page.getByRole("combobox", { name: "Record type" });
  await choose(page, "Record type", "Experimental");
  await expect(page.locator(".dir-grid a").first()).toContainText(
    "Experimental",
  );
  await choose(page, "Record type", "Decision");
  await page.reload();
  await expect(kind).toHaveText("Decision");
  await expect(page.locator(".dir-grid a").first()).toBeVisible();
});

test("read and share language examples, expand the project and reach the exercise", async ({
  page,
}) => {
  await page.goto("/docs/primitives/cells/");
  await page.locator(".outline-topics a[href='#example-code']").click();
  const code = page.locator("#example-code");
  await expect(code.locator(".source-example:visible")).toHaveCount(9);
  for (const [index, language] of [
    "Rust",
    "Python",
    "TypeScript",
    "JavaScript",
  ].entries()) {
    const route = code.locator("#example-code-" + (index + 5));
    await expect(route.locator("h2")).toContainText("Cart · " + language);
    await expect(route.locator("pre")).toContainText(/namespace|CARTS/);
  }
  await expect(code.locator("#example-code-4 .codebar a")).toHaveAttribute(
    "href",
    /bindings\/app\.js#L\d+-L\d+$/,
  );
  const python = code.locator("#example-code-1");
  await expect(python.locator("pre")).toContainText("get_by_name");
  await expect(python.locator(".codebar a")).toHaveAttribute(
    "href",
    /bindings\/app\.py#L\d+-L\d+$/,
  );
  await code.locator("#example-code-2 h2 a").click();
  await expect(page).toHaveURL(/#example-code-2$/);
  await page.reload();
  await expect(code.locator("#example-code-2 h2")).toBeInViewport();
  await expect(code.locator("#example-code-2 pre")).toContainText("ctx.cell(");
  const config = code.locator("#example-code-3");
  await expect(config.locator("pre")).toContainText("COUNTER_ALIAS");
  await config.getByRole("button", { name: "Collapse code" }).click();
  await expect(
    config.getByRole("button", { name: "Show full excerpt" }),
  ).toHaveAttribute("aria-expanded", "false");
  await config.getByRole("button", { name: "Show full excerpt" }).click();
  await expect(
    config.getByRole("button", { name: "Collapse code" }),
  ).toHaveAttribute("aria-expanded", "true");
  await config.getByRole("button", { name: "Wrap lines" }).click();
  await expect(config.locator(".code")).toHaveAttribute("data-wrap", "false");
  await expect(python.locator(".code")).toHaveAttribute("data-wrap", "true");
  await page.locator(".outline-topics a[href='#try-it-locally']").click();
  await expect(page.locator("#try-it-locally")).toBeInViewport();
});

test("a cart follows its name across devices and host restarts", async ({
  page,
}) => {
  await page.goto("/#cells");
  const demo = page.locator("#cells");
  const maya = demo.getByRole("group", { name: "Cart/42" });
  const leo = demo.getByRole("group", { name: "Cart/43" });
  const addBook = demo.getByRole("button", { name: "Add book" });
  const status = demo.getByRole("status");
  await addBook.click();
  await demo.getByRole("radio", { name: "Maya’s laptop" }).click();
  await expect(status).toContainText("Cart/42 with 1 book");
  await addBook.click();
  await expect(maya).toContainText("Book × 2");
  await expect(leo).toContainText("Empty cart");

  await demo.getByRole("radio", { name: "Leo’s phone" }).click();
  await demo.getByRole("button", { name: "Add mug" }).click();
  await demo.getByRole("button", { name: "Stop host" }).click();
  await expect(addBook).toBeDisabled();
  await expect(status).toContainText("offline");
  await demo.getByRole("button", { name: "Start host" }).click();
  await expect(status).toContainText("Cart/43 reopened with 1 mug");
  await expect(leo).toContainText("SQLite · 1 item");
  await demo.getByRole("radio", { name: "Maya’s phone" }).click();
  await expect(status).toContainText("Cart/42 with 2 books");
  await demo.getByRole("button", { name: "Reset" }).click();
  await expect(maya).toContainText("Empty cart");
  await expect(leo).toContainText("Empty cart");
  await demo.getByRole("link", { name: "Explore cell identity" }).click();
  await expect(page).toHaveURL(/\/docs\/concepts\/cells\/$/);
});

test("route aliases to the same cell and keep the other class independent", async ({
  page,
}) => {
  await page.goto("/docs/concepts/cells/#cells");
  const model = page.locator("#cells");
  await model.getByRole("button", { name: "Increment alpha" }).click();
  await choose(page, "Binding", "COUNTER_ALIAS");
  await expect(model.locator("figcaption")).toContainText('"count":1');
  await expect(model.locator(".diagram-bar")).toContainText(
    "COUNTER_ALIAS/alpha",
  );
  await choose(page, "Binding", "OTHER_COUNTERS");
  await expect(model.locator("figcaption")).toContainText('"count":0');
  await model.getByRole("radio", { name: "beta", exact: true }).click();
  await model.getByRole("button", { name: "Increment beta" }).click();
  await expect(model.getByRole("img")).toHaveAttribute(
    "aria-label",
    /OtherCounter \/ beta, count 1/,
  );
  await model.getByText("Reset").click();
  await expect(model.locator("figcaption")).toContainText('"count":0');
});

test("keyboard selection, node clicks and the binding menu share one route", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/docs/concepts/cells/");
  const board = page.locator(".binding-board");
  const trigger = page.getByRole("combobox", { name: "Binding" });
  await trigger.press("Enter");
  await expect(page.getByRole("listbox")).toBeInViewport();
  await expect(
    page.getByRole("option", { name: "COUNTERS", exact: true }),
  ).toBeFocused();
  await page.keyboard.press("ArrowDown");
  await expect(
    page.getByRole("option", { name: "COUNTER_ALIAS", exact: true }),
  ).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(trigger).toHaveText("COUNTER_ALIAS");
  await expect(trigger).toBeFocused();
  await board.getByRole("button", { name: /OtherCounter.*beta/ }).click();
  await expect(trigger).toHaveText("OTHER_COUNTERS");
  await expect(page.getByRole("radio", { name: "beta" })).toBeChecked();
  await board.getByRole("button", { name: "COUNTERS", exact: true }).click();
  await expect(page.locator(".diagram-bar")).toContainText("COUNTERS/beta");
});

test("change proof requirements and open a primitive exercise from home", async ({
  page,
}) => {
  await page.goto("/#durability");
  const proof = page.locator("#durability");
  await expect(proof.locator("figcaption")).toContainText(
    "Quorum proof satisfied",
  );
  await proof.getByRole("radio", { name: "S3", exact: true }).click();
  await expect(proof.locator("figcaption")).toContainText(
    "Waiting for S3 coverage",
  );
  await proof.getByRole("switch").click();
  await expect(proof.locator("figcaption")).toContainText("S3 proof satisfied");
  await proof
    .getByRole("button", { name: "Set acknowledgement count to 3" })
    .click();
  await expect(proof.getByRole("slider")).toHaveAttribute("aria-valuenow", "3");
  await proof.getByRole("slider").press("Home");
  await expect(proof.locator("figcaption")).toContainText("No majority");
  await page
    .getByRole("navigation", { name: "On this page" })
    .getByRole("link", { name: "Primitives" })
    .click();
  await expect(page.locator("#recipes")).toBeInViewport();
  await expect(proof.locator("figcaption")).toContainText("No majority");
  await page.locator("#recipe").getByRole("button", { name: "Queues" }).click();
  await page.reload();
  await page.locator("#recipe").getByText("Try the Queues example").click();
  await expect(page).toHaveURL(/primitives\/queue\/#try-it-locally$/);
});

test("topic openings link to working examples and comparisons", async ({
  page,
}) => {
  const opening = page.locator("article > .doc-chapter").first();
  await page.goto("/docs/examples/streaming/");
  await expect(opening).toHaveAttribute("id", "run-it");
  await choose(page, "Code language", "Python");
  await expect(opening.locator("pre").first()).toContainText(
    "project-python.json",
  );
  await expect(page.locator("#walkthrough")).toBeVisible();
  await page.goto("/docs/build/transactions/");
  await expect(opening.locator("table")).toContainText("Lives in");
  await page.goto("/docs/primitives/transactions/");
  await expect(opening.locator("#how-to-use-it")).toBeVisible();
  await page.locator(".primitive-api a").first().click();
  await expect(page.locator("#sdk-entry-point")).toBeInViewport();
  await page.goto("/docs/languages/typescript/");
  await expect(opening).toHaveAttribute("id", "example-code");
  await page.locator(".implementation-links a").first().click();
  await expect(page.locator("#walkthrough")).toBeInViewport();
});

test("find a command inside a reference section and follow the result", async ({
  page,
}) => {
  await page.setViewportSize({ width: 360, height: 800 });
  await page.goto("/docs/reference/cli/");
  const search = page.getByRole("searchbox", {
    name: "Find in this reference",
  });
  const links = page.locator(".reference-index nav a");
  await search.fill("missing-command-xyz");
  await expect(page.locator(".reference-index")).toContainText(
    "No matching sections",
  );
  await search.press("Escape");
  await expect(links.nth(1)).toBeVisible();
  await search.fill("CELLULE SQL EXECUTE");
  await expect(links).toHaveCount(1);
  await expect(links).toHaveAttribute(
    "href",
    "#read-and-change-application-data",
  );
  await search.press("Enter");
  await expect(page).toHaveURL(/#read-and-change-application-data$/);
  await expect(page.locator("#read-and-change-application-data")).toBeFocused();
  await expect(
    page.locator("#read-and-change-application-data"),
  ).toBeInViewport();
  await expect(page.locator("#shared-flags")).toBeVisible();
});

test("the review checklist separates reading progress from navigation", async ({
  page,
}) => {
  await page.goto("/docs/operate/recovery/");
  const list = page.locator(".review-list");
  const first = list.getByRole("checkbox").first();
  const progress = list.getByRole("progressbar");
  await expect(first).toBeEnabled();
  await first.press("Space");
  await expect(first).toBeChecked();
  await expect(progress).toHaveJSProperty("value", 1);
  await list.getByRole("link", { name: "Restore a backup" }).click();
  await expect(page.locator("#restore-a-backup")).toBeInViewport();
  await expect(progress).toHaveJSProperty("value", 1);
  await list.getByRole("button", { name: "Reset review" }).click();
  await expect(progress).toHaveJSProperty("value", 0);
  await expect(first).not.toBeChecked();
});

test("filter the SDK index and expand a long reference table", async ({
  page,
}) => {
  await page.goto("/docs/primitives/containers/");
  await page.locator(".outline-topics a[href='#guide']").click();
  await page.locator("#shared-group-contract").click();
  const group = page.locator(".symbol-filter").first();
  await group.locator("summary").click();
  const symbols = group.getByRole("list", { name: "SDK symbols" });
  await expect(symbols).toHaveAttribute("tabindex", "0");
  await group.getByRole("searchbox").focus();
  await page.keyboard.press("Tab");
  await expect(symbols).toBeFocused();
  await page.keyboard.press("ArrowDown");
  await expect
    .poll(() => symbols.evaluate((list) => list.scrollTop))
    .toBeGreaterThan(0);
  await group.getByRole("searchbox").fill("container_provider_authority");
  await expect(group.locator("li:visible").first()).toContainText(
    "container_provider_authority",
  );
  await group.getByRole("searchbox").fill("no_matching_cellule_symbol");
  await expect(group.locator("output")).toHaveText("0 matches");
  await group.getByRole("searchbox").clear();
  await expect(group.locator("li:visible").first()).toBeVisible();
  await page.goto("/docs/reference/configuration/");
  await page.locator(".outline-topics a[href='#guide']").click();
  await page.locator("#actor").click();
  const block = page
    .locator(".reading-block")
    .filter({ has: page.locator("table") })
    .first();
  await block.getByRole("button", { name: /Show all .* rows/ }).click();
  await expect(block).toHaveAttribute("data-expanded", "true");
  await block.getByRole("button", { name: "Collapse" }).click();
  await expect(block).toHaveAttribute("data-expanded", "false");
  await page.getByRole("button", { name: "Expand all details" }).click();
  await expect(block).toHaveAttribute("data-expanded", "true");
  await expect(page.locator(".reading-more:not([open])")).toHaveCount(0);
  await page.getByRole("button", { name: "Restore compact view" }).click();
  await expect(page.locator(".reading-more[open]")).toHaveCount(0);
});

test("recover an account after a lost reply and replay the receipt", async ({
  page,
}) => {
  await page.goto("/docs/examples/multi-tenant/");
  const demo = page.locator(".cell-scene");
  await expect(demo).toContainText("A · owner");
  await page.getByLabel("Next write step").click();
  await expect(page.getByText("Commit locally")).toBeVisible();
  await demo.getByRole("button", { name: "Commit", exact: true }).click();
  await expect(demo).toContainText("acme:main · 10");
  await demo.getByRole("button", { name: "Replicate", exact: true }).click();
  await expect(demo).toContainText("B · saved");
  await demo.getByRole("button", { name: "Failover", exact: true }).click();
  await expect(demo).toContainText("A · offline");
  await expect(demo).toContainText("B · owner");
  await demo.getByRole("button", { name: "Retry", exact: true }).click();
  await expect(demo).toContainText("acme:main · 10");
  await expect(demo.locator("figcaption")).toContainText("saved receipt");
  await demo.getByLabel("Restart write").click();
  await expect(demo).toContainText("acme:main · 0");
});

test("business scenarios connect application responsibilities with runnable examples", async ({
  page,
}) => {
  await page.goto("/");
  await page
    .getByRole("navigation", { name: "On this page" })
    .getByRole("link", { name: "Use cases", exact: true })
    .click();
  const section = page.locator("#use-cases");
  await expect(section.getByRole("article")).toHaveCount(3);
  for (const [label, slug, detail, action, result] of [
    [
      "Account updates",
      "multi-tenant",
      "receipt",
      "Retry credit",
      "Receipt found · balance 10",
    ],
    [
      "Order processing",
      "durable-streams",
      "pending events",
      "Deliver event",
      "Stream offset 1 · outbox empty",
    ],
    [
      "Long-running agents",
      "durable-agent",
      "checkpoint",
      "Resume agent",
      "Report saved · 2 steps complete",
    ],
  ]) {
    const scenario = section.getByRole("article", { name: label });
    await expect(scenario).toBeVisible();
    await expect(scenario.locator("p")).toContainText(detail);
    await scenario.getByRole("button", { name: action }).click();
    await expect(scenario.getByRole("status")).toHaveText(result);
    await expect(scenario.getByRole("link")).toHaveAttribute(
      "href",
      "/docs/examples/" + slug + "/",
    );
  }
  await expect(section.getByRole("button", { name: "Reset" })).toHaveCount(3);
  const agent = section.getByRole("article", { name: "Long-running agents" });
  await agent.getByRole("button", { name: "Reset" }).click();
  await expect(agent.getByRole("status")).toContainText("Paused");
  await expect(section.getByRole("button", { name: "Reset" })).toHaveCount(2);
  await agent.getByRole("link").click();
  await expect(page).toHaveURL(/\/docs\/examples\/durable-agent\/$/);
});

test("place cells, vary traffic skew and scrub the event lifetime", async ({
  page,
}) => {
  const lab = page.locator(".concept");
  const result = lab.getByRole("status");
  await page.goto("/docs/concepts/cellularization/");
  await lab.getByRole("button", { name: "Cart 9", exact: true }).click();
  await expect(result).toContainText("Cart 9 → G3 → leader C");
  await lab.getByRole("button", { name: "1 group" }).click();
  await expect(result).toContainText("12 carts share");
  await page.goto("/docs/operate/capacity/");
  await expect(result).toContainText("55.0%");
  await expect(lab.getByLabel("Nodes")).toBeEnabled();
  await lab.getByLabel("Nodes").press("End");
  await expect(result).toContainText("50.0%");
  await lab.getByLabel("Hot cell traffic").press("End");
  await expect(result).toContainText("100.0%");
  await page.goto("/docs/concepts/lifetimes/");
  await expect(lab.getByRole("slider")).toBeEnabled();
  await lab.getByRole("slider").press("ArrowLeft");
  await expect(result).toContainText("client has a response");
  await lab.getByRole("slider").press("End");
  await expect(result).toContainText("A retires");
});

test("replay, input conflict and consumer redelivery", async ({ page }) => {
  const lab = page.locator(".concept");
  const result = lab.getByRole("status");
  await page.goto("/docs/primitives/transactions/");
  await lab.getByRole("button", { name: "Send r7", exact: true }).click();
  await lab.getByRole("button", { name: "Send r7", exact: true }).click();
  await expect(result).toContainText("Replayed");
  await lab.getByRole("slider").press("End");
  await lab.getByRole("button", { name: "Send r7", exact: true }).click();
  await expect(result).toContainText("Conflict");
  await expect(lab.locator(".ledger")).toContainText("r7 → +10");
  await page.goto("/docs/primitives/outbox/");
  await lab
    .getByRole("button", { name: "Deliver & sync", exact: true })
    .click();
  await lab
    .getByRole("button", { name: "Lose ACK & redeliver", exact: true })
    .click();
  await expect(result).toContainText("stays at one");
  await lab.getByRole("button", { name: "Acknowledge" }).click();
  await expect(result).toContainText("settled");
});

test("dead letters, alarm delivery, bounded streams and recovery gates", async ({
  page,
}) => {
  const lab = page.locator(".concept");
  const result = lab.getByRole("status");
  await page.goto("/docs/primitives/queue/");
  for (let n = 0; n < 3; n++)
    await lab
      .getByRole("button", { name: "Fail attempt", exact: true })
      .click();
  await expect(result).toContainText("dead-letter");
  await page.goto("/docs/primitives/alarms/");
  await expect(
    lab.getByRole("button", { name: "Deliver", exact: true }),
  ).toBeDisabled();
  for (let n = 0; n < 5; n++)
    await lab.getByRole("button", { name: "+1 min", exact: true }).click();
  await lab.getByRole("button", { name: "Deliver", exact: true }).click();
  await expect(result).toContainText("saved completion");
  await page.goto("/docs/primitives/streams/");
  await lab.getByRole("button", { name: "Write chunk", exact: true }).click();
  await lab.getByRole("button", { name: "Write chunk", exact: true }).click();
  await expect(
    lab.getByRole("button", { name: "Write chunk", exact: true }),
  ).toBeDisabled();
  await lab.getByRole("button", { name: "Read chunk", exact: true }).click();
  await expect(result).toContainText("3 of 4");
  await page.goto("/docs/operate/recovery/");
  await expect(
    lab.getByRole("button", { name: /Probes passed/ }),
  ).toBeDisabled();
  for (const name of [
    "Replacement authorized",
    "Cell activated",
    "Probes passed",
  ])
    await lab.getByRole("button", { name: new RegExp(name) }).click();
  await expect(result).toContainText("all four checks");
});
test("inspect a sequence diagram and explore a design record", async ({
  page,
}) => {
  await page.goto("/docs/primitives/rpc/");
  const figure = page.locator(".guide-figure");
  await figure.locator("summary").click();
  await expect(figure.locator("details p").first()).toBeVisible();
  await figure.getByRole("link").first().click();
  await expect(page.getByRole("dialog").getByRole("img")).toBeVisible();
  await page.keyboard.press("Escape");
  await page.goto("/docs/reference/configuration/");
  const topic = page.locator(".record-map details").first();
  await topic.locator("summary").click();
  await topic.getByText("Read section", { exact: false }).click();
  await expect(page).toHaveURL(/#know-the-rules$/);
});

test("send requests to separate cells and reuse the local command", async ({
  page,
}) => {
  await page.goto("/docs/");
  const demo = page.locator("#try-counter");
  const send = demo.getByRole("button", { name: "Send" });
  await send.click();
  await expect(demo.getByRole("status")).toContainText('{"count":1}');
  await demo.getByRole("button", { name: /beta/ }).click();
  await choose(page, "HTTP method", "GET");
  await expect(demo.locator("pre")).toHaveText(
    "curl -sS http://127.0.0.1:9876/counters/beta",
  );
  await send.click();
  await expect(demo.getByRole("status")).toContainText('{"count":0}');
  await demo.getByRole("button", { name: /alpha/ }).click();
  await send.click();
  await expect(demo.getByRole("status")).toContainText('{"count":1}');
  await demo.getByText("Reset").click();
  await expect(demo.getByRole("button", { name: /alpha/ })).toContainText("0");
  await demo.getByText("Start the server").click();
  await expect(page.locator(".quick-steps:visible")).toHaveCount(4);
});

test("distinguish a failed proof, a lost response and success", async ({
  page,
}) => {
  await page.goto("/docs/architecture/");
  const demo = page.locator("#trace-write");
  const press = (name: string) =>
    demo.getByRole("button", { name, exact: true }).click();
  const status = demo.getByRole("status");
  for (const outcome of ["Fail proof", "Lose reply", "Deliver reply"]) {
    await press("Send POST");
    await press("Commit locally");
    await expect(demo.locator('[aria-current="step"]')).toHaveText("Prove");
    await expect(status).toContainText("output gate holds");
    await expect(demo.getByText("200 OK")).toHaveCount(0);
    if (outcome !== "Fail proof") {
      await press("Prove write");
      await expect(status).toContainText("gate opens");
    }
    await press(outcome);
    await expect(demo.locator('[aria-current="step"]')).toHaveText(
      outcome === "Fail proof" ? "Prove" : "Reply",
    );
    await expect(status).toContainText(
      outcome === "Fail proof"
        ? "may have survived"
        : outcome === "Lose reply"
          ? "blind retry"
          : "received success",
    );
    await expect(demo.getByText("200 OK")).toHaveCount(
      outcome === "Deliver reply" ? 1 : 0,
    );
    await press("Start again");
  }
});

test("section links and history move between visible chapters and preserve demo state", async ({
  page,
}) => {
  await page.setViewportSize({ width: 1366, height: 820 });
  await page.goto("/docs/start/quickstart/");
  await page.getByText("POST +1").click();
  await page.locator("aside a[href='#3-see-how-it-works']").click();
  const topic = page.locator("[id='3-see-how-it-works']");
  await expect(topic).toBeInViewport();
  await expect(page.locator("[data-zoom]").first()).toBeVisible();
  await page.locator(".outline-topics a[href='#example-code']").click();
  await expect(page.locator("#example-code .chapter-label")).toBeInViewport();
  await expect(page.locator("#guide .diagram").first()).toBeVisible();
  await page.goBack();
  await expect(topic).toBeInViewport();
  await page.goForward();
  await expect(page.locator("#example-code .chapter-label")).toBeInViewport();
  await expect(page.locator("#walkthrough")).toContainText("alpha · 1");
  await page.setViewportSize({ width: 375, height: 800 });
  await page.goto("/docs/reference/cli/#sql");
  const menu = page.locator(".mobile-toc");
  await expect(page.locator("#sql")).toBeInViewport();
  await expect(menu.locator("summary")).toBeInViewport();
  await menu.locator("summary").click();
  await menu.locator("a[href='#shared-flags']").click();
  await expect(menu).not.toHaveAttribute("open", "");
  await expect(page.locator("#shared-flags")).toBeInViewport();
  await expect(page.locator("#sql")).toBeVisible();
  await page.locator("#sql").evaluate((el) => el.scrollIntoView());
  await expect(page).toHaveURL(/#shared-flags$/);
  await menu.locator("summary").click();
  await menu.locator("a[href='#shared-flags']").click();
  await expect(page.locator("#shared-flags")).toBeInViewport();
  await menu.locator("summary").click();
  await page.keyboard.press("Escape");
  await expect(menu).not.toHaveAttribute("open", "");
  await expect(menu.locator("summary")).toBeFocused();
});

test("directory pages survive reload and filters always start from page one", async ({
  page,
}) => {
  await page.goto("/docs/examples/");
  const directory = page.locator(".directory");
  const links = directory.locator(".dir-grid a");
  await expect(links).toHaveCount(8);
  const first = await links.first().textContent();
  await directory.getByLabel("Next results").click();
  await expect(page).toHaveURL(/page=2/);
  await expect(links.first()).not.toHaveText(first!);
  const second = await links.first().textContent();
  await page.reload();
  await expect(links.first()).toHaveText(second!);
  await directory.getByRole("searchbox").fill("FastAPI");
  await expect(links.first()).toContainText("FastAPI");
  await expect(page).not.toHaveURL(/page=2/);
  await directory.getByText("Reset").click();
  await expect(links.first()).toHaveText(first!);
});

test("small diagrams can be read, enlarged, panned and fitted by keyboard", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 700 });
  await page.goto("/docs/primitives/rpc/");
  const figure = page.locator(".guide-figure");
  const lines = figure.getByRole("list");
  const image = figure.locator("img");
  const drawing = figure.locator(".diagram-scroll");
  await expect(image).toBeVisible();
  await expect(lines).toBeHidden();
  await expect(drawing).toHaveAttribute("tabindex", "0");
  await drawing.press("ArrowRight");
  await expect
    .poll(() => drawing.evaluate((el) => el.scrollLeft))
    .toBeGreaterThan(0);
  await figure.getByRole("button", { name: "Read as text" }).click();
  await expect(lines).toBeVisible();
  await expect(image).toBeHidden();
  await expect(lines).toContainText("Caller → Router");
  const next = figure.getByRole("button", { name: "Next message" });
  await next.press("Enter");
  await expect(figure.locator("[aria-current]")).toContainText(
    "Router → Owner",
  );
  await expect(figure.locator("img")).toHaveAttribute("src", /#link-1$/);
  await figure.getByRole("button", { name: "Previous message" }).click();
  await expect(figure.locator("[aria-current]")).toContainText(
    "Caller → Router",
  );
  await figure.getByRole("button", { name: "Show diagram" }).click();
  await expect(figure.locator("img")).toBeVisible();
  await figure.getByRole("button", { name: "Read as text" }).click();
  await expect(lines).toBeVisible();
  const enlarge = figure.getByRole("link", { name: /Enlarge diagram/ });
  await enlarge.focus();
  await page.keyboard.press("Enter");
  const viewer = page.getByRole("dialog");
  const region = viewer.getByRole("region");
  await expect(viewer.getByRole("img")).toBeVisible();
  await viewer.getByRole("button", { name: "Zoom in" }).click();
  await expect(viewer.getByRole("status")).toHaveText("175%");
  await region.focus();
  await page.keyboard.press("ArrowRight");
  await expect
    .poll(() => region.evaluate((el) => el.scrollLeft))
    .toBeGreaterThan(0);
  await viewer.getByRole("button", { name: "Fit" }).click();
  await expect
    .poll(() => region.evaluate((el) => el.scrollWidth - el.clientWidth))
    .toBeLessThanOrEqual(1);
  await page.keyboard.press("Escape");
  await expect(enlarge).toBeFocused();
});

test("keep the current reference in view without scrolling the article", async ({
  page,
}) => {
  await page.setViewportSize({ width: 1280, height: 640 });
  await page.goto("/docs/reference/tools/xtask/");
  const sidebar = page.getByRole("navigation", {
    name: "Documentation sections",
  });
  const current = sidebar.locator('[aria-current="page"]');
  await expect(current).toHaveAttribute("href", "/docs/reference/tools/xtask/");
  await expect(current).toBeInViewport({ ratio: 1 });
  await expect(page.locator("h1")).toBeInViewport();
  await expect(page.locator(".primary [aria-current]")).toHaveText("Reference");
  const group = sidebar.locator("summary").filter({ hasText: "cellule-admin" });
  await group.click();
  await expect(sidebar.locator("details[open]")).toHaveCount(2);
  await expect(current).toBeVisible();
});

test("mobile menu shows the section and restores keyboard focus when dismissed", async ({
  page,
}) => {
  await page.setViewportSize({ width: 375, height: 740 });
  await page.goto("/docs/primitives/rpc/");
  const menu = page.getByRole("button", { name: "Navigation" });
  await menu.click();
  const dialog = page.getByRole("dialog", { name: "Documentation menu" });
  await expect(dialog.locator("[aria-current]")).toHaveText("Primitives");
  await page.keyboard.press("Escape");
  await expect(dialog).toBeHidden();
  await expect(menu).toBeFocused();
  await menu.click();
  await page.setViewportSize({ width: 1280, height: 800 });
  await expect(dialog).toBeHidden();
  await expect(
    page.locator(".side-links [aria-current=page]"),
  ).toBeInViewport();
});

test("a single previous page stays on the left", async ({ page }) => {
  await page.goto("/docs/start/quickstart/");
  const nav = page.getByRole("navigation", { name: "Adjacent pages" });
  await expect(nav.getByRole("link")).toHaveCount(1);
  await expect(nav.getByRole("link")).toHaveAttribute("rel", "prev");
  expect(
    await nav.evaluate(
      (el) =>
        el.querySelector("a")!.getBoundingClientRect().left -
        el.getBoundingClientRect().left,
    ),
  ).toBeLessThan(1);
});

test("trace independent groups, leadership and publication on a phone", async ({
  page,
}) => {
  await page.setViewportSize({ width: 360, height: 800 });
  await page.goto("/");
  const map = page.locator(".fleet-map");
  const path = map.locator(".map-proof");
  await expect(path).toContainText("Carts · G1");
  await map.getByRole("button", { name: "Server A" }).click();
  await expect(path).toContainText("Server B");
  await map.getByRole("button", { name: "Server B" }).click();
  await expect(path).toContainText("No majority");
  await map.getByRole("button", { name: /Trace Rooms/ }).click();
  await expect(path).toContainText("Rooms · G2");
  await expect(path).toContainText("Server C");
  await expect(path).toContainText("Image + receipt verified");
  await map.getByRole("switch").click();
  await expect(path).toContainText("Committed");
  await expect(path).toContainText("Publication pending");
  await expect(path).toContainText("Held");
  await map.getByRole("button", { name: "Reset" }).click();
  await expect(path).toContainText("Server A");
  await expect(map.getByRole("link", { name: "Receipt" })).toHaveAttribute(
    "href",
    /\/blob\/[a-f0-9]{40}\/crates\/cellule-logic\/raft_command.rs#L\d+-L\d+$/,
  );
});

test("bucket proof waits for the owner record at the same epoch", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 740 });
  await page.goto("/docs/architecture/overview/");
  const demo = page.locator("#trace-write");
  const click = (name: string) =>
    demo.getByRole("button", { name, exact: true }).click();
  await demo.getByRole("button", { name: /Bucket/ }).click();
  for (const answer of ["Stale epoch", "Verify owner"]) {
    await click("Send POST");
    await click("Commit locally");
    await click("Upload LTX");
    await expect(demo.getByRole("status")).toContainText("same epoch");
    await expect(demo.locator(".gate-output")).toContainText("Reply held");
    await expect(
      demo.getByRole("button", { name: /Followers/ }),
    ).toBeDisabled();
    await click(answer);
    if (answer === "Stale epoch") {
      await expect(demo.getByRole("status")).toContainText("owner changed");
      await expect(demo.locator(".gate-output")).toContainText("No success");
      await expect(
        demo.getByRole("button", { name: "Deliver reply" }),
      ).toHaveCount(0);
      await click("Start again");
    } else {
      await expect(demo.getByRole("status")).toContainText("gate opens");
      await expect(demo.locator(".proof-options")).toContainText(
        "Owner verified",
      );
      await click("Deliver reply");
      await expect(demo.locator(".gate-output")).toContainText("200 OK");
    }
    await expect(
      page.locator("html").evaluate((el) => el.scrollWidth <= innerWidth),
    ).resolves.toBeTruthy();
  }
});

test("delivery connects each interactive stage to its actor", async ({
  page,
}) => {
  await page.goto("/docs/architecture/async-flow/#step-3");
  const figure = page.locator("#walkthrough");
  await expect(figure.locator("svg.flow-picture")).toBeVisible();
  await expect(figure.locator("#step-3")).toContainText("Consumer transaction");
  await figure.locator("#step-4").click();
  await expect(figure.locator(".step-description")).toContainText(
    "Storage sync",
  );
  await figure.locator("#step-5").click();
  await expect(figure.locator(".step-description")).toContainText(
    "Subscription checkpoint",
  );
});

test("guide snippets fit on a phone and link to the full example", async ({
  page,
}) => {
  await page.setViewportSize({ width: 375, height: 812 });
  await page.goto("/docs/primitives/transactions/#guide");
  const code = page.locator("#guide .guide-topic").first().locator("pre");
  await expect(code).toBeVisible();
  await expect(code).toContainText("tx.put_json(&receipt_key");
  expect(
    await code.evaluate((el) => el.scrollWidth - el.clientWidth),
  ).toBeLessThanOrEqual(1);
  await page.getByRole("link", { name: "View the full example" }).click();
  await expect(page).toHaveURL(/#example-code-0$/);
  await expect(page.locator("#example-code-0 h2")).toBeInViewport();
  await expect(page.locator("#example-code-0 pre")).toContainText(
    "storage.transaction_sync",
  );
});

test("a design opens with its diagram and keeps a return link in the guide", async ({
  page,
}) => {
  await page.goto("/docs/design/event-delivery/");
  const diagram = page.locator('[data-visual="overview"]');
  await expect(diagram).toBeVisible();
  await diagram.locator(".continue-guide a").click();
  await expect(page.locator("#guide")).toBeInViewport();
  await page
    .getByRole("link", { name: "View diagram", exact: false })
    .first()
    .click();
  await expect(diagram).toBeInViewport();
  await expect(page.locator(".diagram")).toHaveCount(1);
});

test("the limits diagram keeps the chosen branch across phone, text and desktop layouts", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/docs/primitives/limits/");
  const figure = page.locator(".guide-figure .diagram");
  const image = figure.locator("img");
  await expect(image).toHaveAttribute("width", "320");
  await expect(image).toBeVisible();
  const full = await figure.locator("[data-zoom]").getAttribute("href");
  const small = await image.getAttribute("data-compact");
  expect(small).toBeTruthy();
  expect(small).not.toBe(full);
  await expect(image).toHaveAttribute("src", small!);
  await figure.getByRole("button", { name: "Previous connection" }).click();
  await expect(image).toHaveAttribute("src", small + "#link-4");
  await expect(figure.locator(".connection-copy")).toContainText("Exhausted");
  await figure.getByRole("button", { name: "Read as text" }).click();
  await expect(figure.locator("[aria-current]")).toContainText(
    "Check saved changes",
  );
  await page.setViewportSize({ width: 1366, height: 950 });
  await expect(image).toHaveAttribute("width", "624");
  await expect(image).toBeHidden();
  await figure.getByRole("button", { name: "Show diagram" }).click();
  await expect(image).toHaveAttribute("src", full + "#link-4");
  await expect(image).toBeVisible();
  await figure.getByRole("button", { name: "Next connection" }).click();
  await expect(figure.locator(".connection-index")).toHaveText("1 / 5");
});

test("architecture keeps the selected control-plane check across screen sizes", async ({
  page,
}) => {
  await page.goto("/docs/architecture/");
  const map = page.locator("#walkthrough .diagram[data-system]");
  const detail = map.locator(".connection-explanation");
  await expect(detail).toContainText("Resolve the cell name");
  await map
    .getByRole("button", { name: "Next connection" })
    .press("ArrowRight");
  await expect(detail).toContainText("ownership record");
  const image = map.locator("img");
  await expect(image).toHaveAttribute("src", /#link-1$/);
  await page.setViewportSize({ width: 320, height: 760 });
  const compact = await image.getAttribute("data-compact");
  await expect(image).toHaveAttribute("src", compact + "#link-1");
  await map.getByRole("button", { name: "Read as text" }).click();
  await expect(map.locator("[aria-current]")).toContainText("ownership record");
});

test("the language choice follows the cart, primitives and restart commands", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/");
  await expect(page).toHaveTitle(/Build apps with stateful cells/);
  const list = page.getByRole("navigation", { name: "Cell handler examples" });
  const handler = page.locator("#handlers");
  const start = page.locator("#quickstart");
  const tasks = page.locator("#recipe");
  await expect(
    handler.locator("button[aria-pressed=true]").first(),
  ).toBeEnabled();
  for (const [name, file, project] of [
    ["Python", "app.py", "python"],
    ["JavaScript", "app.js", "node"],
    ["TypeScript", "app.ts", "javascript"],
    ["Rust", "main.rs", "rust"],
  ]) {
    await list.getByRole("link", { name, exact: true }).click();
    await expect(
      handler.getByRole("button", { name: new RegExp("^" + name) }),
    ).toHaveAttribute("aria-pressed", "true");
    await expect(handler.locator(".codebar a")).toContainText(
      "bindings/" + file,
    );
    await expect(tasks.locator(".codebar a")).toContainText(file);
    await expect(start.locator("li").first()).toContainText(
      "project-" + project + ".json",
    );
    await expect(handler.locator("pre")).toContainText("items");
    await expect(handler.locator("pre")).not.toContainText(/counter/i);
    await expect(start.locator("code").nth(1)).toContainText("/carts/42/book");
    await expect(start.locator("code").nth(1)).toContainText("/carts/43");
    await expect(start.locator("code").last()).toHaveText(
      "curl -fsS http://127.0.0.1:9876/carts/42",
    );
    await expect(tasks.getByRole("button", { name: /^Cells/ })).toHaveAttribute(
      "aria-pressed",
      "true",
    );
    await expect(tasks.locator("pre")).toContainText(/namespace|CARTS/);
    await expect(tasks.locator("pre")).not.toContainText(/counter/i);
    await expect(page.locator("#connections pre").first()).toContainText(
      "examples/streaming/project-" + project + ".json",
    );
  }
  await start.getByRole("combobox", { name: "Language Rust" }).click();
  await page.getByRole("option", { name: "JavaScript", exact: true }).click();
  await expect(start.locator("code").first()).toContainText(
    "CELLULE_NODE_ENTRY",
  );
  await tasks.getByRole("button", { name: "Streaming" }).click();
  await page.reload();
  await expect(tasks.locator(".codebar a")).toContainText("streaming/app.js");
  await expect(tasks.locator("pre")).toContainText("yield sseEvent");
  await expect(handler.locator(".codebar a")).toContainText("bindings/app.js");
  await tasks.getByRole("combobox", { name: "Language JavaScript" }).click();
  await page.getByRole("option", { name: "Python", exact: true }).click();
  await expect(tasks.locator(".codebar a")).toContainText("streaming/app.py");
  await expect(start.locator("code").first()).toContainText("PYO3_PYTHON");
});

test("the code language preference follows navigation, reloads and deep links", async ({
  page,
}) => {
  const preference = page.getByRole("combobox", { name: "Code language" });
  const first = page.locator("#example-code .source-example").first();
  await page.goto("/docs/primitives/cells/");
  await choose(page, "Code language", "Python");
  await expect(first).toHaveAttribute("id", "example-code-1");
  await expect(
    page.locator(".outline-topics a[href^='#example-code-']").first(),
  ).toHaveAttribute("href", "#example-code-1");
  await expect(page.locator("#guide .code-variants").first()).toContainText(
    "get_by_name",
  );
  await expect(page.locator("#guide .code-variants").last()).toContainText(
    "project-python.json",
  );
  await expect(page.locator("#example-code-3 .codebar a")).toContainText(
    "bindings/project-python.json",
  );
  await page.goto("/docs/#quickstart");
  await expect(page.locator("#quickstart-counter code").first()).toContainText(
    "PYO3_PYTHON",
  );
  await expect(
    page.locator("#quickstart-streaming code").first(),
  ).toContainText("project-python.json");
  await expect(
    page.locator('#example-code section[aria-label="Start"] pre'),
  ).toContainText("bindings/project-python.json");
  await choose(page, "Quickstart language", "JavaScript");
  await expect(preference).toHaveText("JavaScript");
  await page.reload();
  await expect(page.locator("#quickstart-counter code").first()).toContainText(
    "CELLULE_NODE_ENTRY",
  );
  await page.goto("/docs/primitives/cells/#example-code-2");
  await expect(first).toHaveAttribute("id", "example-code-4");
  await expect(page.locator("#example-code-2 h2")).toBeInViewport();
  await expect(page.locator("#example-code-2 pre")).toContainText("ctx.cell(");
  await choose(page, "Code language", "Python");
  await expect(page.locator("#example-code-1 h2")).toBeInViewport();
  await expect(page).toHaveURL(/#example-code$/);
  await choose(page, "Example language", "TypeScript");
  await expect(preference).toHaveText("TypeScript");
  await expect(first).toHaveAttribute("id", "example-code-2");
  await expect(page.locator("#example-code-3 .codebar a")).toContainText(
    "bindings/project-javascript.json",
  );
  await page.locator(".site-header .brand").click();
  await expect(page.locator("#handlers .codebar a")).toContainText(
    "bindings/app.ts",
  );
  await page.goto("/docs/languages/rust/");
  await expect(preference).toHaveText("TypeScript");
  await expect(first.locator(".codebar a")).toContainText(".rs");
  await expect(
    page.getByRole("combobox", { name: "Example language" }),
  ).toHaveCount(0);
});

test("mobile language preference updates snippets and startup commands together", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/#example-code-1");
  await expect(page.locator("#handlers .codebar a")).toContainText(
    "bindings/app.py",
  );
  for (const [slug, code, project] of [
    ["storage", "await ctx.storage.apply(", "bindings"],
    ["streams", "async def progress", "streaming"],
    ["websocket", 'ctx.websocket(event["id"])', "streaming"],
  ]) {
    await page.goto("/docs/primitives/" + slug + "/");
    await expect(
      page.getByRole("combobox", { name: "Code language" }),
    ).toHaveText("Python");
    await expect(
      page.locator("#guide .code-variants .codebar span").first(),
    ).toHaveText("Python");
    await expect(
      page.locator("#guide .code-variants pre").first(),
    ).toContainText(code);
    await expect(
      page.locator("#guide .code-variants pre").nth(1),
    ).toContainText(project + "/project-python.json");
    await expect(
      page
        .locator("#example-code .source-example")
        .first()
        .locator(".codebar a"),
    ).toContainText(project + "/app.py");
  }
  await choose(page, "Code language", "JavaScript");
  await expect(page.locator("#guide .code-variants pre").first()).toContainText(
    "ctx.websocket(event.id)",
  );
  await expect(page.locator("#guide .code-variants pre").nth(1)).toContainText(
    "project-node.json",
  );
  await choose(page, "Code language", "Rust");
  await expect(page.locator("#guide .code-variants pre").nth(1)).toContainText(
    "wsecho/project.json",
  );
});

test("language selection works when browser storage is unavailable", async ({
  page,
}) => {
  await page.addInitScript(() => {
    for (const key of ["getItem", "setItem"] as const) {
      const original = Storage.prototype[key];
      Storage.prototype[key] = function (
        this: Storage,
        name: string,
        value?: string,
      ) {
        if (name === "cellule.code-language")
          throw new Error("Storage is disabled");
        return Reflect.apply(original, this, [name, value]);
      };
    }
  });
  await page.goto("/docs/languages/?lang=python#example-code");
  await expect(
    page.getByRole("combobox", { name: "Code language" }),
  ).toHaveText("Python");
  await choose(page, "Example language", "JavaScript");
  await expect(page).toHaveURL(/\?lang=javascript#example-code$/);
  await expect(
    page.locator("#example-code .source-example").first(),
  ).toHaveAttribute("id", "example-code-3");
});

test("selecting a component, a transcript row and an expanded step shares one trace", async ({
  page,
}) => {
  await page.goto("/docs/architecture/#walkthrough");
  const map = page.locator("#walkthrough .diagram[data-system]");
  const node = (name: string) =>
    map.getByRole("button", { name: "Trace " + name, exact: true });
  const path = map.locator(".connection-copy");
  await node("SQLite").click();
  await expect(path).toHaveText("Handler → SQLite");
  await node("SQLite").click();
  await expect(path).toHaveText("SQLite → Output gate");
  await node("SQLite").click();
  await expect(path).toHaveText("SQLite → Capture");
  await node("Owner record").press("ArrowRight");
  await expect(node("Node lease")).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(path).toHaveText("Node lease → Owner");
  await map.getByRole("button", { name: "Read as text" }).click();
  const rows = map.getByRole("listitem");
  await rows.nth(3).getByRole("button").click();
  await expect(rows.nth(3)).toHaveAttribute("aria-current", "true");
  await rows.nth(3).getByRole("button").press("ArrowDown");
  await expect(rows.nth(4).getByRole("button")).toBeFocused();
  await map.getByRole("button", { name: "Show diagram" }).click();
  await expect(path).toHaveText("Handler → SQLite");
  await map.getByRole("link", { name: /Enlarge diagram/ }).click();
  const viewer = page.getByRole("dialog");
  await expect(viewer.getByRole("img")).toHaveAttribute("src", /#link-4$/);
  await viewer.getByRole("button", { name: "Next connection" }).click();
  await expect(viewer.locator(".connection-copy")).toHaveText(
    "SQLite → Output gate",
  );
  await expect(viewer.getByRole("img")).toHaveAttribute("src", /#link-5$/);
  await page.keyboard.press("Escape");
  await expect(map.locator("img")).toHaveAttribute("src", /#link-5$/);
  await page.setViewportSize({ width: 390, height: 844 });
  // The resize observer swaps the two sets of controls after the viewport changes.
  await expect(map.locator('[data-layout="narrow"]')).toBeVisible();
  await node("Owner record").click();
  await expect(path).toHaveText("Owner record → Owner");
  await expect(map.locator("img")).toHaveAttribute("width", "320");
});

test("diagram playback is opt-in and pauses on manual selection", async ({
  page,
}) => {
  await page.clock.install();
  await page.goto("/docs/primitives/limits/#walkthrough");
  const map = page.locator(".guide-figure .diagram");
  const button = (name: string) =>
    map.getByRole("button", { name, exact: true });
  const counter = map.locator(".connection-index");
  await button("Play diagram").click();
  await expect(button("Pause diagram")).toBeVisible();
  await page.clock.fastForward(3600);
  await expect(counter).toHaveText("2 / 5");
  await button("Trace Check saved changes").click();
  await expect(counter).toHaveText("5 / 5");
  await expect(button("Play diagram")).toBeVisible();
  await button("Play diagram").click();
  await expect(counter).toHaveText("1 / 5");
  await button("Pause diagram").click();
  await page.clock.fastForward(4000);
  await expect(counter).toHaveText("1 / 5");
  await button("Next connection").press("End");
  await expect(counter).toHaveText("5 / 5");
  await button("Previous connection").press("Home");
  await expect(counter).toHaveText("1 / 5");
});

test("arrow keys follow the displayed path when the card grid reflows", async ({
  page,
}) => {
  await page.goto("/docs/architecture/routing-flow/#step-2");
  await expect(page.locator("#step-2")).toHaveAttribute("aria-pressed", "true");
  await page.locator("#step-2").press("ArrowRight");
  await expect(page.locator("#step-3")).toBeFocused();
  await page.setViewportSize({ width: 320, height: 760 });
  await page.locator("#step-3").press("ArrowRight");
  await expect(page.locator("#step-4")).toHaveAttribute("aria-pressed", "true");
  await expect(page).toHaveURL(/#step-4$/);
  await page.keyboard.press("Home");
  await expect(page.locator("#step-0")).toBeFocused();
  await page.keyboard.press("End");
  await expect(page.locator("#step-5")).toBeFocused();
});

test("learning paths lead to diagrams, experiments and working code", async ({
  page,
}) => {
  await page.goto("/docs/");
  const paths = page.getByRole("navigation", { name: "Learning paths" });
  await expect(paths.locator("a")).toHaveCount(9);
  await paths.getByText("Replicate a write").click();
  await expect(page).toHaveURL(/\/architecture\/multi-raft\/$/);
  const question = page.locator(".checkpoint");
  await question.locator("summary").click();
  await expect(question).toContainText("existing image");
  await page.locator(".crumb").getByText("Run a fleet").click();
  await expect(page.locator("#path-3")).toBeInViewport();
  await page.goto("/docs/operate/");
  await page.locator(".guide-path a").nth(1).click();
  await expect(page).toHaveURL(/\/observability\/#example-code$/);
  await expect(page.locator("#example-code pre").first()).toBeInViewport();
});

test("a reference drawing can step, switch to text and open the implementation", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/docs/reference/crates/cellule-guest/");
  const drawing = page.locator("#walkthrough .diagram");
  await expect(drawing.locator("img")).toBeVisible();
  await drawing.locator("[data-hop]").last().click();
  await expect(drawing).toContainText("2 / 4");
  await drawing.locator("[data-switch]").click();
  await expect(drawing.locator(".diagram-lines")).toBeVisible();
  await expect(page.locator("#example-code-0")).toContainText(
    "max_batch_operations",
  );
});

test("voter labels remain light against the navy fill in both themes", async ({
  page,
  browserName,
}) => {
  const tab = tabKey(browserName);
  await page.goto("/#durability");
  const voter = page.locator(".proof-voters button").nth(1);
  for (const dark of [false, true]) {
    if (dark) await page.getByLabel("Toggle theme").first().click();
    await voter.hover();
    await expect(voter.locator("span").first()).toHaveCSS(
      "color",
      "rgb(243, 247, 255)",
    );
    await voter.click();
    await page.mouse.move(1, 1);
    await page.keyboard.press(tab);
    await page.keyboard.press("Shift+" + tab);
    await expect(voter).toBeFocused();
    await expect(voter.locator("span").first()).toHaveCSS(
      "color",
      "rgb(243, 247, 255)",
    );
  }
});
