// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { readFileSync } from "node:fs";
import { chromium, expect } from "@playwright/test";
import { AxeBuilder } from "@axe-core/playwright";
import { href } from "../lib/model.ts";

const { pages } = JSON.parse(
  readFileSync(".generated/index-data.json", "utf8"),
);
const routes = ["/", ...pages.map((page) => href(page.slug))];
const browser = await chromium.launch();
const failures = [];
let checkedSections = 0;
let checkedDiagrams = 0;
async function check(routes) {
  const context = await browser.newContext({
    baseURL: "http://127.0.0.1:8787",
    viewport: { width: 360, height: 800 },
  });
  const page = await context.newPage();
  page.on("pageerror", (error) =>
    failures.push(page.url() + " " + error.message),
  );
  page.setDefaultTimeout(6000);
  for (const path of routes) {
    try {
      const response = await page.goto(path);
      expect(response.status()).toBe(200);
      await expect(page.locator(".search-btn")).toBeEnabled();
      const visual = page.locator("main [data-visual]").first();
      await expect(visual).toBeVisible();
      // The first ResizeObserver callback swaps in the compact SVG. Decoding
      // the desktop resource during that swap aborts the browser's decode.
      await page.waitForFunction(
        () => !document.querySelector(".diagram:not([data-mode])"),
      );
      await page.evaluate(async () => {
        await document.fonts.ready;
        await Promise.all(
          Array.from(document.images, async (image) => {
            image.loading = "eager";
            await image.decode();
          }),
        );
      });
      // Both the homepage and the docs are continuous articles. Check
      // reading order before expanding optional details for the audit.
      const home = path === "/";
      const chapters = await page
        .locator(home ? "main > section" : "article > .doc-chapter")
        .evaluateAll((items) =>
          items.map((item) => {
            const { top, bottom, height } = item.getBoundingClientRect();
            return { id: item.id, top, bottom, height };
          }),
        );
      const ids = chapters.map((c) => c.id);
      expect(ids.length).toBeGreaterThan(0);
      expect(ids).toEqual(
        await page
          .locator(home ? ".chapter-rail a" : ".mobile-toc a[data-depth='2']")
          .evaluateAll((links) => links.map((link) => link.hash.slice(1))),
      );
      for (const [i, chapter] of chapters.entries()) {
        expect(chapter.height, chapter.id).toBeGreaterThan(0);
        if (home)
          expect(chapter.height, chapter.id).toBeLessThanOrEqual(
            i ? 3 * 800 : 800,
          );
        if (i)
          expect(chapter.top, chapter.id).toBeGreaterThanOrEqual(
            chapters[i - 1].bottom,
          );
      }
      if (!home) {
        // Keep the first example, demo or directory within three phone
        // screens. Full articles and source listings continue below it.
        expect(
          await visual.evaluate((el) => el.getBoundingClientRect().bottom),
        ).toBeLessThanOrEqual(3 * 800);
        const hidden = await page
          .locator(".mobile-toc a")
          .evaluateAll((links) =>
            links
              .filter(
                (link) =>
                  !document.getElementById(link.hash.slice(1))?.getClientRects()
                    .length,
              )
              .map((link) => link.hash),
          );
        expect(hidden, "Unreachable sections").toEqual([]);
      }
      const illustrations = await page
        .locator('img[src^="/library/"][src$=".svg"]')
        .count();
      let visited = 0;
      for (const view of ids) {
        const selector = "#" + view;
        const pane = page.locator(selector);
        await expect(pane).toBeVisible();
        expect(
          await page.evaluate(() => document.documentElement.scrollWidth),
          view,
        ).toBeLessThanOrEqual(360);
        const expand = pane.locator(".reading-choice");
        if (await expand.count()) await expand.click();
        const { violations } = await new AxeBuilder({ page })
          .include(selector)
          .withTags(["wcag2a", "wcag2aa", "wcag21a", "wcag21aa", "wcag22aa"])
          .analyze();
        for (const { id, nodes } of violations)
          failures.push(
            path + "#" + view + " " + id + " " + nodes[0].target.join(" "),
          );
        checkedSections++;
        // Check every placement, including figures in previously collapsed
        // topics. Exercise both visual and text forms, then restore the default.
        const placements = await pane
          .locator(".diagram")
          .evaluateAll((figures) => {
            for (const figure of figures) {
              const image = figure.querySelector("img");
              const lines = figure.querySelector(".diagram-lines");
              const button = figure.querySelector("[data-switch]");
              const visible = (node) => node.getBoundingClientRect().height > 0;
              const check = () => {
                if (visible(image) === visible(lines) || !visible(button))
                  throw Error("Expected one readable mode for " + image.src);
              };
              check();
              if (
                !visible(image) ||
                button.textContent.trim() !== "Read as text"
              )
                throw Error("Expected diagram by default for " + image.src);
              const fit = Math.min(
                image.clientWidth / Number(image.getAttribute("width")),
                image.clientHeight / Number(image.getAttribute("height")),
              );
              if (fit * Number(figure.dataset.minFont) < 11.9)
                throw Error("Unreadable default labels in " + image.src);
              const rows = lines.querySelectorAll('[role="listitem"]');
              if (rows.length > 1) {
                for (const target of figure.querySelectorAll("[data-node]")) {
                  if (!visible(target)) continue;
                  const box = target.getBoundingClientRect(),
                    frame = image.getBoundingClientRect();
                  if (
                    box.left < frame.left - 1 ||
                    box.top < frame.top - 1 ||
                    box.right > frame.right + 1 ||
                    box.bottom > frame.bottom + 1
                  )
                    throw Error("Component outside the drawing " + image.src);
                  target.click();
                  const index = Number(figure.dataset.index);
                  if (
                    !target.dataset.node.split(",").includes(String(index)) ||
                    !rows[index].hasAttribute("aria-current")
                  )
                    throw Error("Disconnected component " + image.src);
                }
                rows[0].querySelector("button").click();
                const next = figure.querySelector('[data-hop="1"]');
                const back = figure.querySelector('[data-hop="-1"]');
                if (!visible(next) || !visible(back))
                  throw Error("Missing trace controls " + image.src);
                for (let i = 1; i <= rows.length; i++) {
                  next.click();
                  const index = i % rows.length;
                  if (
                    lines.querySelector("[aria-current=true]") !==
                      rows[index] ||
                    !image.src.endsWith("#link-" + index)
                  )
                    throw Error("Trace out of sync " + image.src);
                }
                back.click();
                if (!rows[rows.length - 1].hasAttribute("aria-current"))
                  throw Error("Reverse trace failed " + image.src);
                next.click();
              }
              button.click();
              check();
              if (
                !visible(lines) ||
                button.textContent.trim() !== "Show diagram"
              )
                throw Error("Cannot switch " + image.src);
              button.click();
              check();
              if (
                !visible(image) ||
                button.textContent.trim() !== "Read as text"
              )
                throw Error("Cannot restore diagram for " + image.src);
            }
            return figures.length;
          });
        visited += placements;
        const explorers = pane.locator('[data-visual="explorer"]');
        for (const visual of await explorers.all()) {
          const second = visual.locator("#step-1");
          await expect(async () => {
            await second.click();
            await expect(second).toHaveAttribute("aria-pressed", "true", {
              timeout: 450,
            });
          }).toPass({ timeout: 4000 });
          await expect(visual.locator(".step-description p")).toHaveText(/\S/);
        }
        expect(
          await page.evaluate(() => document.documentElement.scrollWidth),
          view,
        ).toBeLessThanOrEqual(360);
      }
      expect(visited).toBe(illustrations);
      checkedDiagrams += visited;
    } catch (error) {
      failures.push(path + " " + error.message.slice(0, 350));
    }
  }
  await context.close();
}
try {
  await Promise.all(
    [0, 1, 2].map((n) => check(routes.filter((_, index) => index % 3 === n))),
  );
} finally {
  await browser.close();
}
console.log(
  "Reviewed " +
    routes.length +
    " mobile pages and " +
    checkedSections +
    " sections, including " +
    checkedDiagrams +
    " diagram placements in Chromium.",
);
if (failures.length) {
  console.error(failures.slice(0, 25).join("\n"));
  throw Error(failures.length + " browser failures");
}
