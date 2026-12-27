// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import { readFileSync } from "node:fs";
import { chromium, expect } from "@playwright/test";
import { href } from "../lib/model.ts";

const { pages } = JSON.parse(
  readFileSync(".generated/index-data.json", "utf8"),
);
const routes = ["/", ...pages.map((page) => href(page.slug))];
const browser = await chromium.launch();
const failures = [];
let checkedViews = 0;
async function check(routes) {
  const page = await browser.newPage({
    baseURL: "http://127.0.0.1:8787",
    viewport: { width: 360, height: 800 },
  });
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
      await page.evaluate(async () => {
        await document.fonts.ready;
        await Promise.all(
          Array.from(document.images, async (image) => {
            image.loading = "eager";
            await image.decode();
          }),
        );
      });
      // A default visit should fit within three phone screens. Long
      // references, source listings and complete records remain opt-in.
      expect(
        await page.evaluate(() => document.documentElement.scrollHeight),
      ).toBeLessThanOrEqual(3 * 800);
      const views = await page
        .locator("[data-view]")
        .evaluateAll((items) => items.map((item) => item.dataset.view));
      expect(views.length).toBeGreaterThan(0);
      for (const view of views) {
        const pane = page.locator('[data-view="' + view + '"]');
        if (!(await pane.isVisible())) {
          await page.locator('.view-links a[href="#' + view + '"]').click();
        }
        await expect(pane).toBeVisible();
        await expect(page.locator("[data-view]:visible")).toHaveCount(1);
        expect(
          await page.evaluate(() => document.documentElement.scrollWidth),
          view,
        ).toBeLessThanOrEqual(360);
        checkedViews++;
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
    } catch (error) {
      failures.push(path + " " + error.message.slice(0, 350));
    }
  }
  await page.close();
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
    checkedViews +
    " views in Chromium.",
);
if (failures.length) {
  console.error(failures.slice(0, 25).join("\n"));
  throw Error(failures.length + " browser failures");
}
