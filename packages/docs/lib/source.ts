// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { loader } from "fumadocs-core/source";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { href, type Item, type Article } from "./model";
import data from "../.generated/index-data.json";

export const sha = data.sha;
export const bindingCommands = data.bindingCommands;
export const streamingCommands = data.streamingCommands;
export const pages = data.pages as Item[];
const source = loader({
  baseUrl: "/docs",
  url: (slugs) => href(slugs.join("/")),
  source: {
    files: pages.map((item) => ({
      type: "page" as const,
      path: (item.slug || "index") + ".md",
      slugs: item.slug ? item.slug.split("/") : [],
      data: { ...item, description: item.summary },
    })),
  },
});
export function getItem(slugs: string[] = []): Item | undefined {
  const page = source.getPage(slugs);
  return page
    ? pages.find((item) => item.slug === page.slugs.join("/"))
    : undefined;
}
export const params = () =>
  source.getPages().map((page) => ({ slug: page.slugs }));
export function getArticle(slug: string): Article {
  return JSON.parse(
    readFileSync(
      join(
        process.cwd(),
        ".generated",
        (slug.replaceAll("/", "__") || "index") + ".json",
      ),
      "utf8",
    ),
  );
}
export const origin = process.env.SITE_ORIGIN ?? "https://cellule.dev";
