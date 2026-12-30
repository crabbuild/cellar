// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import type { SearchEntry } from "./model.ts";
const aliases: Record<string, string> = {
  "lost reply": "routing and rpc",
  fenced: "operate a fleet",
  quickstart: "run your first cell",
  "tx.emit": "outbox and inbox",
  "cellule install": "cli reference",
  cell_kv: "cell-local kv",
  wait_until: "event-owned work",
};
export function rank(data: SearchEntry[], query: string) {
  const q = query.trim().toLowerCase(),
    words = q.split(/\s+/);
  const scores: { item: SearchEntry; score: number }[] = [];
  for (const item of data) {
    const title = item.title.toLowerCase(),
      desc = item.description.toLowerCase(),
      terms = item.terms.toLowerCase();
    const boost = aliases[q] && title.includes(aliases[q]);
    if (
      !boost &&
      !words.every(
        (word) =>
          title.includes(word) || desc.includes(word) || terms.includes(word),
      )
    )
      continue;
    const score =
      (boost ? 200 : 0) +
      (title === q ? 120 : title.includes(q) ? 70 : 0) +
      (terms.includes(q) ? 25 : 0) +
      (desc.includes(q) ? 15 : 0) +
      (item.section === "Designs & decisions" ? -18 : 0) +
      (item.section === "Primitives" ? 8 : 0);
    scores.push({ item, score });
  }
  return scores
    .sort((a, b) => b.score - a.score)
    .slice(0, 25)
    .map((s) => s.item);
}
