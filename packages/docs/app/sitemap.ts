// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { origin, pages } from "@/lib/source";
import { href } from "@/lib/model";
export const dynamic = "force-static";
export default function sitemap() {
  return [
    { url: origin + "/" },
    ...pages.map((p) => ({ url: origin + href(p.slug) })),
  ];
}
