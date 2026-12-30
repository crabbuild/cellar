// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { origin } from "@/lib/source";
export const dynamic = "force-static";
export default function robots() {
  return {
    rules: { userAgent: "*", allow: "/" },
    sitemap: origin + "/sitemap.xml",
  };
}
