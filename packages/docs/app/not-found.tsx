// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import Link from "next/link";
import { Unplug } from "lucide-react";
export default function Missing() {
  return (
    <main className="wrap library" id="main">
      <Unplug size={54} data-visual="missing" />
      <h1>Page not found</h1>
      <p>
        Check the address, open search or return to the{" "}
        <Link prefetch={false} className="text-link" href="/docs/">
          documentation index
        </Link>
        .
      </p>
    </main>
  );
}
