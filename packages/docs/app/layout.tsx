// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import Link from "next/link";
import { RootProvider } from "fumadocs-ui/provider/next";
import type { Metadata } from "next";
import { Header } from "@/components/header";
import { origin, sha } from "@/lib/source";
import { repo } from "@/lib/model";
import "./styles.css";
import "./visuals.css";
import "./quickstart.css";
import "./reader.css";
import "./diagrams.css";
import "./routes.css";
import "./controls.css";

export const metadata: Metadata = {
  metadataBase: new URL(origin),
  title: {
    default: "Cellar — Durable cells for Rust",
    template: "%s · Cellar",
  },
  description:
    "Cellar is an open-source Rust framework and control plane for building large-scale distributed applications with cell-based architecture.",
  icons: { icon: "/cellar.svg" },
};
export default function Layout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en" suppressHydrationWarning>
      <body>
        <RootProvider
          search={{ enabled: false }}
          theme={{ defaultTheme: "light", hotKey: false }}
        >
          <a className="skip" href="#main">
            Skip to content
          </a>
          <Header />
          {children}
          <footer className="site-footer">
            <span>
              Cellar <span aria-hidden> / </span> Apache 2.0
            </span>
            <div>
              <Link prefetch={false} href="/docs/contribute/">
                Contribute
              </Link>
              <Link prefetch={false} href="/docs/operate/readiness/">
                Release gates
              </Link>
              <a href={repo + "/tree/" + sha}>Source · {sha.slice(0, 7)}</a>
            </div>
          </footer>
        </RootProvider>
      </body>
    </html>
  );
}
