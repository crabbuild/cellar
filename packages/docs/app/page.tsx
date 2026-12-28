// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import Link from "next/link";
import {
  ArrowRight,
  ArrowUpRight,
  Box,
  LayoutGrid,
  Boxes,
  Database,
  Layers,
  Network,
  Terminal,
  Waypoints,
} from "lucide-react";
import { IdentityDemo, ReplicationDemo } from "@/components/home-labs";
import { UseCases } from "@/components/use-cases";
import { DiagramSources } from "@/components/diagram-sources";
import { CellNetwork } from "@/components/cell-network";
import "./home.css";
import { FleetMap } from "@/components/fleet-map";
import { href } from "@/lib/model";
import { getArticle } from "@/lib/source";
import { SourceExample } from "@/components/source-example";
import { ArticleTools } from "@/components/copy";
import { Views } from "@/components/views";
import { IntroCode } from "@/components/intro-code";
export const metadata = { alternates: { canonical: "/" } };
const paths = [
  [
    "concepts/cellularization",
    "Core concepts",
    "Choose which changes belong in one cell.",
    Box,
    LayoutGrid,
    Boxes,
  ],
  [
    "architecture/multi-raft",
    "Multi-Raft",
    "Take a voter offline and follow the election.",
    Network,
  ],
  [
    "primitives",
    "Primitives",
    "Find APIs for storage, messaging and compute.",
    Database,
  ],
  [
    "durability",
    "Durability",
    "Compare local, Bucket, Fleet, Quorum and S3.",
    Layers,
  ],
  ["examples", "Examples", "Run a project and inspect its source.", Terminal],
  [
    "deploy/first-deployment",
    "Deployment",
    "Package, install and verify a release.",
    Waypoints,
  ],
] as const;
const examples = [
  ["alarms", "Alarms"],
  ["queue", "Queues"],
  ["transactions", "Transactions"],
  ["websocket", "WebSockets"],
  ["event-stream", "Events"],
  ["filesystem", "Files"],
];
export default function Home() {
  return (
    <main id="main" className="landing">
      <section className="hero" aria-labelledby="headline">
        <div className="hero-copy">
          <Link
            prefetch={false}
            href="/docs/concepts/cellularization/"
            className="architecture-link"
          >
            <Boxes size={17} /> Cell-based architecture{" "}
            <ArrowUpRight size={14} />
          </Link>
          <h1 id="headline">
            One database <em>per cell.</em>
          </h1>
          <p>
            Give every account, room, or agent its own SQLite database. Write
            your logic in Rust. Cellar handles routing and recovery.
          </p>
          <div className="row ctas">
            <Link
              prefetch={false}
              className="button primary-btn"
              href="/docs/start/quickstart/"
            >
              Get started <ArrowRight size={17} />
            </Link>
            <a className="button" href="#use-cases">
              <LayoutGrid size={16} /> Explore use cases
            </a>
          </div>
        </div>
        <CellNetwork />
      </section>
      <Views
        home
        views={[
          { id: "use-cases", label: "Use cases", content: <UseCases /> },
          { id: "cells", label: "Cell identity", content: <IdentityDemo /> },
          {
            id: "quickstart",
            label: "Quickstart",
            content: (
              <section className="wrap start-panel" id="quickstart">
                <div>
                  <span className="eyebrow">Quickstart</span>
                  <h2>
                    What survives
                    <br />a restart?
                  </h2>
                  <p>
                    Increment a counter, restart the process and read it again.
                    The count survives.
                  </p>
                  <Link
                    prefetch={false}
                    className="text-link"
                    href="/docs/start/quickstart/"
                  >
                    Open the walkthrough <ArrowRight size={16} />
                  </Link>
                </div>
                <IntroCode />
              </section>
            ),
          },
          {
            id: "handlers",
            label: "Languages",
            content: (
              <section className="wrap start-panel" id="handlers">
                <div>
                  <span className="eyebrow">Inside a cell</span>
                  <h2>Two writes arrive at once.</h2>
                  <p>
                    Both requests read 12. How do you keep one increment from
                    overwriting the other? Compare a Rust transaction with
                    checked writes in Python and TypeScript.
                  </p>
                  <Link
                    prefetch={false}
                    className="text-link"
                    href="/docs/languages/"
                  >
                    Compare the handlers <ArrowRight size={16} />
                  </Link>
                </div>
                <SourceExample panels={getArticle("languages").panels} />
              </section>
            ),
          },
          {
            id: "durability",
            label: "Durability",
            content: <ReplicationDemo />,
          },
          {
            id: "recipes",
            label: "Primitives",
            content: (
              <section className="wrap start-panel" id="recipes">
                <div>
                  <span className="eyebrow">Primitive examples</span>
                  <h2>Work that outlives a request.</h2>
                  <p>
                    Schedule a wake-up, queue a job or publish an event. Explore
                    the SDK through working examples.
                  </p>
                  <Link
                    prefetch={false}
                    className="text-link"
                    href="/docs/primitives/"
                  >
                    Browse all primitives <ArrowRight size={16} />
                  </Link>
                </div>
                <SourceExample
                  anchor="recipe"
                  panels={examples.map(([id, label]) => ({
                    ...getArticle("primitives/" + id).panels[0],
                    label,
                  }))}
                  guides={examples.map(
                    ([id]) => href("primitives/" + id) + "#try-it-locally",
                  )}
                />
              </section>
            ),
          },
          {
            id: "guides",
            label: "Guides",
            content: (
              <section className="wrap library" id="guides">
                <h2>Is Cellar a good fit?</h2>
                <p className="fit-summary">
                  Keep each business rule and the data it needs in one cell.
                  Changes across cells require coordination.{" "}
                  <Link
                    prefetch={false}
                    href="/docs/concepts/modeling/"
                    className="text-link"
                  >
                    Model your application <ArrowRight size={15} />
                  </Link>
                </p>
                <div className="tiles">
                  {paths.map(([url, name, text, Icon]) => (
                    <a href={href(url)} key={name}>
                      <Icon />
                      <h3>
                        {name}
                        <ArrowUpRight size={17} />
                      </h3>
                      <p>{text}</p>
                    </a>
                  ))}
                </div>
              </section>
            ),
          },
        ]}
      />
      <section
        className="fleet-section"
        id="fleet"
        aria-labelledby="fleet-title"
      >
        <div className="wrap fleet-layout">
          <div className="fleet-intro">
            <span className="eyebrow">Interactive simulation</span>
            <h2 id="fleet-title">Test a server outage</h2>
            <p>Turn off a server. Which groups can still commit a write?</p>
            <Link
              className="text-link"
              href="/docs/architecture/multi-raft/"
              prefetch={false}
            >
              Explore Multi-Raft <ArrowRight size={16} />
            </Link>
          </div>
          <FleetMap>
            <DiagramSources topic="raft" />
          </FleetMap>
        </div>
      </section>
      <ArticleTools />
    </main>
  );
}
