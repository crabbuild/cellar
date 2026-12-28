// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import Link from "next/link";
import {
  ArrowRight,
  ArrowUpRight,
  Box,
  Database,
  Layers,
  Network,
  Terminal,
  Waypoints,
} from "lucide-react";
import { IdentityDemo, ReplicationDemo } from "@/components/home-labs";
import { UseCases } from "@/components/use-cases";
import { DiagramSources } from "@/components/diagram-sources";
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
    <main id="main">
      <div className="hero-bg">
        <div className="hero wrap">
          <div className="hero-copy">
            <Link
              prefetch={false}
              href="/docs/concepts/cellularization/"
              className="kicker"
            >
              <span className="pulse" /> Cell-based architecture{" "}
              <ArrowUpRight size={14} />
            </Link>
            <h1>
              One database <em>per cell.</em>
            </h1>
            <p>
              Model each account, room or job as a named cell in Rust. Cellar
              routes requests to its owner and keeps its SQLite state durable.
            </p>
            <div className="row ctas">
              <Link
                prefetch={false}
                className="button primary-btn"
                href="/docs/start/quickstart/"
              >
                Get started <ArrowRight size={18} />
              </Link>
              <a className="button" href="#use-cases">
                Explore use cases
              </a>
            </div>
          </div>
          <FleetMap>
            <DiagramSources topic="raft" />
          </FleetMap>
        </div>
      </div>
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
                    Run a local counter. Write once, restart the process and
                    read the same name. The count should still be there.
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
                  Cellar works best when each account, room or job can enforce
                  its own rules. Independent cells can run on different servers.
                  A transaction stays within one cell, so changes across cells
                  need coordination.{" "}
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
      <ArticleTools />
    </main>
  );
}
