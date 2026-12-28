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
  ArrowUp,
  AlarmClock,
  ListOrdered,
  FileStack,
  Radio,
  Cable,
  Braces,
  Cog,
  FileCode2,
  FileJson2,
} from "lucide-react";
import { IdentityDemo, ReplicationDemo } from "@/components/home-labs";
import { UseCases } from "@/components/use-cases";
import { DiagramSources } from "@/components/diagram-sources";
import { CellNetwork } from "@/components/cell-network";
import "./home.css";
import { FleetMap } from "@/components/fleet-map";
import { href } from "@/lib/model";
import { getArticle } from "@/lib/source";
import { HomeExamples } from "@/components/home-examples";
import { ArticleTools } from "@/components/copy";
import { HomeIndex } from "@/components/home-index";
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
  ["alarms", "Alarms", "Schedule a wake-up", AlarmClock],
  ["queue", "Queues", "Send a job", ListOrdered],
  ["transactions", "Transactions", "Save a receipt", Braces],
  ["websocket", "WebSockets", "Accept a socket", Cable],
  ["event-stream", "Events", "Define a stream event", Radio],
  ["filesystem", "Files", "Append to a file", FileStack],
] as const;
const languages = {
  Rust: ["Native transaction", Cog],
  Python: ["Snapshot check in CPython", FileCode2],
  TypeScript: ["Snapshot check in JavaScript", FileJson2],
} as const;

export default function Home() {
  return (
    <main id="main" className="landing">
      <HomeIndex />
      <section id="overview" className="hero" aria-labelledby="headline">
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

      <UseCases />
      <IdentityDemo />

      <section
        className="handlers"
        id="handlers"
        aria-labelledby="handlers-title"
      >
        <HomeExamples
          anchor="example-code"
          panels={getArticle("languages").panels.map((panel) => {
            const [detail, Icon] =
              languages[panel.label as keyof typeof languages];
            return { ...panel, detail, icon: <Icon size={21} /> };
          })}
          more={
            <Link
              prefetch={false}
              href="/docs/languages/"
              className="text-link"
            >
              Compare the handlers <ArrowRight size={16} />
            </Link>
          }
        >
          <span className="eyebrow">Handlers</span>
          <h2 id="handlers-title">Two writes arrive at once.</h2>
          <p>
            Both callers want to increment the same counter. Read and write in
            one transaction, or reject a write if its snapshot is stale.
          </p>
        </HomeExamples>
      </section>

      <section id="recipes" aria-labelledby="recipes-title">
        <HomeExamples
          anchor="recipe"
          panels={examples.map(([id, label, detail, Icon]) => ({
            ...getArticle("primitives/" + id).panels[0],
            label,
            icon: <Icon size={21} />,
            detail,
            guide: href("primitives/" + id) + "#try-it-locally",
          }))}
          more={
            <Link
              prefetch={false}
              href="/docs/primitives/"
              className="text-link"
            >
              Browse all primitives <ArrowRight size={16} />
            </Link>
          }
        >
          <span className="eyebrow">Primitives</span>
          <h2 id="recipes-title">What can a cell do?</h2>
          <p>Pick a task to see the Rust code from a working example.</p>
        </HomeExamples>
      </section>

      <ReplicationDemo />
      <section
        className="fleet-section"
        id="fleet"
        aria-labelledby="fleet-title"
      >
        <div className="wrap start-panel fleet-layout">
          <div className="fleet-intro">
            <span className="eyebrow">Server outages</span>
            <h2 id="fleet-title">Take a server offline.</h2>
            <p>
              Each group needs two of its three voters to commit. Turn off A and
              B, then compare Carts with Rooms.
            </p>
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

      <section id="quickstart" aria-labelledby="start-title">
        <div className="wrap start-panel">
          <div>
            <span className="eyebrow">Quickstart</span>
            <h2 id="start-title">Try a restart on your machine.</h2>
            <p>
              Run the native counter from a checkout of Cellar. Stop it with
              Ctrl-C, repeat the start command, then read the same cell.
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
        </div>
      </section>

      <section
        className="wrap library"
        id="guides"
        aria-labelledby="guides-title"
      >
        <div className="chapter-heading">
          <span className="eyebrow">Guides</span>
          <h2 id="guides-title">Where does a cell end?</h2>
          <p>
            Keep a business rule and the data it needs in one cell. Changes
            across cells require coordination.
          </p>
          <Link
            prefetch={false}
            href="/docs/concepts/modeling/"
            className="text-link"
          >
            Model your application <ArrowRight size={16} />
          </Link>
        </div>
        <div className="tiles">
          {paths.map(([url, name, text, Icon]) => (
            <a key={url} href={href(url)}>
              <Icon />
              <h3>
                {name}
                <ArrowUpRight size={17} />
              </h3>
              <p>{text}</p>
            </a>
          ))}
        </div>
        <a href="#overview" className="text-link">
          Back to top <ArrowUp size={15} />
        </a>
      </section>
      <ArticleTools />
    </main>
  );
}
