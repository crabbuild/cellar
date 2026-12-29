// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import Link from "next/link";
import {
  ArrowRight,
  ArrowUpRight,
  Box,
  Route,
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
  FileCode,
} from "lucide-react";
import { ReplicationDemo } from "@/components/home-labs";
import { CartDemo } from "@/components/cart-demo";
import { UseCases } from "@/components/use-cases";
import { DiagramSources } from "@/components/diagram-sources";
import { CellNetwork } from "@/components/cell-network";
import "./home.css";
import "./journey.css";
import { walkthrough } from "@/content/home";
import { AlarmExample, RoomExample } from "@/components/home-work";
import { FleetMap } from "@/components/fleet-map";
import { href } from "@/lib/model";
import { languages } from "@/content/languages";
import { LanguageLinks, LanguagePicker } from "@/components/language";
import { bindingCommands, getArticle, streamingCommands } from "@/lib/source";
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
    "primitives",
    "Primitives",
    "Find APIs for storage, messaging and compute.",
    Database,
  ],
  [
    "architecture/multi-raft",
    "Multi-Raft",
    "Take a voter offline and follow the election.",
    Network,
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
  ["cells", "Cells", "Route a request", Route],
  ["streams", "Streaming", "Send live updates", Radio],
] as const;
const icons = {
  Rust: Cog,
  Python: FileCode2,
  TypeScript: FileJson2,
  JavaScript: FileCode,
};

export default function Home() {
  const handlers = getArticle("languages").panels;
  const alarm = getArticle("primitives/alarms").panels.find(
    (p) => p.label === "Handle",
  );
  if (!alarm) throw Error("Missing alarm handler example");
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
            Build apps with <em>stateful cells.</em>
          </h1>
          <p>
            Cellar runs your code in named cells, gives each cell its own SQLite
            database, and handles routing and recovery.
          </p>
          <LanguageLinks />
          <div className="row ctas">
            <Link
              prefetch={false}
              className="button primary-btn"
              href="/docs/start/quickstart/"
            >
              Get started <ArrowRight size={17} />
            </Link>
            <a className="button" href="#cells">
              <Route size={16} /> Trace a request
            </a>
          </div>
        </div>
        <CellNetwork />
      </section>

      <nav className="wrap walkthrough" aria-label="Homepage walkthrough">
        {walkthrough.map(({ title, topics }, index) => {
          const Icon = [Box, Braces, Network][index];
          return (
            <div key={title}>
              <strong>
                <Icon aria-hidden size={19} />
                {title}
              </strong>
              <div>
                {topics.map(([id, label]) => (
                  <a key={id} href={"#" + id}>
                    {label}
                  </a>
                ))}
              </div>
            </div>
          );
        })}
      </nav>
      <section
        className="wrap start-panel home-model"
        id="cells"
        aria-labelledby="cells-title"
      >
        <div>
          <span className="eyebrow">Cell identity</span>
          <h2 id="cells-title">Two devices, one cart.</h2>
          <p>
            A cell is a durable object with its own SQLite database. In{" "}
            <code>Cart/42</code>, <code>Cart</code> is the class and{" "}
            <code>42</code> is the name.
          </p>
          <p>
            Add a book on Maya’s phone. Check her laptop, then restart the host.
            Her book stays in the cart. Leo’s cart stays empty.
          </p>
        </div>
        <CartDemo />
        <div className="cart-more">
          <p>
            The same pattern gives each{" "}
            <Link prefetch={false} href="/docs/examples/streaming/">
              chat room
            </Link>{" "}
            its message count and each{" "}
            <Link prefetch={false} href="/docs/examples/multi-tenant/">
              account
            </Link>{" "}
            its balance.
          </p>
          <Link
            prefetch={false}
            className="text-link"
            href="/docs/concepts/cells/"
          >
            Explore cell identity <ArrowRight size={16} />
          </Link>
        </div>
      </section>

      <section
        className="handlers"
        id="handlers"
        aria-labelledby="handlers-title"
      >
        <HomeExamples
          anchor="example-code"
          panels={languages.map(({ name, syntax, runtime }) => {
            const panel = handlers.find((p) => p.language === syntax);
            if (!panel) throw Error("Missing " + name + " counter");
            const Icon = icons[name];
            return {
              ...panel,
              detail: runtime,
              icon: <Icon size={21} />,
              guide: href("languages/" + name.toLowerCase()),
            };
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
          <h2 id="handlers-title">Write a cell handler.</h2>
          <p>
            Try the same idea with a counter. Requests for the same name share a
            count. Rust updates it in one transaction. The other handlers check
            for changes before saving.
          </p>
        </HomeExamples>
      </section>

      <section id="quickstart" aria-labelledby="start-title">
        <div className="wrap start-panel">
          <div>
            <span className="eyebrow">Quickstart</span>
            <h2 id="start-title">Run the counter locally.</h2>
            <p>
              Write to alpha. Stop the server with Ctrl-C, then repeat the first
              command block. Read through the alias to see what SQLite kept.
            </p>
            <LanguagePicker anchor="quickstart" />
            <Link
              prefetch={false}
              className="text-link"
              href="/docs/examples/bindings/"
            >
              Follow the bindings guide <ArrowRight size={16} />
            </Link>
          </div>
          <IntroCode commands={bindingCommands} />
        </div>
      </section>

      <section id="recipes" aria-labelledby="recipes-title">
        <HomeExamples
          anchor="recipe"
          panels={examples.map(([id, label, detail, Icon]) => {
            const slug = "primitives/" + id;
            const panels = getArticle(slug).panels;
            return {
              ...panels[0],
              label,
              detail,
              icon: <Icon size={21} />,
              guide: href(slug) + "#try-it-locally",
              variants: panels
                .map((p, i) => ({
                  ...p,
                  guide: href(slug) + "#example-code-" + i,
                  detail: id === "websocket" ? "Echo a message" : detail,
                }))
                .filter((p) => ["js", "ts", "python"].includes(p.language)),
            };
          })}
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
          <p>
            Choose a task to see the code for your language. Each example links
            to a runnable project.
          </p>
        </HomeExamples>
      </section>

      <AlarmExample handler={alarm} />
      <RoomExample commands={streamingCommands} />
      <FleetMap sources={<DiagramSources topic="raft" />}>
        <div className="chapter-heading">
          <span className="eyebrow">Multi-Raft</span>
          <h2 id="fleet-title">How does a fleet fail over?</h2>
          <p>
            Groups share servers, but each elects its own leader. Turn off A and
            B to see which groups still have the two votes needed to commit.
          </p>
          <Link
            className="text-link"
            href="/docs/architecture/multi-raft/"
            prefetch={false}
          >
            Explore Multi-Raft <ArrowRight size={16} />
          </Link>
        </div>
      </FleetMap>

      <ReplicationDemo />
      <UseCases />
      <section
        className="wrap library"
        id="guides"
        aria-labelledby="guides-title"
      >
        <div className="chapter-heading">
          <span className="eyebrow">Guides</span>
          <h2 id="guides-title">Choose your next step.</h2>
          <p>
            Decide which changes belong in one transaction. Use that boundary to
            choose a name for each cell.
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
