// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import Link from "next/link";
import { notFound } from "next/navigation";
import {
  ArrowRight,
  ArrowLeft,
  ArrowUpRight,
  ChevronRight,
  BookOpen,
  Box,
  Braces,
  ChartNetwork,
  Cloud,
  Command,
  Database,
  FileText,
  FlaskConical,
  Layers,
  Library,
  Network,
  Server,
  Terminal,
} from "lucide-react";
import { pages, params, getItem, getArticle, sha } from "@/lib/source";
import {
  navGroups,
  navLabels,
  sections,
  href,
  repo,
  type Item,
  type Section,
} from "@/lib/model";
import { Directory, Explorer, Outline } from "@/components/explorer";
import { RaftLab, StorageLab, ModePicker } from "@/components/labs";
import { SourceExample } from "@/components/source-example";
import { GuideFigure, RecordMap, simulations } from "@/components/visuals";
import { Views, type View } from "@/components/views";
import { DiagramSources } from "@/components/diagram-sources";
import { CounterDemo, WritePath } from "@/components/counter";
import { Quickstarts } from "@/components/quickstart";
import { ReplicationSketch } from "@/components/fleet-map";
import { CellScene } from "@/components/cell-scene";
import { IdentityDemo } from "@/components/home-labs";
import { ArticleTools, ReadingChoice } from "@/components/copy";
export const dynamicParams = false;
export function generateStaticParams() {
  return params();
}
type Props = { params: Promise<{ slug?: string[] }> };
export async function generateMetadata({ params }: Props) {
  const item = getItem((await params).slug);
  if (!item) return {};
  return {
    title: item.title,
    description: item.summary,
    alternates: { canonical: href(item.slug) },
  };
}
const icons: Record<Section, typeof Library> = {
  "": Library,
  start: Terminal,
  concepts: Box,
  architecture: Network,
  durability: Layers,
  build: Braces,
  primitives: Database,
  languages: Command,
  examples: FlaskConical,
  deploy: Cloud,
  operate: Server,
  reference: BookOpen,
  design: ChartNetwork,
  contribute: FileText,
};
const order = [
  "start/overview",
  "start/quickstart",
  "concepts/cellularization",
  "concepts/cells",
  "architecture/overview",
  "architecture/multi-raft",
  "durability/local",
  "durability/bucket",
  "durability/fleet",
  "durability/quorum",
  "durability/s3",
  "deploy/first-deployment",
  "languages/rust",
  "languages/python",
  "languages/javascript",
  "languages/typescript",
];
const weight = (s: string) => (order.includes(s) ? order.indexOf(s) : 100);
function children(section: Section) {
  return pages
    .filter((i) => i.section === section && i.slug !== section)
    .sort((a, b) => weight(a.slug) - weight(b.slug));
}
function SectionLinks({ item, links }: { item: Item; links: Item[] }) {
  const entries = (items: Item[]) =>
    items.map((link) => (
      <a
        key={link.slug}
        href={href(link.slug)}
        aria-current={item.slug === link.slug ? "page" : undefined}
      >
        {link.title}
      </a>
    ));
  if (!links.length) return null;
  // Keep the active group open without hiding the other groups behind
  // a trip back to the directory. Native disclosures work before hydration.
  const groups = Object.groupBy(links, (link) => link.group ?? "");
  return (
    <div className="sub-links">
      {entries(groups[""] ?? [])}
      {Object.entries(groups).map(([group, children]) =>
        group && children ? (
          <details key={group} open={item.group === group}>
            <summary>
              {group}
              <ChevronRight size={14} aria-hidden />
            </summary>
            {entries(children)}
          </details>
        ) : null,
      )}
    </div>
  );
}

function Navigation({ item }: { item: Item }) {
  return (
    <nav className="side-links" aria-label="Documentation sections">
      {navGroups.map(([label, categories]) => (
        <div key={label} className="nav-group">
          <strong>{label}</strong>
          {categories.map((key) => {
            const Icon = icons[key];
            const open = item.section === key;
            return (
              <div key={key}>
                <a
                  className="side-main"
                  data-current={open}
                  aria-current={item.slug === key ? "page" : undefined}
                  href={href(key)}
                >
                  <Icon size={16} aria-hidden />
                  {navLabels[key]}
                </a>
                {open && key && (
                  <SectionLinks item={item} links={children(key)} />
                )}
              </div>
            );
          })}
        </div>
      ))}
    </nav>
  );
}
const opening = [
  "start/quickstart",
  "concepts/cellularization",
  "concepts/cells",
  "architecture/multi-raft",
  "durability",
  "primitives",
  "languages",
  "examples",
  "deploy/first-deployment",
  "operate",
  "reference",
  "design",
  "contribute",
];
const related: Record<Section, string[]> = {
  "": ["start/quickstart", "concepts/cellularization", "architecture/overview"],
  start: ["concepts/cells", "languages/rust", "examples"],
  concepts: ["start/quickstart", "architecture/overview", "primitives"],
  build: ["languages/rust", "reference/sdk", "examples"],
  primitives: ["reference/sdk", "examples", "concepts/cells"],
  languages: ["start/quickstart", "examples", "reference/sdk"],
  examples: ["primitives", "languages", "reference/sdk"],
  architecture: ["concepts/cellularization", "durability", "operate/recovery"],
  durability: [
    "architecture/overview",
    "architecture/multi-raft",
    "operate/recovery",
  ],
  deploy: ["durability", "operate/readiness", "reference/configuration"],
  operate: ["deploy/first-deployment", "durability", "reference/configuration"],
  reference: ["languages", "primitives", "examples"],
  design: [
    "architecture/overview",
    "architecture/multi-raft",
    "operate/readiness",
  ],
  contribute: ["start/quickstart", "architecture/overview", "design"],
};
const modes = ["local", "bucket", "fleet", "quorum", "s3"];
export default async function Docs({ params }: Props) {
  const item = getItem((await params).slug);
  if (!item) notFound();
  const { slug, section, title, summary, source } = item;
  const {
    scene,
    headings,
    html,
    panels,
    figure,
    quickstarts,
    overview,
    diagramReference,
  } = getArticle(slug);
  const siblings = children(section);
  const landing = slug === section;
  const peers = landing
    ? siblings
    : siblings.filter((page) => page.group === item.group);
  const index = peers.findIndex((page) => page.slug === slug);
  const prev = peers[index - 1];
  const next = peers[index + 1];
  const directory = section
    ? siblings
    : opening.map((s) => pages.find((i) => i.slug === s)!);
  const mode = slug.split("/")[1];
  const toc = quickstarts
    ? [
        { title: "Try a counter", id: "try-counter", depth: 2 },
        { title: "Run locally", id: "quickstart", depth: 2 },
        { title: "Guides", id: "guides", depth: 2 },
        { title: "Inside the counter", id: "inside-the-counter", depth: 2 },
        ...headings,
      ]
    : headings.length > 45
      ? headings.filter((h) => h.depth === 2)
      : headings;
  const Simulation = simulations[slug];
  const visual = Simulation ? (
    <Simulation />
  ) : slug === "examples/multi-tenant" ? (
    <>
      <CellScene />
      <p className="lab-help">
        This Fleet simulation applies the account example’s receipt logic across
        two servers. The local example runs on one host.
      </p>
    </>
  ) : slug === "concepts/cells" ? (
    <IdentityDemo inGuide />
  ) : slug === "start/quickstart" ? (
    <>
      <StorageLab mode="local" />
      <a href="#1-run-the-counter" className="text-link">
        Run this counter locally <ArrowRight size={16} />
      </a>
    </>
  ) : slug === "architecture/multi-raft" ? (
    <RaftLab mode="multi-raft" />
  ) : section === "durability" && modes.includes(mode) ? (
    mode === "s3" || mode === "quorum" ? (
      <RaftLab mode={mode} />
    ) : (
      <StorageLab mode={mode as "local" | "bucket" | "fleet"} />
    )
  ) : slug === "durability" ? (
    <ModePicker />
  ) : null;
  const record =
    !visual &&
    !figure &&
    !overview &&
    !landing &&
    scene.name === "Section explorer";
  const walkthrough = (
    <div id="walkthrough">
      {visual ??
        (figure ? (
          <GuideFigure scene={scene} figure={figure} />
        ) : overview ? (
          <figure className="lab guide-figure" data-visual="overview">
            <div dangerouslySetInnerHTML={{ __html: overview.html }} />
            <figcaption className="continue-guide">
              <a href={"#" + overview.anchor}>
                {overview.label} <ArrowRight size={16} aria-hidden />
              </a>
            </figcaption>
          </figure>
        ) : record ? (
          <RecordMap headings={headings} />
        ) : (
          <Explorer scene={scene} />
        ))}
      {[
        "architecture/multi-raft",
        "durability/quorum",
        "durability/s3",
      ].includes(slug) && <DiagramSources topic="raft" />}
      {["examples/rpc", "primitives/rpc"].includes(slug) && (
        <DiagramSources topic="rpc" />
      )}
      {visual && scene.failure && <Explorer scene={scene} />}
      {diagramReference &&
        (visual || scene.failure) &&
        ![
          "architecture/multi-raft",
          "durability/quorum",
          "durability/s3",
        ].includes(slug) && (
          <div className="diagram-sources">
            Source{" "}
            <a href={diagramReference.link}>{diagramReference.label} ↗</a>
          </div>
        )}
    </div>
  );
  const views: View[] = [];
  if (quickstarts) {
    views.push(
      {
        id: "try-counter",
        icon: "Play",
        label: "Try it",
        content: (
          <>
            <CounterDemo />
            <DiagramSources topic="counter" />
          </>
        ),
      },
      {
        id: "quickstart",
        icon: "Terminal",
        label: "Run locally",
        content: <Quickstarts choices={quickstarts} />,
      },
    );
  }
  if (slug === "architecture" || slug === "architecture/overview") {
    views.push({
      id: "trace-write",
      icon: "Route",
      label: "Write path",
      content: (
        <>
          <WritePath />
          <DiagramSources topic="fleet" />
        </>
      ),
    });
  }
  if (landing && !visual) {
    views.push({
      id: "all-pages",
      icon: "Library",
      label: quickstarts ? "Guides" : "Directory",
      content: (
        <div id="all-pages">
          {quickstarts && (
            <h2 id="guides" className="intro-heading">
              Guides
            </h2>
          )}
          <Directory items={directory} filters={directory.length > 15} />
          {quickstarts && walkthrough}
        </div>
      ),
    });
  }
  if (!quickstarts) {
    views.push({
      id: "walkthrough",
      icon: visual ? "Play" : "Boxes",
      label: visual
        ? "Try it"
        : figure || overview
          ? "Diagram"
          : record
            ? "Section map"
            : "Walkthrough",
      content: walkthrough,
    });
  }
  if (panels.length) {
    const codeView: View = {
      id: "example-code",
      icon: "Braces",
      label: "Code",
      content: (
        <>
          {quickstarts && (
            <h2 id="inside-the-counter" className="intro-heading">
              Inside the counter
            </h2>
          )}
          <SourceExample panels={panels} />
        </>
      ),
    };
    // A language guide opens on its shortest working example.
    if (record && section === "languages") views.unshift(codeView);
    else views.push(codeView);
  }
  if (html) {
    views.push({
      id: "guide",
      icon: "BookOpen",
      label: quickstarts ? "Case study" : "Guide",
      content: (
        <div id="guide">
          {/class="(guide-topic|reading-(more|block))/.test(html) && (
            <ReadingChoice key={slug} />
          )}
          <div
            className="article-content"
            dangerouslySetInnerHTML={{ __html: html }}
          />
        </div>
      ),
    });
  }
  const status = section === "design" && !landing && (
    <aside className="notice">
      <strong>
        {item.kind === "Decision"
          ? "Architecture decision"
          : item.kind + " design"}
      </strong>
      {" · "}
      <Link prefetch={false} href="/docs/operate/readiness/">
        Check release gates
      </Link>
    </aside>
  );
  const original = source && !source.startsWith("packages/docs/");
  return (
    <main id="main" className="docs-shell">
      <div className="sidebar">
        <Navigation item={item} />
      </div>
      <article>
        {quickstarts ? (
          <header className="docs-intro">
            <div>
              <h1>{title}</h1>
              <p className="summary">{summary}</p>
            </div>
            <ReplicationSketch />
          </header>
        ) : (
          <>
            <nav className="crumb" aria-label="Breadcrumb">
              <Link prefetch={false} href="/docs/">
                Docs
              </Link>
              {section && !landing && (
                <>
                  <ChevronRight size={14} />
                  <a href={href(section)}>{sections[section]}</a>
                </>
              )}
              {item.group && (
                <>
                  <ChevronRight size={14} />
                  {item.group}
                </>
              )}
            </nav>
            <h1>{title}</h1>
            <p className="summary">{summary}</p>
          </>
        )}
        {section === "primitives" && item.tags && (
          <code className="signature">{item.tags[0]}</code>
        )}
        {section === "examples" && item.tags && (
          <div className="meta-tags">{item.tags.join(" · ")}</div>
        )}
        {status}
        {!quickstarts && toc.length > 0 && (
          <details className="mobile-toc">
            <summary>On this page</summary>
            {toc.map((h) => (
              <a key={h.id} href={"#" + h.id}>
                {h.title}
              </a>
            ))}
          </details>
        )}
        <Views
          key={slug}
          views={views}
          exercise={section === "primitives" && !landing}
        />
        {section === "durability" && (
          <nav className="mode-links" aria-label="Write models">
            {modes.map((m) => (
              <a
                key={m}
                href={href("durability/" + m)}
                aria-current={mode === m ? "page" : undefined}
              >
                {m === "s3" ? "S3" : m[0].toUpperCase() + m.slice(1)}
              </a>
            ))}
          </nav>
        )}
        {original && (
          <div className="doc-source">
            <a href={repo + "/blob/" + sha + "/" + source}>
              View source <ArrowUpRight size={14} />
            </a>
            <a href={repo + "/edit/main/" + source}>
              Edit this page <ArrowUpRight size={14} />
            </a>
          </div>
        )}
        {(prev || next) && (
          <nav className="pagination" aria-label="Adjacent pages">
            {prev && (
              <a rel="prev" href={href(prev.slug)}>
                <ArrowLeft size={16} />
                <span>
                  <small>Previous</small>
                  {prev.title}
                </span>
              </a>
            )}
            {next && (
              <a rel="next" href={href(next.slug)}>
                <span>
                  <small>Next</small>
                  {next.title}
                </span>
                <ArrowRight size={16} />
              </a>
            )}
          </nav>
        )}
        <ArticleTools />
      </article>
      <aside className="doc-outline">
        {toc.length > 0 && (
          <div className="outline-topics">
            <strong>{quickstarts ? "On this page" : "Guide topics"}</strong>
            <Outline headings={toc} />
          </div>
        )}
        <nav className="shortcuts" aria-label="Related reading">
          <strong>Related reading</strong>
          {related[section].map((key) => (
            <Link key={key} prefetch={false} href={href(key)}>
              {pages.find((page) => page.slug === key)!.title}
            </Link>
          ))}
        </nav>
      </aside>
    </main>
  );
}
