// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { checkpoints } from "@/content/checkpoints";
import { tours } from "@/content/paths";
import type { ReactNode } from "react";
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
  ClipboardCheck,
  TableProperties,
  Cloud,
  Command,
  Database,
  FileText,
  FolderCode,
  Play,
  Route,
  Boxes,
  FlaskConical,
  Layers,
  Library,
  MoveHorizontal,
  Network,
  Search,
  Server,
  Terminal,
} from "lucide-react";
import {
  bindingCommands,
  streamingCommands,
  pages,
  params,
  getItem,
  getArticle,
  sha,
} from "@/lib/source";
import {
  navGroups,
  navLabels,
  sections,
  href,
  repo,
  type Heading,
  type Item,
  type Section,
} from "@/lib/model";
import "./reading-paths.css";
import "./topics.css";
import { GuidePath, StudyMap } from "@/components/study-map";
import { Directory, Explorer } from "@/components/explorer";
import { RaftLab, StorageLab, ModePicker } from "@/components/labs";
import { languages } from "@/content/languages";
import { LanguagePicker } from "@/components/language";
import { SourceExamples } from "@/components/source-example";
import { GuideFigure, simulations } from "@/components/visuals";
import {
  RecordMap,
  ReferenceIndex,
  ReviewList,
} from "@/components/topic-tools";
import {
  PageOutline,
  MobileOutline,
  DesktopOutline,
} from "@/components/outline";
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
function children(section: Section) {
  const order = tours[section];
  const weight = (s: string) =>
    order.includes(s) ? order.indexOf(s) : order.length;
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
const catalogs: Partial<Record<Section, string>> = {
  examples: "examples",
  primitives: "primitives",
  reference: "references",
  design: "designs",
};
const checklists: Partial<Record<Section, string>> = {
  deploy: "Deployment checklist",
  operate: "Operations checklist",
  contribute: "Contributor checklist",
};
const modes = ["local", "bucket", "fleet", "quorum", "s3"];
export default async function Docs({ params }: Props) {
  const item = getItem((await params).slug);
  if (!item) notFound();
  const { slug, section, title, summary, source } = item;
  const {
    scene,
    headings,
    opening: firstChapter,
    html,
    panels,
    figure,
    quickstarts,
    overview,
    diagramReference,
  } = getArticle(slug);
  const stage = navGroups.findIndex(([, keys]) => keys.includes(section));
  const siblings = children(section);
  const landing = slug === section;
  const catalog = landing && catalogs[section];
  const reference = !landing && section === "reference";
  const review = !landing && checklists[section];
  const topics = headings.filter((h) => h.depth === 2);
  const bodyId = firstChapter?.id === "guide" ? "api-notes" : "guide";
  const project =
    section === "examples" &&
    firstChapter &&
    source?.replace(/\/README\.md$/, "");
  const implementation =
    !landing &&
    panels.length > 0 &&
    (section === "languages" || (reference && !topics.length));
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
  const check = checkpoints.find((x) => x.pages.includes(slug));
  const walkthrough = (
    <>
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
        ) : record && reference ? (
          <ReferenceIndex key={slug} headings={headings} expandable />
        ) : record ? (
          <RecordMap headings={headings} />
        ) : landing ? (
          <GuidePath scene={scene} />
        ) : (
          <Explorer scene={scene} />
        ))}
      {check && (
        <details className="checkpoint">
          <summary>
            {check.question}
            <ChevronRight size={17} aria-hidden />
          </summary>
          <p>{check.answer}</p>
          <a className="text-link" href={check.href}>
            {check.experiment}
            <ArrowRight size={15} aria-hidden />
          </a>
        </details>
      )}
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
    </>
  );
  // Build both outlines from the sections in reading order. Keep every
  // fragment in the exported HTML so search and browser history work natively.
  const chapters: {
    id: string;
    title: string;
    icon: typeof Library;
    alias?: string;
    topics?: Heading[];
    content: ReactNode;
  }[] = [];

  if (quickstarts) {
    chapters.push(
      {
        id: "walkthrough",
        title: "Learning paths",
        icon: Route,
        content: <StudyMap scene={scene} />,
      },
      {
        id: "try-counter",
        title: "Try a counter",
        icon: Play,
        content: (
          <>
            <CounterDemo />
            <DiagramSources topic="counter" />
          </>
        ),
      },
      {
        id: "quickstart",
        alias: "quickstart-title",
        title: "Run locally",
        icon: Terminal,
        topics: quickstarts.map((item) => ({
          id: "quickstart-" + item.id,
          title: item.title,
          depth: 2,
        })),
        content: (
          <Quickstarts
            choices={quickstarts}
            bindingCommands={bindingCommands}
            streamingCommands={streamingCommands}
          />
        ),
      },
    );
  }
  if (slug === "architecture" || slug === "architecture/overview") {
    chapters.push({
      id: "trace-write",
      title: "Write path",
      icon: Route,
      content: (
        <>
          <WritePath />
          <DiagramSources topic="fleet" />
        </>
      ),
    });
  }
  if (landing && !quickstarts) {
    chapters.push({
      id: "all-pages",
      title: catalog
        ? "Browse " + directory.length + " " + catalog
        : "Directory",
      icon: Library,
      content: <Directory items={directory} filters={directory.length > 15} />,
    });
  }
  if (slug === "architecture") {
    chapters.unshift({
      id: "walkthrough",
      icon: Boxes,
      title: "Control and data planes",
      content: walkthrough,
    });
  } else if (!quickstarts) {
    chapters.splice(catalog ? 1 : 0, 0, {
      id: "walkthrough",
      icon: visual ? Play : record && reference ? Search : Boxes,
      title:
        record && reference
          ? "Find a section"
          : landing && !visual
            ? "Suggested path"
            : visual
              ? "Interactive example"
              : figure || overview
                ? "Diagram"
                : record
                  ? "Section map"
                  : "Walkthrough",
      content: walkthrough,
    });
  }
  if (firstChapter) {
    chapters.unshift({
      id: firstChapter.id,
      title: firstChapter.title,
      icon: project ? Terminal : section === "build" ? TableProperties : Braces,
      topics: firstChapter.topics,
      content: (
        <>
          {section === "build" && (
            <p className="comparison-hint">
              <MoveHorizontal size={16} aria-hidden /> Scroll to compare all
              columns
            </p>
          )}
          <div
            className="article-content topic-opening"
            dangerouslySetInnerHTML={{ __html: firstChapter.html }}
          />
        </>
      ),
    });
  } else if (reference && !record && topics.length) {
    chapters.unshift({
      id: "section-index",
      title: "Find a section",
      icon: Search,
      content: <ReferenceIndex key={slug} headings={topics} />,
    });
  } else if (review && topics.length) {
    chapters.unshift({
      id: "review-sections",
      title: review,
      icon: ClipboardCheck,
      content: <ReviewList key={slug} topics={topics} />,
    });
  }
  if (html) {
    chapters.push({
      id: bodyId,
      title: quickstarts
        ? "Case study"
        : bodyId === "api-notes"
          ? "Troubleshooting & API"
          : project
            ? "Project guide"
            : "Guide",
      icon: BookOpen,
      topics: headings,
      content: (
        <div
          className="article-content"
          dangerouslySetInnerHTML={{ __html: html }}
        />
      ),
    });
  }
  // Only prioritize matching implementations. A Rust host and its Python
  // test harness, for instance, are two different parts of the same example.
  const comparable = languages.every(({ syntax }) =>
    panels.some((panel) => panel.language === syntax),
  );
  if (panels.length) {
    const examples = {
      id: "example-code",
      alias: quickstarts ? "inside-the-counter" : undefined,
      title: quickstarts ? "Inside the counter" : "Code examples",
      icon: Braces,
      topics: panels.map(({ label }, i) => ({
        title: label,
        id: "example-code-" + i,
        depth: 2,
      })),
      content: <SourceExamples panels={panels} />,
    };
    // Lead language records with the working implementation. Keep the
    // counter walkthrough together before starting unrelated topics.
    if (implementation) chapters.unshift(examples);
    else if (quickstarts) chapters.splice(2, 0, examples);
    else chapters.push(examples);
  }
  if (quickstarts) {
    chapters.push({
      id: "all-pages",
      alias: "guides",
      title: "Guides",
      icon: Library,
      content: <Directory items={directory} />,
    });
  }
  const toc = chapters.flatMap(({ id, title, icon: Icon, topics = [] }) => [
    { id, title, depth: 2, icon: <Icon size={16} aria-hidden /> },
    ...topics.map((h) => ({ id: h.id, title: h.title, depth: h.depth + 1 })),
  ]);
  const status = section === "design" && !landing && (
    <aside className="design-record" data-status={item.kind}>
      <strong>
        <FileText size={17} aria-hidden />
        {item.kind === "Decision"
          ? "Architecture decision"
          : item.kind + " design"}
      </strong>
      {topics
        .filter((h) =>
          [
            "decision",
            "consequences",
            "alternatives",
            "guarantees",
            "limits",
            "open-questions",
            "the-idea",
            "decisions",
          ].includes(h.id),
        )
        .slice(0, 3)
        .map((h) => (
          <a key={h.id} href={"#" + h.id}>
            {h.title}
          </a>
        ))}
      <Link prefetch={false} href="/docs/operate/readiness/">
        Release gates <ArrowRight size={14} aria-hidden />
      </Link>
    </aside>
  );
  const original = source && !source.startsWith("packages/docs/");
  return (
    <main id="main" className="docs-shell">
      <div className="sidebar">
        <Navigation item={item} />
      </div>
      <PageOutline
        headings={toc}
        examples={comparable ? panels.map((p) => p.language) : []}
      >
        <article data-section={section}>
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
                <ChevronRight size={14} aria-hidden />
                <a
                  href={
                    href("") +
                    (stage === 3 ? "#all-pages" : "#path-" + (stage + 1))
                  }
                >
                  {navGroups[stage][0]}
                </a>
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
              {firstChapter?.lead ? (
                <p
                  className="summary"
                  dangerouslySetInnerHTML={{ __html: firstChapter.lead }}
                />
              ) : (
                <p className="summary">{summary}</p>
              )}
            </>
          )}
          {section === "primitives" && firstChapter && item.tags && (
            <div className="primitive-api">
              <a href="#sdk-entry-point">
                <Braces size={17} aria-hidden /> <code>{item.tags[0]}</code>
              </a>
              <a href="#try-it-locally">
                <Terminal size={15} aria-hidden /> Try it locally
              </a>
            </div>
          )}
          {project && (
            <div className="project-path">
              <a href={repo + "/tree/" + sha + "/" + project}>
                <FolderCode size={17} aria-hidden />
                {project}
                <ArrowUpRight size={14} aria-hidden />
              </a>
              {item.tags?.join(" · ")}
            </div>
          )}
          {status}
          {implementation && (
            <nav
              className="implementation-links"
              aria-label="Skip code examples"
            >
              <a href="#walkthrough">
                <Boxes size={16} aria-hidden /> Walkthrough
              </a>
              <a href="#guide">
                <BookOpen size={16} aria-hidden /> Read the guide
              </a>
            </nav>
          )}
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
          <MobileOutline />
          {chapters.map(({ id, alias, title, icon: Icon, content }) => (
            <section
              key={id}
              id={id}
              className="doc-chapter"
              aria-label={title}
            >
              <div className="chapter-heading">
                <a href={"#" + id} className="chapter-label" id={alias}>
                  <Icon size={16} aria-hidden />
                  {title}
                </a>
                {((id === "example-code" && comparable) ||
                  id === "quickstart") && (
                  <LanguagePicker
                    label={
                      id === "example-code"
                        ? "Example language"
                        : "Quickstart language"
                    }
                  />
                )}
                {id === bodyId && /class="reading-(more|block)/.test(html) && (
                  <ReadingChoice key={slug} />
                )}
              </div>
              {content}
            </section>
          ))}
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
          <DesktopOutline />
          <nav className="shortcuts" aria-label="Related reading">
            <strong>Related reading</strong>
            {related[section].map((key) => (
              <Link key={key} prefetch={false} href={href(key)}>
                {pages.find((page) => page.slug === key)!.title}
              </Link>
            ))}
          </nav>
        </aside>
      </PageOutline>
    </main>
  );
}
