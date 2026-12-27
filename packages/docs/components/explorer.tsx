// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";
import { FlowPicture } from "./flow-picture";
import { InteractiveButton, useInteractive } from "./interactive";
import { useState, useEffect } from "react";
import {
  ArrowDown,
  ArrowRight,
  ArrowLeft,
  AlertTriangle,
  Check,
  Database,
  Waypoints,
  RotateCcw,
  ArrowUpRight,
  ListTree,
  Code2,
  FileCheck,
} from "lucide-react";
import { TOCProvider } from "fumadocs-ui/components/toc";
import { TOCItem, TOCItems } from "fumadocs-ui/components/toc/default";
import type { Heading, Item, Scene } from "@/lib/model";
import { href } from "@/lib/model";

export function Explorer({ scene }: { scene: Scene }) {
  const [index, setIndex] = useState(0),
    [error, fail] = useState(false);
  const step = error && scene.failure ? scene.failure : scene.steps[index];
  const icons = [ListTree, Code2, FileCheck, Database, Waypoints, Check];
  const direct =
    scene.steps.length === 3 && !scene.failure && !scene.steps[0].url;
  useEffect(() => {
    const id = location.hash.match(/^#step-(\d+)$/);
    if (id && Number(id[1]) < scene.steps.length)
      requestAnimationFrame(() => setIndex(Number(id[1])));
  }, [scene.steps.length]);
  const select = (i: number) => {
    fail(false);
    setIndex(i);
    if (scene.failure) history.replaceState(null, "", "#step-" + i);
  };
  return (
    <section className="lab" aria-label={scene.name} data-visual="explorer">
      <div className="lab-head">
        <span>{scene.name}</span>
        <small>
          {index + 1} / {scene.steps.length}
        </small>
      </div>
      <div className="lab-body">
        {scene.failure ? (
          <FlowPicture
            scene={scene}
            index={index}
            error={error}
            select={select}
          />
        ) : (
          <div className={"flow " + (direct ? "direct" : "")}>
            <svg
              className="step-trace"
              viewBox={"0 0 " + 100 * scene.steps.length + " 24"}
              preserveAspectRatio="none"
              aria-hidden="true"
            >
              <path
                d={"M50 12H" + (100 * scene.steps.length - 50)}
                stroke="var(--dot)"
                strokeWidth="2"
              />
              <path
                d={"M50 12H" + (100 * index + 50)}
                className="signal"
                stroke={error ? "var(--warning)" : "var(--blue)"}
                strokeWidth="2"
              />
              {scene.steps.slice(1).map((_, i) => (
                <path
                  key={i}
                  d={"M" + (100 * i + 96) + " 7l7 5-7 5"}
                  fill="none"
                  stroke={i < index ? "var(--blue)" : "var(--dot)"}
                  strokeWidth="2"
                />
              ))}
            </svg>
            {scene.steps.map((s, i) => {
              const Icon = icons[i % icons.length];
              return (
                <InteractiveButton
                  id={"step-" + i}
                  key={i}
                  title={s.label}
                  aria-pressed={index === i}
                  onClick={() => select(i)}
                >
                  <span className="flow-node">
                    <Icon size={18} />
                  </span>
                  <span className="step-title">{s.label}</span>
                </InteractiveButton>
              );
            })}
          </div>
        )}
        <div
          className={"step-description " + (error ? "warning" : "")}
          aria-live="polite"
        >
          <strong>{step.actor || step.label}</strong>
          <p>{step.description}</p>
          {step.url && (
            <a href={step.url} className="text-link">
              {step.url.startsWith("#") ? "Jump to section" : "Open guide"}{" "}
              {step.url.startsWith("#") ? (
                <ArrowDown size={14} />
              ) : (
                <ArrowRight size={14} />
              )}
            </a>
          )}
        </div>
        {scene.failure && (
          <div className="row flow-buttons">
            <InteractiveButton
              disabled={index === 0}
              onClick={() => select(index - 1)}
            >
              <ArrowLeft size={15} /> Back
            </InteractiveButton>
            <InteractiveButton
              className="failure"
              aria-pressed={error}
              onClick={() => {
                setIndex(scene.failAt!);
                fail(!error);
              }}
            >
              <AlertTriangle size={15} />
              {error ? "Normal path" : "Failure path"}
            </InteractiveButton>
            <InteractiveButton
              onClick={() => select((index + 1) % scene.steps.length)}
            >
              {index + 1 === scene.steps.length ? (
                <>
                  <RotateCcw size={15} />
                  Reset
                </>
              ) : (
                <>
                  Next <ArrowRight size={15} />
                </>
              )}
            </InteractiveButton>
          </div>
        )}
      </div>
    </section>
  );
}

const pageSize = 8;

export function Directory({
  items,
  filters = false,
}: {
  items: Item[];
  filters?: boolean;
}) {
  const [q, setQuery] = useState(""),
    [tag, choose] = useState(""),
    [group, select] = useState(""),
    [page, goTo] = useState(1);
  const ready = useInteractive();
  const records = items[0]?.section === "design";
  const tagsFor = (item: Item) =>
    records && item.kind ? [item.kind] : (item.tags ?? []);
  const tags = Array.from(new Set(items.flatMap(tagsFor)));
  const groups = Array.from(
    new Set(items.flatMap((i) => (i.group ? [i.group] : []))),
  );
  useEffect(() => {
    const restore = () => {
      const query = new URLSearchParams(location.search);
      setQuery(query.get("q") || "");
      choose(query.get("tag") || "");
      select(query.get("group") || "");
      const number = Number(query.get("page"));
      goTo(Number.isSafeInteger(number) && number > 0 ? number : 1);
    };
    restore();
    window.addEventListener("popstate", restore);
    return () => window.removeEventListener("popstate", restore);
  }, []);
  function update(query: string, filter: string, topic: string, number = 1) {
    goTo(number);
    setQuery(query);
    choose(filter);
    select(topic);
    const params = new URLSearchParams();
    if (query) params.set("q", query);
    if (filter) params.set("tag", filter);
    if (topic) params.set("group", topic);
    if (number > 1) params.set("page", String(number));
    const url =
      location.pathname + (params.size ? "?" + params : "") + location.hash;
    history.replaceState(null, "", url);
  }
  // Keep each topic together across page boundaries, including when filtered.
  const ordered = Object.values(
    Object.groupBy(items, (i) => i.group || "Featured"),
  ).flatMap((list) => list ?? []);
  const shown = ordered.filter(
    (i) =>
      (!tag || tagsFor(i).includes(tag)) &&
      (!group || i.group === group) &&
      [i.title, i.summary, i.tags, i.slug, i.group, i.kind]
        .join(" ")
        .toLowerCase()
        .includes(q.toLowerCase()),
  );
  const pages = Math.ceil(shown.length / pageSize);
  const current = Math.min(page, pages || 1);
  const start = (current - 1) * pageSize;
  // Static HTML includes every destination for crawlers and no-script readers.
  const visible = ready ? shown.slice(start, start + pageSize) : shown;
  const byGroup = Object.groupBy(visible, (i) => i.group || "Featured");
  function turn(number: number) {
    update(q, tag, group, number);
  }
  return (
    <section
      className="directory"
      aria-label="Browse pages"
      data-visual="directory"
    >
      {filters && (
        <div className="filters">
          <input
            disabled={!ready}
            type="search"
            placeholder="Filter by topic or name…"
            aria-label="Filter by topic or name"
            value={q}
            onChange={(e) => update(e.target.value, tag, group)}
          />
          {groups.length > 0 && (
            <select
              disabled={!ready}
              aria-label="Topic"
              value={group}
              onChange={(e) => update(q, tag, e.target.value)}
            >
              <option value="">All topics</option>
              {groups.map((g) => (
                <option key={g}>{g}</option>
              ))}
            </select>
          )}
          {tags.length > 0 && tags.length < 15 && (
            <select
              disabled={!ready}
              aria-label={records ? "Record type" : "Runtime or requirement"}
              value={tag}
              onChange={(e) => update(q, e.target.value, group)}
            >
              <option value="">
                {records ? "All records" : "All platforms"}
              </option>
              {tags.map((t) => (
                <option key={t}>{t}</option>
              ))}
            </select>
          )}
          <InteractiveButton onClick={() => update("", "", "")}>
            Reset
          </InteractiveButton>
          {pages <= 1 && <small role="status">{shown.length} pages</small>}
        </div>
      )}
      {!shown.length && (
        <p>No matching pages. Reset the filters to see the full list.</p>
      )}
      {pages > 1 && ready && (
        <div className="directory-pages">
          <span role="status">
            {start + 1}–{start + visible.length} of {shown.length}
          </span>
          <InteractiveButton
            disabled={current === 1}
            onClick={() => turn(current - 1)}
            aria-label="Previous results"
          >
            <ArrowLeft size={16} />
          </InteractiveButton>
          <span>
            {current} / {pages}
          </span>
          <InteractiveButton
            disabled={current === pages}
            onClick={() => turn(current + 1)}
            aria-label="Next results"
          >
            <ArrowRight size={16} />
          </InteractiveButton>
        </div>
      )}
      {Object.entries(byGroup).map(([name, list]) => (
        <div key={name}>
          {groups.length > 0 && <h2>{name}</h2>}
          <div className="dir-grid">
            {list!.map((i) => (
              <a key={i.slug} href={href(i.slug)}>
                <strong>
                  {i.title}
                  <ArrowUpRight size={16} />
                </strong>
                <p>{i.summary}</p>
                {(i.tags || records) && (
                  <small>{i.tags?.join(" · ") || i.kind}</small>
                )}
              </a>
            ))}
          </div>
        </div>
      ))}
    </section>
  );
}
export function Outline({ headings }: { headings: Heading[] }) {
  const toc = headings.map((h) => ({
    title: h.title,
    url: "#" + h.id,
    depth: h.depth,
  }));
  if (!toc.length) return null;
  return (
    <TOCProvider toc={toc}>
      <TOCItems thumbBox={false}>
        {toc.map((item) => (
          <TOCItem item={item} key={item.url} />
        ))}
      </TOCItems>
    </TOCProvider>
  );
}
