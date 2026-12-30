// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"use client";

import { useState } from "react";
import { ArrowDown, Check, ChevronDown, Search, RotateCcw } from "lucide-react";
import type { Heading } from "@/lib/model";
import { InteractiveButton, useInteractive } from "./interactive";

// Search the displayed article, including flags and symbols inside tables.
// No second copy of the guide is shipped as client-side search data.
export function ReferenceIndex({
  headings,
  expandable,
}: {
  headings: Heading[];
  expandable?: boolean;
}) {
  const ready = useInteractive();
  const [query, setQuery] = useState("");
  const [matches, setMatches] = useState<string[]>([]);
  const sections = headings.filter((h) => h.depth === 2);
  const shown = query.trim()
    ? sections.filter((h) => matches.includes(h.id))
    : sections;
  function search(value: string) {
    setQuery(value);
    const term = value.trim().toLowerCase();
    setMatches(
      term
        ? sections
            .filter(({ id, title }) => {
              const target = document.getElementById(id);
              const block = target?.closest(".guide-topic") ?? target;
              return (title + " " + block?.textContent)
                .toLowerCase()
                .includes(term);
            })
            .map((h) => h.id)
        : [],
    );
  }
  return (
    <div className="reference-index" data-visual="reference-index">
      <label>
        <Search size={18} aria-hidden />
        <input
          type="search"
          placeholder="Search this reference"
          aria-label="Find in this reference"
          disabled={!ready}
          value={query}
          onChange={(event) => search(event.target.value)}
          onKeyDown={(event) => {
            if (event.key === "Escape") search("");
            if (event.key !== "Enter" || event.nativeEvent.isComposing) return;
            event.preventDefault();
            if (!shown.length) return;
            const target = document.getElementById(shown[0].id);
            if (target) {
              // WebKit can scroll back to the focused search field on Enter.
              // Continue keyboard navigation from the result instead.
              target.setAttribute("tabindex", "-1");
              target.focus({ preventScroll: true });
              location.hash = target.id;
            }
          }}
        />
        <span aria-live="polite">
          {shown.length} {shown.length === 1 ? "section" : "sections"}
        </span>
      </label>
      {!shown.length ? (
        <p>
          No matching sections.{" "}
          <button type="button" onClick={() => search("")}>
            Clear search
          </button>
        </p>
      ) : expandable ? (
        <RecordMap headings={headings} visible={shown} />
      ) : (
        <nav aria-label="Reference sections">
          {shown.map(({ id, title }) => (
            <a href={"#" + id} key={id}>
              <span>{title}</span>
              <ArrowDown size={15} aria-hidden />
            </a>
          ))}
        </nav>
      )}
    </div>
  );
}

export function ReviewList({ topics }: { topics: Heading[] }) {
  const [read, setRead] = useState<string[]>([]);
  return (
    <div className="review-list" data-visual="review-list">
      <div className="review-count">
        <span aria-live="polite">
          {read.length} of {topics.length} sections reviewed
        </span>
        <progress
          value={read.length}
          max={topics.length}
          aria-label="Sections reviewed"
        />
        <InteractiveButton
          disabled={!read.length}
          onClick={() => setRead([])}
          aria-label="Reset review"
        >
          <RotateCcw size={15} aria-hidden /> Reset
        </InteractiveButton>
      </div>
      <ul>
        {topics.map(({ id, title }) => {
          const checked = read.includes(id);
          return (
            <li key={id}>
              <InteractiveButton
                role="checkbox"
                aria-checked={checked}
                aria-label={"Reviewed · " + title}
                onClick={() =>
                  setRead(
                    checked ? read.filter((x) => x !== id) : [...read, id],
                  )
                }
              >
                <span>{checked && <Check size={14} aria-hidden />}</span>
              </InteractiveButton>
              <a href={"#" + id}>
                {title}
                <ArrowDown size={14} aria-hidden />
              </a>
            </li>
          );
        })}
      </ul>
    </div>
  );
}

// Engineering records have independent topics. Keep the source hierarchy
// and the text previews without implying an execution order.
export function RecordMap({
  headings,
  visible,
}: {
  headings: Heading[];
  visible?: Heading[];
}) {
  const groups = (visible ?? headings.filter((h) => h.depth === 2)).map(
    (heading) => {
      const index = headings.indexOf(heading);
      const children = [];
      for (let i = index + 1; i < headings.length && headings[i].depth > 2; i++)
        children.push(headings[i]);
      return { ...heading, children };
    },
  );
  return (
    <section
      data-visual="record-map"
      className="lab record-map"
      aria-label="Section map"
    >
      {!visible && (
        <div className="lab-head">
          In this guide <small>{groups.length} sections</small>
        </div>
      )}
      {groups.map(({ id, title, preview, children }) => (
        <details key={id}>
          <summary>
            {title}
            <ChevronDown aria-hidden size={16} />
          </summary>
          {preview && <p>{preview}</p>}
          <a href={"#" + id} aria-label={"Read section · " + title}>
            Read section →
          </a>
          {children.length > 0 && (
            <ul>
              {children.map((h) => (
                <li key={h.id}>
                  <a href={"#" + h.id}>{h.title}</a>
                </li>
              ))}
            </ul>
          )}
        </details>
      ))}
    </section>
  );
}
