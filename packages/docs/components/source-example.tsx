// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";
import { useState, useEffect } from "react";
import { ArrowUpRight, Code2, ChevronsUpDown, WrapText } from "lucide-react";
import type { CodePanel } from "@/lib/model";
import { InteractiveButton } from "./interactive";

export function SourceExample({
  panels,
  anchor = "example-code",
  guides,
}: {
  panels: CodePanel[];
  anchor?: string;
  guides?: string[];
}) {
  const [selected, select] = useState(0);
  const [wrap, setWrap] = useState(true);
  const [open, expand] = useState(false);
  useEffect(() => {
    function follow() {
      const match = location.hash.match(new RegExp("^#" + anchor + "-(\\d+)$"));
      if (match && panels[Number(match[1])]) select(Number(match[1]));
    }
    follow();
    window.addEventListener("hashchange", follow);
    return () => window.removeEventListener("hashchange", follow);
  }, [panels, anchor]);
  const current = panels[selected];
  const long = (current.html.match(/class="line"/g)?.length ?? 0) > 12;
  return (
    <section
      id={anchor}
      data-visual="source"
      className="source-example article-content"
      aria-label={guides ? "Primitive recipes" : "Code example"}
    >
      <div
        className="source-tabs"
        role="group"
        aria-label="Choose source example"
      >
        <Code2 size={17} />
        {panels.map((tab, index) => (
          <InteractiveButton
            id={anchor + "-" + index}
            key={tab.label}
            aria-pressed={selected === index}
            onClick={() => {
              select(index);
              expand(false);
              history.replaceState(null, "", "#" + anchor + "-" + index);
            }}
          >
            {tab.label}
          </InteractiveButton>
        ))}
      </div>
      <div className="code" data-wrap={wrap} data-expanded={open || !long}>
        <div className="codebar">
          <a href={current.link} title={current.path}>
            {current.path}
            <ArrowUpRight size={14} />
          </a>
          <InteractiveButton
            className="wrap-code"
            aria-pressed={wrap}
            aria-label="Wrap lines"
            title="Wrap lines"
            onClick={() => setWrap(!wrap)}
          >
            <WrapText size={15} />
          </InteractiveButton>
          <button type="button" key={selected} data-copy>
            Copy
          </button>
        </div>
        <div
          key={current.path + selected}
          dangerouslySetInnerHTML={{ __html: current.html }}
        />
        {long && (
          <InteractiveButton
            className="expand-code"
            aria-expanded={open}
            onClick={() => expand(!open)}
          >
            <ChevronsUpDown size={14} />
            {open ? "Collapse code" : "Show full excerpt"}
          </InteractiveButton>
        )}
      </div>
      <p aria-live="polite">
        {current.caption}{" "}
        {guides && (
          <a href={guides[selected]}>Try the {current.label} example</a>
        )}
      </p>
    </section>
  );
}
