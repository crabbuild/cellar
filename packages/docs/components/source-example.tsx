// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";
import { useState, useEffect, Fragment } from "react";
import { ArrowUpRight, Code2, ChevronsUpDown, WrapText } from "lucide-react";
import type { CodePanel } from "@/lib/model";
import { InteractiveButton } from "./interactive";

export function useSourceSelection(panels: CodePanel[], anchor: string) {
  const [selected, select] = useState(0);
  const [wrap, setWrap] = useState(true);
  useEffect(() => {
    function follow() {
      const match = location.hash.match(new RegExp("^#" + anchor + "-(\\d+)$"));
      if (match && panels[Number(match[1])]) select(Number(match[1]));
    }
    follow();
    window.addEventListener("hashchange", follow);
    return () => window.removeEventListener("hashchange", follow);
  }, [panels, anchor]);
  function choose(index: number) {
    select(index);
    history.replaceState(null, "", "#" + anchor + "-" + index);
  }
  return { selected, choose, wrap, setWrap };
}

export function SourceExample({ panels }: { panels: CodePanel[] }) {
  const { selected, choose, ...wrapping } = useSourceSelection(
    panels,
    "example-code",
  );
  return (
    <section
      id="example-code"
      data-visual="source"
      className="source-example article-content"
      aria-label="Code example"
    >
      <div
        className="source-tabs"
        role="group"
        aria-label="Choose source example"
      >
        <Code2 size={17} />
        {panels.map((tab, index) => (
          <InteractiveButton
            id={"example-code-" + index}
            key={tab.label}
            aria-pressed={selected === index}
            onClick={() => choose(index)}
          >
            {tab.label}
          </InteractiveButton>
        ))}
      </div>
      <CodeExcerpt key={selected} current={panels[selected]} {...wrapping} />
    </section>
  );
}

export function CodeExcerpt({
  current,
  guide,
  wrap,
  setWrap,
}: {
  current: CodePanel;
  guide?: string;
  wrap: boolean;
  setWrap: (value: boolean) => void;
}) {
  const [open, expand] = useState(false);
  const long = (current.html.match(/class="line"/g)?.length ?? 0) > 12;
  return (
    <>
      <div className="code" data-wrap={wrap} data-expanded={open || !long}>
        <div className="codebar">
          <a href={current.link} title={current.path}>
            <span>
              {current.path.split(/(?<=\/)/).map((segment, i) => (
                <Fragment key={i}>
                  {i > 0 && <wbr />}
                  {segment}
                </Fragment>
              ))}
            </span>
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
          <button type="button" data-copy>
            Copy
          </button>
        </div>
        <div dangerouslySetInnerHTML={{ __html: current.html }} />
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
        {guide && <a href={guide}>Try the {current.label} example</a>}
      </p>
    </>
  );
}
