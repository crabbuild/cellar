// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";
import { useState, useEffect, Fragment } from "react";
import { ArrowUpRight, Link2, ChevronsUpDown, WrapText } from "lucide-react";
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

export function SourceExamples({ panels }: { panels: CodePanel[] }) {
  return panels.map((panel, index) => (
    <InlineExample
      key={panel.link}
      panel={panel}
      id={"example-code-" + index}
    />
  ));
}

function InlineExample({ panel, id }: { panel: CodePanel; id: string }) {
  const [wrap, setWrap] = useState(true);
  return (
    <section
      id={id}
      data-visual="source"
      className="source-example article-content"
      aria-label={panel.label}
    >
      <h2>
        <a href={"#" + id}>
          {panel.label}
          <Link2 size={16} aria-hidden />
        </a>
      </h2>
      <p>{panel.caption}</p>
      <CodeExcerpt current={panel} wrap={wrap} setWrap={setWrap} inline />
    </section>
  );
}

export function CodeExcerpt({
  current,
  guide,
  inline = false,
  wrap,
  setWrap,
}: {
  current: CodePanel;
  guide?: string;
  inline?: boolean;
  wrap: boolean;
  setWrap: (value: boolean) => void;
}) {
  const [open, expand] = useState(inline);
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
      {!inline && (
        <p aria-live="polite">
          {current.caption}{" "}
          {guide && <a href={guide}>Try the {current.label} example</a>}
        </p>
      )}
    </>
  );
}
