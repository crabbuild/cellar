// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";

import type { ReactNode } from "react";
import { ArrowRight } from "lucide-react";
import type { CodePanel } from "@/lib/model";
import { InteractiveButton } from "./interactive";
import { CodeExcerpt, useSourceSelection } from "./source-example";

export function HomeExamples({
  panels,
  children,
  anchor,
  more,
}: {
  panels: (CodePanel & { icon: ReactNode; detail: string; guide?: string })[];
  children: ReactNode;
  anchor: string;
  more: ReactNode;
}) {
  const { selected, choose, ...wrapping } = useSourceSelection(panels, anchor);
  const current = panels[selected];
  return (
    <div
      id={anchor}
      className="wrap start-panel home-examples"
      data-visual="source"
    >
      <div>
        {children}
        <div
          className="example-choices"
          role="group"
          aria-label="Choose source example"
        >
          {panels.map(({ icon, label, detail }, index) => (
            <InteractiveButton
              key={label}
              id={anchor + "-" + index}
              aria-pressed={index === selected}
              onClick={() => choose(index)}
            >
              {icon}
              <span>
                {label}
                <small>{detail}</small>
              </span>
              <ArrowRight size={16} />
            </InteractiveButton>
          ))}
        </div>
        {more}
      </div>
      <div className="source-example article-content">
        <CodeExcerpt
          key={selected}
          current={current}
          guide={current.guide}
          {...wrapping}
        />
      </div>
    </div>
  );
}
