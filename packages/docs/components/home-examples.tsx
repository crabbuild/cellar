// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"use client";

import { useEffect, useState, type ReactNode } from "react";
import { ArrowRight } from "lucide-react";
import type { CodePanel } from "@/lib/model";
import { InteractiveButton } from "./interactive";
import { CodeExcerpt } from "./source-example";
import { LanguagePicker, useLanguage } from "./language";
import { languages } from "@/content/languages";

export function HomeExamples({
  panels,
  children,
  anchor,
  initialTask = 0,
  more,
}: {
  panels: (CodePanel & {
    icon: ReactNode;
    detail: string;
    guide?: string;
    variants?: (CodePanel & { guide: string; detail: string })[];
  })[];
  children: ReactNode;
  anchor: "example-code" | "recipe";
  initialTask?: number;
  more: ReactNode;
}) {
  const { language, choose } = useLanguage();
  const [wrap, setWrap] = useState(true);
  const [task, setTask] = useState(initialTask);
  const recipes = anchor === "recipe";
  useEffect(() => {
    if (!recipes) return;
    function follow() {
      const match = location.hash.match(/^#recipe-(\d+)$/);
      if (match) setTask(Number(match[1]));
    }
    follow();
    window.addEventListener("hashchange", follow);
    return () => window.removeEventListener("hashchange", follow);
  }, [recipes]);

  // Use only the checked-in implementations for each language. Keep the
  // original task number in links when a language offers fewer examples.
  const options = panels.flatMap((panel, index) => {
    if (!recipes || panel.language === language.syntax)
      return [{ ...panel, index }];
    const source = panel.variants?.find((v) => v.language === language.syntax);
    return source ? [{ ...panel, ...source, label: panel.label, index }] : [];
  });
  const current =
    options.find((p) =>
      recipes ? p.index === task : p.language === language.syntax,
    ) ?? options[0];
  return (
    <div
      id={anchor}
      className="wrap start-panel home-examples"
      data-visual="source"
    >
      <div>
        {children}
        {recipes && <LanguagePicker anchor="recipes" />}
        <div
          className="example-choices"
          data-grid={recipes && options.length > 4}
          role="group"
          aria-label="Choose source example"
        >
          {options.map(({ icon, label, detail, index }) => (
            <InteractiveButton
              key={label}
              id={anchor + "-" + index}
              aria-pressed={index === current.index}
              onClick={() => {
                if (recipes) setTask(index);
                choose(
                  recipes ? language : languages[index],
                  anchor + "-" + index,
                );
              }}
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
          key={current.link}
          current={current}
          guide={current.guide}
          wrap={wrap}
          setWrap={setWrap}
        />
      </div>
    </div>
  );
}
