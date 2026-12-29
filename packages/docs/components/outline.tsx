// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";

import {
  createContext,
  use,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from "react";
import { ListTree } from "lucide-react";
import { useLanguage } from "./language";
import type { Heading } from "@/lib/model";

const Outline = createContext<{ headings: Heading[]; current: Heading }>(null!);

// Fragment numbers identify the original source, never its display position.
export const ExampleOrder = createContext<number[]>([]);

export function PageOutline({
  headings: outline,
  examples,
  children,
}: {
  headings: Heading[];
  examples: string[];
  children: ReactNode;
}) {
  const { language } = useLanguage();
  const { headings, order } = useMemo(() => {
    const order = examples.map((_, i) => i);
    const start = outline.findIndex((h) => h.id === "example-code");
    if (start < 0 || !examples.length || language.syntax === "rust")
      return { headings: outline, order };
    order.sort(
      (a, b) =>
        Number(examples[b] === language.syntax) -
        Number(examples[a] === language.syntax),
    );
    const headings = outline.slice();
    headings.splice(
      start + 1,
      order.length,
      ...order.map((i) => outline[start + 1 + i]),
    );
    return { headings, order };
  }, [examples, language, outline]);

  const [index, setIndex] = useState(0);
  const opening = useRef(true);
  useEffect(() => {
    // A command sequence can be taller than the viewport. Track its start
    // relative to the sticky header, even when no heading is in sight.
    const sections = headings.map(({ id }) => document.getElementById(id)!);
    const root = document.documentElement;
    let line = 0;
    function track() {
      const end = scrollY + innerHeight >= root.scrollHeight - 2;
      const active = end
        ? sections.length - 1
        : sections.findLastIndex(
            (section) => section.getBoundingClientRect().top <= line,
          );
      setIndex(Math.max(0, active));
    }
    function measure() {
      line = parseFloat(getComputedStyle(root).scrollPaddingTop) + 16;
      track();
    }
    // WebKit can restore a fragment before the fonts, responsive figure
    // and saved language have settled. Check once after the first layout,
    // and yield immediately if the reader has already started navigating.
    const hash = location.hash;
    const interaction = new AbortController();
    let frame = 0;
    function stopOpening() {
      cancelAnimationFrame(frame);
      opening.current = false;
      interaction.abort();
    }
    function checkBookmark() {
      void document.fonts.ready.then(() => {
        if (interaction.signal.aborted) return;
        frame = requestAnimationFrame(() => {
          // Give the diagram observer a chance to install the compact SVG.
          frame = requestAnimationFrame(() => {
            stopOpening();
            if (location.hash !== hash) return;
            const target = document.getElementById(hash.slice(1));
            if (!target?.closest("article")) return;
            const top = target.getBoundingClientRect().top;
            const inOutline = sections.includes(target);
            if (
              (scrollY === 0 && top >= innerHeight) ||
              ((inOutline || headings !== outline) &&
                (top < line - 32 || top > line))
            ) {
              target.scrollIntoView({ behavior: "instant" });
              track();
            }
          });
        });
      });
    }
    if (!hash) opening.current = false;
    if (opening.current) {
      for (const event of ["wheel", "touchstart", "pointerdown", "keydown"]) {
        window.addEventListener(event, stopOpening, {
          passive: true,
          signal: interaction.signal,
        });
      }
      if (document.readyState === "complete") checkBookmark();
      else window.addEventListener("load", checkBookmark, { once: true });
    }
    const resize = new ResizeObserver(measure);
    resize.observe(document.body);
    measure();
    window.addEventListener("scroll", track);
    window.addEventListener("resize", measure);
    return () => {
      window.removeEventListener("scroll", track);
      window.removeEventListener("resize", measure);
      resize.disconnect();
      interaction.abort();
      window.removeEventListener("load", checkBookmark);
      cancelAnimationFrame(frame);
    };
  }, [headings, outline]);
  return (
    <Outline value={{ headings, current: headings[index] ?? headings[0] }}>
      <ExampleOrder value={order}>{children}</ExampleOrder>
    </Outline>
  );
}

function OutlineLinks({ close }: { close?: () => void }) {
  const { headings, current } = use(Outline);
  return headings.map(({ id, title, depth }) => (
    <a
      key={id}
      href={"#" + id}
      data-depth={depth}
      aria-current={id === current.id ? "location" : undefined}
      onClick={close}
    >
      {title}
    </a>
  ));
}

export function DesktopOutline() {
  const { current } = use(Outline);
  const root = useRef<HTMLElement>(null);
  useEffect(() => {
    const rail = root.current?.closest<HTMLElement>(".doc-outline");
    const link = root.current?.querySelector("[aria-current]");
    if (!link || !rail || !rail.clientHeight) return;
    const top =
      link.getBoundingClientRect().top - rail.getBoundingClientRect().top;
    if (top < 0 || top + link.clientHeight > rail.clientHeight)
      rail.scrollTop += top - rail.clientHeight / 2;
  }, [current]);
  return (
    <nav ref={root} className="outline-topics" aria-label="On this page">
      <strong>On this page</strong>
      <OutlineLinks />
    </nav>
  );
}

export function MobileOutline() {
  const { headings, current } = use(Outline);
  const ref = useRef<HTMLDetailsElement>(null);
  useEffect(() => {
    function closeOutside(event: Event) {
      const menu = ref.current;
      if (
        menu?.open &&
        event.target instanceof Node &&
        !menu.contains(event.target)
      )
        menu.open = false;
    }
    document.addEventListener("pointerdown", closeOutside);
    document.addEventListener("focusin", closeOutside);
    return () => {
      document.removeEventListener("pointerdown", closeOutside);
      document.removeEventListener("focusin", closeOutside);
    };
  }, []);
  return (
    <details
      className="mobile-toc"
      ref={ref}
      onKeyDown={(event) => {
        if (event.key === "Escape" && event.currentTarget.open) {
          event.currentTarget.open = false;
          event.currentTarget.querySelector("summary")?.focus();
        }
      }}
      onToggle={(event) => {
        const menu = event.currentTarget;
        if (!menu.open) return;
        const list = menu.querySelector("nav")!;
        const link = list.querySelector<HTMLElement>("[aria-current]");
        list.scrollTop = link ? link.offsetTop - list.clientHeight / 2 : 0;
      }}
    >
      <summary>
        <ListTree size={16} />
        On this page
        <span>
          {current === headings[0]
            ? headings.length + " sections"
            : current.title}
        </span>
      </summary>
      <nav aria-label="On this page">
        <OutlineLinks
          close={() => {
            if (ref.current) ref.current.open = false;
          }}
        />
      </nav>
    </details>
  );
}
