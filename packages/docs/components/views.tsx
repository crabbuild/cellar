// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";

import { useEffect, useRef, useState, type ReactNode } from "react";
import {
  BookOpen,
  Braces,
  Boxes,
  Play,
  Route,
  Terminal,
  Library,
} from "lucide-react";

const icons = { BookOpen, Braces, Boxes, Play, Route, Terminal, Library };
export type View = {
  id: string;
  label: string;
  icon?: keyof typeof icons;
  content: ReactNode;
};

// Keep every destination in the static document. Links from search, the
// outline and other guides use the same fragments as the original Markdown.
export function Views({
  views,
  home = false,
  exercise = false,
}: {
  views: View[];
  home?: boolean;
  exercise?: boolean;
}) {
  const root = useRef<HTMLDivElement>(null);
  const [active, show] = useState(views[0].id);
  useEffect(() => {
    function follow() {
      const id = location.hash.slice(1);
      if (!id) {
        show(views[0].id);
        return;
      }
      let target = document.getElementById(id);
      if (!target) {
        try {
          target = document.getElementById(decodeURIComponent(id));
        } catch {
          return; // An invalid percent escape cannot name a generated fragment.
        }
      }
      const pane = target?.closest<HTMLElement>("[data-view]");
      if (!target || !pane || !root.current?.contains(pane)) return;
      const key = pane.dataset.view!;
      show(key);
      const topic = target.closest("details.guide-topic");
      if (topic instanceof HTMLDetailsElement) topic.open = true;
      const mobile = document.querySelector<HTMLDetailsElement>(".mobile-toc");
      if (mobile) mobile.open = false;
      // After the destination is laid out, restore native fragment scrolling
      // and the keyboard starting point for previously hidden sections.
      requestAnimationFrame(() => {
        if (!target.isConnected || location.hash.slice(1) !== id) return;
        if (id === key) {
          root.current
            ?.querySelector("nav")
            ?.scrollIntoView({ block: home ? "start" : "nearest" });
          pane.focus({ preventScroll: true });
        } else {
          const destination = target.closest("summary") ?? target;
          destination.scrollIntoView();
          if (!destination.matches("a,button,input,select,summary"))
            destination.tabIndex = -1;
          destination.focus({ preventScroll: true });
        }
      });
    }
    function repeat(event: MouseEvent) {
      // Closing a section leaves its hash in the address bar. Following
      // that same link again does not generate another hashchange.
      const link = event.target instanceof Element && event.target.closest("a");
      if (
        link &&
        link.hash &&
        link.href === location.href &&
        !event.defaultPrevented &&
        !event.metaKey &&
        !event.ctrlKey &&
        !event.altKey &&
        !event.shiftKey
      )
        follow();
    }
    follow();
    window.addEventListener("hashchange", follow);
    document.addEventListener("click", repeat);
    return () => {
      window.removeEventListener("hashchange", follow);
      document.removeEventListener("click", repeat);
    };
  }, [views, home]);
  return (
    <div ref={root} className={home ? "home-views" : "doc-views"}>
      <nav
        className={home ? "wrap view-links" : "view-links"}
        aria-label={home ? "Explore this page" : "Jump to content"}
      >
        {views.map(({ id, label, icon }) => {
          const Icon = icon && icons[icon];
          return (
            <a
              key={id}
              href={"#" + id}
              aria-current={active === id ? "location" : undefined}
            >
              {Icon && <Icon size={17} aria-hidden />}
              {label}
            </a>
          );
        })}
        {exercise && (
          <a className="exercise" href="#try-it-locally">
            Try it locally <Play size={14} aria-hidden />
          </a>
        )}
      </nav>
      {views.map(({ id, content }) => (
        <div key={id} data-view={id} data-active={id === active} tabIndex={-1}>
          {content}
        </div>
      ))}
    </div>
  );
}
