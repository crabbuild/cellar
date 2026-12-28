// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";

import { useEffect, useState } from "react";

const chapters = [
  ["overview", "Overview"],
  ["use-cases", "Use cases"],
  ["cells", "Cell identity"],
  ["handlers", "Handlers"],
  ["recipes", "Primitives"],
  ["durability", "Durability"],
  ["fleet", "Server outages"],
  ["quickstart", "Quickstart"],
  ["guides", "Guides"],
];

export function HomeIndex({ close }: { close?: () => void }) {
  const [current, setCurrent] = useState("overview");
  useEffect(() => {
    if (close) return;
    const sections = Array.from(
      document.querySelectorAll("main.landing > section"),
    );
    function track() {
      // A short final section may never reach the reading line.
      const atEnd =
        scrollY + innerHeight >= document.documentElement.scrollHeight - 2;
      const active = atEnd
        ? sections.at(-1)
        : sections.findLast(
            (section) =>
              section.getBoundingClientRect().top <= innerHeight * 0.35,
          );
      if (active) setCurrent(active.id);
    }
    track();
    window.addEventListener("scroll", track);
    window.addEventListener("resize", track);
    const resize = new ResizeObserver(track);
    resize.observe(document.body);
    return () => {
      window.removeEventListener("scroll", track);
      window.removeEventListener("resize", track);
      resize.disconnect();
    };
  }, [close]);
  return (
    <nav
      className={close ? "chapter-list" : "chapter-rail"}
      aria-label="On this page"
    >
      {close && <strong>On this page</strong>}
      {chapters.map(([id, label]) => (
        <a
          key={id}
          href={"#" + id}
          onClick={close}
          aria-current={!close && id === current ? "location" : undefined}
        >
          <span>{label}</span>
        </a>
      ))}
    </nav>
  );
}
