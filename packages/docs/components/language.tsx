// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"use client";

import {
  createContext,
  useContext,
  useLayoutEffect,
  useState,
  type ReactNode,
} from "react";
import { languages, type Language } from "@/content/languages";
import { usePathname } from "next/navigation";
import { Choice } from "./controls";
import { useInteractive } from "./interactive";

type Selection = {
  language: Language;
  choose: (language: Language, anchor?: string) => void;
};
const ExampleContext = createContext<Selection | null>(null);

export function useLanguage() {
  const value = useContext(ExampleContext);
  if (!value) throw Error("Language provider is missing");
  return value;
}

const storageKey = "cellule.code-language";

function byName(key: string | null) {
  return languages.find((l) => l.name.toLowerCase() === key?.toLowerCase());
}

function save(next: Language) {
  try {
    localStorage.setItem(storageKey, next.name);
  } catch {
    // Private browsing can deny storage. The provider still holds the choice.
  }
}

// Swapping a guide or command above the viewport can move the reader by
// several screens. Anchor the current topic, or show the newly chosen source.
function keepReadingPosition(address: URL) {
  const line =
    parseFloat(getComputedStyle(document.documentElement).scrollPaddingTop) +
    16;
  const examples = document.getElementById("example-code");
  if (examples?.querySelector(".language-picker")) {
    const { top, bottom } = examples.getBoundingClientRect();
    if (top <= line + 80 && bottom > line) {
      if (/^#example-code-\d+$/.test(address.hash))
        address.hash = "example-code";
      requestAnimationFrame(() =>
        examples.scrollIntoView({ behavior: "instant" }),
      );
      return;
    }
  }
  const sections = document.querySelectorAll(
    "article .doc-chapter, article .guide-topic, article .quick-project",
  );
  const active = Array.from(sections).findLast(
    (section) => section.getBoundingClientRect().top <= line,
  );
  if (!active) return;
  const before = active.getBoundingClientRect().top;
  requestAnimationFrame(() => {
    if (active.isConnected)
      window.scrollBy({
        top: active.getBoundingClientRect().top - before,
        behavior: "instant",
      });
  });
}

export function LanguageProvider({ children }: { children: ReactNode }) {
  const [language, setLanguage] = useState<Language>(languages[0]);
  const pathname = usePathname();
  useLayoutEffect(() => {
    function follow() {
      // Only the homepage encodes a language in a numbered fragment.
      // A docs fragment points to a particular source excerpt, in any language.
      const handler =
        pathname === "/" && /^#example-code-(\d+)$/.exec(location.hash);
      const explicit =
        (handler && languages[Number(handler[1])]) ||
        byName(new URLSearchParams(location.search).get("lang"));
      if (explicit) {
        setLanguage(explicit);
        save(explicit);
      } else {
        try {
          const saved = byName(localStorage.getItem(storageKey));
          if (saved) setLanguage(saved);
        } catch {
          // Keep the in-memory preference.
        }
      }
    }
    follow();
    window.addEventListener("hashchange", follow);
    window.addEventListener("popstate", follow);
    return () => {
      window.removeEventListener("hashchange", follow);
      window.removeEventListener("popstate", follow);
    };
  }, [pathname]);

  // The guide is static Markdown. Exchange only the matching code fragment,
  // keeping the surrounding article, diagrams and scroll targets mounted.
  useLayoutEffect(() => {
    for (const pair of document.querySelectorAll<HTMLElement>(".code-pair")) {
      const rank = (el: HTMLElement) =>
        el.dataset.runtime === language.syntax ? -1 : Number(el.dataset.rank);
      const blocks = Array.from(
        pair.querySelectorAll<HTMLElement>(":scope > .code"),
      );
      pair.append(...blocks.sort((a, b) => rank(a) - rank(b)));
    }
    for (const block of document.querySelectorAll<HTMLElement>(
      ".code-variants",
    )) {
      const live = block.querySelector<HTMLElement>(
        ":scope > div[data-runtime]",
      );
      const variant = block.querySelector<HTMLTemplateElement>(
        'template[data-runtime="' + language.syntax + '"]',
      );
      if (!live || !variant) continue;
      const previous = document.createElement("template");
      previous.dataset.runtime = live.dataset.runtime;
      previous.content.append(...live.childNodes);
      live.append(variant.content);
      live.dataset.runtime = language.syntax;
      variant.replaceWith(previous);
    }
  }, [language, pathname]);

  function choose(next: Language, anchor?: string) {
    setLanguage(next);
    save(next);
    const address = new URL(location.href);
    if (pathname !== "/" && next !== language) keepReadingPosition(address);
    if (anchor) {
      if (next === languages[0] || anchor.startsWith("example-code-"))
        address.searchParams.delete("lang");
      else address.searchParams.set("lang", next.name.toLowerCase());
      address.hash = anchor;
    } else if (address.searchParams.has("lang")) {
      address.searchParams.set("lang", next.name.toLowerCase());
    }
    if (address.href !== location.href)
      history.replaceState(history.state, "", address);
  }
  return (
    <ExampleContext.Provider value={{ language, choose }}>
      {children}
    </ExampleContext.Provider>
  );
}

export function LanguageLinks() {
  // With no client script the comparison page shows all four sources inline.
  const ready = useInteractive();
  return (
    <nav className="hero-languages" aria-label="Cell handler examples">
      {languages.map(({ name }, index) => (
        <a
          key={name}
          href={(ready ? "" : "/docs/languages/") + "#example-code-" + index}
        >
          {name}
        </a>
      ))}
    </nav>
  );
}

export function LanguagePicker({
  anchor,
  label = "Language",
}: {
  anchor?: string;
  label?: string;
}) {
  const { language, choose } = useLanguage();
  return (
    <div className="language-picker">
      {anchor && "Language"}
      <Choice
        label={label}
        value={language.name}
        options={languages.map(({ name }) => [name, name])}
        onChange={(name) => choose(byName(name)!, anchor)}
      />
    </div>
  );
}
