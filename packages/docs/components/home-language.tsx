// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";

import {
  createContext,
  useContext,
  useEffect,
  useState,
  type ReactNode,
} from "react";
import { languages, type Language } from "@/content/languages";
import { Choice } from "./controls";
import { useInteractive } from "./interactive";

type Selection = {
  language: Language;
  choose: (language: Language, anchor: string) => void;
};
const ExampleContext = createContext<Selection | null>(null);

export function useLanguage() {
  const value = useContext(ExampleContext);
  if (!value) throw Error("Homepage language provider is missing");
  return value;
}

export function HomeLanguage({ children }: { children: ReactNode }) {
  const [language, setLanguage] = useState<Language>(languages[0]);
  useEffect(() => {
    function follow() {
      const handler = /^#example-code-(\d+)$/.exec(location.hash);
      const key = new URLSearchParams(location.search).get("lang");
      const match = handler
        ? languages[Number(handler[1])]
        : languages.find((l) => l.name.toLowerCase() === key);
      if (match) setLanguage(match);
    }
    follow();
    window.addEventListener("hashchange", follow);
    window.addEventListener("popstate", follow);
    return () => {
      window.removeEventListener("hashchange", follow);
      window.removeEventListener("popstate", follow);
    };
  }, []);
  function choose(next: Language, anchor: string) {
    setLanguage(next);
    const address = new URL(location.href);
    if (next === languages[0] || anchor.startsWith("example-code-"))
      address.searchParams.delete("lang");
    else address.searchParams.set("lang", next.name.toLowerCase());
    address.hash = anchor;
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

export function LanguagePicker({ anchor }: { anchor: string }) {
  const { language, choose } = useLanguage();
  return (
    <div className="language-picker">
      Language
      <Choice
        label="Language"
        value={language.name}
        options={languages.map(({ name }) => [name, name])}
        onChange={(name) =>
          choose(
            languages.find((l) => l.name === name)!,
            anchor,
          )
        }
      />
    </div>
  );
}
