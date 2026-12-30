// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"use client";
import { LanguagePicker } from "./language";
import { Choice } from "./controls";
import { InteractiveButton } from "./interactive";
import { HomeIndex } from "./home-index";
import Link from "next/link";
import { usePathname } from "next/navigation";
import { useTheme } from "next-themes";
import { useEffect, useRef, useState } from "react";
import {
  Moon,
  Sun,
  Search,
  Menu,
  X,
  ArrowRight,
  ChevronRight,
} from "lucide-react";
import {
  href,
  repo,
  navGroups,
  navLabels,
  sections,
  type SearchEntry,
} from "@/lib/model";
import { rank } from "@/lib/search";

const links = [
  ["Docs", ""],
  ["Architecture", "architecture"],
  ["Primitives", "primitives"],
  ["Examples", "examples"],
  ["Reference", "reference"],
];
const presets = ["Quickstart", "Multi-Raft", "Quorum", "Storage", "Deploy"];
const cache = new Map<string, SearchEntry[]>();
async function load(scope: string) {
  const previous = cache.get(scope);
  if (previous) return previous;
  async function json(id: string) {
    const response = await fetch("/search/" + id + ".json");
    if (!response.ok) throw Error("Search unavailable");
    return response.json();
  }
  let result: SearchEntry[];
  if (scope === "index") result = await json("index");
  else {
    const count = await json(scope);
    result = (
      await Promise.all(
        Array.from({ length: count }, (_, i) => json(scope + "-" + i)),
      )
    ).flat();
  }
  cache.set(scope, result);
  return result;
}
function SearchBox({ close }: { close: () => void }) {
  const [scope, setScope] = useState("index"),
    [query, setQuery] = useState("");
  const [state, setState] = useState<{
    scope: string;
    entries?: SearchEntry[];
  }>();
  useEffect(() => {
    let active = true;
    load(scope)
      .then((entries) => {
        if (active) setState({ scope, entries });
      })
      .catch(() => {
        if (active) setState({ scope });
      });
    return () => {
      active = false;
    };
  }, [scope]);
  const results =
    state?.scope === scope && state.entries && query.trim()
      ? rank(state.entries, query)
      : [];
  return (
    <div
      className="finder"
      onKeyDown={(e) => {
        const items = Array.from(
          e.currentTarget.querySelectorAll<HTMLElement>("input, .hits a"),
        );
        const i = items.indexOf(document.activeElement as HTMLElement);
        if (i === -1) return;
        if (e.key === "Enter" && i === 0 && query.trim()) {
          e.preventDefault();
          items[1]?.click();
        }
        if (e.key === "ArrowDown" || e.key === "ArrowUp") {
          e.preventDefault();
          items[
            (i + (e.key === "ArrowDown" ? 1 : -1) + items.length) % items.length
          ]?.focus();
        }
      }}
    >
      <div className="searchline">
        <Search size={19} />
        <input
          autoFocus
          aria-label="Search documentation"
          placeholder="Search Cellule…"
          value={query}
          onChange={(e) => setQuery(e.target.value)}
        />
        <InteractiveButton aria-label="Close search" onClick={close}>
          <X size={19} />
        </InteractiveButton>
      </div>
      <div className="scopes">
        <label>
          Search in
          <Choice
            label="Search in"
            value={scope}
            onChange={setScope}
            options={[
              ["index", "All titles, headings & symbols"],
              ...Object.entries(sections)
                .filter(([key]) => key)
                .map(([key, name]): [string, string] => [
                  key,
                  name + " · full text",
                ]),
            ]}
          />
        </label>
      </div>
      <div className="hits">
        {state?.scope !== scope ? (
          <p>Loading search…</p>
        ) : !state.entries ? (
          <p>
            Search could not load.{" "}
            <a href={href("") + "#all-pages"} onClick={close}>
              Browse the directory
            </a>
          </p>
        ) : !query.trim() ? (
          presets.map((term) => (
            <InteractiveButton key={term} onClick={() => setQuery(term)}>
              <Search size={15} />
              {term}
            </InteractiveButton>
          ))
        ) : !results.length ? (
          <p>
            No results. Try another term or select a section to search its full
            text.
          </p>
        ) : (
          results.map((r) => (
            <a key={r.url + r.title} href={r.url} onClick={close}>
              <span>
                <small>{r.section}</small>
                <strong>{r.title}</strong>
                <span>{r.description}</span>
              </span>
              <ArrowRight size={16} />
            </a>
          ))
        )}
      </div>
    </div>
  );
}
export function Header() {
  const pathname = usePathname();
  const home = pathname === "/";
  const { resolvedTheme, setTheme } = useTheme();
  const dialog = useRef<HTMLDialogElement>(null);
  const [searching, search] = useState(false);
  const menu = useRef<HTMLDialogElement>(null);
  const current =
    links.slice(1).find(([, key]) => pathname.startsWith(href(key)))?.[1] ??
    (pathname.startsWith(href("")) ? "" : undefined);
  useEffect(() => {
    const key = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        menu.current?.close();
        search(true);
        dialog.current?.showModal();
      }
    };
    const desktop = matchMedia("(min-width: 931px)");
    const dismiss = () => {
      if (desktop.matches) menu.current?.close();
    };
    document.addEventListener("keydown", key);
    desktop.addEventListener("change", dismiss);
    return () => {
      document.removeEventListener("keydown", key);
      desktop.removeEventListener("change", dismiss);
    };
  }, []);
  const openSearch = () => {
    menu.current?.close();
    search(true);
    dialog.current?.showModal();
  };
  const themeToggle = (
    <InteractiveButton
      className="icon"
      aria-label="Toggle theme"
      onClick={() => setTheme(resolvedTheme === "dark" ? "light" : "dark")}
    >
      <Moon size={19} className="moon" />
      <Sun size={19} className="sun" />
    </InteractiveButton>
  );
  return (
    <header className="site-header" data-home={home}>
      <div className="bar">
        <Link prefetch={false} className="brand" href="/" aria-label="Cellule">
          <svg width="32" height="32" aria-hidden>
            <use href="/cellule.svg#cellule-mark" width="32" height="32" />
          </svg>
          <span>Cellule</span>
        </Link>
        <nav aria-label="Primary" className="primary">
          {links.map(([name, key]) => (
            <a
              key={name}
              href={href(key)}
              aria-current={
                pathname === href(key)
                  ? "page"
                  : key === current
                    ? "true"
                    : undefined
              }
            >
              {name}
            </a>
          ))}
        </nav>
        <div className="actions">
          {!home && <LanguagePicker label="Code language" />}
          <InteractiveButton
            className="search-btn"
            onClick={openSearch}
            aria-keyshortcuts="Meta+k Control+k"
          >
            <Search size={17} />
            <span>Search docs</span>
            <kbd aria-hidden="true">⌘ K</kbd>
          </InteractiveButton>
          {home && themeToggle}
          <a className="github icon" href={repo} aria-label="Cellule on GitHub">
            <svg
              width="20"
              height="20"
              viewBox="0 0 24 24"
              fill="currentColor"
              aria-hidden
            >
              <path d="M12 1.3a11 11 0 0 0-3.48 21.44c.55.1.75-.24.75-.53v-2.05c-3.06.66-3.7-1.3-3.7-1.3-.5-1.27-1.22-1.61-1.22-1.61-1-.69.08-.67.08-.67 1.1.08 1.68 1.13 1.68 1.13.99 1.68 2.58 1.2 3.21.92.1-.71.39-1.2.7-1.47-2.44-.28-5.01-1.22-5.01-5.45 0-1.2.43-2.2 1.13-2.97-.11-.27-.49-1.4.11-2.93 0 0 .93-.3 3.03 1.13a10.6 10.6 0 0 1 5.53 0c2.1-1.43 3.02-1.13 3.02-1.13.6 1.53.22 2.66.11 2.93.71.77 1.14 1.76 1.14 2.97 0 4.24-2.58 5.17-5.03 5.44.4.35.75 1.02.75 2.06v3.87c0 .3.2.64.76.53A11 11 0 0 0 12 1.3Z" />
            </svg>
            {home && <span>GitHub</span>}
          </a>
          {!home && themeToggle}
          <InteractiveButton
            aria-label="Navigation"
            aria-haspopup="dialog"
            className="icon hamburger"
            onClick={(event) => {
              // WebKit does not focus a clicked button by default. Make it
              // the dialog's return target for Escape and the close button.
              event.currentTarget.focus({ preventScroll: true });
              menu.current?.showModal();
            }}
          >
            <Menu />
          </InteractiveButton>
        </div>
        <dialog
          ref={menu}
          className="mobile-menu"
          aria-label="Documentation menu"
          onClick={(event) => {
            if (event.target === event.currentTarget) menu.current?.close();
          }}
        >
          <div>
            <div className="menu-title">
              Browse docs
              <button
                type="button"
                className="icon"
                aria-label="Close navigation"
                onClick={() => menu.current?.close()}
              >
                <X size={20} />
              </button>
            </div>
            {home && <HomeIndex close={() => menu.current?.close()} />}
            <nav aria-label="Mobile">
              {navGroups.map(([label, keys]) => (
                <div key={label} className="nav-group">
                  <strong>{label}</strong>
                  {keys.map((key) => (
                    <a
                      key={key}
                      href={href(key)}
                      aria-current={
                        pathname === href(key)
                          ? "page"
                          : key && pathname.startsWith(href(key))
                            ? "true"
                            : undefined
                      }
                      onClick={() => menu.current?.close()}
                    >
                      {navLabels[key]}
                      <ChevronRight size={16} aria-hidden />
                    </a>
                  ))}
                </div>
              ))}
            </nav>
          </div>
        </dialog>
        <dialog
          ref={dialog}
          aria-label="Search Cellule"
          onClose={() => search(false)}
          onClick={(e) => {
            if (e.target === e.currentTarget) dialog.current?.close();
          }}
        >
          {searching && <SearchBox close={() => dialog.current?.close()} />}
        </dialog>
      </div>
    </header>
  );
}
