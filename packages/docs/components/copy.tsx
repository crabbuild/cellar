// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";
import { InteractiveButton } from "./interactive";
import { Copy, Check, ListCollapse } from "lucide-react";
import { useEffect, useState } from "react";
async function copy(text: string) {
  try {
    await navigator.clipboard.writeText(text);
    return "Copied";
  } catch {
    return "Select and copy manually";
  }
}
export function CopyButton({ value }: { value: string }) {
  const [label, set] = useState("Copy");
  return (
    <InteractiveButton
      className="copy"
      onClick={async () => {
        set(await copy(value));
        setTimeout(() => set("Copy"), 2000);
      }}
    >
      {label === "Copied" ? <Check size={15} /> : <Copy size={15} />}
      {label}
    </InteractiveButton>
  );
}
export function ArticleTools() {
  useEffect(() => {
    // The static document makes scrolling regions keyboard reachable.
    // Remove extra tab stops when the content fits, including after resize.
    const regions = ".table-wrap, .symbol-filter > ul";
    const observer = new ResizeObserver((entries) => {
      for (const { target } of entries) {
        const box = target.closest<HTMLElement>(regions)!;
        const fits =
          box.clientWidth > 0 &&
          box.scrollWidth <= box.clientWidth &&
          box.scrollHeight <= box.clientHeight;
        box.tabIndex = fits ? -1 : 0;
      }
    });
    document
      .querySelectorAll(regions + ", .table-wrap > table")
      .forEach((element) => observer.observe(element));
    // WebKit doesn't reliably scroll a focused overflow region with arrows.
    // Leave modified keys and keyboard events on links inside the table alone.
    function scrollRegion(event: KeyboardEvent) {
      const box = event.target;
      if (
        !(box instanceof HTMLElement) ||
        !box.matches(regions) ||
        event.defaultPrevented ||
        event.ctrlKey ||
        event.altKey ||
        event.shiftKey ||
        event.metaKey
      )
        return;
      if (
        (event.key === "ArrowRight" || event.key === "ArrowLeft") &&
        box.scrollWidth > box.clientWidth
      ) {
        event.preventDefault();
        box.scrollLeft += event.key === "ArrowRight" ? 48 : -48;
      }
      if (
        (event.key === "ArrowDown" || event.key === "ArrowUp") &&
        box.scrollHeight > box.clientHeight
      ) {
        event.preventDefault();
        box.scrollTop += event.key === "ArrowDown" ? 48 : -48;
      }
    }
    document
      .querySelectorAll<HTMLButtonElement>(".reading-expand")
      .forEach((button) => {
        button.hidden = false;
      });
    const filters = Array.from(
      document.querySelectorAll<HTMLInputElement>(".symbol-filter input"),
    );
    function filter(this: HTMLInputElement) {
      const group = this.closest("details")!;
      const term = this.value.toLowerCase().trim();
      let found = 0;
      group.querySelectorAll("li").forEach((li) => {
        li.hidden = !(li.textContent || "").toLowerCase().includes(term);
        if (!li.hidden) found++;
      });
      group.querySelector("output")!.textContent = term
        ? found + (found === 1 ? " match" : " matches")
        : "";
    }
    for (const input of filters) {
      input.hidden = false;
      input.addEventListener("input", filter);
    }
    async function onClick(e: MouseEvent) {
      if (!(e.target instanceof HTMLElement)) return;
      const expand = e.target.closest(".reading-expand");
      if (expand) {
        const block = expand.closest<HTMLElement>(".reading-block")!;
        const next = block.dataset.expanded !== "true";
        block.dataset.expanded = String(next);
        expand.setAttribute("aria-expanded", String(next));
        if (!next && block.getBoundingClientRect().top < 0)
          block.scrollIntoView();
      }
      const btn = e.target.closest("[data-copy]");
      if (btn) {
        btn.textContent = await copy(
          btn.closest(".code")!.querySelector("code")!.textContent || "",
        );
        setTimeout(() => {
          btn.textContent = "Copy";
        }, 2000);
      }
      const image = e.target.closest("[data-zoom]")?.querySelector("img");
      if (image && !e.metaKey && !e.ctrlKey && !e.shiftKey && !e.altKey) {
        e.preventDefault();
        const dialog = document.querySelector<HTMLDialogElement>("#zoom")!;
        dialog.querySelector("div")!.replaceChildren(image.cloneNode());
        dialog.showModal();
      }
    }
    document.addEventListener("keydown", scrollRegion);
    document.addEventListener("click", onClick);
    return () => {
      observer.disconnect();
      document.removeEventListener("keydown", scrollRegion);
      document.removeEventListener("click", onClick);
      for (const input of filters) input.removeEventListener("input", filter);
    };
  }, []);
  return (
    <dialog
      aria-label="Expanded illustration"
      id="zoom"
      onClick={(e) => e.currentTarget.close()}
    >
      <InteractiveButton>Close ×</InteractiveButton>
      <div />
    </dialog>
  );
}

export function ReadingChoice() {
  const [full, setFull] = useState(false);
  return (
    <InteractiveButton
      className="reading-choice"
      aria-pressed={full}
      onClick={() => {
        document
          .querySelectorAll<HTMLDetailsElement>(
            "article .reading-more, article .guide-topic",
          )
          .forEach((group) => {
            group.open = !full;
          });
        document
          .querySelectorAll<HTMLElement>("article .reading-block")
          .forEach((block) => {
            block.dataset.expanded = String(!full);
            block
              .querySelector("button.reading-expand")
              ?.setAttribute("aria-expanded", String(!full));
          });
        setFull(!full);
      }}
    >
      <ListCollapse size={16} />
      {full ? "Restore compact view" : "Expand all details"}
    </InteractiveButton>
  );
}
