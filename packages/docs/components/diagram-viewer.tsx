// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";
import { useEffect, useRef, useState } from "react";
import { Minus, Plus, X } from "lucide-react";

// Both the Markdown and the guided figures are static HTML. One observer
// and one viewer serve the entire article, including collapsed topics.
function setMode(figure: HTMLElement, text: boolean) {
  figure.dataset.mode = text ? "text" : "image";
  figure.querySelector("[data-switch]")!.textContent = text
    ? "Show diagram"
    : "Read as text";
}

// The SVG fragment and the selected text row use the same edge order.
// Keep scroll changes inside the reader so the page itself stays still.
function follow(figure: HTMLElement, delta: number) {
  const rows = figure.querySelectorAll<HTMLElement>('[role="listitem"]');
  const i =
    (Number(figure.dataset.index ?? 0) + delta + rows.length) % rows.length;
  figure.dataset.index = String(i);
  figure.querySelector("[aria-current]")?.removeAttribute("aria-current");
  const row = rows[i];
  row.setAttribute("aria-current", "true");
  const label = row.querySelector(".connection-path")!.textContent;
  const detail = row.querySelector(".diagram-detail")?.textContent;
  figure.querySelector(".connection-index")!.textContent =
    i + 1 + " / " + rows.length;
  const explanation = figure.querySelector(".connection-explanation");
  if (explanation) explanation.textContent = detail ?? "";
  figure.querySelector(".connection-copy")!.textContent =
    label + (detail && !explanation ? " · " + detail : "");
  const image = figure.querySelector("img")!;
  figure
    .querySelector<HTMLElement>(".trace-bar")!
    .style.setProperty("--progress", ((i + 1) * 100) / rows.length + "%");
  const src = image.getAttribute("src")!.split("#")[0];
  image.src = src + "#link-" + i;
  const list = row.parentElement!;
  if (list.clientHeight) {
    const offset =
      row.getBoundingClientRect().top - list.getBoundingClientRect().top;
    if (offset < 0 || offset + row.offsetHeight > list.clientHeight) {
      list.scrollTop += offset - (list.clientHeight - row.offsetHeight) / 2;
    }
  }
}

export function DiagramViewer() {
  const dialog = useRef<HTMLDialogElement>(null);
  const viewport = useRef<HTMLDivElement>(null);
  const [scale, setScale] = useState(1.5);
  useEffect(() => {
    const modal = dialog.current!;
    const area = viewport.current!;
    const resize = new ResizeObserver((entries) => {
      for (const { target, contentRect } of entries) {
        if (!(target instanceof HTMLElement) || !contentRect.width) continue;
        const image = target.querySelector("img")!;
        const { compact, narrow, wide } = image.dataset;
        if (compact && wide && narrow) {
          const small =
            contentRect.width * Number(target.dataset.minFont) <
            12 * Number(wide);
          const width = small ? narrow : wide;
          if (image.getAttribute("width") !== width) {
            const src = small
              ? compact
              : target.querySelector("[data-zoom]")!.getAttribute("href")!;
            image.setAttribute("width", width);
            image.setAttribute(
              "height",
              small ? image.dataset.tall! : image.dataset.height!,
            );
            image.src = src + new URL(image.src).hash;
          }
        }
        if (target.dataset.chosen) continue;
        const fit = Math.min(
          contentRect.width / Number(image.getAttribute("width")),
          parseFloat(target.style.getPropertyValue("--figure-height")) /
            Number(image.getAttribute("height")),
        );
        setMode(target, fit * Number(target.dataset.minFont) < 12);
      }
    });
    for (const figure of document.querySelectorAll<HTMLElement>(".diagram")) {
      figure.querySelector<HTMLButtonElement>("[data-switch]")!.hidden = false;
      figure.querySelector<HTMLElement>(".trace-bar")!.inert = false;
      resize.observe(figure);
    }
    function click(event: MouseEvent) {
      if (!(event.target instanceof Element)) return;
      const hop = event.target.closest<HTMLElement>("[data-hop]");
      if (hop) {
        follow(hop.closest<HTMLElement>(".diagram")!, Number(hop.dataset.hop));
        return;
      }
      const toggle = event.target.closest("[data-switch]");
      if (toggle) {
        const figure = toggle.closest<HTMLElement>(".diagram")!;
        figure.dataset.chosen = "true";
        setMode(figure, figure.dataset.mode !== "text");
        if (figure.dataset.index) follow(figure, 0);
        return;
      }
      if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey)
        return;
      const image = event.target.closest("[data-zoom]")?.querySelector("img");
      if (!image) return;
      event.preventDefault();
      const copy = image.cloneNode() as HTMLImageElement;
      copy.loading = "eager";
      copy.style.setProperty("--size", image.getAttribute("width") + "px");
      area.replaceChildren(copy);
      modal.showModal();
      area.scrollTo(0, 0);
      setScale(1.5);
    }
    function key(event: KeyboardEvent) {
      if (
        !(event.target instanceof Element) ||
        event.altKey ||
        event.ctrlKey ||
        event.metaKey
      )
        return;
      const trigger = event.target.closest("[data-hop]");
      if (!trigger || !["ArrowLeft", "ArrowRight"].includes(event.key)) return;
      event.preventDefault();
      follow(
        trigger.closest<HTMLElement>(".diagram")!,
        event.key === "ArrowRight" ? 1 : -1,
      );
    }
    document.addEventListener("keydown", key);
    document.addEventListener("click", click);
    return () => {
      resize.disconnect();
      document.removeEventListener("keydown", key);
      document.removeEventListener("click", click);
    };
  }, []);

  function fit() {
    const area = viewport.current!;
    const image = area.querySelector("img")!;
    setScale(
      Math.min(
        area.clientWidth / Number(image.getAttribute("width")),
        area.clientHeight / Number(image.getAttribute("height")),
        4,
      ),
    );
  }
  return (
    <dialog
      aria-label="Expanded illustration"
      id="zoom"
      ref={dialog}
      onClick={(event) => {
        if (event.target === event.currentTarget) dialog.current?.close();
      }}
    >
      <div className="zoom-tools">
        <button
          type="button"
          aria-label="Zoom out"
          disabled={scale <= 0.25}
          onClick={() => setScale(Math.max(0.25, scale - 0.25))}
        >
          <Minus size={18} />
        </button>
        <output>{Math.round(scale * 100)}%</output>
        <button
          type="button"
          aria-label="Zoom in"
          disabled={scale >= 4}
          onClick={() => setScale(Math.min(4, scale + 0.25))}
        >
          <Plus size={18} />
        </button>
        <button type="button" onClick={fit}>
          Fit
        </button>
        <button
          type="button"
          aria-label="Close"
          onClick={() => dialog.current?.close()}
        >
          <X size={20} />
        </button>
      </div>
      <div
        className="zoom-area"
        role="region"
        aria-label="Diagram"
        tabIndex={0}
        ref={viewport}
        style={{ "--scale": scale } as React.CSSProperties}
      />
    </dialog>
  );
}
