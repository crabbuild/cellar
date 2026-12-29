// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"use client";
import { useEffect, useRef, useState } from "react";
import { Minus, Plus, X } from "lucide-react";

// Both the Markdown and the guided figures are static HTML. One observer
// and one viewer serve the entire article, including collapsed topics.
function setMode(figure: HTMLElement, text: boolean) {
  figure.dataset.mode = text ? "text" : "image";
  figure.querySelector("[data-switch] span")!.textContent = text
    ? "Show diagram"
    : "Read as text";
}

// The inline and enlarged views share the source list and selected edge.
// Only the caption, SVG fragment and progress indicator change on each hop.
function select(
  figure: HTMLElement,
  index: number,
  viewer?: HTMLDialogElement,
) {
  const rows = figure.querySelectorAll<HTMLElement>('[role="listitem"]');
  const i = (index + rows.length) % rows.length;
  figure.dataset.index = String(i);
  const previous = figure.querySelector<HTMLElement>("[aria-current]")!;
  previous.removeAttribute("aria-current");
  previous.querySelector("button")!.tabIndex = -1;
  const row = rows[i];
  row.setAttribute("aria-current", "true");
  row.querySelector("button")!.tabIndex = 0;
  const label = row.querySelector(".connection-path")!.textContent;
  const detail = row.querySelector(".diagram-detail")?.textContent;
  for (const view of viewer ? [figure, viewer] : [figure]) {
    const bar = view.querySelector<HTMLElement>(".trace-bar")!;
    bar.querySelector(".connection-index")!.textContent =
      i + 1 + " / " + rows.length;
    const explanation = bar.querySelector(".connection-explanation");
    if (explanation) explanation.textContent = detail ?? "";
    bar.querySelector(".connection-copy")!.textContent =
      label + (detail && !explanation ? " · " + detail : "");
    bar.style.setProperty("--progress", ((i + 1) * 100) / rows.length + "%");
    const image = view.querySelector("img")!;
    image.src = image.getAttribute("src")!.split("#")[0] + "#link-" + i;
  }
  const list = row.parentElement!;
  if (list.clientHeight && !viewer) {
    const offset =
      row.getBoundingClientRect().top - list.getBoundingClientRect().top;
    if (offset < 0 || offset + row.offsetHeight > list.clientHeight) {
      list.scrollTop += offset - (list.clientHeight - row.offsetHeight) / 2;
    }
  }
}

function playing(button: HTMLElement, on: boolean) {
  button.toggleAttribute("data-playing", on);
  button.title = on ? "Pause diagram" : "Play diagram";
  button.setAttribute("aria-label", button.title);
}

export function DiagramViewer() {
  const dialog = useRef<HTMLDialogElement>(null);
  const viewport = useRef<HTMLDivElement>(null);
  const caption = useRef<HTMLDivElement>(null);
  const title = useRef<HTMLSpanElement>(null);
  const drag = useRef<{ x: number; y: number } | null>(null);
  const [scale, setScale] = useState(1.5);
  useEffect(() => {
    const modal = dialog.current!;
    const area = viewport.current!;
    let expanded: HTMLElement | undefined;
    let player: HTMLElement | undefined;
    let timer: number;
    function stop() {
      window.clearTimeout(timer);
      if (player) playing(player, false);
      player = undefined;
    }
    function close() {
      stop();
      expanded = undefined;
      caption.current?.replaceChildren();
      area.replaceChildren();
    }
    function move(figure: HTMLElement, index: number) {
      select(figure, index, expanded === figure ? modal : undefined);
    }
    function play(figure: HTMLElement, button: HTMLElement) {
      const pause = button === player;
      stop();
      if (pause) return;
      const last = figure.querySelectorAll("[data-pick]").length - 1;
      const advance = () => {
        const { top, bottom } = button.getBoundingClientRect();
        if (
          document.hidden ||
          !button.isConnected ||
          bottom < 0 ||
          top > innerHeight
        )
          return stop();
        const next = Number(figure.dataset.index ?? 0) + 1;
        move(figure, next);
        if (next >= last) stop();
        else timer = window.setTimeout(advance, 3500);
      };
      if (Number(figure.dataset.index) === last) move(figure, 0);
      player = button;
      playing(button, true);
      timer = window.setTimeout(advance, 3500);
    }
    const resize = new ResizeObserver((entries) => {
      for (const { target, contentRect } of entries) {
        if (!(target instanceof HTMLElement) || !contentRect.width) continue;
        const image = target.querySelector("img")!;
        const { compact, narrow, wide } = image.dataset;
        if (compact && wide && narrow) {
          const small =
            contentRect.width * Number(target.dataset.minFont) <
            12 * Number(wide);
          target.toggleAttribute("data-narrow", small);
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
        const drawing = target.querySelector<HTMLElement>(".diagram-scroll")!;
        const minWidth = parseFloat(
          target.style.getPropertyValue("--figure-min-width"),
        );
        if (contentRect.width < minWidth) drawing.tabIndex = 0;
        else drawing.removeAttribute("tabindex");
      }
    });
    for (const figure of document.querySelectorAll<HTMLElement>(".diagram")) {
      setMode(figure, false);
      figure.querySelector<HTMLButtonElement>("[data-switch]")!.hidden = false;
      figure.querySelector<HTMLElement>(".trace-bar")!.inert = false;
      for (const button of figure.querySelectorAll<HTMLButtonElement>(
        "[data-pick]",
      ))
        button.disabled = false;
      resize.observe(figure);
    }
    function click(event: MouseEvent) {
      if (!(event.target instanceof Element)) return;
      const figure = expanded ?? event.target.closest<HTMLElement>(".diagram");
      if (!figure) return;
      const run = event.target.closest<HTMLElement>("[data-play]");
      if (run) return play(figure, run);
      const button = event.target.closest<HTMLElement>(
        "[data-hop],[data-pick],[data-switch],[data-node]",
      );
      if (button) {
        stop();
        const { hop, pick, node } = button.dataset;
        if (node) {
          const links = node.split(",").map(Number);
          const previous = links.indexOf(Number(figure.dataset.index ?? 0));
          return move(figure, links[(previous + 1) % links.length]);
        }
        if (hop)
          return move(figure, Number(figure.dataset.index ?? 0) + Number(hop));
        if (pick !== undefined) return move(figure, Number(pick));
        setMode(figure, figure.dataset.mode !== "text");
        if (figure.dataset.index) move(figure, Number(figure.dataset.index));
        return;
      }
      if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey)
        return;
      const image = event.target
        .closest(".diagram-surface")
        ?.querySelector("img");
      if (!image) return;
      event.preventDefault();
      stop();
      expanded = figure;
      const copy = image.cloneNode() as HTMLImageElement;
      copy.loading = "eager";
      copy.draggable = false;
      copy.style.setProperty("--size", image.getAttribute("width") + "px");
      area.replaceChildren(copy);
      title.current!.textContent = figure
        .querySelector(".diagram-lines")!
        .getAttribute("aria-label");
      caption.current!.replaceChildren(
        figure.querySelector(".trace-bar")!.cloneNode(true),
      );
      modal.showModal();
      area.scrollTo(0, 0);
      // Fit the mobile layout when present. Keep long sequence messages
      // legible at the original magnification, with native touch panning.
      const w = Number(copy.getAttribute("width")),
        h = Number(copy.getAttribute("height"));
      setScale(
        copy.dataset.compact
          ? Math.min(1.5, area.clientWidth / w, area.clientHeight / h)
          : 1.5,
      );
    }
    function key(event: KeyboardEvent) {
      if (
        !(event.target instanceof Element) ||
        event.altKey ||
        event.ctrlKey ||
        event.metaKey
      )
        return;
      if (
        event.target.matches(".diagram-scroll") &&
        (event.key === "ArrowLeft" || event.key === "ArrowRight")
      ) {
        event.preventDefault();
        const step = event.target.clientWidth * 0.75;
        event.target.scrollBy({
          left: event.key === "ArrowLeft" ? -step : step,
        });
        return;
      }
      const target = event.target.closest<HTMLButtonElement>("[data-node]");
      if (target) {
        const keys = [
          "ArrowRight",
          "ArrowDown",
          "ArrowLeft",
          "ArrowUp",
          "Home",
          "End",
        ];
        if (!keys.includes(event.key)) return;
        event.preventDefault();
        const items = Array.from(
          target.parentElement!.querySelectorAll("button"),
        );
        const delta = keys.indexOf(event.key) < 2 ? 1 : -1;
        const to =
          event.key === "Home"
            ? 0
            : event.key === "End"
              ? -1
              : (items.indexOf(target) + delta) % items.length;
        items.at(to)!.focus();
        return;
      }
      const trigger = event.target.closest<HTMLElement>(
        "[data-hop],[data-pick],[data-play]",
      );
      if (!trigger) return;
      const figure = expanded ?? trigger.closest<HTMLElement>(".diagram");
      if (!figure) return;
      const current = Number(figure.dataset.index ?? 0);
      const pick = trigger.hasAttribute("data-pick");
      let next;
      switch (event.key) {
        case "Home":
          next = 0;
          break;
        case "End":
          next = -1;
          break;
        case "ArrowRight":
          next = current + 1;
          break;
        case "ArrowLeft":
          next = current - 1;
          break;
        case "ArrowUp":
          if (!pick) return;
          next = current - 1;
          break;
        case "ArrowDown":
          if (!pick) return;
          next = current + 1;
          break;
        default:
          return;
      }
      event.preventDefault();
      stop();
      move(figure, next);
      if (pick)
        figure
          .querySelector<HTMLButtonElement>("[aria-current] button")!
          .focus({ preventScroll: true });
    }
    function focus(event: FocusEvent) {
      const item = event.target;
      if (
        !(item instanceof HTMLButtonElement) ||
        !item.hasAttribute("data-node")
      )
        return;
      item.parentElement!.querySelector<HTMLButtonElement>(
        'button[tabindex="0"]',
      )!.tabIndex = -1;
      item.tabIndex = 0;
    }
    document.addEventListener("focusin", focus);
    modal.addEventListener("close", close);
    document.addEventListener("visibilitychange", stop);
    document.addEventListener("keydown", key);
    document.addEventListener("click", click);
    return () => {
      stop();
      document.removeEventListener("focusin", focus);
      modal.removeEventListener("close", close);
      document.removeEventListener("visibilitychange", stop);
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
        <span className="zoom-title" ref={title} />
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
        onPointerDown={(e) => {
          const box = e.currentTarget;
          if (e.pointerType !== "mouse" || e.button !== 0 || e.target === box)
            return;
          drag.current = {
            x: e.clientX + box.scrollLeft,
            y: e.clientY + box.scrollTop,
          };
          box.setPointerCapture(e.pointerId);
        }}
        onPointerMove={(e) => {
          const box = e.currentTarget;
          if (drag.current && box.hasPointerCapture(e.pointerId)) {
            box.scrollTo(
              drag.current.x - e.clientX,
              drag.current.y - e.clientY,
            );
          }
        }}
        onLostPointerCapture={() => {
          drag.current = null;
        }}
        style={{ "--scale": scale } as React.CSSProperties}
      />
      <div className="zoom-caption" ref={caption} />
    </dialog>
  );
}
