// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import Image from "next/image";
import { ZoomIn } from "lucide-react";
import type { Article, Heading, Scene } from "@/lib/model";
import {
  Alarm,
  BufferLab,
  CellPlacement,
  Inbox,
  Lifetimes,
  Queue,
  Receipts,
  Recovery,
  Skew,
} from "./concept-labs";

export const simulations: Partial<Record<string, React.ComponentType>> = {
  "concepts/cellularization": CellPlacement,
  "concepts/lifetimes": Lifetimes,
  "operate/capacity": Skew,
  "operate/recovery": Recovery,
  "primitives/transactions": Receipts,
  "primitives/outbox": Inbox,
  "primitives/queue": Queue,
  "primitives/alarms": Alarm,
  "primitives/streams": BufferLab,
  "examples/alarm": Alarm,
  "examples/queues": Queue,
  "examples/streaming": BufferLab,
  "examples/durable-streams": Inbox,
};

export function GuideFigure({
  figure,
  scene,
}: {
  figure: NonNullable<Article["figure"]>;
  scene: Scene;
}) {
  return (
    <figure data-visual="guide-figure" className="lab guide-figure">
      <figcaption className="lab-head">
        {figure.caption}
        <ZoomIn aria-hidden size={17} />
      </figcaption>
      <a href={figure.src} data-zoom aria-haspopup="dialog">
        <Image
          unoptimized
          src={figure.src}
          alt={figure.alt}
          width={600}
          height={320}
        />
      </a>
      <details>
        <summary>{scene.name}</summary>
        {scene.steps.map(({ label, description, url }, i) => (
          <p key={i}>
            <strong>{url ? <a href={url}>{label}</a> : label}</strong>{" "}
            {description}
          </p>
        ))}
      </details>
    </figure>
  );
}

// Engineering records have independent topics. Keep the source hierarchy
// and the text previews without implying an execution order.
export function RecordMap({
  scene,
  headings,
}: {
  scene: Scene;
  headings: Heading[];
}) {
  const groups = headings
    .filter((h) => h.depth === 2)
    .map((heading) => {
      const index = headings.indexOf(heading);
      const children = [];
      for (let i = index + 1; i < headings.length && headings[i].depth > 2; i++)
        children.push(headings[i]);
      const url = "#" + heading.id;
      const step = scene.steps.find((s) => s.url === url);
      return {
        url,
        label: heading.title,
        description: step?.description,
        children,
      };
    });
  return (
    <section
      data-visual="record-map"
      className="lab record-map"
      aria-label="Section map"
    >
      <div className="lab-head">Browse sections</div>
      {groups.map(({ url, label, description, children }) => (
        <details key={url}>
          <summary>{label}</summary>
          {description && <p>{description}</p>}
          <a href={url}>Read section →</a>
          {children.length > 0 && (
            <ul>
              {children.map((h) => (
                <li key={h.id}>
                  <a href={"#" + h.id}>{h.title}</a>
                </li>
              ))}
            </ul>
          )}
        </details>
      ))}
    </section>
  );
}
