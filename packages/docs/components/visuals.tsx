// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import { ChevronDown } from "lucide-react";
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
      <figcaption className="lab-head">{figure.caption}</figcaption>
      <div dangerouslySetInnerHTML={{ __html: figure.html }} />
      <details>
        <summary>
          {scene.name === "Section explorer" ? "Jump to a topic" : scene.name}
        </summary>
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
export function RecordMap({ headings }: { headings: Heading[] }) {
  const groups = headings
    .filter((h) => h.depth === 2)
    .map((heading) => {
      const index = headings.indexOf(heading);
      const children = [];
      for (let i = index + 1; i < headings.length && headings[i].depth > 2; i++)
        children.push(headings[i]);
      return { ...heading, children };
    });
  return (
    <section
      data-visual="record-map"
      className="lab record-map"
      aria-label="Section map"
    >
      <div className="lab-head">
        In this guide <small>{groups.length} sections</small>
      </div>
      {groups.map(({ id, title, preview, children }) => (
        <details key={id}>
          <summary>
            {title}
            <ChevronDown aria-hidden size={16} />
          </summary>
          {preview && <p>{preview}</p>}
          <a href={"#" + id} aria-label={"Read section · " + title}>
            Read section →
          </a>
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
