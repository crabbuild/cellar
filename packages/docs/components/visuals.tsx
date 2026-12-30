// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import type { Article, Scene } from "@/lib/model";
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
