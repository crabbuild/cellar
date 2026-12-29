// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import { ArrowRight, Database, LockKeyhole, Send } from "lucide-react";
import { InteractiveButton } from "./interactive";

// Each scenario starts from the same illustrative snapshot. A group log
// position and an individual cell's SQLite version are different counters.
export const sampleCells = [
  [
    { name: "Cart · alpha", version: 7 },
    { name: "Cart · beta", version: 3 },
  ],
  [{ name: "Room · 7", version: 12 }],
  [
    { name: "Job · 8", version: 2 },
    { name: "Job · 9", version: 5 },
  ],
];

export function GroupPublication({
  group,
  target,
  committed,
  published,
  select,
}: {
  group: number;
  target: number;
  committed: boolean;
  published: boolean;
  select?: (index: number) => void;
}) {
  const cells = sampleCells[group];
  const ready = committed && published;
  return (
    <div className="publication" data-ready={ready}>
      <div className="publication-tree">
        <div className="group-log" data-committed={committed}>
          <strong>G{group + 1} log</strong>
          <span
            className="log-entries"
            role="img"
            aria-label="Log positions 40, 41 and 42"
          >
            <span>40</span>
            <span>41</span>
            <span>42</span>
          </span>
          <span>{committed ? "Committed" : "No majority"}</span>
        </div>
        <div className="root-link" aria-hidden />
        <div className="group-root">
          <strong>Group root</strong>
          <svg
            viewBox="0 0 60 40"
            aria-hidden
            fill="var(--paper)"
            stroke="currentColor"
            strokeWidth="1.6"
            strokeLinejoin="round"
          >
            <path d="M30 12V21M9 27V21H51V27M30 21V27" fill="none" />
            <rect
              x="20"
              y="2"
              width="20"
              height="11"
              rx="3"
              fill="currentColor"
            />
            {[2, 23, 44].map((x) => (
              <rect key={x} x={x} y="27" width="14" height="10" rx="3" />
            ))}
          </svg>
          <span>
            {ready ? "Published" : committed ? "Pending" : "Unchanged"}
          </span>
        </div>
        <svg
          viewBox="0 0 50 120"
          className="image-links"
          preserveAspectRatio="none"
          fill="none"
          strokeWidth="1.6"
          aria-hidden
        >
          <path
            d="M0 60H13"
            data-target="true"
            vectorEffect="non-scaling-stroke"
          />
          {cells.map(({ name }, i) => (
            <path
              key={name}
              data-target={i === target}
              vectorEffect="non-scaling-stroke"
              d={
                cells.length === 1
                  ? "M13 60H50"
                  : i === 0
                    ? "M13 60Q24 60 24 49V41Q24 30 35 30H50"
                    : "M13 60Q24 60 24 71V79Q24 90 35 90H50"
              }
            />
          ))}
        </svg>
        <div className="cell-images" role="group" aria-label="SQLite images">
          {cells.map(({ name, version }, i) => {
            const active = i === target;
            const image = (
              <>
                <Database size={20} />
                <span>
                  <strong>{name}</strong>
                  <span>
                    Image v{version}
                    {active && ready && <> → v{version + 1}</>}
                  </span>
                </span>
              </>
            );
            return select && cells.length > 1 ? (
              <InteractiveButton
                key={name}
                className="cell-image"
                aria-pressed={active}

                onClick={() => select(i)}
              >
                <span className="sr-only">Write to </span>
                {image}
              </InteractiveButton>
            ) : (
              <div key={name} className="cell-image" data-target={active}>
                {image}
              </div>
            );
          })}
        </div>
      </div>
      <div className="map-gate" data-open={ready}>
        <Database size={16} />{" "}
        {ready
          ? "Image + receipt verified"
          : committed
            ? "Publication pending"
            : "No new image"}
        <ArrowRight size={15} />
        {ready ? <Send size={15} /> : <LockKeyhole size={15} />}{" "}
        {ready ? "Reply" : "Held"}
      </div>
    </div>
  );
}
