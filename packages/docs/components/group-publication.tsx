// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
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
          <svg
            viewBox="0 0 52 42"
            width="48"
            aria-hidden
            stroke="currentColor"
            strokeWidth="1.4"
            strokeLinejoin="round"
          >
            {[8, 0].map((y) => (
              <g key={y} transform={`translate(0 ${y})`}>
                <path d="M3 13v6l23 12 23-12v-6" fill="var(--paper)" />
                <path d="M3 13 26 1 49 13 26 25Z" fill="currentColor" />
              </g>
            ))}
            <path
              d="M26 9v4M18 16v-3h16v3M26 13v4"
              stroke="var(--paper)"
              strokeWidth="2.2"
              strokeLinecap="round"
              fill="none"
            />
          </svg>
          <strong>Group root</strong>
          <span>
            {ready ? "Published" : committed ? "Pending" : "Unchanged"}
          </span>
        </div>
        <svg className="image-links" aria-hidden fill="none" strokeWidth="1.6">
          <svg viewBox="0 0 200 40" preserveAspectRatio="none">
            {cells.map(({ name }, i) => (
              <path
                key={name}
                data-target={i === target}
                vectorEffect="non-scaling-stroke"
                d={
                  cells.length === 1
                    ? "M100 0V36"
                    : i === 0
                      ? "M100 0C100 25 50 8 50 36"
                      : "M100 0C100 25 150 8 150 36"
                }
              />
            ))}
          </svg>
          {cells.map(({ name }, i) => (
            <circle
              key={name}
              data-target={i === target}
              cx={cells.length === 1 ? "50%" : i === 0 ? "25%" : "75%"}
              cy="90%"
              r="3"
              fill="var(--paper)"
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
