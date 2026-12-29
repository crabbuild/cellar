// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"use client";
import { Database, Cloud, FileCheck2, Server, Crown } from "lucide-react";
import { InteractiveButton as Button } from "./interactive";

// The two rows share a fixed centerline with their connecting SVG. Keep
// text in the HTML layout, so it stays legible when the board narrows.
const incoming = [
  "M0 30 C34 30 24 60 50 60",
  "M0 90 C34 90 24 60 50 60",
  "M0 60 H50",
];
const outgoing = ["M50 60 C76 60 66 30 100 30", "M50 60 C76 60 66 90 100 90"];

export function BindingMap({
  bindings,
  binding,
  routes,
  active,
  counts,
  select,
  choose,
}: {
  bindings: string[];
  binding: number;
  routes: string[];
  active: number;
  counts: number[];
  select: (index: number) => void;
  choose: (index: number) => void;
}) {
  return (
    <div
      className="binding-board"
      role="group"
      aria-label="Select a binding or a destination cell"
    >
      <div className="binding-heading">
        <span>Binding</span>
        <span>Class / name</span>
        <span>Count</span>
      </div>
      {[[0, 1], [2]].map((sources, group) => {
        const selected = sources.includes(binding);
        const line = selected
          ? bindings[binding] +
            " selects " +
            routes[active] +
            ", count " +
            counts[active]
          : undefined;
        return (
          <div className="binding-lane" key={group}>
            <div className="binding-pair">
              {sources.map((i) => (
                <Button
                  key={i}
                  aria-pressed={binding === i}
                  onClick={() => select(i)}
                >
                  {bindings[i].split(/(?<=_)/).map((s) => (
                    <span key={s}>
                      {s}
                      <wbr />
                    </span>
                  ))}
                </Button>
              ))}
            </div>
            <div className="binding-links">
              <svg
                viewBox="0 0 100 120"
                preserveAspectRatio="none"
                role={selected ? "img" : undefined}
                aria-hidden={!selected}
                aria-label={line}
                fill="none"
              >
                {[...sources.map((i) => incoming[i]), ...outgoing].map((d) => (
                  <path
                    key={d}
                    d={d}
                    stroke="var(--dot)"
                    strokeWidth="1.6"
                    vectorEffect="non-scaling-stroke"
                  />
                ))}
                {selected && (
                  <g
                    stroke="var(--blue)"
                    strokeWidth="2.5"
                    strokeLinecap="round"
                  >
                    <path
                      d={incoming[binding] + outgoing[active % 2]}
                      vectorEffect="non-scaling-stroke"
                    />
                    <path
                      key={binding + "-" + active + "-" + counts[active]}
                      d={
                        incoming[binding] +
                        outgoing[active % 2].slice("M50 60".length)
                      }
                      pathLength="100"
                      className="request-pulse"
                      strokeWidth="5"
                    />
                  </g>
                )}
              </svg>
              <i data-lit={selected} />
            </div>
            <div className="binding-pair">
              {[group * 2, group * 2 + 1].map((i) => {
                const [owner, name] = routes[i].split(" / ");
                return (
                  <Button
                    key={i}
                    className="binding-dest"
                    aria-pressed={i === active}
                    onClick={() => choose(i)}
                  >
                    <Database size={17} aria-hidden />
                    <span>
                      {owner}
                      <span>/{name}</span>
                    </span>
                    <b key={counts[i]}>{counts[i]}</b>
                  </Button>
                );
              })}
            </div>
          </div>
        );
      })}
    </div>
  );
}

export function ProofMap({
  votes,
  published,
  archived,
  required,
  title,
  setVotes,
}: {
  votes: number;
  published: boolean;
  archived: boolean;
  required: boolean;
  title: string;
  setVotes: (n: number) => void;
}) {
  return (
    <div
      className="proof-map"
      role="group"
      aria-label={votes + " acknowledgements. " + title}
    >
      <div className="proof-grid">
        <div className="proof-voters">
          {["Leader", "Voter 2", "Voter 3"].map((name, i) => {
            const Icon = i === 0 ? Crown : Server;
            return (
              <Button
                key={name}
                aria-pressed={votes === i + 1}
                data-lit={votes > i}
                onClick={() => setVotes(i + 1)}
              >
                <Icon size={20} />
                <span>{name}</span>
                <small>{votes > i ? "ACK 42" : "No ACK"}</small>
                <span className="sr-only">
                  Set acknowledgement count to {i + 1}
                </span>
              </Button>
            );
          })}
        </div>
        <svg className="proof-bus" aria-hidden fill="none">
          <svg viewBox="0 0 300 64" preserveAspectRatio="none">
            {[
              "M50 0C50 41 124 10 136 59",
              "M150 0V59",
              "M250 0C250 41 176 10 164 59",
            ].map((d, i) => (
              <path
                key={d}
                d={d}
                data-lit={i < votes}
                vectorEffect="non-scaling-stroke"
              />
            ))}
          </svg>
          {[136, 150, 164].map((x, i) => (
            <circle
              key={x}
              cx={x / 3 + "%"}
              cy="92%"
              r="3"
              data-lit={i < votes}
            />
          ))}
        </svg>
        <div className="proof-store" data-lit={published}>
          <FileCheck2 />
          <span>Image</span>
          <b>{published ? 42 : 41}</b>
          <small>{published ? "Published" : "Waiting"}</small>
        </div>
        <div className="proof-hop" data-lit={archived} aria-hidden />
        <div
          className="proof-store"
          data-lit={archived}
          data-required={required}
        >
          <Cloud />
          <span>S3 archive</span>
          <b>{archived ? 42 : 41}</b>
          <small>
            {archived ? "Verified" : published ? "Behind" : "Waiting"}
          </small>
        </div>
      </div>
    </div>
  );
}
