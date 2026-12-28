// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";
import Link from "next/link";
import { RouteLine } from "./route-line";
import {
  Network,
  Database,
  Box,
  ReceiptText,
  ScrollText,
  Cloud,
} from "lucide-react";
import { useState } from "react";
import { ArrowRight, RotateCcw, Plus, Check, Clock3 } from "lucide-react";
import { InteractiveButton as Button } from "./interactive";
import { raftProof } from "@/lib/proof";

const bindings = ["COUNTERS", "COUNTER_ALIAS", "OTHER_COUNTERS"];
const routes = [
  "Counter / alpha",
  "Counter / beta",
  "OtherCounter / alpha",
  "OtherCounter / beta",
];

export function IdentityDemo({ inGuide = false }: { inGuide?: boolean }) {
  const [binding, select] = useState(0);
  const [name, pick] = useState(0);
  const [counts, update] = useState([0, 0, 0, 0]);
  const active = (binding === 2 ? 2 : 0) + name;
  const key = name ? "beta" : "alpha";
  const path = "/bindings/" + bindings[binding] + "/" + key;
  return (
    <section
      className="wrap start-panel home-model"
      id="cells"
      aria-label="Cell identity simulator"
    >
      <div>
        <span className="eyebrow">
          {inGuide ? "Core concepts" : "Cell identity"}
        </span>
        <h2>
          {inGuide ? "Which cell gets the write?" : "Same name, same cell?"}
        </h2>
        {!inGuide && (
          <p>
            A class and a name identify one cell. Bindings that resolve to the
            same pair share its SQLite state.
          </p>
        )}
        <p>
          Increment alpha, switch to COUNTER_ALIAS, then try a different class
          or name.
        </p>
        <div className="model-options">
          <label>
            Binding
            <select
              value={binding}
              onChange={(e) => select(Number(e.target.value))}
            >
              {bindings.map((s, i) => (
                <option key={s} value={i}>
                  {s}
                </option>
              ))}
            </select>
          </label>
          <div>
            Name
            <div className="mini-choice" role="group" aria-label="Cell name">
              {["alpha", "beta"].map((s, i) => (
                <Button
                  key={s}
                  aria-pressed={name === i}
                  onClick={() => pick(i)}
                >
                  {s}
                </Button>
              ))}
            </div>
          </div>
        </div>
        <div className="row model-actions">
          <Button
            className="button primary-btn"
            onClick={() =>
              update((c) => c.map((v, i) => (i === active ? v + 1 : v)))
            }
          >
            <Plus size={16} /> Increment {key}
          </Button>
          <Button
            className="reset-demo"
            onClick={() => {
              update([0, 0, 0, 0]);
              pick(0);
              select(0);
            }}
          >
            <RotateCcw size={15} />
            Reset
          </Button>
        </div>
        <Link
          prefetch={false}
          className="text-link"
          href={inGuide ? "/docs/examples/bindings/" : "/docs/concepts/cells/"}
        >
          {inGuide ? "Open the bindings example" : "Explore cell identity"}{" "}
          <ArrowRight size={16} />
        </Link>
      </div>
      <figure className="routing-demo" data-visual="identity">
        <div className="diagram-bar">
          <span>Simulation</span>
          <code>POST {path}</code>
        </div>
        <svg
          viewBox="0 0 510 264"
          role="img"
          aria-label={
            bindings[binding] +
            " selects " +
            routes[active] +
            ", count " +
            counts[active]
          }
        >
          <defs>
            <pattern
              id="microgrid"
              width="15"
              height="15"
              patternUnits="userSpaceOnUse"
            >
              <circle cx="2" cy="2" r=".9" fill="var(--dot)" />
            </pattern>
          </defs>
          <rect width="510" height="264" fill="url(#microgrid)" />
          <g
            fill="var(--muted)"
            fontSize="12"
            fontFamily="var(--mono)"
            letterSpacing="1"
          >
            <text x="24" y="25">
              BINDING
            </text>
            <text x="263" y="25">
              CLASS / NAME
            </text>
            <text x="433" y="25">
              COUNT
            </text>
          </g>
          {bindings.map((b, i) => (
            <g key={b}>
              <path
                d={
                  i === 2
                    ? "M191 207H205V194H220"
                    : "M191 " +
                      (65 + 54 * i) +
                      "H194Q204 " +
                      (65 + 54 * i) +
                      " 204 " +
                      (75 + 34 * i) +
                      "V91H220"
                }
                fill="none"
                stroke="var(--dot)"
                strokeWidth="2"
              />
              <rect
                x="5"
                y={i === 2 ? 187 : 45 + 54 * i}
                width="186"
                height="40"
                rx="6"
                stroke={binding === i ? "var(--blue)" : "var(--line)"}
                fill={binding === i ? "var(--soft)" : "var(--paper)"}
              />
              <text
                x="98"
                y={i === 2 ? 212 : 70 + 54 * i}
                textAnchor="middle"
                fontSize="15"
                fontFamily="var(--mono)"
                fill={binding === i ? "var(--blue)" : "var(--muted)"}
              >
                {b}
              </text>
            </g>
          ))}
          {routes.map((r, i) => {
            const cy = 64 + i * 52,
              junction = i < 2 ? 91 : 194;
            return (
              <g key={r}>
                <path
                  d={
                    "M220 " +
                    junction +
                    "Q232 " +
                    junction +
                    " 232 " +
                    (junction + (i % 2 ? 12 : -12)) +
                    "V" +
                    cy +
                    "H255"
                  }
                  stroke="var(--dot)"
                  strokeWidth="2"
                  fill="none"
                />
                <rect
                  x="255"
                  y={cy - 20}
                  width="242"
                  height="40"
                  rx="7"
                  fill={active === i ? "#244fdb" : "var(--paper)"}
                  stroke={active === i ? "#244fdb" : "var(--line)"}
                />
                <g
                  fill={active === i ? "white" : "var(--ink)"}
                  fontFamily="var(--mono)"
                  fontSize="15"
                >
                  <text x="266" y={cy + 5}>
                    {r.replace(" / ", "/")}
                  </text>
                  <text x="486" y={cy + 6} fontSize="17" textAnchor="end">
                    {counts[i]}
                  </text>
                </g>
              </g>
            );
          })}
          <path
            d={
              "M191 " +
              [65, 119, 207][binding] +
              "H204V" +
              (active < 2 ? 91 : 194) +
              "H232V" +
              (64 + active * 52) +
              "H255"
            }
            fill="none"
            stroke="var(--blue)"
            strokeWidth="3"
            strokeLinejoin="round"
            className="signal"
          />
          <circle
            cx="204"
            cy={active < 2 ? 91 : 194}
            r="4"
            fill="var(--blue)"
          />
        </svg>
        <RouteLine
          name="Selected cell"
          stops={[
            {
              icon: Network,
              label: "Binding",
              detail: binding === 1 ? "Alias" : "Direct",
              state: "active",
            },
            { icon: Box, label: "Name", detail: key, state: "active" },
            {
              icon: Database,
              label: "SQLite",
              detail: "count = " + counts[active],
              state: "done",
            },
          ]}
        />
        <figcaption aria-live="polite">
          <code>{'{"count":' + counts[active] + "}"}</code>{" "}
          <span>
            {binding === 2
              ? "OtherCounter owns separate state."
              : "Both aliases share Counter / " + key + "."}
          </span>
        </figcaption>
      </figure>
    </section>
  );
}

export function ReplicationDemo() {
  const [votes, setVotes] = useState(2);
  const [s3, requireS3] = useState(false);
  const [archive, setArchive] = useState(false);
  const commit = votes >= 2;
  const ready = commit && archive;
  const result = raftProof(3, votes, commit, ready, s3);
  return (
    <section
      id="durability"
      className="proof-band"
      aria-label="Raft durability simulator"
    >
      <div className="wrap start-panel proof-demo">
        <div>
          <span className="eyebrow">Durability · Multi-Raft simulation</span>
          <h2>When can a write return?</h2>
          <p>
            One group, three voters. Compare the proof needed for a new command
            at position 42.
          </p>
          <div
            className="mini-choice"
            role="group"
            aria-label="Write durability"
          >
            {["Quorum", "S3"].map((s, i) => (
              <Button
                key={s}
                aria-pressed={s3 === !!i}
                onClick={() => requireS3(!!i)}
              >
                {s}
              </Button>
            ))}
          </div>
          <div className="vote-range">
            <label htmlFor="votes">Voters acknowledging</label>
            <output htmlFor="votes">{votes} / 3</output>
            <input
              type="range"
              id="votes"
              value={votes}
              min="1"
              max="3"
              onChange={(e) => setVotes(+e.target.value)}
            />
          </div>
          <Button
            role="switch"
            aria-checked={archive}
            className="demo-switch"
            onClick={() => setArchive(!archive)}
          >
            <span /> Archive available
          </Button>
          <Link
            prefetch={false}
            className="text-link"
            href="/docs/architecture/multi-raft/"
          >
            Simulate an election <ArrowRight size={16} />
          </Link>
        </div>
        <figure data-visual="replication">
          <svg
            viewBox="0 0 490 226"
            role="img"
            aria-label={votes + " acknowledgements. " + result.title}
          >
            <defs>
              <pattern
                id="nightgrid"
                width="16"
                height="16"
                patternUnits="userSpaceOnUse"
              >
                <circle cx="3" cy="3" r=".75" fill="#3e5b88" />
              </pattern>
            </defs>
            <rect width="490" height="226" fill="url(#nightgrid)" />
            {[0, 1, 2].map((i) => (
              <g key={i} transform={"translate(12 " + (i * 72 + 12) + ")"}>
                <path
                  d={
                    "M126 28H139Q156 28 156 " +
                    (i === 2 ? 11 : 45) +
                    "V" +
                    (100 - i * 72) +
                    "H186"
                  }
                  fill="none"
                  stroke={votes > i ? "#8db3ff" : "#405779"}
                  strokeWidth="2"
                  className={votes > i ? "signal" : ""}
                />
                <rect
                  width="126"
                  height="56"
                  rx="8"
                  fill={votes > i ? "#1b3864" : "#132745"}
                  stroke={votes > i ? "#82afff" : "#425979"}
                />
                <g
                  stroke={votes > i ? "#a3c6ff" : "#7991b2"}
                  fill="none"
                  strokeWidth="1.5"
                >
                  {[16, 29].map((y) => (
                    <g key={y}>
                      <rect x="11" y={y} width="25" height="10" rx="2" />
                      <path d={"M15 " + (y + 5) + "h4"} />
                    </g>
                  ))}
                </g>
                <text x="46" y="24" fontSize="16" fill="#f2f7ff">
                  {i ? "Voter " + (i + 1) : "Leader"}
                </text>
                <text
                  x="46"
                  y="42"
                  fontSize="13"
                  fontFamily="var(--mono)"
                  fill={votes > i ? "#8de9da" : "#b7c9e1"}
                >
                  {votes > i ? "ACK 42" : "No ACK"}
                </text>
              </g>
            ))}
            <g fontSize="16" textAnchor="middle">
              <path
                d="M304 112H374"
                stroke={ready ? "#8de9da" : "#869fc5"}
                className={ready ? "signal" : ""}
                strokeWidth="2"
                strokeDasharray="4 5"
              />
              <rect
                x="198"
                y="73"
                width="112"
                height="78"
                rx="9"
                fill={commit ? "#244fdb" : "#1b304e"}
                stroke={commit ? "#87b2ff" : "#637a9e"}
              />
              <text x="254" y="103" fill="white">
                Image
              </text>
              <text
                x="254"
                y="130"
                fontFamily="var(--mono)"
                fontSize="20"
                fill="white"
              >
                {commit ? "42" : "41"}
              </text>
              <path
                d="M374 88a51 12 0 1 0 102 0a51 12 0 1 0 -102 0V136a51 12 0 0 0 102 0V88"
                fill="#1c3458"
                stroke={ready ? "#8de9da" : "#829ac2"}
              />
              <text
                x="425"
                y="123"
                fontFamily="var(--mono)"
                fontSize="20"
                fill={ready ? "#8de9da" : "white"}
              >
                {ready ? "42" : "41"}
              </text>
              <text x="425" y="63" fill="#e1ebff">
                S3 archive
              </text>
              <text x="254" y="176" fill="#c8d9f3">
                {commit ? "Published" : "Waiting"}
              </text>
              <text x="425" y="176" fill="#c8d9f3">
                {ready ? "Verified" : "Behind"}
              </text>
            </g>
          </svg>
          <RouteLine
            name="Quorum and S3 evidence"
            stops={[
              {
                icon: ScrollText,
                label: "Log",
                detail: commit ? "Committed" : "No majority",
                state: commit ? "done" : "blocked",
              },
              {
                icon: ReceiptText,
                label: "Receipt",
                detail: commit ? "Verified" : "Pending",
                state: commit ? "done" : undefined,
              },
              {
                icon: Cloud,
                label: "Archive",
                detail: ready ? "Through 42" : s3 ? "Required" : "Optional",
                state: ready ? "done" : s3 ? "blocked" : undefined,
              },
            ]}
          />
          <figcaption role="status" data-ok={result.allowed}>
            {result.allowed ? <Check size={21} /> : <Clock3 size={21} />}
            <div>
              <strong>{result.title}</strong>
              <p>{result.text}</p>
            </div>
          </figcaption>
          <small>
            Assumes a ready leader, immediate publication after commit and
            verification when storage is available.
          </small>
        </figure>
      </div>
    </section>
  );
}
