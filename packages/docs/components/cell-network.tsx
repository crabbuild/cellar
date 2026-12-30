// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import {
  AlarmClock,
  Braces,
  Database,
  Globe,
  HardDrive,
  History,
  Layers,
  ListOrdered,
  Network,
  Route,
  TableProperties,
  Workflow,
} from "lucide-react";
import { href } from "@/lib/model";

const families = [
  {
    title: "Requests",
    id: "requests",
    guides: [
      ["HTTP", "primitives/http", Globe, "Handle an HTTP request"],
      ["RPC", "primitives/rpc", Braces, "Call a method on another cell"],
      ["Routing", "architecture/routing-flow", Route, "Find the cell’s owner"],
    ],
  },
  {
    title: "Background work",
    id: "work",
    guides: [
      [
        "Alarms",
        "primitives/alarms",
        AlarmClock,
        "Wake a cell at a scheduled time",
      ],
      [
        "Queues",
        "primitives/queue",
        ListOrdered,
        "Hand off work to a consumer",
      ],
      [
        "Workflows",
        "primitives/workflow",
        Workflow,
        "Resume a sequence of steps",
      ],
    ],
  },
  {
    title: "Storage",
    id: "storage",
    guides: [
      ["Blobs", "primitives/blob", HardDrive, "Store object bytes in a bucket"],
      [
        "KV",
        "primitives/kv",
        TableProperties,
        "Look up a value in a shared namespace",
      ],
      [
        "SQLite",
        "primitives/cell-storage",
        Database,
        "Read and write this cell’s state",
      ],
    ],
  },
  {
    title: "Fleet",
    id: "fleet",
    guides: [
      [
        "Multi-Raft",
        "architecture/multi-raft",
        Network,
        "Replicate cells in groups (experimental)",
      ],
      ["Durability", "durability", Layers, "Check when a write can return"],
      [
        "Recovery",
        "operate/recovery",
        History,
        "Restore state before serving requests",
      ],
    ],
  },
] as const;

// Each plate uses the same projected surface. The white plates form both
// the individual cells and the lower layers of the Cellule stack.
const face =
  "M-101 -11 -20 -55 Q0 -65 20 -55 L101 -11 Q123 0 101 11 L20 55 Q0 65 -20 55 L-101 11 Q-123 0 -101 -11Z";
const edge =
  "M-112 0V26 Q-112 33 -101 39L-20 83 Q0 93 20 83L101 39 Q112 33 112 26V0Z";

function Plates() {
  return (
    <defs>
      <linearGradient id="porcelain" x2=".2" y2="1">
        <stop stopColor="#fff" />
        <stop offset=".7" stopColor="#f7fbff" />
        <stop offset="1" stopColor="#e9f1ff" />
      </linearGradient>
      <linearGradient id="silver">
        <stop stopColor="#c9dcfa" />
        <stop offset=".06" stopColor="#e4efff" />
        <stop offset=".43" stopColor="#cedffc" />
        <stop offset=".49" stopColor="#bdcef4" />
        <stop offset=".56" stopColor="#a2b9e6" />
        <stop offset=".94" stopColor="#c1d6fe" />
        <stop offset="1" stopColor="#a3bee8" />
      </linearGradient>
      <linearGradient id="cobalt" x1=".2" y1="0" x2=".7" y2=".9">
        <stop stopColor="#739dff" />
        <stop offset=".47" stopColor="#396dff" />
        <stop offset="1" stopColor="#1744e9" />
      </linearGradient>
      <linearGradient id="indigo">
        <stop stopColor="#244dec" />
        <stop offset=".05" stopColor="#487dff" />
        <stop offset=".45" stopColor="#2a59fb" />
        <stop offset=".52" stopColor="#1338d8" />
        <stop offset=".9" stopColor="#0e2eb9" />
        <stop offset="1" stopColor="#103edd" />
      </linearGradient>
      <pattern
        id="etched"
        width="7"
        height="7"
        patternUnits="userSpaceOnUse"
        patternTransform="rotate(28)"
      >
        <circle r="1" cx="2" cy="2" fill="white" opacity=".24" />
      </pattern>
      <path id="cell-face" d={face} />
      <g id="cell-plate">
        <path d={edge} fill="url(#silver)" stroke="#8faee3" />
        <use href="#cell-face" y="3" fill="#b3cdf8" />
        <use
          href="#cell-face"
          fill="url(#porcelain)"
          stroke="#adc6f5"
          strokeWidth="1.4"
        />
        <use
          href="#cell-face"
          transform="scale(.976)"
          stroke="white"
          fill="none"
          strokeWidth="2"
        />
      </g>
      <g id="storage-layer">
        <use href="#cell-plate" />
        <path
          d="M-76 39l14 7.6"
          stroke="#95b4eb"
          strokeWidth="6"
          strokeLinecap="round"
        />
        <path
          d="M-76 39l14 7.6"
          stroke="#2960fc"
          strokeWidth="3.5"
          strokeLinecap="round"
        />
        <g
          transform="matrix(1 -.54 0 1 47 43)"
          stroke="#708fc8"
          strokeWidth="2.8"
          strokeLinecap="round"
        >
          {Array.from({ length: 9 }, (_, i) => (
            <path key={i} d={`M${i * 5} 0v7`} />
          ))}
        </g>
      </g>
    </defs>
  );
}

function Stack() {
  return (
    <svg viewBox="-140 -77 280 260" aria-hidden="true">
      <Plates />
      <use href="#storage-layer" y="77" />
      <use href="#cell-face" y="71" transform="scale(.93 1)" fill="#729dff" />
      <use href="#cell-face" y="67" transform="scale(.93 1)" fill="#e1f7ff" />
      <use href="#storage-layer" y="38" />
      <use href="#cell-face" y="34" transform="scale(.92 1)" fill="#497dff" />
      <use href="#cell-face" y="31" transform="scale(.92 1)" fill="#b7e8ff" />
      <path d={edge} fill="url(#indigo)" stroke="#184ce1" />
      <use href="#cell-face" y="3" fill="#174bff" />
      <use href="#cell-face" fill="url(#cobalt)" stroke="#3360ee" />
      <use href="#cell-face" fill="url(#etched)" />
      <use href="#cell-face" stroke="#98cfff" strokeWidth="1.5" fill="none" />
      <use
        href="#cell-face"
        transform="scale(.91)"
        stroke="#cce6ff"
        strokeWidth=".9"
        opacity=".52"
        fill="none"
      />
      <g transform="matrix(2.55 0 0 1.48 -61 -35)" color="white">
        <use href="/cellule.svg#cellule-mark" width="48" height="48" />
      </g>
      <g strokeLinecap="round" strokeWidth="3.5" stroke="#9adfff">
        <path d="M-76 39l14 7.6" />
        <path d="M45 49l35 -19" />
      </g>
    </svg>
  );
}

// Draw the upper-left quarter once. The desktop tiles fan in horizontally,
// while the phone tiles approach the same stack in a vertical column.
const desktopTraces = [
  "M76 106 164 157Q180 166 197 166H374C398 166 406 174 430 174H498",
  "M196 106 254 138Q270 147 287 147H374C398 147 406 157 430 157H498",
  "M316 106H352C385 106 398 140 430 140H498",
];
const phoneTraces = [
  "M101 49H116Q131 49 131 64V121C131 135 144 145 158 145H178",
  "M101 94H110Q123 94 123 107V129C123 145 139 155 154 155H178",
  "M101 139H111C125 139 128 165 149 165H178",
];

function Trace({ slot, compact = false }: { slot: number; compact?: boolean }) {
  const d = (compact ? phoneTraces : desktopTraces)[slot];
  return (
    <svg
      className={compact ? "routes-compact" : "routes-wide"}
      viewBox={compact ? "0 0 180 171" : "0 0 580 188"}
      preserveAspectRatio="none"
      aria-hidden
      fill="none"
    >
      <g data-port={slot}>
        <path d={d} stroke="currentColor" className="wire" strokeWidth="1.4" />
        <path
          d={d}
          pathLength="100"
          className="request-packet"
          strokeLinecap="round"
          strokeWidth="3.5"
          stroke="currentColor"
        />
        {!compact && (
          <circle
            cx="449"
            cy={174 - slot * 17}
            r="3.1"
            stroke="currentColor"
            strokeWidth="1.8"
            fill="var(--paper)"
          />
        )}
      </g>
    </svg>
  );
}

export function CellNetwork() {
  return (
    <nav
      className="network"
      aria-label="Explore Cellule architecture"
      data-visual="architecture"
    >
      <a
        href="#cells"
        className="cell-hub"
        title="Try routing requests to named cells"
        aria-label="Try routing requests to named cells"
      >
        <Stack />
      </a>
      {families.map(({ title, id, guides }, quadrant) => (
        <div
          key={id}
          className="network-branch"
          data-family={id}
          role="group"
          aria-label={title}
        >
          <span className="network-title">{title}</span>
          {guides.map(([label, guide, Icon, description], index) => (
            <div className="guide-trace" key={guide}>
              <Trace slot={quadrant % 2 ? 2 - index : index} />
              <Trace compact slot={quadrant >= 2 ? 2 - index : index} />
              <a
                href={href(guide)}
                className="named-cell"
                aria-describedby={`hint-${id}-${index}`}
                aria-label={label}
              >
                <svg viewBox="-120 -68 240 166" aria-hidden>
                  <use href="#cell-plate" />
                  <g transform="matrix(2.04 0 0 1.4 -53 -36)">
                    <Icon width="52" height="52" strokeWidth="2.2" />
                  </g>
                  <path
                    d="M50 46l24 -13"
                    stroke="currentColor"
                    strokeWidth="6"
                    strokeLinecap="round"
                  />
                </svg>
                <span>{label}</span>
              </a>
              <span className="guide-hint" id={`hint-${id}-${index}`}>
                {description}
              </span>
            </div>
          ))}
        </div>
      ))}
    </nav>
  );
}
