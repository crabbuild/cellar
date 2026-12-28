// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import { Route, Database, Layers, History, ArrowUpRight } from "lucide-react";
import { href } from "@/lib/model";

const concepts = [
  {
    id: "routing",
    label: "Routing",
    guide: "architecture/routing-flow",
    Icon: Route,
  },
  {
    id: "state",
    label: "SQLite",
    guide: "primitives/cell-storage",
    Icon: Database,
  },
  { id: "durability", label: "Durability", guide: "durability", Icon: Layers },
  {
    id: "recovery",
    label: "Recovery",
    guide: "operate/recovery",
    Icon: History,
  },
];

// Each plate uses the same projected surface. The white plates form both
// the individual cells and the lower layers of the Cellar stack.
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
    <svg viewBox="-140 -68 280 260" aria-hidden="true">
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
        <use href="/cellar.svg#cellar-mark" width="48" height="48" />
      </g>
      <g strokeLinecap="round" strokeWidth="3.5" stroke="#9adfff">
        <path d="M-76 39l14 7.6" />
        <path d="M45 49l35 -19" />
      </g>
    </svg>
  );
}

// The compact drawing reroutes the traces around the labels instead of
// shrinking a wide diagram until the endpoints are illegible.
function Routes({ compact = false }: { compact?: boolean }) {
  const paths = compact
    ? ["M180 129 79 70Q70 65 60 65H45", "M180 129 79 194Q70 199 60 199H45"]
    : [
        "M540 172 411 103 Q397 95 381 95H131",
        "M540 172 442 225 Q428 233 413 233H294",
      ];
  const width = compact ? 360 : 1080;
  return (
    <svg
      className={compact ? "routes-compact" : "routes-wide"}
      viewBox={compact ? "0 0 360 266" : "0 0 1080 332"}
      aria-hidden="true"
    >
      {[false, true].map((mirror) => (
        <g
          key={String(mirror)}
          transform={mirror ? `translate(${width} 0) scale(-1 1)` : undefined}
          fill="none"
          strokeLinejoin="round"
        >
          {!compact && (
            <g stroke="currentColor" strokeWidth="1.15" opacity=".26">
              <path d="M540 172 375 82Q360 74 345 74H245Q229 74 214 66L154 34H-5M540 172 422 108Q409 101 394 101H128L-5 174M540 172 418 238Q405 245 390 245H207Q191 245 177 253L41 327M540 172 268 320H157" />
              <path
                d="M540 172H325Q309 172 294 164L220 124Q207 117 192 117H130L-12 40M540 172 514 186 419 186 358 153 270 153"
                strokeDasharray="4 5"
              />
              <circle cx="270" cy="153" r="3" />
              <circle cx="157" cy="320" r="3" />
            </g>
          )}
          {paths.map((path, i) => (
            <g key={i}>
              <path
                d={path}
                stroke="var(--wire)"
                strokeWidth={compact ? 1.3 : 1.8}
              />
              <path
                d={path}
                pathLength="100"
                className="request-packet"
                strokeLinecap="round"
                strokeWidth={compact ? 3 : 4}
                stroke="currentColor"
              />
            </g>
          ))}
        </g>
      ))}
    </svg>
  );
}

export function CellNetwork() {
  return (
    <nav
      className="network"
      aria-label="Explore Cellar architecture"
      data-visual="architecture"
    >
      <Routes />
      <Routes compact />
      <a
        href="#cells"
        className="cell-hub"
        title="Try routing requests to named cells"
        aria-label="Try routing requests to named cells"
      >
        <Stack />
      </a>
      {concepts.map(({ id, label, guide, Icon }) => (
        <a
          key={id}
          href={href(guide)}
          className="named-cell"
          data-cell={id}
          aria-label={label}
        >
          <svg viewBox="-120 -68 240 166" aria-hidden="true">
            <use href="#cell-plate" />
            <g transform="matrix(2.04 0 0 1.37 -53 -36)">
              <Icon width="52" height="52" strokeWidth="2.1" />
            </g>
            <path
              d="M50 46l24 -13"
              stroke="currentColor"
              strokeWidth="5"
              strokeLinecap="round"
            />
          </svg>
          <span>
            {label}
            <ArrowUpRight size={13} />
          </span>
        </a>
      ))}
    </nav>
  );
}
