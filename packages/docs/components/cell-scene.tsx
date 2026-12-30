// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"use client";
import { InteractiveButton } from "./interactive";
import { Server, ReceiptText, Database } from "lucide-react";
import { RouteLine } from "./route-line";
import { useState } from "react";
import { ArrowLeft, ArrowRight, RotateCcw } from "lucide-react";

function Stack({
  x,
  y,
  size,
  active = false,
  mark,
}: {
  x: number;
  y: number;
  size: number;
  active?: boolean;
  mark?: string;
}) {
  return (
    <g transform={`translate(${x} ${y}) scale(${size})`}>
      <ellipse
        rx="119"
        ry="46"
        cy="110"
        fill="#2854c5"
        opacity=".18"
        filter="url(#shadow)"
      />
      {[84, 42, 0].map((offset, i) => (
        <g
          key={i}
          transform={"translate(0 " + offset + ")"}
          strokeLinejoin="round"
          strokeWidth="1.4"
        >
          <path
            d="M-121 0v24q0 5 6 8L-8 88q8 4 16 0l107-56q6-3 6-8V0Z"
            fill={active ? "url(#edge)" : "url(#milk)"}
            stroke={active ? "#244ac6" : "#91abe6"}
          />
          <path
            d="M-115 -7 -9 -63Q0 -68 9 -63L115 -7Q127 0 115 7L9 63Q0 68 -9 63L-115 7Q-127 0 -115 -7Z"
            fill={active ? "url(#lid)" : "url(#frost)"}
            stroke={active ? "#85adff" : "#93afea"}
          />
          <path
            d="M-117 5 -8 63Q0 67 8 63L117 5"
            fill="none"
            stroke="white"
            opacity=".83"
          />
          <path
            d="M-112 17l93 49m38 0 93-49"
            fill="none"
            stroke={active ? "#b5d9ff" : "#fff"}
            strokeWidth="1"
            opacity=".6"
          />
          {[0, 8, 16].map((k) => (
            <ellipse
              key={k}
              cx={98 - k}
              cy={24 + k * 0.53}
              rx={2}
              ry={2.6}
              fill={active ? "#b8edff" : "#4975d9"}
            />
          ))}
          {i === 2 && (
            <g transform="matrix(1.45 .76 -1.45 .76 0 -37)">
              {mark === undefined ? (
                <use
                  href="/cellule.svg#cellule-mark"
                  width="48"
                  height="48"
                  color={active ? "white" : "#7096ea"}
                />
              ) : (
                <text
                  x="24"
                  y="34"
                  textAnchor="middle"
                  fontSize="37"
                  fontWeight="700"
                  fill={active ? "white" : "#4975d9"}
                >
                  {mark}
                </text>
              )}
            </g>
          )}
        </g>
      ))}
    </g>
  );
}
const states = [
  [
    "Route the credit",
    "Cellule sends a credit of 10 to server A, which owns the account.",
  ],
  [
    "Commit locally",
    "The handler saves the balance and a receipt for this request ID together.",
  ],
  [
    "Replicate the write",
    "B is the only installed follower. It syncs the log to disk, so A can release its reply.",
  ],
  [
    "The reply is lost. A goes offline.",
    "After A’s lease expires, B recovers the required history and claims a new epoch before serving.",
  ],
  [
    "Retry with the same ID",
    "The handler returns the saved receipt. The balance stays at 10.",
  ],
];
const stages = ["Route", "Commit", "Replicate", "Failover", "Retry"];
export function CellScene() {
  const [step, setStep] = useState(0);
  const moved = step >= 3;
  return (
    <figure className="cell-scene" data-visual="write">
      <RouteLine
        name="Account state"
        stops={[
          {
            icon: Server,
            label: "Owner",
            detail: moved ? "B · new epoch" : "A · original",
            state: "active",
          },
          {
            icon: Database,
            label: "Balance",
            detail: step ? "10" : "0",
            state: step ? "done" : "active",
          },
          {
            icon: ReceiptText,
            label: "Receipt",
            detail:
              step === 4
                ? "Replayed"
                : moved
                  ? "Recovered"
                  : step
                    ? "Saved"
                    : "Missing",
            state: step ? "done" : undefined,
          },
        ]}
      />
      <svg
        viewBox="0 0 620 355"
        role="img"
        aria-labelledby="write-title write-desc"
      >
        <title id="write-title">
          A credit survives a server failure in a simulated fleet
        </title>
        <desc id="write-desc">
          {states[step][1]} Server {moved ? "B" : "A"} owns the account.
        </desc>
        <defs>
          <filter id="shadow" x="-60%" width="220%" y="-100%" height="300%">
            <feGaussianBlur stdDeviation="18" />
          </filter>
          <linearGradient id="edge">
            <stop stopColor="#568afa" />
            <stop offset=".48" stopColor="#2855e7" />
            <stop offset=".52" stopColor="#1638b1" />
            <stop offset="1" stopColor="#3564ed" />
          </linearGradient>
          <linearGradient id="lid" x2="1" y2="1">
            <stop stopColor="#91c4ff" />
            <stop offset=".48" stopColor="#518aff" />
            <stop offset="1" stopColor="#1443e8" />
          </linearGradient>
          <linearGradient id="milk">
            <stop stopColor="#eff5ff" />
            <stop offset=".5" stopColor="#c4d7ff" />
            <stop offset=".51" stopColor="#9bb8fd" />
            <stop offset="1" stopColor="#c3d5ff" />
          </linearGradient>
          <linearGradient id="frost" x2="1" y2="1">
            <stop stopColor="#fff" />
            <stop offset="1" stopColor="#d9e6ff" />
          </linearGradient>
          <pattern
            id="iso"
            width="84"
            height="44"
            patternUnits="userSpaceOnUse"
          >
            <path
              d="M0 22 42 0 84 22 42 44Z"
              stroke="currentColor"
              fill="none"
              opacity=".16"
            />
            <circle cx="42" r="1.5" fill="currentColor" opacity=".45" />
          </pattern>
          <radialGradient id="fade">
            <stop offset=".4" stopColor="white" />
            <stop offset="1" stopColor="white" stopOpacity="0" />
          </radialGradient>
          <mask id="edge-fade">
            <ellipse cx="310" cy="166" rx="347" ry="210" fill="url(#fade)" />
          </mask>
        </defs>
        <rect
          width="620"
          height="355"
          fill="url(#iso)"
          mask="url(#edge-fade)"
        />
        <g
          fill="none"
          stroke="currentColor"
          strokeWidth="1.6"
          strokeDasharray="5 5"
        >
          <path d="M294 167 120 74 46 113M304 176 563 40M306 174 513 283 580 248M305 164 108 268 25 225" />
        </g>
        <path
          d={moved || step === 2 ? "M310 173 510 68" : "M310 173 121 60"}
          fill="none"
          stroke="var(--blue)"
          strokeWidth="3"
          className="signal"
        />
        <g opacity={moved ? 0.45 : 1}>
          <Stack x={121} y={60} size={0.48} mark="A" active={!moved} />
        </g>
        <Stack x={510} y={68} size={0.54} mark="B" active={moved} />
        <path
          className="signal"
          d={
            step === 0 || step === 4
              ? "M36 229 108 268 287 175"
              : "M325 183 514 283 587 244"
          }
          fill="none"
          stroke={step === 3 ? "var(--warning)" : "var(--blue)"}
          strokeWidth="2.5"
        />
        <Stack
          x={310}
          y={121}
          size={1.05}
          active
          mark={step ? "10" : undefined}
        />
        <g className="schematic-label">
          <path d="M305 39V22h34" fill="none" stroke="currentColor" />
          <text x="346" y="27">
            acme:main · {step ? 10 : 0}
          </text>
          <text x="121" y="158" textAnchor="middle">
            A · {moved ? "offline" : "owner"}
          </text>
          <text x="510" y="178" textAnchor="middle">
            B · {moved ? "owner" : step === 2 ? "saved" : "peer"}
          </text>
          <text x="35" y="213">
            {step === 4 ? "Retry" : "+10"}
          </text>
          <text x="584" y="228" textAnchor="end">
            {["Reply", "Pending", "Sent", "Lost", "200 OK"][step]}
          </text>
        </g>
        <circle cx="36" cy="229" r="5" fill="var(--blue)" />
        <circle
          cx="587"
          cy="244"
          r="6"
          fill={
            step === 3
              ? "var(--warning)"
              : step === 4
                ? "var(--green)"
                : "var(--paper)"
          }
          stroke="currentColor"
          strokeWidth="2"
        />
      </svg>
      <figcaption>
        <div aria-live="polite">
          <small>
            Fleet simulation · {step + 1} / {states.length}
          </small>
          <strong>{states[step][0]}</strong>
          <span>{states[step][1]}</span>
        </div>
        <div className="row">
          <InteractiveButton
            className="icon"
            aria-label="Previous write step"
            disabled={!step}
            onClick={() => setStep(step - 1)}
          >
            <ArrowLeft size={16} />
          </InteractiveButton>
          <InteractiveButton
            className="icon"
            aria-label={step < 4 ? "Next write step" : "Restart write"}
            onClick={() => setStep((step + 1) % 5)}
          >
            {step < 4 ? <ArrowRight size={16} /> : <RotateCcw size={16} />}
          </InteractiveButton>
        </div>
      </figcaption>
      <div className="write-stages" role="group" aria-label="Write stages">
        {stages.map((title, i) => (
          <InteractiveButton
            key={title}
            onClick={() => setStep(i)}
            aria-pressed={step === i}
            data-done={i < step}
          >
            {title}
          </InteractiveButton>
        ))}
      </div>
    </figure>
  );
}
