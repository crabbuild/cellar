// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import { Crown } from "lucide-react";

export const colors = [
  ["#2753dc", "#83bdff", "#143bba"],
  ["#6541cb", "#c0a3ff", "#472a9f"],
  ["#087767", "#62dfcd", "#065649"],
];

export function Replica({
  group,
  leader,
  online,
  x,
  y,
}: {
  group: number;
  leader: boolean;
  online: boolean;
  x: number;
  y: number;
}) {
  const color = online ? colors[group][0] : "var(--muted)";
  return (
    <g transform={"translate(" + x + " " + y + ")"}>
      <ellipse
        cy="20"
        rx="35"
        ry="14"
        fill={color}
        opacity=".14"
        filter="url(#tile-soft)"
      />
      {[10, 0].map((z) => (
        <g key={z} transform={"translate(0 " + z + ")"} strokeLinejoin="round">
          <path
            d="M-35 -2V6Q-35 9 -30 11L-5 23Q0 25 5 23L30 11Q35 9 35 6V-2Z"
            fill={
              !online
                ? "var(--line)"
                : leader
                  ? colors[group][2]
                  : colors[group][1]
            }
            stroke={color}
          />
          <path
            d="M-32 -6L-5 -19Q0 -21 5 -19L32 -6Q39 -2 32 2L5 15Q0 17 -5 15L-32 2Q-39 -2 -32 -6Z"
            fill={
              !online
                ? "var(--shade)"
                : leader
                  ? "url(#tile-" + group + ")"
                  : "var(--paper)"
            }
            stroke={color}
            strokeWidth="1.5"
          />
          <path d="M4 24v-8" stroke={color} />
          <path
            d="M22 11l7-3"
            stroke="white"
            strokeWidth="1.6"
            strokeLinecap="round"
          />
        </g>
      ))}
      {!online ? (
        <path
          d="M-6 -10l12 12M6 -10l-12 12"
          stroke={color}
          strokeWidth="3"
          strokeLinecap="round"
        />
      ) : leader ? (
        <Crown x="-11" y="-15" size="22" stroke="white" strokeWidth="2.5" />
      ) : (
        <path
          style={{ "--check-light": colors[group][1] } as React.CSSProperties}
          className="replica-check"
          d="M-9 -4l6 5 12-11"
          fill="none"
          stroke={color}
          strokeWidth="3.5"
          strokeLinecap="round"
          strokeLinejoin="round"
        />
      )}
    </g>
  );
}

export function TileGradients() {
  return (
    <defs>
      <filter id="tile-soft" x="-60%" y="-100%" width="220%" height="300%">
        <feGaussianBlur stdDeviation="5" />
      </filter>
      {colors.map(([base, light, dark], i) => (
        <linearGradient key={base} id={"tile-" + i} x2="0.6" y2="1">
          <stop stopColor={light} />
          <stop offset=".65" stopColor={base} />
          <stop offset="1" stopColor={dark} />
        </linearGradient>
      ))}
    </defs>
  );
}
