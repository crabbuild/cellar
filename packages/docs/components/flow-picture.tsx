// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import {
  ArrowRightLeft,
  Box,
  Braces,
  Check,
  CircleAlert,
  ClipboardCheck,
  Cloud,
  Database,
  File,
  HardDrive,
  Inbox,
  KeyRound,
  Layers,
  LockKeyhole,
  Network,
  Package,
  Radio,
  ReceiptText,
  Server,
  Terminal,
  User,
  type LucideIcon,
} from "lucide-react";
import type { Scene } from "@/lib/model";
import { InteractiveButton as Button } from "./interactive";

// Each lifecycle has six ordered steps from tools/docs/build.py. The picture
// and controls share one grid, including when the second row runs backwards.
const pictures: Record<string, LucideIcon[]> = {
  "Request routing": [KeyRound, Network, Server, LockKeyhole, Braces, User],
  "Write durability": [
    ClipboardCheck,
    Database,
    File,
    HardDrive,
    LockKeyhole,
    User,
  ],
  "Event delivery": [Box, Radio, Layers, Inbox, Database, ReceiptText],
  "Native deployment": [
    Terminal,
    ClipboardCheck,
    Package,
    HardDrive,
    Server,
    User,
  ],
  "Recovery and startup": [
    LockKeyhole,
    Server,
    HardDrive,
    Cloud,
    Database,
    ClipboardCheck,
  ],
  "Graceful shutdown": [
    Network,
    ArrowRightLeft,
    Box,
    HardDrive,
    Terminal,
    ClipboardCheck,
  ],
};

function wires(columns: number, index: number, error: boolean) {
  const step = (i: number) => {
    const row = Math.floor(i / columns),
      col = i % columns;
    return [
      ((row % 2 === 0 ? col + 0.5 : columns - col - 0.5) * 100) / columns,
      ((row + 0.5) * 100) / (6 / columns),
    ];
  };
  return Array.from({ length: 5 }, (_, i) => {
    const [x, y] = step(i),
      [u, v] = step(i + 1);
    return (
      <g
        key={i}
        className={
          i < index
            ? error && i === index - 1
              ? "blocked"
              : "traced"
            : "pending"
        }
      >
        <line x1={x + "%"} y1={y + "%"} x2={u + "%"} y2={v + "%"} />
        {/* Use percentages for the centers, but draw each arrow in CSS
            pixels. The arrowhead stays round at every card aspect ratio. */}
        <svg
          x={(x + u) / 2 + "%"}
          y={(y + v) / 2 + "%"}
          width="1"
          height="1"
          overflow="visible"
        >
          <path
            transform={`rotate(${u === x ? 90 : u < x ? 180 : 0})`}
            d="M-2 -4 L2 0 L-2 4"
          />
        </svg>
      </g>
    );
  });
}
export function FlowPicture({
  scene,
  index,
  error,
  select,
}: {
  scene: Scene;
  index: number;
  error: boolean;
  select: (i: number) => void;
}) {
  return (
    <div className="flow-layout">
      <div className="flow-choices" data-error={error}>
        <svg className="flow-picture" fill="none" aria-hidden="true">
          <g className="landscape">{wires(3, index, error)}</g>
          <g className="portrait">{wires(2, index, error)}</g>
        </svg>
        {scene.steps.map((step, i) => {
          const failed = error && index === i;
          const Icon = failed ? CircleAlert : pictures[scene.name][i];
          return (
            <Button
              key={step.label}
              id={"step-" + i}
              aria-pressed={index === i}
              onClick={() => select(i)}
              onKeyDown={(event) => {
                if (event.metaKey || event.ctrlKey || event.altKey) return;
                const keys: Record<string, number> = {
                  ArrowRight: i + 1,
                  ArrowLeft: i - 1,
                  Home: 0,
                  End: scene.steps.length - 1,
                };
                const next = keys[event.key];
                if (next === undefined) return;
                event.preventDefault();
                if (scene.steps[next]) {
                  select(next);
                  event.currentTarget.parentElement
                    ?.querySelector<HTMLButtonElement>("#step-" + next)
                    ?.focus();
                }
              }}
              data-complete={i < index}
            >
              <span className="stage-head">
                <Icon size={20} />
                <span className="stage-index">
                  {i < index ? (
                    <Check size={15} />
                  ) : (
                    String(i + 1).padStart(2, "0")
                  )}
                </span>
              </span>
              <small>{step.actor}</small>
              <span>{failed ? scene.failure!.label : step.label}</span>
            </Button>
          );
        })}
      </div>
    </div>
  );
}
