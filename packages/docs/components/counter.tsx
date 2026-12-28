// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";

import Link from "next/link";
import { useState } from "react";
import {
  ArrowRight,
  RotateCcw,
  Terminal,
  Network,
  HardDrive,
  Cloud,
  LockKeyhole,
  LockKeyholeOpen,
  Database,
  Server,
  Route,
  FileStack,
  CircleCheck,
  CircleAlert,
} from "lucide-react";
import { InteractiveButton as Button } from "./interactive";
import { RouteLine } from "./route-line";
import { CopyButton } from "./copy";

function Disk({ active }: { active: boolean }) {
  return (
    <g stroke="currentColor" strokeWidth="1.6" strokeLinejoin="round">
      {[18, 0, -18].map((y) => (
        <g key={y} transform={"translate(0 " + y + ")"}>
          <path
            d="M-32 0v13a32 12 0 0 0 64 0V0"
            fill={active ? "currentColor" : "var(--soft)"}
          />
          <ellipse rx="32" ry="12" fill="var(--paper)" />
          <path
            d="M13 17l9-2"
            stroke={active ? "var(--paper)" : "currentColor"}
            strokeLinecap="round"
          />
        </g>
      ))}
      <ellipse cy="-18" rx="21" ry="6.5" fill="var(--soft)" stroke="none" />
    </g>
  );
}

const cells = ["alpha", "beta"] as const;

export function CounterDemo() {
  const [target, select] = useState(0);
  const [counts, setCounts] = useState([0, 0]);
  const [method, choose] = useState("POST");
  const [result, receive] = useState("");
  const path = "/counters/" + cells[target];
  const command =
    "curl -sS " +
    (method === "POST" ? "-X POST " : "") +
    "http://127.0.0.1:9876" +
    path;
  function send() {
    const next = counts[target] + Number(method === "POST");
    setCounts(counts.map((n, i) => (target === i ? next : n)));
    receive(JSON.stringify({ count: next }));
  }
  return (
    <section
      id="try-counter"
      data-visual="counter"
      className="counter-demo"
      aria-label="Counter simulation"
    >
      <div className="demo-title">
        <h2>One name, one counter</h2>
        <Button
          onClick={() => {
            setCounts([0, 0]);
            select(0);
            choose("POST");
            receive("");
          }}
        >
          <RotateCcw size={15} /> Reset
        </Button>
      </div>
      <p>
        POST increments the selected cell. Try a GET on the other name to see
        what it stored.
      </p>
      <div className="lab">
        <div className="request-panel">
          <div className="request-line">
            <select
              aria-label="HTTP method"
              value={method}
              onChange={(e) => {
                choose(e.target.value);
                receive("");
              }}
            >
              <option>POST</option>
              <option>GET</option>
            </select>
            <code>{path}</code>
            <Button className="button primary-btn" onClick={send}>
              Send <ArrowRight size={16} />
            </Button>
          </div>
        </div>
        <div className="counter-route">
          <div className="binding">
            <Network size={18} />
            <code>{`COUNTERS · get_by_name("${cells[target]}")`}</code>
          </div>
          <Fork side={target} />
          <div
            className="counter-cells"
            role="group"
            aria-label="Choose counter"
          >
            {cells.map((name, i) => (
              <Button
                key={name}
                aria-pressed={target === i}
                onClick={() => {
                  select(i);
                  receive("");
                }}
              >
                <svg viewBox="-40 -38 80 88" aria-hidden>
                  <Disk active={target === i} />
                </svg>
                <span>
                  {name}
                  <strong>{counts[i]}</strong>
                </span>
              </Button>
            ))}
          </div>
          <div className="storage-op">
            <Database size={16} />
            <code>{'get_json("count")'}</code>
            {method === "POST" ? (
              <>
                <ArrowRight size={15} />
                <code>put_json</code>
              </>
            ) : (
              <span>Read only</span>
            )}
          </div>
        </div>
        <div className="response-line" role="status">
          {result ? (
            <>
              <strong>200 OK</strong> <code>{result}</code>
            </>
          ) : (
            <span>
              Ready to {method === "POST" ? "increment" : "read"}{" "}
              {cells[target]}
            </span>
          )}
          <small>Browser simulation</small>
        </div>
      </div>
      <div className="curl-label">
        <Terminal size={16} /> With a local server{" "}
        <a className="text-link" href="#quickstart">
          Start the server <ArrowRight size={15} />
        </a>
      </div>
      <div className="quick-command">
        <pre>
          <code>{command}</code>
        </pre>
        <CopyButton value={command} />
      </div>
    </section>
  );
}

const stages = {
  ready: [
    "Send a request",
    "Simulate the counter on Fleet. Tap Followers or Bucket to choose which proof to try first.",
  ],
  routed: [
    "One owner runs the handler",
    "The ingress node resolves alpha in COUNTERS. The current owner checks its epoch and runs the handler.",
  ],
  committed: [
    "SQLite committed locally",
    "The output gate holds the reply while followers sync the log and the owner uploads the transaction.",
  ],
  verifying: [
    "The bucket has the write",
    "The output gate holds the reply. The owner record must still name this node at the same epoch.",
  ],
  stale: [
    "The owner changed",
    "The record no longer matches this node and epoch. The gate refuses the reply and resets the activation.",
  ],
  proven: [
    "The output gate opens",
    "Every installed follower synced the write. The bucket upload continues after the gate opens.",
  ],
  replied: [
    "The client received success",
    "The client knows the increment succeeded. The durable write survives loss of the owner.",
  ],
  failed: [
    "No success without proof",
    "The owner discards this activation. Recovery must restore durable state. The write may have survived. Reconcile before retrying.",
  ],
  lost: [
    "The reply was lost",
    "The write survived, but the caller cannot tell. A blind retry could increment twice. Use a command ID and a stored receipt for safe replay.",
  ],
};
type Stage = keyof typeof stages;
const actions: Record<Stage, [string, Stage][]> = {
  ready: [["Send POST", "routed"]],
  routed: [["Commit locally", "committed"]],
  committed: [
    ["Prove write", "proven"],
    ["Fail proof", "failed"],
  ],
  verifying: [
    ["Verify owner", "proven"],
    ["Stale epoch", "stale"],
  ],
  stale: [],
  proven: [
    ["Deliver reply", "replied"],
    ["Lose reply", "lost"],
  ],
  replied: [],
  failed: [],
  lost: [],
};

// The two arms meet the centers of the two columns, at 25% and 75%.
function Fork({ side, join = false }: { side: number; join?: boolean }) {
  return (
    <svg
      aria-hidden
      className={join ? "fork join" : "fork"}
      viewBox="0 0 100 26"
      preserveAspectRatio="none"
    >
      {(side === 0 ? [75, 25] : [25, 75]).map((x) => (
        <path
          key={x}
          data-selected={x === 25 + 50 * side}
          d={"M50 0 V12 H" + x + " V26"}
          vectorEffect="non-scaling-stroke"
        />
      ))}
    </svg>
  );
}

const branches = [
  { label: "Followers", icon: HardDrive, detail: "Sync every disk" },
  { label: "Bucket", icon: Cloud, detail: "Upload + verify" },
] as const;

function Trace({
  stage,
  branch,
  pick,
}: {
  stage: Stage;
  branch: number;
  pick: (i: number) => void;
}) {
  const proven = ["proven", "replied", "lost"].includes(stage);
  const committed = stage !== "ready" && stage !== "routed";
  const failed = stage === "failed" || stage === "stale";
  function proofLabel(i: number) {
    if (stage === "stale" && i === 1) return "Stale epoch";
    if (failed) return "No proof";
    if (stage === "verifying" && i === 1) return "Check epoch";
    if (!proven) return branches[i].detail;
    if (branch !== i) return "Still pending";
    return i === 0 ? "All disks synced" : "Owner verified";
  }
  const Gate = proven ? LockKeyholeOpen : LockKeyhole;
  const output =
    stage === "replied"
      ? "200 OK"
      : stage === "lost"
        ? "Reply lost"
        : proven
          ? "Ready to send"
          : failed
            ? "No success"
            : "Reply held";
  return (
    <div
      className="write-trace"
      data-proof={failed ? "failed" : proven ? "proven" : "waiting"}
    >
      <RouteLine
        name="Route and commit"
        stops={[
          {
            icon: Route,
            label: "Ingress",
            detail: "Any node",
            state: stage === "ready" ? "active" : "done",
          },
          {
            icon: Server,
            label: "Owner",
            detail: failed
              ? "Discarded"
              : stage === "ready"
                ? "Check epoch"
                : "Cell · alpha",
            state: failed ? "blocked" : committed ? "done" : "active",
          },
          {
            icon: Database,
            label: "SQLite",
            detail: failed ? "Recover" : committed ? "count = 1" : "count = 0",
            state: failed
              ? "blocked"
              : committed
                ? "done"
                : stage === "routed"
                  ? "active"
                  : undefined,
          },
        ]}
      />
      <div className="write-source">
        <FileStack size={16} />
        WAL → LTX
      </div>
      <Fork side={failed ? -1 : branch} />
      <div
        className="proof-options"
        role="group"
        aria-label="Choose which proof completes first"
      >
        {branches.map(({ label, icon: Icon }, i) => (
          <Button
            key={label}
            aria-pressed={branch === i}
            disabled={proven || failed || stage === "verifying"}
            onClick={() => pick(i)}
          >
            <strong>
              <Icon size={17} />
              {label}
            </strong>
            <span>{proofLabel(i)}</span>
          </Button>
        ))}
      </div>
      <Fork side={failed ? -1 : branch} join />
      <div className="gate-output">
        <Gate size={17} />
        Output gate <ArrowRight size={15} />
        <strong>{output}</strong>
      </div>
    </div>
  );
}

// Failed proof stops at verification. A lost reply has already passed it.
const phases = ["Route", "Commit", "Prove", "Reply"];
const phaseIndex: Record<Stage, number> = {
  ready: 0,
  routed: 1,
  committed: 2,
  failed: 2,
  stale: 2,
  verifying: 2,
  proven: 3,
  lost: 3,
  replied: 3,
};

export function WritePath() {
  const [stage, step] = useState<Stage>("ready");
  const [branch, pick] = useState(0);
  const [title, note] = stages[stage];
  const choices: [string, Stage][] =
    stage === "committed" && branch === 1
      ? [
          ["Upload LTX", "verifying"],
          ["Fail proof", "failed"],
        ]
      : actions[stage];
  const done = !choices.length;
  const phase = phaseIndex[stage];
  function state(index: number) {
    if (index < phase || stage === "replied") return "complete";
    if (index > phase) return "pending";
    return done ? "failed" : "current";
  }
  return (
    <section
      className="lab write-path"
      id="trace-write"
      data-visual="write-path"
      aria-label="Fleet write simulation"
    >
      <div className="lab-head">
        <code>POST /counters/alpha</code>
        <Button
          onClick={() => {
            step("ready");
            pick(0);
          }}
        >
          <RotateCcw size={15} /> Reset
        </Button>
      </div>
      <ol className="trace-steps" aria-label="Write stages">
        {phases.map((name, index) => (
          <li
            key={name}
            aria-current={phase === index ? "step" : undefined}
            data-state={state(index)}
          >
            {name}
          </li>
        ))}
      </ol>
      <Trace stage={stage} branch={branch} pick={pick} />
      <div className="write-note" role="status">
        <strong>
          {done &&
            (stage === "replied" ? (
              <CircleCheck size={18} />
            ) : (
              <CircleAlert size={18} />
            ))}
          {title}
        </strong>
        <p>
          {stage === "proven" && branch === 1
            ? "The record matches this node and epoch. The reply can leave before the last follower syncs."
            : note}
        </p>
      </div>
      <div className="write-actions">
        {choices.map(([label, next], i) => (
          <Button
            key={i}
            className={i === 0 ? "button primary-btn" : "button"}
            onClick={() => step(next)}
          >
            {label}
            {!i && <ArrowRight size={16} />}
          </Button>
        ))}
        {done && (
          <Button className="button" onClick={() => step("ready")}>
            Start again
          </Button>
        )}
        {done && (
          <Link
            prefetch={false}
            className="text-link"
            href="/docs/examples/multi-tenant/"
          >
            Try receipt replay <ArrowRight size={15} />
          </Link>
        )}
      </div>
    </section>
  );
}
