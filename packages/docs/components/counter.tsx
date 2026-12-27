// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";

import Link from "next/link";
import { useState } from "react";
import {
  ArrowRight,
  RotateCcw,
  Terminal,
  CircleCheck,
  CircleAlert,
} from "lucide-react";
import { InteractiveButton as Button } from "./interactive";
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
        Send a POST to alpha. Switch to beta and read it with GET. Each cell
        keeps its own count.
      </p>
      <div className="lab">
        <div className="counter-cells" role="group" aria-label="Choose counter">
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
    "A client wants to increment alpha. Any node can accept the request and route it to the current owner.",
  ],
  routed: [
    "One owner runs the handler",
    "The owner checks its authority and invokes the cell. Other nodes cannot write this cell concurrently.",
  ],
  committed: [
    "SQLite committed locally",
    "The value is now 1 on the owner. The output gate holds the response until the fleet proves the write durable.",
  ],
  proven: [
    "The output gate opens",
    "The fleet proved the write durable. The owner can now release the response, but the client hasn’t received it yet.",
  ],
  replied: [
    "The client received success",
    "The client knows the increment succeeded. The durable write survives loss of the owner.",
  ],
  failed: [
    "No success without proof",
    "The owner discards this activation and restores durable state. The write may have survived. Reconcile before retrying.",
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
  proven: [
    ["Deliver reply", "replied"],
    ["Lose reply", "lost"],
  ],
  replied: [],
  failed: [],
  lost: [],
};

function Trace({ stage }: { stage: Stage }) {
  const proven = ["proven", "replied", "lost"].includes(stage);
  const committed = stage !== "ready" && stage !== "routed";
  const replied = stage === "replied";
  const active = "var(--blue)",
    waiting = "var(--trace-line)",
    error = "var(--warning)";
  const success = "var(--green)";
  const proof = proven
    ? success
    : stage === "failed"
      ? error
      : committed
        ? active
        : waiting;
  const reply = replied
    ? success
    : stage === "lost"
      ? error
      : proven
        ? active
        : waiting;
  return (
    <svg className="write-trace" viewBox="0 0 500 205" aria-hidden>
      <g
        fill="none"
        strokeWidth="2"
        strokeLinecap="round"
        strokeLinejoin="round"
      >
        <path d="M108 104h95l-6 -5m6 5l-6 5" stroke={active} />
        <path
          d="M293 104h94l-6 -5m6 5l-6 5"
          stroke={proof}
          strokeDasharray={proven ? undefined : "5 4"}
        />
        <path
          d="M240 56V39q0-12-12-12H89Q77 27 77 39v16l-5-6m5 6l5-6"
          stroke={reply}
          strokeDasharray={replied ? undefined : "5 5"}
        />
      </g>
      <path
        d="M423 55V39q0-12-12-12H272Q260 27 260 39v16l-5-6m5 6l5-6"
        fill="none"
        strokeWidth="2"
        stroke={proof}
        strokeDasharray={proven ? undefined : "5 5"}
      />
      <g className="trace-labels">
        <text x="155" y="93">
          POST
        </text>
        <text x="340" y="93">
          LTX
        </text>
      </g>
      <text x="342" y="18" className="return-label">
        {proven ? "Proven" : stage === "failed" ? "Failed" : "Proof"}
      </text>
      <text x="160" y="18" className="return-label">
        {replied
          ? "200 OK"
          : stage === "lost"
            ? "Reply lost"
            : proven
              ? "Released"
              : "Gate closed"}
      </text>
      <g
        transform="translate(77 101)"
        stroke="currentColor"
        strokeWidth="2"
        strokeLinejoin="round"
      >
        <rect
          x="-32"
          y="-23"
          width="64"
          height="49"
          rx="7"
          fill="var(--soft)"
        />
        <rect
          x="-32"
          y="-28"
          width="64"
          height="49"
          rx="7"
          fill="var(--paper)"
        />
        <path
          d="M-19 -12l9 8-9 8M-4 5h16"
          fill="none"
          strokeWidth="3"
          strokeLinecap="round"
        />
      </g>
      <g
        transform="translate(250 96)"
        color={stage === "failed" ? error : active}
      >
        <Disk active={committed} />
      </g>
      <g
        transform="translate(423 99)"
        stroke="currentColor"
        strokeWidth="1.6"
        strokeLinejoin="round"
        color={stage === "failed" ? error : proven ? success : active}
      >
        {[18, 0, -18].map((y) => (
          <g key={y} transform={"translate(0 " + y + ")"}>
            <path
              d="M-32 0v10L0 26l32-16V0Z"
              fill={proven ? success : "var(--soft)"}
            />
            <path d="M-32 0L0-16 32 0 0 16Z" fill="var(--paper)" />
          </g>
        ))}
        {proven && <path d="M-8-18l6 5 11-10" strokeWidth="3" fill="none" />}
      </g>
      <text x="77" y="166">
        Client
      </text>
      <text x="250" y="166">
        Owner
      </text>
      <text x="423" y="166">
        Fleet
      </text>
      <g className="write-state">
        <text x="77" y="188">
          {replied
            ? "count = 1"
            : stage === "lost" || stage === "failed"
              ? "Unknown"
              : stage === "ready"
                ? "Ready"
                : "Waiting"}
        </text>
        <text x="250" y="188">
          {stage === "failed"
            ? "Restore"
            : committed
              ? "count = 1"
              : "count = 0"}
        </text>
        <text x="423" y="188">
          {proven
            ? "Proven"
            : stage === "failed"
              ? "Failed"
              : committed
                ? "Pending"
                : "Idle"}
        </text>
      </g>
    </svg>
  );
}

// Failed proof stops at verification. A lost reply has already passed it.
const phases = ["Route", "Commit", "Prove", "Reply"];
const phaseIndex: Record<Stage, number> = {
  ready: 0,
  routed: 1,
  committed: 2,
  failed: 2,
  proven: 3,
  lost: 3,
  replied: 3,
};

export function WritePath() {
  const [stage, step] = useState<Stage>("ready");
  const [title, note] = stages[stage];
  const done = !actions[stage].length;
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
        <Button onClick={() => step("ready")}>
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
      <Trace stage={stage} />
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
        <p>{note}</p>
      </div>
      <div className="write-actions">
        {actions[stage].map(([label, next], i) => (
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
