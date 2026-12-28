// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";

import { RouteLine } from "./route-line";
import {
  Database,
  ReceiptText,
  CircleCheck,
  Box,
  Send,
  Radio,
  ListOrdered,
  Inbox as InTray,
  Clock3,
  ArrowDown,
  Repeat2,
  KeyRound,
  Server,
  LockKeyhole,
  Cloud,
  Archive,
  Activity,
  Timer,
  Package,
  Layers,
  User,
  Crown,
  Map,
  Cable,
} from "lucide-react";
import { useState, type ReactNode } from "react";
import { InteractiveButton as Button, useInteractive } from "./interactive";

function Lab({
  title,
  id,
  children,
  result,
}: {
  title: string;
  id: string;
  children: ReactNode;
  result: ReactNode;
}) {
  return (
    <section className="lab concept" data-visual={id} aria-label={title}>
      <div className="lab-head">{title}</div>
      <div className="lab-body">{children}</div>
      <div role="status" className="lab-result">
        {result}
      </div>
    </section>
  );
}

function Range({
  label,
  value,
  min = 0,
  max,
  change,
  step = 1,
  unit = "",
}: {
  label: string;
  value: number;
  min?: number;
  max: number;
  change: (v: number) => void;
  step?: number;
  unit?: string;
}) {
  const ready = useInteractive();
  return (
    <label className="lab-range">
      {label}
      <b>
        {value}
        {unit}
      </b>
      <input
        aria-label={label}
        disabled={!ready}
        type="range"
        min={min}
        max={max}
        step={step}
        value={value}
        onChange={(e) => change(e.target.valueAsNumber)}
      />
    </label>
  );
}

const sequence = (n: number) => Array.from({ length: n }, (_, i) => i);
const blue = "var(--blue)",
  green = "var(--green)",
  muted = "var(--muted)",
  soft = "var(--soft)",
  warning = "var(--warning)";

export function CellPlacement() {
  const [selected, pick] = useState(4);
  const [count, set] = useState(3);
  const group = selected % count;
  return (
    <Lab
      id="placement"
      title="Where does a cart run?"
      result={
        <>
          <strong>
            Cart {selected + 1} → G{group + 1} → leader {"ABC"[group]}.
          </strong>{" "}
          {12 / count} carts share this log. Each keeps its own state. Compare
          two fixed layouts for the same 12 names. Only leaders are shown.
        </>
      }
    >
      <div className="lab-actions">
        <span>Example layout</span>
        {[1, 3].map((n) => (
          <Button key={n} aria-pressed={count === n} onClick={() => set(n)}>
            {n} {n === 1 ? "group" : "groups"}
          </Button>
        ))}
      </div>
      <div className="cart-grid" role="group" aria-label="Choose a cart">
        {sequence(12).map((i) => (
          <Button
            key={i}
            onClick={() => pick(i)}
            className={i % count === group ? "peer" : ""}
            aria-label={"Cart " + (i + 1)}
            aria-pressed={selected === i}
          >
            {i + 1}
          </Button>
        ))}
      </div>
      <RouteLine
        name="Example range lookup"
        stops={[
          {
            icon: Box,
            label: "Cart " + (selected + 1),
            detail: "Named cell",
            state: "active",
          },
          {
            icon: Map,
            label: "Directory",
            detail: "Group " + (group + 1),
            state: "active",
          },
          {
            icon: Crown,
            label: "Leader " + "ABC"[group],
            detail: 12 / count + " cells",
            state: "done",
          },
        ]}
      />
      <svg viewBox="0 0 480 134" aria-hidden="true">
        <path
          d={"M400 0v25H" + (80 + 160 * group) + "v37"}
          stroke={blue}
          fill="none"
          strokeWidth="2"
        />
        {sequence(3).map((i) => (
          <g key={i} transform={"translate(" + (80 + 160 * i) + " 66)"}>
            <rect
              x="-73"
              width="146"
              height="68"
              rx="10"
              stroke={i === group ? blue : "var(--dot)"}
              fill={i === group ? soft : "var(--paper)"}
            />
            <text textAnchor="middle" y="26" fontWeight="600">
              {i < count ? "Group " + (i + 1) : "Idle"}
            </text>
            <text textAnchor="middle" y="51" fill={muted}>
              Node {"ABC"[i]}
            </text>
          </g>
        ))}
      </svg>
    </Lab>
  );
}

export function Skew() {
  const [hosts, setHosts] = useState(4),
    [hot, setHot] = useState(40);
  const rest = (100 - hot) / hosts;
  return (
    <Lab
      id="skew"
      title="Can more nodes fix a hot cell?"
      result={
        <>
          <strong>Node A handles {(hot + rest).toFixed(1)}% of writes.</strong>{" "}
          The hot cell stays on A. Only the other cells spread evenly here. This
          model assumes equal write costs and ignores replication overhead.
        </>
      }
    >
      <RouteLine
        name="Distribution of write traffic"
        stops={[
          {
            icon: Box,
            label: "Hot cell",
            detail: hot + "% of writes",
            state: "active",
          },
          {
            icon: Server,
            label: "Owner A",
            detail: (hot + rest).toFixed(1) + "% total",
            state: "active",
          },
          {
            icon: Layers,
            label: "Other nodes",
            detail: rest.toFixed(1) + "% each",
          },
        ]}
      />
      <div className="paired">
        <Range label="Nodes" min={2} max={6} value={hosts} change={setHosts} />
        <Range
          label="Hot cell traffic"
          max={100}
          step={5}
          unit="%"
          value={hot}
          change={setHot}
        />
      </div>
      <svg
        viewBox={"0 0 480 " + (hosts * 39 + 10)}
        role="img"
        aria-label={
          "Node A handles " +
          (hot + rest).toFixed(1) +
          " percent. Each other node handles " +
          rest.toFixed(1) +
          " percent."
        }
      >
        {sequence(hosts).map((i) => (
          <g key={i} transform={"translate(32 " + (9 + 39 * i) + ")"}>
            <text x="-30" y="20">
              {"ABCDEF"[i]}
            </text>
            <rect width="356" height="25" rx="4" fill={soft} />
            <rect width={3.56 * rest} height="25" fill={blue} />
            {!i && (
              <rect
                x={3.56 * rest}
                width={3.56 * hot}
                height="25"
                fill={warning}
              />
            )}
            <text x="444" y="20" textAnchor="end">
              {(rest + (i ? 0 : hot)).toFixed(1)}%
            </text>
          </g>
        ))}
      </svg>
      <div className="lab-actions">
        <span style={{ color: warning }}>■ Hot cell</span>
        <span style={{ color: blue }}>■ Other cells</span>
      </div>
    </Lab>
  );
}

const spans = [
  ["Generation A", 0, 5],
  ["Generation B", 3, 6],
  ["Event on A", 1, 4],
  ["Response", 1, 2],
  ["Tracked work", 1, 4],
] as const;
const moments = [
  "A serves new requests.",
  "An invocation on A attaches tracked work to its event.",
  "The client has a response. The event still owns tracked work.",
  "B accepts new work while the old event drains on A.",
  "The old event finishes. Its handles cannot be reused for another event.",
  "A retires after draining. B keeps serving.",
];
export function Lifetimes() {
  const [tick, move] = useState(3);
  return (
    <Lab
      id="lifetimes"
      title="What outlives the response?"
      result={moments[tick]}
    >
      <svg
        viewBox="0 0 480 200"
        aria-label={
          "Active at step " +
          tick +
          " — " +
          spans
            .filter(([, s, e]) => s <= tick && tick < e)
            .map(([label]) => label)
            .join(", ")
        }
        role="img"
      >
        {spans.map(([label, start, end], i) => (
          <g key={label} transform={"translate(0 " + (i * 39 + 9) + ")"}>
            <text x="0" y="20">
              {label}
            </text>
            <rect
              x={151 + 54 * start}
              width={(end - start) * 54}
              height="26"
              rx="6"
              fill={i === 1 || i === 4 ? green : blue}
              opacity={tick >= start && tick < end ? 1 : 0.21}
            />
          </g>
        ))}
        <path
          stroke={warning}
          strokeWidth="3"
          d={"M" + (178 + 54 * tick) + " 0v200"}
        />
      </svg>
      <RouteLine
        name="Request lifetime"
        stops={[
          {
            icon: Layers,
            label: "Generation",
            detail: tick >= 3 ? "B serves" : "A serves",
            state: "active",
          },
          {
            icon: Send,
            label: "Response",
            detail: tick === 0 ? "Idle" : tick === 1 ? "In flight" : "Sent",
            state: tick > 1 ? "done" : "active",
          },
          {
            icon: Clock3,
            label: "wait_until",
            detail: tick === 0 ? "Idle" : tick < 4 ? "Running" : "Finished",
            state: tick >= 4 ? "done" : tick ? "active" : undefined,
          },
        ]}
      />
      <Range label="Deployment timeline" max={5} value={tick} change={move} />
    </Lab>
  );
}

export function Receipts() {
  const [amount, set] = useState(10),
    [saved, save] = useState<number | null>(null);
  const [outcome, record] = useState<"new" | "saved" | "replay" | "conflict">(
    "new",
  );
  const [result, show] = useState(
    "Send a credit. Retry it, then change the amount under the same request ID.",
  );
  return (
    <Lab id="receipts" title="Can the same credit run twice?" result={result}>
      <RouteLine
        name="Check the request before writing"
        stops={[
          {
            icon: User,
            label: "Credit r7",
            detail: "Delta +" + amount,
            state: "active",
          },
          {
            icon: KeyRound,
            label: "Receipt",
            detail:
              outcome === "new"
                ? "Look up r7"
                : outcome === "saved"
                  ? "Inserted"
                  : outcome === "replay"
                    ? "Same input"
                    : "Mismatch",
            state:
              outcome === "conflict"
                ? "blocked"
                : outcome === "new"
                  ? "active"
                  : "done",
          },
          {
            icon: ReceiptText,
            label: "Result",
            detail: {
              new: "Waiting",
              saved: "Committed",
              replay: "Replayed",
              conflict: "Conflict",
            }[outcome],
            state:
              outcome === "new"
                ? undefined
                : outcome === "conflict"
                  ? "blocked"
                  : "done",
          },
        ]}
      />
      <div className="lab-caption">
        <Database size={16} />
        One SQLite transaction
      </div>
      <div className="ledger">
        <div>
          Balance<strong>+{saved ?? 0}</strong>
        </div>
        <div>
          Receipt<strong>{saved === null ? "Empty" : "r7 → +" + saved}</strong>
        </div>
      </div>
      <Range
        label="Credit amount"
        min={5}
        max={50}
        step={5}
        value={amount}
        change={(value) => {
          set(value);
          record("new");
          show(
            "Send r7 to compare the requested delta with any stored receipt.",
          );
        }}
      />
      <div className="lab-actions">
        <Button
          onClick={() => {
            if (saved === null) {
              save(amount);
              record("saved");
              show(
                "One transaction saved the balance and receipt for r7. Imagine the response was lost.",
              );
            } else {
              record(amount === saved ? "replay" : "conflict");
              show(
                amount === saved
                  ? "Replayed the receipt for r7. The balance is unchanged."
                  : "Conflict. The input differs from the receipt for r7. Use a fresh ID for a new credit.",
              );
            }
          }}
        >
          Send r7
        </Button>
        <Button
          onClick={() => {
            save(null);
            record("new");
            set(10);
            show("The account is empty. Send a credit.");
          }}
        >
          Reset account
        </Button>
      </div>
    </Lab>
  );
}

export function Inbox() {
  const [phase, set] = useState(0);

  const state = [
    "Order and outbox committed together. The dispatcher appended the event and a consumer leased the batch.",
    "The consumer committed its effect and inbox receipt, then synced. The batch still needs acknowledgement.",
    "The ACK never arrived. The lease expired and the new batch found the inbox receipt. The projection stays at one order.",
    "The consumer acknowledged the current batch. This delivery is settled.",
  ];
  const delivered = phase > 0,
    settled = phase === 3;
  return (
    <Lab id="inbox" title="Lose an acknowledgement" result={state[phase]}>
      <div className="delivery-map">
        <div className="atomic-pair">
          <strong>
            <Database />
            Source transaction
          </strong>
          <span>Order #8</span>
          <span>Outbox event</span>
        </div>
        <ArrowDown aria-hidden />
        <RouteLine
          name="Event delivery"
          stops={[
            { icon: Send, label: "Dispatch", detail: "Append", state: "done" },
            { icon: Radio, label: "Stream", detail: "Order #8", state: "done" },
            {
              icon: Repeat2,
              label: "Batch",
              detail: settled
                ? "Settled"
                : phase === 2
                  ? "New lease"
                  : "Leased",
              state: settled ? "done" : phase === 2 ? "blocked" : "active",
            },
          ]}
        />
        <ArrowDown aria-hidden />
        <div className="atomic-pair" data-pending={!delivered}>
          <strong>
            <InTray />
            Consumer transaction
          </strong>
          <span>
            {phase === 2
              ? "Duplicate #8"
              : delivered
                ? "Inbox #8"
                : "Inbox empty"}
          </span>
          <span>Orders · {Number(delivered)}</span>
        </div>
        <RouteLine
          name="Settle the subscription"
          stops={[
            {
              icon: Database,
              label: "Sync",
              detail: delivered ? "Durable" : "Pending",
              state: delivered ? "done" : undefined,
            },
            {
              icon: CircleCheck,
              label: "ACK",
              detail: settled ? "Accepted" : phase === 2 ? "Retry" : "Pending",
              state: settled
                ? "done"
                : phase === 2
                  ? "blocked"
                  : delivered
                    ? "active"
                    : undefined,
            },
            {
              icon: ListOrdered,
              label: "Checkpoint",
              detail: settled ? "Advanced" : "Unchanged",
              state: settled ? "done" : undefined,
            },
          ]}
        />
      </div>
      <div className="lab-actions">
        <Button disabled={phase !== 0} onClick={() => set(1)}>
          Deliver &amp; sync
        </Button>
        <Button
          disabled={phase !== 1}
          onClick={() => {
            set(2);
          }}
        >
          Lose ACK &amp; redeliver
        </Button>
        <Button disabled={!phase || phase === 3} onClick={() => set(3)}>
          Acknowledge
        </Button>
        <Button
          onClick={() => {
            set(0);
          }}
        >
          Reset
        </Button>
      </div>
    </Lab>
  );
}

export function Queue() {
  const [failures, fail] = useState(0),
    [done, finish] = useState(false);
  const dead = failures === 3;
  return (
    <Lab
      id="attempts"
      title="Route a failed job"
      result={
        done
          ? "The queue-effects counter committed the increment and job key together. The consumer then acknowledged the message."
          : dead
            ? "Job 12 moved to the dead-letter queue. Inspect the failure before replaying."
            : "Attempt " +
              (failures + 1) +
              " of 3. This example allows two retries and has a dead-letter destination."
      }
    >
      <RouteLine
        name="Queue consumer"
        stops={[
          { icon: InTray, label: "JOBS", detail: "Job 12", state: "active" },
          {
            icon: Package,
            label: "Consumer",
            detail: done
              ? "Succeeded"
              : dead
                ? "Exhausted"
                : "Try " + (failures + 1) + " of 3",
            state: done ? "done" : dead ? "blocked" : "active",
          },
          {
            icon: dead ? Archive : ReceiptText,
            label: dead ? "DEAD" : "Counter",
            detail: done ? "Key saved" : dead ? "Job 12" : "Await effect",
            state: done ? "done" : dead ? "blocked" : undefined,
          },
        ]}
      />
      <div className="lab-caption">
        <Repeat2 size={16} />
        {dead
          ? "Retries exhausted"
          : done
            ? "increment_once → ack()"
            : "On failure · retry after 1 s"}
      </div>
      <ol className="attempts">
        {["First delivery", "Retry 1", "Retry 2", "Dead letter"].map(
          (label, i) => (
            <li key={label} aria-current={i === failures ? "step" : undefined}>
              {label}
              <strong>
                {i < failures
                  ? "Failed"
                  : i > failures
                    ? "—"
                    : done
                      ? "ACK"
                      : "Job 12"}
              </strong>
            </li>
          ),
        )}
      </ol>
      <div className="lab-actions">
        <Button disabled={dead || done} onClick={() => fail(failures + 1)}>
          Fail attempt
        </Button>
        <Button disabled={dead || done} onClick={() => finish(true)}>
          Succeed
        </Button>
        <Button
          onClick={() => {
            fail(0);
            finish(false);
          }}
        >
          Reset
        </Button>
      </div>
    </Lab>
  );
}

export function Alarm() {
  const [time, advance] = useState(0),
    [processed, mark] = useState(false);
  return (
    <Lab
      id="alarm"
      title="Wake a cell at its deadline"
      result={
        processed
          ? "The handler saved completion for job 17. A retry should check that receipt before repeating any effect."
          : time < 5
            ? "Job 17 is stored. It becomes due in " +
              (5 - time) +
              (time === 4 ? " minute." : " minutes.")
            : "Job 17 is due. Delivery can run late. The stored job ID still identifies the work."
      }
    >
      <RouteLine
        name="Alarm delivery"
        stops={[
          {
            icon: Database,
            label: "Job 17",
            detail: "Persisted",
            state: "done",
          },
          {
            icon: Timer,
            label: "Alarm",
            detail: processed ? "Delivered" : time < 5 ? "Scheduled" : "Due",
            state: processed ? "done" : "active",
          },
          {
            icon: ReceiptText,
            label: "Receipt",
            detail: processed ? "done = 17" : "Pending",
            state: processed ? "done" : undefined,
          },
        ]}
      />
      <div className="paired">
        <svg
          viewBox="0 0 160 160"
          role="img"
          aria-label={"Elapsed " + time + " min. Deadline at minute 5."}
        >
          <circle
            cx="80"
            cy="80"
            r="66"
            fill="var(--paper)"
            stroke="var(--dot)"
            strokeWidth="6"
          />
          <circle
            cx="80"
            cy="80"
            r="66"
            transform="rotate(-90 80 80)"
            pathLength="10"
            strokeDasharray={time + " 10"}
            stroke={time >= 5 ? green : blue}
            fill="none"
            strokeWidth="7"
          />
          {sequence(10).map((n) => (
            <path
              key={n}
              transform={"rotate(" + n * 36 + " 80 80)"}
              d="M80 23v8"
              stroke={muted}
              strokeWidth="2"
            />
          ))}
          <text x="80" y="86" textAnchor="middle">
            +{time} min
          </text>
          <circle cx="80" cy="146" r="6" fill={warning} />
        </svg>
        <div>
          <strong>Example deadline · +5 min</strong>
          <div className="lab-actions">
            <Button
              disabled={processed || time === 10}
              onClick={() => advance(time + 1)}
            >
              +1 min
            </Button>
            <Button disabled={processed || time < 5} onClick={() => mark(true)}>
              Deliver
            </Button>
            <Button
              onClick={() => {
                advance(0);
                mark(false);
              }}
            >
              Reset
            </Button>
          </div>
        </div>
      </div>
    </Lab>
  );
}

export function BufferLab() {
  const [written, write] = useState(2),
    [read, consume] = useState(0);
  const size = written - read;
  return (
    <Lab
      id="buffer"
      title="Fill a bounded stream"
      result={
        size === 4
          ? "Buffer full. The producer waits until the reader frees space."
          : size
            ? size +
              " of 4 slots occupied. The reader takes the oldest chunk first."
            : "Empty. The reader waits for the next chunk."
      }
    >
      <RouteLine
        name="Backpressure in an example four-slot stream"
        stops={[
          {
            icon: Send,
            label: "Producer",
            detail: size === 4 ? "Blocked" : "Can write",
            state: size === 4 ? "blocked" : "active",
          },
          {
            icon: Layers,
            label: "Buffer",
            detail: size + " / 4 slots",
            state: size === 4 ? "blocked" : "active",
          },
          {
            icon: Cable,
            label: "Reader",
            detail: size ? "Next #" + (read + 1) : "Waiting",
            state: size ? "done" : undefined,
          },
        ]}
      />
      <div className="lab-caption">Example capacity · four chunks</div>
      <div className="lab-actions">
        <Button disabled={size === 4} onClick={() => write(written + 1)}>
          Write chunk
        </Button>
        <span>{written} written</span>
      </div>
      <svg
        viewBox="0 0 480 116"
        aria-label={
          "Buffered chunks " +
          (sequence(size)
            .map((i) => i + 1 + read)
            .join(", ") || "none")
        }
        role="img"
      >
        {sequence(4).map((i) => (
          <g key={i} transform={"translate(" + (4 + 120 * i) + " 12)"}>
            <rect
              width="111"
              height="68"
              rx="8"
              fill={i < size ? soft : "var(--paper)"}
              stroke={i < size ? blue : "var(--dot)"}
              strokeWidth="2"
            />
            <text x="55" y="42" textAnchor="middle">
              {i < size ? "#" + (read + i + 1) : "Free"}
            </text>
          </g>
        ))}
        <path
          d="M470 101H10l10 -8m-10 8 10 8"
          fill="none"
          stroke={green}
          strokeWidth="3"
        />
      </svg>
      <div className="lab-actions">
        <Button disabled={!size} onClick={() => consume(read + 1)}>
          Read chunk
        </Button>
        <span>{read} read</span>
      </div>
    </Lab>
  );
}

const recoverySteps = [
  [
    "History restored",
    "Recover all required predecessor history before replacing the old node authority.",
  ],
  [
    "Replacement authorized",
    "Establish replacement authority. A restored SQLite file alone cannot authorize writes.",
  ],
  [
    "Cell activated",
    "Recover the named cell and validate its activation before admitting its requests.",
  ],
  [
    "Probes passed",
    "Confirm readiness and reconcile known writes against the client ledger.",
  ],
] as const;
export function Recovery() {
  const [step, reach] = useState(1);
  return (
    <Lab
      id="recovery"
      title="When can the replacement serve?"
      result={
        step === 4
          ? "The example passes all four checks. Preserve request IDs for any unresolved client outcomes."
          : recoverySteps[step][1]
      }
    >
      <RouteLine
        name="Recover before serving"
        stops={[
          {
            icon: Cloud,
            label: "History",
            detail: step ? "Recovered" : "Missing",
            state: step ? "done" : "blocked",
          },
          {
            icon: Server,
            label: "New owner",
            detail:
              step < 2 ? "No lease" : step === 2 ? "Authorized" : "Activated",
            state: step >= 2 ? "done" : "blocked",
          },
          {
            icon: step === 4 ? Activity : LockKeyhole,
            label: "Ingress",
            detail: step === 4 ? "Open" : "Held",
            state: step === 4 ? "done" : "blocked",
          },
        ]}
      />
      <div className="checks">
        {recoverySteps.map(([name], i) => (
          <Button
            key={name}
            disabled={step < i}
            aria-pressed={step > i}
            onClick={() => reach(step > i ? i : i + 1)}
          >
            {step > i ? "✓" : "○"} {name}
          </Button>
        ))}
      </div>
      <p className="lab-help">
        {step} / 4 checks · {step === 4 ? "Ready for traffic" : "Hold traffic"}
      </p>
    </Lab>
  );
}

export function ArchiveChart({
  commit,
  image,
  archive,
}: {
  commit: boolean;
  image: boolean;
  archive: boolean;
}) {
  const published = commit && image;
  const covered = published && archive;
  // This example assumes a matching receipt once the image is published.
  const marks = [commit, published, covered, covered];
  return (
    <svg
      className="archive-chart"
      viewBox="0 0 470 207"
      role="img"
      aria-label={[
        "Committed",
        "Published",
        "Verified in S3",
        "Reply permitted",
      ]
        .map((name, i) => name + " through " + (marks[i] ? 42 : 41))
        .join(". ")}
    >
      {sequence(5).map((i) => (
        <text key={i} x={186 + 61 * i} y="22" textAnchor="middle">
          {38 + i}
        </text>
      ))}
      {["Raft log", "Cell image", "S3 coverage", "S3 reply"].map((name, i) => (
        <g key={name} transform={"translate(0 " + (34 + 44 * i) + ")"}>
          <text y="21">{name}</text>
          {sequence(5).map((j) => (
            <rect
              key={j}
              x={160 + j * 61}
              width="53"
              height="29"
              rx="5"
              fill={j === 4 && !marks[i] ? soft : i >= 2 ? green : blue}
              opacity={j === 4 ? 1 : 0.62}
            />
          ))}
          <text
            x="430"
            y="21"
            textAnchor="middle"
            fill={marks[i] ? "var(--paper)" : warning}
          >
            {marks[i] ? "✓" : "–"}
          </text>
        </g>
      ))}
      <rect
        x="398"
        y="1"
        width="65"
        height="204"
        stroke={covered ? green : warning}
        strokeDasharray="5 4"
        strokeWidth="2"
        fill="none"
        rx="8"
      />
    </svg>
  );
}
