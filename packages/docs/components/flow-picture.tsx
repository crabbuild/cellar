// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import type { Scene } from "@/lib/model";
import { InteractiveButton as Button } from "./interactive";

const blue = "var(--blue)",
  green = "var(--green)",
  warn = "var(--warning)",
  faint = "var(--dot)",
  ink = "var(--ink)";
type State = { index: number; error: boolean };
function badge(
  x: number,
  y: number,
  label: string,
  color: string,
  width = 126,
) {
  return (
    <g transform={"translate(" + x + " " + y + ")"}>
      <rect
        x={-width / 2}
        y="-20"
        width={width}
        height="40"
        rx="9"
        stroke={color}
        strokeWidth="2"
        fill="var(--paper)"
      />
      <text y="6" fill={color === faint ? ink : color}>
        {label}
      </text>
    </g>
  );
}
function Routing({ index, error }: State) {
  // Show a stale path alongside the resolved owner. A route is a hint.
  return (
    <>
      <path
        d="M80 100H238L391 39"
        fill="none"
        stroke={faint}
        strokeWidth="3"
        strokeDasharray="4 5"
      />
      <path
        d="M80 100H238L391 157"
        fill="none"
        stroke={error ? warn : index > 0 ? blue : faint}
        strokeWidth="3"
        className="signal"
      />
      {badge(72, 100, "Cart 42", blue)}
      {badge(236, 100, "Route", index > 0 ? blue : faint, 110)}
      {badge(393, 39, "Old owner", faint, 153)}
      {badge(
        393,
        157,
        error ? "Fenced" : "Owner B",
        error ? warn : index > 1 ? green : faint,
        153,
      )}
      <text x="82" y="159">
        {
          ["Named", "Lookup", "Authority", "Admitted", "Running", "Reply"][
            index
          ]
        }
      </text>
    </>
  );
}
function Write({ index, error }: State) {
  const labels = ["Local state", "LTX capture", "Proof", "Authority"];
  return (
    <>
      {labels.map((label, i) => (
        <g key={label} transform={"translate(0 " + (10 + i * 46) + ")"}>
          <text x="126" y="25" textAnchor="end">
            {label}
          </text>
          {[0, 1, 2, 3].map((n) => (
            <rect
              key={n}
              x={145 + 43 * n}
              width="38"
              height="36"
              rx="5"
              fill={
                n < 3
                  ? faint
                  : error && i === 2
                    ? warn
                    : index > i
                      ? green
                      : "var(--paper)"
              }
              stroke={faint}
            />
          ))}
          <text x="296" y="25" fill={index > i ? "var(--paper)" : ink}>
            {error && i === 2 ? "×" : index > i ? "✓" : "·"}
          </text>
        </g>
      ))}
      <path
        d="M331 12h9v162h-9m9 -80h15"
        stroke={faint}
        strokeWidth="2"
        fill="none"
      />
      {badge(
        413,
        94,
        error ? "Held" : index === 5 ? "Replied" : "Waiting",
        error ? warn : index === 5 ? green : blue,
        116,
      )}
      <text x="412" y="141">
        Client
      </text>
    </>
  );
}
function AsyncDelivery({ index, error }: State) {
  return (
    <>
      <path
        d="M88 112Q105 33 240 33T392 112"
        stroke={index >= 1 ? blue : faint}
        strokeWidth="3"
        fill="none"
        className="signal"
      />
      <path
        d="M392 112Q384 169 240 169V56"
        stroke={error ? warn : index === 5 ? green : faint}
        strokeWidth="3"
        fill="none"
        className="signal"
      />
      {badge(240, 33, "Stream →", index >= 1 ? blue : faint, 152)}
      {badge(85, 103, "Outbox", blue)}
      {badge(
        395,
        103,
        index >= 3 ? "Inbox" : "Consumer",
        index >= 2 ? blue : faint,
        148,
      )}
      {badge(
        240,
        169,
        error ? "Uncertain" : index === 5 ? "ACK ↑" : "Lease",
        error ? warn : index >= 2 ? green : faint,
        145,
      )}
      <text x="212" y="110">
        {index < 2
          ? "Event"
          : index < 4
            ? "Batch"
            : error
              ? "Retry?"
              : "Synced"}
      </text>
    </>
  );
}
function Deployment({ index, error }: State) {
  const steps = [
    "Build",
    "Verify",
    "Publish",
    "Install",
    "Roll out",
    "Observe",
  ];
  return (
    <>
      {["Package", "Deployment"].map((label, row) => (
        <g key={label} transform={"translate(0 " + row * 97 + ")"}>
          <rect
            x="2"
            y="2"
            height="92"
            width="476"
            rx="12"
            fill="var(--soft)"
          />
          <text x="19" y="29" textAnchor="start">
            {label}
          </text>
          {[0, 1, 2].map((i) => {
            const step = i + row * 3;
            return (
              <g key={i}>
                {badge(
                  81 + 159 * i,
                  64,
                  steps[step],
                  error && step === index
                    ? warn
                    : step === index
                      ? blue
                      : step < index
                        ? green
                        : faint,
                  139,
                )}
              </g>
            );
          })}
        </g>
      ))}
    </>
  );
}
function Recovery({ index, error }: State) {
  return (
    <>
      <text x="105" y="30">
        Prior log
      </text>
      <text x="377" y="30">
        Replacement
      </text>
      {[0, 1, 2, 3].map((i) => (
        <g key={i} transform={"translate(0 " + (47 + i * 35) + ")"}>
          <rect
            x="20"
            width="170"
            height="28"
            rx="4"
            fill={blue}
            opacity={index > 0 ? 1 : 0.3}
          />
          <path
            d="M203 14h75l-8 -7m8 7-8 7"
            fill="none"
            strokeWidth="2"
            stroke={index < 2 ? faint : blue}
          />
          <rect
            x="292"
            width="170"
            height="28"
            rx="4"
            fill={error && i === 3 ? warn : index > 1 ? green : faint}
          />
          <text x="105" y="21" fill={index > 0 ? "var(--paper)" : ink}>
            Entry {39 + i}
          </text>
          <text x="377" y="21" fill={index > 1 ? "var(--paper)" : ink}>
            {error && i === 3 ? "Gap" : index > 1 ? "Restored" : "Waiting"}
          </text>
        </g>
      ))}
    </>
  );
}
function Shutdown({ index, error }: State) {
  return (
    <>
      {[
        "Ingress",
        "Events",
        "Cell work",
        "Durability",
        "Host tasks",
        "Report",
      ].map((label, i) => {
        const end = 176 + 58 * i;
        return (
          <g key={i} transform={"translate(0 " + i * 33 + ")"}>
            <text x="122" y="22" textAnchor="end">
              {label}
            </text>
            <path
              d={"M145 16H" + end}
              stroke={
                i < index ? green : i === index ? (error ? warn : blue) : faint
              }
              strokeWidth="13"
              strokeLinecap="round"
            />
            <circle cx={end} cy="16" r="4" fill="var(--paper)" />
          </g>
        );
      })}
      <path
        d={"M" + (176 + 58 * index) + " 0v196"}
        stroke={error ? warn : blue}
        strokeDasharray="3 3"
      />
    </>
  );
}

const pictures: Partial<Record<string, React.ComponentType<State>>> = {
  "Request routing": Routing,
  "Write durability": Write,
  "Event delivery": AsyncDelivery,
  "Native deployment": Deployment,
  "Recovery and startup": Recovery,
  "Graceful shutdown": Shutdown,
};
export function FlowPicture({
  scene,
  index,
  error,
  select,
}: State & { scene: Scene; select: (i: number) => void }) {
  const Picture = pictures[scene.name];
  return (
    <>
      {Picture && (
        <svg
          className="flow-picture"
          viewBox="0 0 480 200"
          textAnchor="middle"
          aria-hidden="true"
        >
          <Picture index={index} error={error} />
        </svg>
      )}
      <div className="flow-choices" data-error={error}>
        {scene.steps.map((step, i) => (
          <Button
            key={step.label}
            id={"step-" + i}
            aria-pressed={index === i}
            onClick={() => select(i)}
          >
            <span aria-hidden="true" className="stage-index">
              {error && index === i ? "!" : i < index ? "✓" : i + 1}
            </span>
            <span>
              <small>{step.actor}</small>
              {step.label}
            </span>
          </Button>
        ))}
      </div>
    </>
  );
}
