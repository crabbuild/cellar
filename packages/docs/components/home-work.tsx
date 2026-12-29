// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";

import Link from "next/link";
import { useState } from "react";
import {
  AlarmClock,
  ArrowRight,
  Check,
  Clock3,
  Database,
  Globe,
  MessageSquare,
  RotateCcw,
  Send,
} from "lucide-react";
import { languages } from "@/content/languages";
import type { CodePanel } from "@/lib/model";
import { useInteractive } from "./interactive";
import { WorkPlate } from "./work-plate";
import { CommandSteps } from "./intro-code";
import { LanguagePicker, useLanguage } from "./language";
import { CodeExcerpt } from "./source-example";
import { Button } from "./ui/button";
import { RouteLine } from "./route-line";

const moments = [
  "The cell saves job 1 and its alarm in one transaction. The request can finish now.",
  "The process restarts halfway to the deadline. SQLite still holds the job and its alarm.",
  "The handler records job 1 as done. A crash interrupts the reply to the scheduler.",
  "On redelivery, the handler finds the same job ID. It skips the update and completes the alarm.",
];

function AlarmClockFace({ elapsed }: { elapsed: number }) {
  return (
    <div className="alarm-clock">
      <svg viewBox="0 0 280 149" fill="none" aria-hidden>
        <path
          d="M24 135 A116 116 0 0 1 256 135"
          stroke="var(--line)"
          strokeWidth="9"
          strokeLinecap="round"
        />
        <path
          className="elapsed"
          d="M24 135 A116 116 0 0 1 256 135"
          pathLength="500"
          strokeDasharray="500"
          strokeDashoffset={500 - elapsed}
          strokeWidth="9"
          strokeLinecap="round"
        />
        {Array.from({ length: 41 }, (_, i) => (
          <path
            key={i}
            d={i % 5 === 0 ? "M140 31v10" : "M140 31v4"}
            transform={`rotate(${i * 4.5 - 90} 140 135)`}
            stroke={i % 5 === 0 ? "var(--muted)" : "var(--dot)"}
            strokeWidth={i % 5 === 0 ? 2 : 1.4}
            strokeLinecap="round"
          />
        ))}
        <g
          className="clock-pin"
          transform={`rotate(${(elapsed * 180) / 500 - 90} 140 135)`}
        >
          <circle
            cx="140"
            cy="19"
            r="9"
            fill="var(--paper)"
            strokeWidth="3"
            stroke="currentColor"
          />
          <circle cx="140" cy="19" r="4" fill="currentColor" />
        </g>
      </svg>
      <div>
        <strong>
          {elapsed}
          <small> ms</small>
        </strong>
        <span>of 500 ms</span>
      </div>
    </div>
  );
}

export function AlarmExample({ handler }: { handler: CodePanel }) {
  const [step, setStep] = useState(0);
  const [wrap, setWrap] = useState(true);
  const ready = useInteractive();
  const done = step >= 2;
  return (
    <section
      className="alarm-section"
      id="alarms"
      aria-labelledby="alarms-title"
    >
      <div className="wrap start-panel work-layout">
        <div>
          <span className="eyebrow">Alarms</span>
          <h2 id="alarms-title">Wake a cell later.</h2>
          <p>
            Save a job and its deadline together. This Rust handler checks the
            job ID so a second delivery won’t repeat the update.
          </p>
          <div className="source-example article-content">
            <CodeExcerpt
              current={handler}
              inline
              wrap={wrap}
              setWrap={setWrap}
            />
          </div>
          <Link
            prefetch={false}
            className="text-link"
            href="/docs/examples/alarm/"
          >
            Run the Rust alarm example <ArrowRight size={16} />
          </Link>
        </div>
        <figure className="work-trace" aria-label="Alarm simulation">
          <div className="diagram-bar">
            <span>Simulation</span>
            <code>POST /alarms/demo</code>
          </div>
          <div className="work-canvas" data-complete={done}>
            <AlarmClockFace elapsed={Math.min(step, 2) * 250} />
            <RouteLine
              name="Alarm delivery"
              stops={[
                {
                  icon: Database,
                  label: "Job 1",
                  detail: done ? "Fired" : "Pending",
                  state: "done",
                },
                {
                  icon: AlarmClock,
                  label: "Alarm",
                  detail:
                    step === 3
                      ? "Cleared"
                      : done
                        ? "Due"
                        : step
                          ? "Restored"
                          : "Scheduled",
                  state: done ? "done" : "active",
                },
                {
                  icon: done ? Check : Clock3,
                  label: "Receipt",
                  detail: done ? "done = 1" : "Waiting",
                  state: done ? "done" : undefined,
                },
              ]}
            />
          </div>
          <figcaption>
            <p role="status">{moments[step]}</p>
            <div className="work-actions">
              <Button
                disabled={!ready || step === 3}
                onClick={() => setStep(step + 1)}
              >
                {
                  [
                    "Restart host",
                    "Deliver alarm",
                    "Redeliver alarm",
                    "Job complete",
                  ][step]
                }
                {step === 3 ? <Check size={16} /> : <ArrowRight size={16} />}
              </Button>
              <Button
                variant="ghost"
                disabled={!ready}
                onClick={() => setStep(0)}
              >
                <RotateCcw size={15} /> Reset
              </Button>
            </div>
          </figcaption>
        </figure>
      </div>
    </section>
  );
}

export function RoomExample({ commands }: { commands: string[] }) {
  const { language } = useLanguage();
  const [online, connect] = useState(true);
  const [count, save] = useState(0);
  const ready = useInteractive();
  return (
    <section id="connections" aria-labelledby="connections-title">
      <div className="wrap start-panel work-layout">
        <div>
          <span className="eyebrow">WebSockets</span>
          <h2 id="connections-title">State outlives the socket.</h2>
          <p>
            A room saves its message count before echoing each frame. Send a
            message, restart the server and reconnect to the same room.
          </p>
          <figure className="work-trace" aria-label="WebSocket simulation">
            <div className="diagram-bar">
              <span>Simulation</span>
              <code>/rooms/demo/ws</code>
            </div>
            <div className="work-canvas room-path" data-connected={online}>
              <WorkPlate
                icon={Globe}
                label="Browser"
                detail={online ? "Connected" : "Offline"}
              />
              <WorkPlate icon={MessageSquare} label="Room" detail="demo" />
              <WorkPlate
                icon={Database}
                label="SQLite"
                detail={"count = " + count}
              />
              <svg className="room-links" key={count} fill="none" aria-hidden>
                <defs>
                  <polyline id="room-arrow" points="-3,-3 1,0 -3,3" />
                </defs>
                <svg viewBox="0 0 600 80" preserveAspectRatio="none">
                  <path d="M100 74C100 2 300 2 300 74" />
                  <path d="M300 74C300 2 500 2 500 74" />
                </svg>
                {[1, 3, 5].map((x) => (
                  <circle
                    key={x}
                    cx={(x * 100) / 6 + "%"}
                    cy="92.5%"
                    r="3"
                    fill="var(--paper)"
                  />
                ))}
                {online &&
                  [1, 2].map((x) => (
                    <use
                      key={x}
                      href="#room-arrow"
                      x={(x * 100) / 3 + "%"}
                      y="25%"
                    />
                  ))}
              </svg>
            </div>
            <figcaption>
              <p role="status">
                {!online
                  ? "The socket closed. The room kept its count."
                  : count === 0
                    ? "The room is ready for its first message."
                    : `GET /rooms/demo/state → {"messages":${count}}`}
              </p>
              <div className="work-actions">
                <Button
                  disabled={!ready}
                  onClick={() => (online ? save(count + 1) : connect(true))}
                >
                  <Send size={15} />
                  {online ? "Send message" : "Reconnect"}
                </Button>
                <Button
                  variant="ghost"
                  disabled={!ready || !online}
                  onClick={() => connect(false)}
                >
                  <RotateCcw size={15} /> Restart
                </Button>
              </div>
            </figcaption>
          </figure>
        </div>
        <div className="room-source">
          <LanguagePicker anchor="connections" />
          <CommandSteps
            name={"Run the " + language.name + " room"}
            steps={[
              [
                "Start the streaming example",
                commands[languages.indexOf(language)],
                "Stop the counter first. Run from the repository root and wait for ready.",
              ],
              [
                "Send two frames with Node.js 24",
                "node examples/streaming/check.mjs http://127.0.0.1:9876",
                "In a second terminal, check that the room echoes text and binary data. Its count increases by two.",
              ],
              [
                "Read the room’s saved count",
                "curl -sS http://127.0.0.1:9876/rooms/demo/state",
                "Restart with the same data directory and read the count again.",
              ],
            ]}
          />
          <Link
            prefetch={false}
            href="/docs/examples/streaming/"
            className="text-link"
          >
            Explore the streaming example <ArrowRight size={16} />
          </Link>
        </div>
      </div>
    </section>
  );
}
