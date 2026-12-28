// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";
import { SwitchControl } from "./controls";

import Link from "next/link";
import { useState } from "react";
import { RouteLine } from "./route-line";
import {
  Crown,
  Power,
  RotateCcw,
  Map,
  ScrollText,
  Database,
  LockKeyhole,
  Send,
  ArrowRight,
} from "lucide-react";
import { InteractiveButton as Button } from "./interactive";
import { nodes, placements } from "@/lib/placement";
import { Replica, TileGradients, colors } from "./replica";

export function ReplicationSketch() {
  return (
    <Link
      prefetch={false}
      className="replication-sketch"
      href="/docs/architecture/multi-raft/"
      aria-label="Explore a three-voter Raft group"
    >
      <svg viewBox="0 0 244 146" aria-hidden="true">
        <TileGradients />
        <g fill="none" stroke="var(--dot)" strokeDasharray="3 4">
          <path d="M4 80 122 19 240 80 122 141Z" />
          <path d="M6 45 180 136M238 45 64 136" />
        </g>
        <path
          d="M51 95 122 44 193 95"
          stroke="var(--blue)"
          strokeWidth="2"
          fill="none"
        />
        <g fill="var(--blue)" stroke="var(--paper)" strokeWidth="2">
          <circle cx="86" cy="70" r="4.5" />
          <circle cx="158" cy="70" r="4.5" />
        </g>
        <Replica group={0} leader online x={122} y={34} />
        <Replica group={0} leader={false} online x={51} y={93} />
        <Replica group={0} leader={false} online x={193} y={93} />
      </svg>
    </Link>
  );
}

export function FleetMap({ children }: { children: React.ReactNode }) {
  const [offline, setOffline] = useState<number[]>([]);
  const [published, publish] = useState(true);
  const [selected, select] = useState(0);
  const view = placements(offline);
  const group = view[selected];
  const canReply = group.quorum && published;
  const blocked = view.filter((g) => !g.quorum).map((g) => g.name);
  const capable = view.length - blocked.length;
  const status =
    capable === 0
      ? "No group can commit"
      : !published
        ? "Waiting for durable publication"
        : capable === view.length
          ? "All groups can reply"
          : capable + " of " + view.length + " groups can reply";
  const detail =
    capable === 0
      ? "Restore at least two voters in the same group."
      : !published
        ? "A majority can commit. Replies wait for the durable image and a verified receipt."
        : blocked.length
          ? "Fewer than two voters remain for " +
            blocked.join(" and ") +
            ". Other groups keep their own quorum."
          : "Each group needs 2 of 3 voters to commit. Select a group to trace its reply.";
  return (
    <figure
      className="fleet-map"
      data-visual="multi-raft-map"
      aria-label="Multi-Raft quorum simulation"
    >
      <div className="map-title">
        <strong>
          <Link prefetch={false} href="/docs/architecture/multi-raft/">
            Multi-Raft
          </Link>{" "}
          <span>/</span>{" "}
          <Link prefetch={false} href="/docs/durability/quorum/">
            Quorum
          </Link>
          <em>Experimental</em>
        </strong>
        <Button
          onClick={() => {
            setOffline([]);
            publish(true);
            select(0);
          }}
        >
          <RotateCcw size={14} />
          Reset
        </Button>
      </div>
      <div
        className="map-servers"
        role="group"
        aria-label="Toggle a server to simulate an outage"
      >
        {nodes.map((node, i) => (
          <Button
            key={node}
            aria-label={"Server " + node}
            title={
              "Turn server " + node + (offline.includes(i) ? " on" : " off")
            }
            aria-pressed={!offline.includes(i)}
            onClick={() =>
              setOffline(
                offline.includes(i)
                  ? offline.filter((n) => n !== i)
                  : [...offline, i],
              )
            }
          >
            <Power size={14} />
            {node}
          </Button>
        ))}
      </div>
      <svg width="0" height="0" aria-hidden style={{ position: "absolute" }}>
        <TileGradients />
      </svg>
      <div className="map-groups" role="group" aria-label="Trace a group">
        {view.map(({ name, members, voters, quorum, leader }, i) => (
          <Button
            key={name}
            className="map-row"
            aria-pressed={selected === i}
            onClick={() => select(i)}
            aria-description={
              "Voters " +
              members
                .map(
                  (id) => nodes[id] + (offline.includes(id) ? " offline" : ""),
                )
                .join(", ") +
              ". " +
              (leader === null ? "No majority" : "Leader " + nodes[leader])
            }
          >
            <span>
              <span className="sr-only">Trace </span>
              {name}
              <small>G{i + 1}</small>
            </span>
            <svg viewBox="0 0 420 84" aria-hidden>
              {nodes.map((node, n) => (
                <g key={node} transform={"translate(" + (42 + n * 84) + " 0)"}>
                  <rect
                    x="-37"
                    width="74"
                    height="84"
                    rx="11"
                    fill={offline.includes(n) ? "var(--line)" : "var(--soft)"}
                    opacity=".63"
                  />
                  <circle cy="37" r="3" fill="var(--dot)" />
                </g>
              ))}
              <path
                d={
                  "M" +
                  (42 + Math.min(...members) * 84) +
                  " 37H" +
                  (42 + Math.max(...members) * 84)
                }
                stroke="var(--dot)"
                strokeWidth="3"
                strokeDasharray="4 4"
              />
              {leader !== null &&
                voters
                  .filter((v) => v !== leader)
                  .map((node) => (
                    <path
                      key={node}
                      d={"M" + (42 + leader * 84) + " 37H" + (42 + node * 84)}
                      stroke={colors[i][0]}
                      strokeWidth="3"
                      className="signal"
                    />
                  ))}
              {members.map((node) => (
                <g
                  key={node}
                  transform={`translate(${42 + node * 84} 37) scale(.78)`}
                >
                  <Replica
                    group={i}
                    x={0}
                    y={0}
                    leader={node === leader}
                    online={!offline.includes(node)}
                  />
                </g>
              ))}
            </svg>
            <span>
              {voters.length}/3
              <small className={quorum && published ? "ready" : "held"}>
                {quorum ? (published ? "Ready" : "Held") : "Paused"}
              </small>
            </span>
          </Button>
        ))}
      </div>
      <div className="map-legend">
        <span>
          <Crown size={15} />
          Leader
        </span>
        <span>Toggle A–E to stop a server</span>
      </div>
      <div className="map-proof" aria-live="polite">
        <RouteLine
          name="Route a new command"
          stops={[
            {
              icon: Map,
              label: "Directory",
              detail: group.name + " · G" + (selected + 1),
              state: "active",
            },
            {
              icon: Crown,
              label: "Leader",
              detail:
                group.leader === null
                  ? "Unavailable"
                  : "Server " + nodes[group.leader],
              state: group.quorum ? "active" : "blocked",
            },
            {
              icon: ScrollText,
              label: "Group log",
              detail: group.quorum ? "Committed" : "No majority",
              state: group.quorum ? "done" : "blocked",
            },
          ]}
        />
        <div className="map-gate" data-open={canReply}>
          <Database size={16} />{" "}
          {canReply
            ? "Image + receipt verified"
            : group.quorum
              ? "Publication pending"
              : "No new image"}
          <ArrowRight size={15} />
          {canReply ? <Send size={15} /> : <LockKeyhole size={15} />}{" "}
          {canReply ? "Reply" : "Held"}
        </div>
      </div>
      <figcaption>
        <div className="map-outcome">
          <strong>{status}</strong>
          <SwitchControl
            checked={published}
            onChange={publish}
            label="Publish images"
          />
        </div>
        <p role="status">{detail}</p>
        <small>
          Simulation with fixed voters, valid authority and caught-up replicas
          after elections.
        </small>
        {children}
      </figcaption>
    </figure>
  );
}
