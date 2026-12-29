// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";
import { SwitchControl } from "./controls";

import Link from "next/link";
import { useState } from "react";
import { RouteLine } from "./route-line";
import { Crown, Power, RotateCcw, Map, Check, X, Box } from "lucide-react";
import { InteractiveButton as Button } from "./interactive";
import { nodes, placements } from "@/lib/placement";
import { Replica, TileGradients, ReplicaRow } from "./replica";
import { GroupPublication, sampleCells } from "./group-publication";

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
        <g stroke="var(--blue)" fill="var(--paper)" strokeWidth="1.7">
          <path
            d="M51 75C51 53 76 75 90 61M193 75C193 53 168 75 154 61"
            fill="none"
          />
          {[51, 193].map((x) => (
            <circle key={x} cx={x} cy="75" r="3" />
          ))}
          {[90, 154].map((x) => (
            <circle key={x} cx={x} cy="61" r="3" fill="var(--blue)" />
          ))}
        </g>
        <Replica group={0} leader online x={122} y={34} />
        <Replica group={0} leader={false} online x={51} y={104} />
        <Replica group={0} leader={false} online x={193} y={104} />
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
  const [target, write] = useState(0);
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
          : "Choose a group to trace entry 42. The two carts share a log. Select a cart to see which SQLite image changes.";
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
            write(0);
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
            onClick={() => {
              select(i);
              write(0);
            }}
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
            <ReplicaRow
              columns={nodes.length}
              group={i}
              leader={leader}
              voters={voters}
              members={members}
            />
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
        <span>
          <Check size={15} />
          Voter
        </span>
        <span>
          <X size={15} />
          Offline
        </span>
        <span>Toggle A–E to stop a server</span>
      </div>
      <div className="map-proof" aria-live="polite">
        <RouteLine
          name="Route a new command"
          stops={[
            {
              icon: Box,
              label: "Cell",
              detail: sampleCells[selected][target].name,
              state: "active",
            },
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
          ]}
        />
        <GroupPublication
          group={selected}
          target={target}
          select={write}
          committed={group.quorum}
          published={published}
        />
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
          Each scenario starts at position 41 with fixed voters, valid authority
          and caught-up replicas after elections.
        </small>
        {children}
      </figcaption>
    </figure>
  );
}
