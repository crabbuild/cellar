// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";

import Link from "next/link";
import { useState } from "react";
import { Crown, Power, RotateCcw } from "lucide-react";
import { InteractiveButton as Button } from "./interactive";
import { nodes, placements } from "@/lib/placement";

const colors = [
  ["#2753dc", "#83bdff", "#143bba"],
  ["#6541cb", "#c0a3ff", "#472a9f"],
  ["#087767", "#62dfcd", "#065649"],
];

function Replica({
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

function TileGradients() {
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

export function FleetMap() {
  const [offline, setOffline] = useState<number[]>([]);
  const [published, publish] = useState(true);
  const view = placements(offline);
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
        ? "A majority can commit, but the reply waits for a durable image and receipt."
        : blocked.length
          ? "Fewer than two voters remain for " +
            blocked.join(" and ") +
            ". Other groups keep their own quorum."
          : "Each group needs 2 of 3 voters to commit, then a durable image and receipt to reply.";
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
        </strong>
        <Button
          onClick={() => {
            setOffline([]);
            publish(true);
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
      <svg
        viewBox="0 0 600 254"
        role="img"
        aria-label={view
          .map(
            (g) =>
              g.name +
              " · " +
              g.voters.length +
              " of 3 voters, " +
              (g.leader === null ? "no quorum" : "leader " + nodes[g.leader]),
          )
          .join(". ")}
      >
        <TileGradients />
        {nodes.map((node, i) => (
          <g key={node} transform={"translate(" + (132 + i * 84) + " 0)"}>
            <rect
              x="-39"
              y="4"
              width="78"
              height="246"
              rx="15"
              fill={offline.includes(i) ? "var(--line)" : "var(--soft)"}
              opacity=".52"
            />
            <path d="M0 6V247" stroke="var(--dot)" strokeDasharray="3 6" />
            {[41, 122, 203].map((y) => (
              <circle key={y} cy={y} r="3" fill="var(--dot)" />
            ))}
          </g>
        ))}
        {view.map(({ name, quorum, leader, members, voters }, i) => {
          const y = 41 + 81 * i;
          return (
            <g key={name} className="map-row">
              <text x="2" y={y + 1} fontWeight="650" fill="var(--ink)">
                {name}
              </text>
              <text x="2" y={y + 23} className="group-id" fill="var(--muted)">
                G{i + 1}
              </text>
              <path
                d={"M" + (132 + i * 84) + " " + y + "h168"}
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
                      d={
                        "M" +
                        (132 + leader * 84) +
                        " " +
                        y +
                        "H" +
                        (132 + node * 84)
                      }
                      stroke={colors[i][0]}
                      strokeWidth="3"
                      className="signal"
                    />
                  ))}
              {members.map((node) => (
                <Replica
                  key={node}
                  group={i}
                  x={132 + node * 84}
                  y={y}
                  leader={node === leader}
                  online={!offline.includes(node)}
                />
              ))}
              <text
                x="561"
                y={y + 2}
                fontWeight="700"
                fill={quorum ? "var(--ink)" : "var(--warning)"}
                textAnchor="middle"
              >
                {voters.length}/3
              </text>
              <text
                x="561"
                y={y + 24}
                textAnchor="middle"
                className="group-result"
                fill={quorum && published ? "var(--green)" : "var(--warning)"}
              >
                {quorum ? (published ? "Ready" : "Held") : "Paused"}
              </text>
            </g>
          );
        })}
      </svg>
      <div className="map-legend">
        <span>
          <Crown size={15} />
          Leader
        </span>
        <span>Toggle A–E to stop a server</span>
      </div>
      <figcaption>
        <div className="map-outcome">
          <strong>{status}</strong>
          <Button
            className="toggle"
            role="switch"
            aria-checked={published}
            onClick={() => publish(!published)}
          >
            <span />
            Publish images
          </Button>
        </div>
        <p role="status">{detail}</p>
      </figcaption>
      <small>
        Quorum simulation with fixed voters, valid authority and caught-up
        replicas after elections.
      </small>
    </figure>
  );
}
