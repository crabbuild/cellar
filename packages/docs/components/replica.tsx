// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { Crown } from "lucide-react";

export const colors = [
  ["#2753dc", "#83bdff", "#143bba"],
  ["#6541cb", "#c0a3ff", "#472a9f"],
  ["#087767", "#62dfcd", "#065649"],
];

// Keep host boundaries independent of the group rows and their elections.
export function NodeBands({
  count,
  offline,
}: {
  count: number;
  offline: number[];
}) {
  return (
    <div className="node-bands" aria-hidden>
      {Array.from({ length: count }, (_, id) => (
        <span key={id} data-offline={offline.includes(id)} />
      ))}
    </div>
  );
}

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
      <polyline id="replica-right" points="-3,-3 1,0 -3,3" />
      <polyline id="replica-left" points="3,-3 -1,0 3,3" />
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

// The wires and tiles share a column grid. Only the curves stretch with the
// container, so ports and direction indicators stay the same size on phones.
export function ReplicaRow({
  group,
  leader,
  voters,
  members,
  columns,
  showRoles = false,
}: {
  group: number;
  leader: number | null;
  voters: number[];
  members: number[];
  columns: number;
  showRoles?: boolean;
}) {
  const center = (id: number) => ((id + 0.5) * 100) / columns + "%";
  const followers = voters.filter((id) => id !== leader);
  const routes =
    leader === null
      ? []
      : followers.map((id) => {
          const distance = Math.abs(id - leader);
          const x = 84 * leader + 42;
          const end = 84 * id + 42;
          const direction = Math.sign(end - x);
          // Farther voters run on higher tracks and leave the leader more steeply.
          // A central leader can use the full rise on both sides.
          const outer = Math.max(
            leader - Math.min(...members),
            Math.max(...members) - leader,
          );
          const y = 6 + (outer - distance) * (members.length === 5 ? 8 : 16);
          const bend = direction * 32;
          const exit = direction * (outer === 1 ? 7 : y - 6);
          return {
            id,
            y,
            midpoint: center((leader + id) / 2),
            arrow: direction > 0 ? "#replica-right" : "#replica-left",
            path: `M${x} 45 C${x + exit} ${y} ${x + bend * 0.78} ${y} ${x + bend} ${y} H${end - bend} Q${end} ${y} ${end} 45`,
          };
        });
  return (
    <span
      className="replica-row"
      aria-hidden={!showRoles}
      data-size={members.length}
      style={
        {
          gridTemplateColumns: `repeat(${columns}, minmax(0,1fr))`,
          "--wire": colors[group][0],
          "--wire-light": colors[group][1],
        } as React.CSSProperties
      }
    >
      {leader === null ? (
        <span className="no-leader">No leader</span>
      ) : (
        <svg
          className="replication-links"
          aria-hidden
          fill="none"
          stroke="currentColor"
          strokeWidth="1.6"
          strokeLinecap="round"
          strokeLinejoin="round"
        >
          <svg viewBox={`0 0 ${columns * 84} 50`} preserveAspectRatio="none">
            {routes.map(({ id, path }) => (
              <path key={id} d={path} vectorEffect="non-scaling-stroke" />
            ))}
          </svg>
          {routes.map(({ id, midpoint, arrow, y }) => (
            <use key={id} href={arrow} x={midpoint} y={y * 2 + "%"} />
          ))}
          {voters.map((id) => (
            <circle
              key={id}
              cx={center(id)}
              cy="90%"
              r={id === leader ? 3.5 : 3}
              fill={id === leader ? "currentColor" : "var(--paper)"}
            />
          ))}
        </svg>
      )}
      {Array.from({ length: columns }, (_, id) => {
        if (!members.includes(id))
          return <span key={id} className="empty-slot" />;
        const online = voters.includes(id);
        const primary = id === leader;
        return (
          <span
            key={id}
            className="replica"
            data-state={!online ? "down" : primary ? "leader" : "voter"}
          >
            <svg viewBox="-42 -25 84 65" aria-hidden>
              <Replica
                group={group}
                x={0}
                y={0}
                leader={primary}
                online={online}
              />
            </svg>
            {showRoles && (
              <span>
                <span className="sr-only">N{id + 1} </span>
                {!online ? "Offline" : primary ? "Leader" : "Voter"}
              </span>
            )}
          </span>
        );
      })}
    </span>
  );
}
