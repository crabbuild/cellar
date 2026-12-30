// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

function Exchange({ send, reply }: { send: string; reply: string }) {
  return (
    <div className="room-exchange" aria-hidden>
      <span>{send}</span>
      <span>{reply}</span>
    </div>
  );
}

export function RoomPath({
  online,
  count,
}: {
  online: boolean;
  count: number;
}) {
  return (
    <div
      className="work-canvas room-path"
      data-connected={online}
      data-sent={count > 0}
    >
      <div className="room-node room-browser">
        <svg viewBox="0 0 80 80" aria-hidden>
          <rect
            x="5"
            y="11"
            width="70"
            height="56"
            rx="8"
            fill="var(--paper)"
          />
          <path
            d="M5 26v-7a8 8 0 0 1 8-8h54a8 8 0 0 1 8 8v7Z"
            fill="var(--soft)"
          />
          <g fill="currentColor" stroke="none">
            <circle cx="14" cy="18.5" r="1.8" />
            <circle cx="21" cy="18.5" r="1.8" />
            <circle cx="28" cy="18.5" r="1.8" />
          </g>
          <path d="M16 38h28M16 46h16" opacity=".55" />
          <path
            d="m42 42 26 10-10 4 8 10-6 5-8-11-5 9Z"
            fill="currentColor"
            stroke="var(--paper)"
          />
        </svg>
        <strong>Browser</strong>
        <span>{online ? "Connected" : "Offline"}</span>
        <Exchange key={count} send="Frame" reply="Echo" />
      </div>
      <div className="room-node room-cell">
        <svg viewBox="0 0 80 80" aria-hidden>
          <path
            d="M35 5Q40 2 45 5L67 18Q72 21 72 27V53Q72 59 67 62L45 75Q40 78 35 75L13 62Q8 59 8 53V27Q8 21 13 18Z"
            fill="currentColor"
          />
          <path
            d="M23 32a6 6 0 0 1 6-6h22a6 6 0 0 1 6 6v14a6 6 0 0 1-6 6H38l-10 7v-7a6 6 0 0 1-5-6Z"
            fill="var(--paper)"
            stroke="none"
          />
          <g fill="currentColor" stroke="none">
            <circle cx="32" cy="39" r="2.2" />
            <circle cx="40" cy="39" r="2.2" />
            <circle cx="48" cy="39" r="2.2" />
          </g>
        </svg>
        <strong>Room</strong>
        <span>demo</span>
        <Exchange key={count} send="Write" reply="Saved" />
      </div>
      <div className="room-node room-store">
        <svg viewBox="0 0 80 80" aria-hidden>
          <path
            d="M11 18v44a29 10 0 0 0 58 0V18"
            fill="color-mix(in srgb, currentColor 8%, var(--paper))"
          />
          <path d="M11 32a29 10 0 0 0 58 0M11 47a29 10 0 0 0 58 0" />
          <ellipse cx="40" cy="18" rx="29" ry="10" fill="var(--paper)" />
          <path d="M57 32h2m-2 15h2m-2 15h2" strokeWidth="3" />
        </svg>
        <strong>SQLite</strong>
        <span>count = {count}</span>
      </div>
    </div>
  );
}
