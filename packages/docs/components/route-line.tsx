// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import type { LucideIcon } from "lucide-react";

type Stop = {
  icon: LucideIcon;
  label: string;
  detail: string;
  state?: "active" | "done" | "blocked";
};

// Keep the text at reading size even when a diagram narrows to a phone.
export function RouteLine({
  name,
  stops,
}: {
  name: string;
  stops: [Stop, Stop, Stop];
}) {
  return (
    <ol className="route-line" aria-label={name}>
      {stops.map(({ icon: Icon, label, detail, state }) => (
        <li key={label} data-state={state}>
          <Icon size={22} aria-hidden />
          <strong>{label}</strong>
          <span>{detail}</span>
        </li>
      ))}
    </ol>
  );
}
