// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import type { LucideIcon } from "lucide-react";

// Use the same isometric faces as the architecture map on the homepage.
export function WorkPlate({
  icon: Icon,
  label,
  detail,
  active,
}: {
  icon: LucideIcon;
  label: string;
  detail: string;
  active?: boolean;
}) {
  return (
    <div className="work-stop" data-active={active}>
      <svg viewBox="-120 -68 240 197" aria-hidden>
        <use href="#storage-layer" y="26" />
        <use href="#cell-plate" />
        <g transform="scale(1.45 1) translate(-42 -42)">
          <Icon size={84} strokeWidth={2} />
        </g>
      </svg>
      <strong>{label}</strong>
      <span>{detail}</span>
    </div>
  );
}
