// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { ArrowRight, Box, Braces, Network, CodeXml } from "lucide-react";
import { navGroups, type Scene } from "@/lib/model";

// Anchors keep the paths usable in the static export.
export function StudyMap({ scene }: { scene: Scene }) {
  return (
    <nav aria-label="Learning paths" className="study-map" data-visual="paths">
      {[Box, Braces, Network].map((Icon, i) => (
        <div key={i} id={"path-" + (i + 1)}>
          <strong>
            <svg viewBox="0 0 84 64" width="84" height="64" aria-hidden>
              {[14, 7, 0].map((y, j) => (
                <g
                  key={y}
                  transform={"translate(42 " + (y + 23) + ")"}
                  stroke="currentColor"
                  strokeLinejoin="round"
                >
                  <path
                    d="M-32 0v4q0 2 4 4L-4 20q4 2 8 0L28 8q4-2 4-4V0"
                    fill="currentColor"
                    fillOpacity={0.25 + j * 0.15}
                  />
                  <path
                    d="M-29-3 -5-15Q0-17.5 5-15L29-3Q35 0 29 3L5 15Q0 17.5-5 15L-29 3Q-35 0-29-3Z"
                    fill="var(--paper)"
                  />
                </g>
              ))}
              <g transform="translate(29 13) scale(1.09 .86)">
                <Icon size={24} />
              </g>
            </svg>
            {navGroups[i][0]}
          </strong>
          <ol>
            {scene.steps.slice(i * 3, i * 3 + 3).map(({ label, url }, j) => (
              <li key={url}>
                <a href={url} id={"step-" + (i * 3 + j)}>
                  <svg viewBox="0 0 16 16" width="16" height="16" aria-hidden>
                    <circle
                      cx="8"
                      cy="8"
                      r="4"
                      stroke="currentColor"
                      strokeWidth="1.5"
                    />
                  </svg>
                  {label}
                </a>
              </li>
            ))}
          </ol>
        </div>
      ))}
    </nav>
  );
}

export function GuidePath({ scene }: { scene: Scene }) {
  return (
    <nav
      className="guide-path"
      aria-label="Suggested path"
      data-visual="guide-path"
    >
      {scene.steps.map(({ label, description, url }, i) => (
        <div key={url} id={"step-" + i}>
          <a href={url}>
            <span aria-hidden>{String(i + 1).padStart(2, "0")}</span>
            <strong>
              {label} <ArrowRight size={15} aria-hidden />
            </strong>
            <p>{description}</p>
          </a>
          <a href={url + "#example-code"} aria-label={"View code for " + label}>
            <CodeXml size={18} /> Code
          </a>
        </div>
      ))}
    </nav>
  );
}
