// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { Status, ToneIcon } from "@/components/console-ui"
import { healthy, type NodeCondition } from "@/lib/status"

/** One badge for each unusual thing that a node reports, or a single calm one. */
export function NodeHealth({ conditions }: { conditions: NodeCondition[] }) {
  return (
    <span className="node-health">
      {(conditions.length ? conditions : [healthy]).map((condition) => (
        <Status
          key={condition.label}
          label={condition.label}
          tone={condition.tone}
          title={condition.detail}
        />
      ))}
    </span>
  )
}

/** The same, with what each one means and what to do about it. */
export function NodeConditions({
  conditions,
}: {
  conditions: NodeCondition[]
}) {
  return (
    <ul className="condition-list">
      {(conditions.length ? conditions : [healthy]).map((condition) => (
        <li key={condition.label}>
          <ToneIcon tone={condition.tone} />
          <div>
            <strong>{condition.label}</strong>
            <p>{condition.detail}</p>
          </div>
        </li>
      ))}
    </ul>
  )
}

/** Processor use as a share of one core, so a busy node can pass 100%. */
export function cpu(load: { sampled_ms: number; cpu_percent_x100: number }) {
  return load.sampled_ms ? `${(load.cpu_percent_x100 / 100).toFixed(1)}%` : "—"
}
