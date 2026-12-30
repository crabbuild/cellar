// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import type { Node, Operation } from "@/lib/api"

/** What a state means for the person on call, one meaning per tone:
 * `error` failed, `warning` needs a look, `active` is still moving. */
export type Tone = "good" | "warning" | "error" | "active" | "neutral"

/** Every status that the operation log can hold. */
export const operationStatuses = {
  outcome_unknown: {
    label: "Outcome unknown",
    tone: "warning",
    meaning:
      "The console sent this change and got no answer that settles it. It may or may not have happened. Inspect the target before you repeat it.",
  },
  incomplete: {
    label: "Incomplete",
    tone: "warning",
    meaning:
      "The work ended without all of the proof it needs. Inspect the target before you rely on it.",
  },
  failed: {
    label: "Failed",
    tone: "error",
    meaning:
      "The work ended and did not succeed. Inspect the target: a part of it may have happened.",
  },
  rejected: {
    label: "Rejected",
    tone: "error",
    meaning: "The change was refused, with proof that nothing changed.",
  },
  accepted: {
    label: "Accepted",
    tone: "active",
    meaning:
      "A node took the request. The work can still be running, so accepted does not mean finished.",
  },
  not_submitted: {
    label: "Not submitted",
    tone: "neutral",
    meaning:
      "The fleet never took this change. It was refused first, or no node could be reached. Nothing changed.",
  },
  superseded: {
    label: "Superseded",
    tone: "neutral",
    meaning:
      "A later change ended this one before it was carried out. It did not take effect.",
  },
  succeeded: {
    label: "Succeeded",
    tone: "good",
    meaning: "The change finished, and its result was recorded.",
  },
} as const satisfies Record<
  string,
  { label: string; tone: Tone; meaning: string }
>

export function operationStatus(status: string): {
  label: string
  tone: Tone
  meaning: string
} {
  if (status in operationStatuses)
    return operationStatuses[status as keyof typeof operationStatuses]
  // Cell-group operations record the step that they reached, such as "prepared".
  return {
    label: words(status),
    tone: status === "completed" ? "good" : "active",
    meaning:
      "This is one step of a longer cell-group operation. Follow the whole operation on the Raft operations page.",
  }
}

/** Statuses that no longer change by themselves and that someone should check. */
export const unresolvedStatuses = [
  "outcome_unknown",
  "incomplete",
  "failed",
] as const

export function duration(operation: Operation) {
  return operation.finished_at === null
    ? null
    : Math.max(0, operation.finished_at - operation.started_at)
}

/** "kv_delete_if" → "KV delete if" */
export function words(name: string) {
  const text = name
    .replaceAll("_", " ")
    .trim()
    .replace(/\b(sql|kv)\b/g, (initials) => initials.toUpperCase())
  return text ? text[0].toUpperCase() + text.slice(1) : name
}

/** "1 key", "1,200 keys" */
export function counted(count: number, one: string, many = `${one}s`) {
  return `${count.toLocaleString()} ${count === 1 ? one : many}`
}

/** Ends a message of the server like a sentence, so that more text can follow. */
export function sentence(message: string) {
  const text = message.trim()
  return /[.!?…]$/.test(text) ? text : `${text}.`
}

export function workflowStatus(status: string): { label: string; tone: Tone } {
  switch (status) {
    case "complete":
      return { label: "Complete", tone: "good" }
    case "errored":
      return { label: "Errored", tone: "error" }
    case "terminated":
      return { label: "Terminated", tone: "warning" }
    case "paused":
      return { label: "Paused", tone: "warning" }
    case "waitingForPause":
      return { label: "Pausing", tone: "warning" }
    case "rollingBack":
      return { label: "Rolling back", tone: "warning" }
    case "running":
      return { label: "Running", tone: "active" }
    case "queued":
    case "sleeping":
    case "waiting":
      return { label: words(status), tone: "neutral" }
    default:
      return { label: words(status), tone: "neutral" }
  }
}

export type NodeCondition = {
  label: string
  tone: Tone
  /** What it means, and what to do about it. */
  detail: string
}

const STALE_SAMPLE_MS = 60_000
const FILE_WARNING = 0.9

/** Everything unusual that a node's own lease reports, worst first. `observedAt` is
 * when the record was read. */
export function nodeConditions(
  node: Node,
  observedAt?: number
): NodeCondition[] {
  // Its last load report describes the past, so nothing else applies.
  if (!node.lease_current)
    return [
      {
        label: "Lease expired",
        tone: "error",
        detail:
          "The node stopped renewing its lease: it is down, or it cannot reach the bucket. Other nodes can now take over its cells.",
      },
    ]
  const { load } = node
  const conditions: NodeCondition[] = []
  if (load.pressured)
    conditions.push({
      label: "Memory pressure",
      tone: "warning",
      detail:
        "The node is over its memory limit. It takes no new cells and evicts idle ones until memory falls.",
    })
  if (
    load.open_fds !== undefined &&
    load.fd_limit &&
    load.open_fds >= load.fd_limit * FILE_WARNING
  )
    conditions.push({
      label: "Few file handles left",
      tone: "warning",
      detail: `The process has ${load.open_fds.toLocaleString()} of ${load.fd_limit.toLocaleString()} files open. At the limit, it cannot open a database or a connection.`,
    })
  if (load.draining)
    conditions.push({
      label: "Draining",
      tone: "warning",
      detail: "The node is handing over its cells before it stops.",
    })
  if (load.rebalance_paused)
    conditions.push({
      label: "Balancing paused",
      tone: "warning",
      detail:
        "An operator paused balancing here. One paused node stops balancing in the whole fleet.",
    })
  if (load.restoring > 0)
    conditions.push({
      label: `Restoring ${load.restoring.toLocaleString()}`,
      tone: "active",
      detail:
        "These cells are waiting for a free slot to start. Wait for zero before you restart another node.",
    })
  if (!load.sampled_ms)
    conditions.push({
      label: "No load report",
      tone: "neutral",
      detail: "The node has not reported its load since it started.",
    })
  else if (
    observedAt &&
    // A lease that is current ends after the server's "now", which bounds a
    // browser clock that is ahead.
    Math.min(observedAt, node.lease_expires_at) - load.sampled_ms >
      STALE_SAMPLE_MS
  )
    conditions.push({
      label: "Old load report",
      tone: "warning",
      detail:
        "The lease is current, but its load figures have stopped changing. Run a signed probe.",
    })
  return conditions.sort(bySeverity)
}

export const healthy: NodeCondition = {
  label: "Healthy",
  tone: "good",
  detail: "The lease is current, and the node reports nothing unusual.",
}

const severity: Record<Tone, number> = {
  error: 0,
  warning: 1,
  active: 2,
  neutral: 3,
  good: 4,
}
/** Lower is worse. */
export function toneRank(tone: Tone) {
  return severity[tone]
}
export function bySeverity(a: { tone: Tone }, b: { tone: Tone }) {
  return toneRank(a.tone) - toneRank(b.tone)
}

/** Someone should look at it now, rather than wait for it to pass. */
export function needsAttention({ tone }: { tone: Tone }) {
  return tone === "error" || tone === "warning"
}
