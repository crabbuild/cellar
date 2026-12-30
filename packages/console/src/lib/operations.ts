// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import type { Operation, Page } from "@/lib/api"

export type OperationPage = Page<Operation> & {
  /** Every recorded operation of the fleet by status, whatever the filters are. */
  counts: Record<string, number>
}

const workspaces: [RegExp, string][] = [
  [/^sql/, "sql"],
  [/^kv/, "kv"],
  [/^blob/, "blobs"],
  [/^queue/, "queues"],
  [/^workflow/, "workflows"],
]

/** The page that shows what an operation touched, if the console has one. */
export function targetPath(fleet: string, operation: Operation) {
  const { action, target } = operation
  const page = (...parts: string[]) =>
    ["", "fleets", fleet, ...parts].map(encodeURIComponent).join("/")
  const cell = /^cell\/(.+)@\d+ on node\/.+$/.exec(target)
  if (cell) return page("cells", cell[1])
  // The page of the node, and not only the list that it is in.
  const raftNode = /^raft\/nodes\/([^/]+)/.exec(target)
  if (raftNode)
    return `${page("raft", "nodes")}?node=${encodeURIComponent(raftNode[1])}`
  if (/^raft[-/]/.test(target) || action.startsWith("raft"))
    return page("raft", "operations")
  const node = /^node\/([^@]+)@.+$/.exec(target)
  if (node) return page("nodes", node[1])
  const outbox = /^outbox\/(.+)$/.exec(target)
  if (outbox) return `${page("cells", outbox[1])}?tab=outbox`
  const stream = /^stream\/([^/]+)\/([^/]+)\/([a-f0-9]{32})$/.exec(target)
  if (stream)
    return `${page("streams", stream[1], stream[2])}?resource=${stream[3]}`
  const application = /^application\/(.+)$/.exec(target)
  if (application) return page("cron", application[1], application[1])
  const instance = /^([^/]+)\/([^/]+)\/([\w-]+)$/.exec(target)
  if (instance && action.startsWith("workflow"))
    return `${page("workflows", instance[1], instance[2])}?instance=${instance[3]}`
  const binding = /^([^/]+)\/([^/]+)$/.exec(target)
  const workspace = workspaces.find(([pattern]) => pattern.test(action))
  return binding && workspace
    ? page(workspace[1], binding[1], binding[2])
    : null
}

/** Where the owning cell's own receipt for an event operation can be read. Only the
 * person who made the change can look it up. */
export function eventReceiptPath(fleet: string, item: Operation) {
  const base = `/fleets/${encodeURIComponent(fleet)}`
  const operation = encodeURIComponent(item.id)
  if (
    ["outbox_retry", "outbox_destroy", "outbox_recreate"].includes(
      item.action
    ) &&
    item.target.startsWith("outbox/")
  )
    return `${base}/cells/${encodeURIComponent(item.target.slice(7))}?tab=outbox&operation=${operation}`
  const stream = /^stream\/([^/]+)\/([^/]+)\/([a-f0-9]{32})$/.exec(item.target)
  if (["subscription_change", "stream_retire"].includes(item.action) && stream)
    return `${base}/streams/${encodeURIComponent(stream[1])}/${encodeURIComponent(stream[2])}?resource=${stream[3]}&view=${item.action === "stream_retire" ? "lifecycle" : "history"}&operation=${operation}`
  return null
}

/** The stop receipt that a node wrote, for a recorded node stop. */
export function stopLocator(item: Operation) {
  const match =
    item.action === "stop" ? /^node\/([^@]+)@(.+)$/.exec(item.target) : null
  return match
    ? {
        node: match[1],
        generation: match[2],
        actor: item.actor,
        operation: item.id,
      }
    : null
}

const columns = [
  "started_at",
  "finished_at",
  "action",
  "target",
  "status",
  "actor",
  "id",
] as const

export function operationsCsv(items: Operation[]) {
  const cell = (value: string | number | null) => {
    const text = value === null ? "" : String(value)
    // A spreadsheet runs text that starts like a formula.
    const safe = /^[=+\-@\t\r]/.test(text) ? `'${text}` : text
    return /[",\n\r]/.test(safe) ? `"${safe.replaceAll('"', '""')}"` : safe
  }
  const row = (item: Operation) =>
    columns
      .map((name) => {
        const value = item[name]
        return cell(
          typeof value === "number" ? new Date(value).toISOString() : value
        )
      })
      .join(",")
  return [columns.join(","), ...items.map(row)].join("\r\n") + "\r\n"
}
