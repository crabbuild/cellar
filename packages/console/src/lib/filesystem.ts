// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { fleetPath, request } from "@/lib/api"

/** Counters cross the API as decimal strings so 64-bit values stay exact. */
export type Counter = string

export type FilesystemQuotas = {
  max_file_bytes: Counter
  max_logical_bytes: Counter
  max_allocated_bytes: Counter
  max_inodes: Counter
  max_handles: Counter
}

export type FilesystemUsage = {
  revision: Counter
  logical_bytes: Counter
  allocated_bytes: Counter
  inodes: Counter
  unlinked_inodes: Counter
  unlinked_logical_bytes: Counter
  unlinked_allocated_bytes: Counter
  discarded_ranges: Counter
  discarded_allocated_bytes: Counter
}

export type FilesystemEntry = {
  name: string
  name_base64?: string
  kind: "file" | "directory"
  inode: Counter
  size: Counter
  allocated_bytes: Counter
  version: Counter
  mode: number
  mtime_ms: number
}

export type FilesystemRequest =
  | { op: "usage" }
  | { op: "list"; path: string; after?: string }
  | { op: "read"; path: string; offset: Counter; length: number }

export type FilesystemReply =
  | { op: "usage"; quotas: FilesystemQuotas; usage: FilesystemUsage | null }
  | {
      op: "list"
      path: string
      revision: Counter
      entry: FilesystemEntry
      entries: FilesystemEntry[]
      next: string | null
    }
  | {
      op: "read"
      path: string
      revision: Counter
      entry: FilesystemEntry
      offset: Counter
      data_base64: string
      eof: boolean
    }
  | { op: "refused"; errno: string; message: string }

export type FilesystemCellPage = {
  scopes: string[]
  next_cursor: string | null
  warnings: string[]
}

/** The largest read the server accepts in one request. */
export const READ_CHUNK = 64 * 1024

export function browse(
  token: string,
  fleet: string,
  scope: string,
  body: FilesystemRequest,
  signal?: AbortSignal
) {
  return request<FilesystemReply>(
    token,
    fleetPath(
      fleet,
      `/cells/${encodeURIComponent(scope)}/filesystem/browse`
    ),
    { method: "POST", body: JSON.stringify(body), signal }
  )
}

export function joinPath(directory: string, name: string) {
  return directory === "/" ? `/${name}` : `${directory}/${name}`
}

export function parentPath(path: string) {
  const index = path.lastIndexOf("/")
  return index <= 0 ? "/" : path.slice(0, index)
}

export function permissions(mode: number) {
  return [6, 3, 0]
    .map((shift) => {
      const bits = (mode >> shift) & 7
      return `${bits & 4 ? "r" : "-"}${bits & 2 ? "w" : "-"}${bits & 1 ? "x" : "-"}`
    })
    .join("")
}

export function decodeBase64(value: string) {
  const binary = atob(value)
  const bytes = new Uint8Array(binary.length)
  for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i)
  return bytes
}

/** Text when the bytes decode as UTF-8 without control characters. */
export function asText(bytes: Uint8Array): string | null {
  try {
    const text = new TextDecoder("utf-8", { fatal: true }).decode(bytes)
    // eslint-disable-next-line no-control-regex
    return /[\u0000-\u0008\u000e-\u001f]/.test(text) ? null : text
  } catch {
    return null
  }
}

export function hexDump(bytes: Uint8Array, offset: number) {
  const lines: string[] = []
  for (let i = 0; i < bytes.length; i += 16) {
    const row = bytes.subarray(i, i + 16)
    const hex = Array.from(row, (b) => b.toString(16).padStart(2, "0")).join(
      " "
    )
    const ascii = Array.from(row, (b) =>
      b >= 0x20 && b < 0x7f ? String.fromCharCode(b) : "."
    ).join("")
    lines.push(
      `${(offset + i).toString(16).padStart(8, "0")}  ${hex.padEnd(47)}  ${ascii}`
    )
  }
  return lines.join("\n")
}
