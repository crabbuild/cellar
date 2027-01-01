// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useQuery } from "@tanstack/react-query"
import type { Definition } from "@/components/workflow-visual"
import type { EventBinding } from "@/lib/events"
import { useRefreshInterval } from "@/lib/preferences"
import { useSession } from "@/lib/session"

export type Permission =
  | "metadata_read"
  | "data_read"
  | "data_write"
  | "operate"
  | "configure"
  | "fleet_topology"
  | "fleet_discovery"
  | "fleet_cancel"
  | "fleet_register"
  | "fleet_capacity"
  | "fleet_evacuate"
  | "fleet_remove"
  | "fleet_retire"
  | "fleet_stop"
  | "fleet_maintenance"
export type Fleet = { id: string; name: string; environment: string }
export type Session = {
  user: string
  fleets: Fleet[]
  grants: Record<string, Permission[]>
}
export type Page<T> = {
  items: T[]
  next_cursor: string | null
  observed_at: number
  coverage: string
  warnings: string[]
}
export type Node = {
  id: string
  generation: string
  address: string
  lease_current: boolean
  lease_expires_at: number
  protocol: number
  load: {
    sampled_ms: number
    owned_cells: number | null
    resident_cells: number
    rss_bytes: number | null
    linux_runtime?: {
      guests: number
      vcpus: number
      memory_bytes: number
      checkpoint_bytes: number
      refusals: number
      cpu_interruptions: number
      commits: number
      forks: number
      bytes_read: number
      bytes_reused: number
      capture_us: number
      sandbox_in_flight: number
      sandbox_finished: number
      sandbox_elapsed_us: number
      sandbox_nonzero: number
      sandbox_fenced: number
      sandbox_errors: number
      sandbox_dropped: number
    }
    in_use_bytes: number | null
    /** What the kernel counts against the container's limit, where there is one. */
    cgroup_working_set_bytes?: number | null
    /** Hundredths of a percent; 100% is one busy core. */
    cpu_percent_x100: number
    pressured: boolean
    restoring: number
    rebalance_paused: boolean | null
    draining: boolean | null
    host_websockets?: number
    open_fds?: number
    fd_limit?: number
    shed_cells?: number
    placement_weight?: number | null
  }
}
export type Cell = {
  scope: string
  class: string | null
  kind: string
  owner: string | null
  epoch: number | null
  observed_at: number
  error: string | null
  /** The Raft group whose range covers a shared-group cell. */
  group?: string
}
export type Binding = {
  name: string
  kind: string
  identity: string
  scope: string | null
  schedules: string[]
  event?: EventBinding | null
  definition?: Definition | null
}
export type Application = {
  name: string
  version: string
  revision: string
  primary: boolean
  classes: string[]
  bindings: Binding[]
  crons: string[]
}
export type Operation = {
  id: string
  fleet: string
  actor: string
  target: string
  action: string
  status: string
  started_at: number
  finished_at: number | null
}

export class ApiError extends Error {
  readonly status: number
  /** The record of the change, if the console had already recorded it. */
  readonly operation?: Operation
  /** A change can have happened although this error came back for it. */
  readonly outcomeUnknown: boolean
  constructor(
    message: string,
    status: number,
    {
      operation,
      // A proxy can give up on a change that it already passed on.
      outcomeUnknown = status >= 500 && status !== 501,
    }: { operation?: Operation; outcomeUnknown?: boolean } = {}
  ) {
    super(message)
    this.status = status
    this.operation = operation
    this.outcomeUnknown = outcomeUnknown
  }
}

/** Whether the record of a change proves that the change was not made. */
export const refused = (operation?: Operation | null) =>
  operation != null && ["rejected", "not_submitted"].includes(operation.status)

/** Whether a failed change can have happened anyway. Never offer to repeat it, or
 * call it undone, without this. */
export function outcomeUnknown(error: Error) {
  return !(error instanceof ApiError) || error.outcomeUnknown
}

/** Longer than any management call the server makes, so its answer comes first. */
const READ_TIMEOUT_MS = 60_000

const expiryListeners = new Set<(token: string) => void>()
/** Calls back with the token that the console no longer accepts. */
export function onUnauthorized(listener: (token: string) => void) {
  expiryListeners.add(listener)
  return () => {
    expiryListeners.delete(listener)
  }
}

/**
 * Sends one request and returns the reply. It never retries: a lost reply does not
 * say whether a change happened.
 */
export async function send(
  token: string,
  path: string,
  options: RequestInit = {}
) {
  const read = (options.method ?? "GET") === "GET"
  const signals = [options.signal, read && AbortSignal.timeout(READ_TIMEOUT_MS)]
  const signal = AbortSignal.any(
    signals.filter((item) => item instanceof AbortSignal)
  )
  const lost = (reason: string, status = 0) =>
    new ApiError(reason, status, { outcomeUnknown: !read })
  let response: Response
  try {
    response = await fetch(`/api/v1${path}`, {
      ...options,
      signal,
      headers: {
        "Content-Type": "application/json",
        ...options.headers,
        Authorization: `Bearer ${token}`,
      },
    })
  } catch (error) {
    if (options.signal?.aborted) throw error
    throw lost(
      signal.aborted
        ? "The console did not answer within a minute."
        : "The console did not answer. Check your connection and that the console is running."
    )
  }
  let data
  try {
    data = await response.json()
  } catch (error) {
    if (options.signal?.aborted) throw error
    throw lost(
      `The console returned an unreadable response (HTTP ${response.status}).`,
      response.status
    )
  }
  if (response.status === 401)
    expiryListeners.forEach((listener) => listener(token))
  return { response, data }
}

export async function request<T>(
  token: string,
  path: string,
  options: RequestInit = {}
): Promise<T> {
  const { response, data } = await send(token, path, options)
  // An action can fail after the server accepted the request; its reply then has an
  // `operation` beside the error. In any other reply, `error` describes the record:
  // a cell without an owner is still a cell.
  const failed = Boolean(data?.error) && "operation" in data
  if (!response.ok || failed) {
    const operation = (data?.operation ?? undefined) as Operation | undefined
    throw new ApiError(
      data?.error ?? `Request failed (HTTP ${response.status}).`,
      response.status,
      operation && { operation, outcomeUnknown: !refused(operation) }
    )
  }
  return data as T
}

/** Options for a metadata read. Never set `live` on a request that looks inside a
 * cell: that starts the cell and can run its due work. */
export type ReadOptions = {
  enabled?: boolean
  /** Follow the auto-refresh setting. */
  live?: boolean
  /** Show the last page of the same list while another one loads. Mark it with
   * `aria-busy`, and tell `Pager`. */
  keep?: boolean
}

export function useLive(live: boolean) {
  const seconds = Number(useRefreshInterval())
  return (query: { state: { error: Error | null } }) => {
    const { error } = query.state
    // Asking again does not help until someone changes the access.
    const denied =
      error instanceof ApiError && [401, 403].includes(error.status)
    return live && seconds > 0 && !denied ? seconds * 1000 : false
  }
}

export function useApi<T>(
  path: string,
  { enabled = true, live = false, keep = false }: ReadOptions = {}
) {
  const { token } = useSession()
  return useQuery<T>({
    // The filters come second, so that invalidating a path covers all of them.
    queryKey: path.split("?"),
    queryFn: ({ signal }) => request(token, path, { signal }),
    enabled,
    staleTime: 15_000,
    refetchInterval: useLive(live),
    refetchOnWindowFocus: live,
    placeholderData: (previous, query) => {
      const same = keep && query?.queryKey[0] === path.split("?")[0]
      // An empty page would say that nothing matches a filter nobody checked yet.
      const page = previous as Page<unknown> | undefined
      return same && page?.items.length ? previous : undefined
    },
    retry: false,
  })
}

export function fleetPath(fleet: string, path: string) {
  return `/fleets/${encodeURIComponent(fleet)}${path}`
}
export function bytes(value: number | null | undefined) {
  if (value == null) return "Not reported"
  if (value < 1024) return `${value} B`
  const i = Math.min(Math.floor(Math.log(value) / Math.log(1024)), 4)
  return `${(value / 1024 ** i).toFixed(1)} ${["B", "KiB", "MiB", "GiB", "TiB"][i]}`
}
