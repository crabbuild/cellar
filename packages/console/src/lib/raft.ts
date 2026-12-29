// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { useQuery } from "@tanstack/react-query"
import { ApiError, fleetPath } from "@/lib/api"
import { useSession } from "@/lib/session"

export type RaftNodeState =
  | "Registered"
  | "Ready"
  | "Active"
  | "RestartPending"
  | "ResizePending"
  | "Draining"
  | "Finalizing"
  | "Evacuated"
  | "Removed"

export type RaftOperation = {
  catalog_id: string
  operation_id: string
  request_id: string
  principal: string
  expected_revision: number
  keep: string[]
  policy: {
    revision: number
    distinct_zones: boolean
    distinct_regions: boolean
    max_work: number
  }
  phase: string
  terminal: boolean
  converged: boolean
  admitted_movements: number
  applied_revision: number
  observed_revision: number
  last_superseded_admission: string | null
}
export type RaftStatus = {
  automation_hold: {
    hold_id: string
    raised_revision: number
    reviewed_revision: number | null
    observer: string
    failures: { node: string; boot: string; process: string; epoch: number }[]
  } | null
  catalog_id: string
  observed_revision: number
  active: RaftOperation | null
  placement: RaftOperation | null
}
export type RaftNamespace = {
  namespace_id: string
  class: string
  schema_digest: string
  managed: boolean
}
export type RaftNode = {
  node: string
  disk: string
  physical_host: string
  label: string
  server_name: string
  state: RaftNodeState
  epoch: number
  operation: string | null
  process: string | null
  isolated: boolean
  voters: number
}
export type RaftReplica = {
  member: number
  node: string
  voter: boolean
  matched: number | null
  recent_active: boolean | null
}
export type RaftSample = {
  member: number
  role: "leader" | "voter" | "learner" | "removed" | "unknown"
  term: number
  leader: number | null
  ready: boolean
  applied: number
  committed: number
  persisted: number
  membership_revision: number
  retained_entries: number
  cells: number
  logical_bytes: number | null
  largest_cell: string | null
  largest_cell_bytes: number | null
  hot_cell: string | null
  archive_lag_entries: number | null
}
export type RaftGroup = {
  cluster: string
  namespace_id: string
  group: string
  incarnation: string
  lower: string | null
  upper: string | null
  epoch: number
  state: "reserved" | "live" | "retired" | "cancelled"
  closed_by: string | null
  managed: boolean
  replicas: RaftReplica[]
  local: RaftSample | null
}
export type RaftInventory = {
  catalog_id: string
  observed_revision: number
  replica_separation: "nodes" | "physical_hosts"
  namespaces: RaftNamespace[]
  nodes: RaftNode[]
  groups: RaftGroup[]
  truncated: boolean
  live_samples: boolean
}
export type RaftCellRow = {
  cell: string
  sequence: number
  logical_bytes: number
  last_mutation_term: number
  last_mutation_index: number
}
/** One page of a live group's applied cells, read from the console node's
 * own replica at `applied`. */
export type RaftCellPage = {
  namespace_id: string
  group: string
  incarnation: string
  role: RaftSample["role"]
  applied: number
  cells: number
  start: number
  next: number | null
  items: RaftCellRow[]
}
type Failure = { code: string; outcome: string; message: string }

/** Raft management failures carry a typed body; a lost response is not a
 * rejection, so the outcome is shown alongside the message. */
export class RaftError extends ApiError {
  readonly code: string
  readonly outcome: string
  constructor(failure: Failure, status: number) {
    super(failure.message, status)
    this.code = failure.code
    this.outcome = failure.outcome
  }
}

export async function raftRequest<T>(
  token: string,
  fleet: string,
  path: string,
  options: RequestInit = {}
): Promise<T> {
  const response = await fetch(`/api/v1${fleetPath(fleet, `/raft${path}`)}`, {
    ...options,
    headers: {
      "Content-Type": "application/json",
      ...options.headers,
      Authorization: `Bearer ${token}`,
    },
  })
  const data = await response.json().catch(() => {
    throw new ApiError(
      "The console returned an unreadable response.",
      response.status
    )
  })
  if (!response.ok || data?.error) {
    const error = data?.error
    if (error && typeof error === "object" && "message" in error)
      throw new RaftError(error as Failure, response.status)
    throw new ApiError(
      typeof error === "string"
        ? error
        : `Request failed (${response.status}).`,
      response.status
    )
  }
  return data as T
}

export function useRaft<T>(fleet: string, path: string, enabled = true) {
  const { token } = useSession()
  return useQuery({
    queryKey: ["raft", fleet, path],
    queryFn: ({ signal }) => raftRequest<T>(token, fleet, path, { signal }),
    enabled,
    staleTime: 10_000,
    retry: false,
  })
}

/** Fleet status doubles as the capability probe: fleets without a Raft
 * management backend answer 501 and keep the Raft pages hidden. */
export function useRaftAvailable(fleet: string) {
  const status = useRaft<RaftStatus>(fleet, "/status", Boolean(fleet))
  return {
    available: status.isSuccess,
    pending: status.isPending,
    status,
  }
}

/** Fresh nonzero 128-bit operator ID in the canonical lowercase form. */
export function newId() {
  const bytes = new Uint8Array(16)
  do crypto.getRandomValues(bytes)
  while (bytes.every((b) => b === 0))
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("")
}

/** The node hosting a group's leader, known only where the console node's
 * replica sample names one. */
export function leaderOf(group: RaftGroup) {
  const leader = group.local?.leader
  return group.replicas.find((r) => r.member === leader)?.node ?? null
}

export function short(id: string | null | undefined) {
  return id ? `${id.slice(0, 8)}…` : "—"
}

export function nodeTone(state: RaftNodeState) {
  switch (state) {
    case "Active":
      return "good" as const
    case "Removed":
    case "Evacuated":
      return "error" as const
    case "Registered":
    case "Ready":
      return "neutral" as const
    default:
      return "warning" as const
  }
}

export type RaftDiscovery = {
  catalog_id: string
  fleet_id: string
  observer: string
  partition: number
  partitions: number
  remote_participants: number
  observed_revision: number
  trust_age_ms: number
  fresh: boolean
  generation: number
  phase: string
  mode: "active" | "observe_only" | "targeted_only"
  proposed_refreshes: number
  suppressed_refreshes: number
  trust_bundle: string
  certificate_sha256: string
  revoked_peers: number
  rollout_steps: number
  rollout: {
    operation_id: string
    participants: number
    overlap_ready: number
    leaves_ready: number
    retired: number
    paused_for_disruption: boolean
  } | null
  eligible_peers: number
  observed_peers: number
  exchange_age_ms: number | null
  rejected_frames: number
  failed_connections: number
  connection_failures: {
    inbound_errors: number
    inbound_timeouts: number
    outbound_errors: number
    outbound_timeouts: number
  }
  dropped_frames: number
  renewals: number
  automatic_renewals: number
  last_renewal: string | null
  members: {
    node: string
    service_only: boolean
    epoch: number
    generation: number
    observed: boolean
    revoked: boolean
    trust_stage: string | null
  }[]
  next_cursor: string | null
}
