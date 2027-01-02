// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useQuery } from "@tanstack/react-query"
import {
  ApiError,
  fleetPath,
  send,
  useLive,
  type Node,
  type Page,
  type ReadOptions,
} from "@/lib/api"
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
export type RaftController = {
  /** Client-side upper bound on time spent fetching this sample. */
  request_ms: number
  observer: string
  probe_revision: number
  matches_control: boolean
  round_age_ms: number | null
  consecutive_round_failures: number
  active_peers: number
  healthy: number
  suspect: number
  unavailable: number
  unknown: number
  clean_elapsed_ms: number | null
  witness: {
    target: string
    witness: string
    failures: number
    age_ms: number
  } | null
  repair: {
    operation_id: string
    node: string
    phase: string
    verified_histories: number
    total_histories: number
    removed_revision: number | null
  } | null
}

export type RaftStatus = {
  controller: RaftController | null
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
  /** A capacity attestation speaks for this boot. */
  qualified: boolean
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
  pending_park: RaftPendingPark | null
  pending_maintenance: RaftPendingMaintenance | null
}
/** Open maintenance. Its steps and its cancellation take this operation ID; a
 * node's `operation` names the controller's run of it instead. A stop names
 * this process, which the node may no longer run. */
export type RaftPendingMaintenance = {
  node_id: string
  operation_id: string
  principal: string
  process: string
  phase: string
}
/** A park that has not settled. The fleet refuses other disruptive operations
 * until its group is woken with these fields, by the same user. */
export type RaftPendingPark = {
  namespace_id: string
  group: { group_id: string; incarnation_id: string }
  operation_id: string
  request_id: string
  expected_revision: number
  principal: string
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
    super(failure.message, status, {
      outcomeUnknown: failure.outcome === "unknown",
    })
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
  const start = performance.now()
  const { response, data } = await send(
    token,
    fleetPath(fleet, `/raft${path}`),
    options
  )
  if (!response.ok || data?.error) {
    const error = data?.error
    if (error && typeof error === "object" && "message" in error)
      throw new RaftError(error as Failure, response.status)
    throw new ApiError(
      typeof error === "string"
        ? error
        : `Request failed (HTTP ${response.status}).`,
      response.status
    )
  }
  // All status readers share a cache. Charge the whole round trip even
  // when the operations page reuses a response from another page.
  if (path === "/status" && data?.controller) {
    return {
      ...data,
      controller: {
        ...data.controller,
        request_ms: Math.ceil(performance.now() - start),
      },
    } as T
  }
  return data as T
}

export function useRaft<T>(
  fleet: string,
  path: string,
  { enabled = true, live = false }: ReadOptions = {}
) {
  const { token } = useSession()
  return useQuery<T>({
    queryKey: ["raft", fleet, path],
    queryFn: ({ signal }) => raftRequest(token, fleet, path, { signal }),
    enabled,
    staleTime: 10_000,
    refetchInterval: useLive(live),
    refetchOnWindowFocus: live,
    retry: false,
  })
}

/** Fleet status doubles as the capability probe: fleets without a Raft
 * management backend answer 501 and keep the Raft pages hidden. */
export function useRaftAvailable(fleet: string) {
  const status = useRaft<RaftStatus>(fleet, "/status", {
    enabled: Boolean(fleet),
  })
  const { data, error } = status
  const absent = error instanceof ApiError && [404, 501].includes(error.status)
  return {
    // A failed refresh does not turn a Raft fleet into another kind of fleet.
    available: data !== undefined,
    pending: status.isPending,
    /** Neither answer: the probe itself failed. */
    unknown: data === undefined && Boolean(error) && !absent,
    status,
  }
}

/** A total over the replica samples of some groups, or null where the console
 * node samples none of them: it reads only replicas that it hosts and can
 * observe, so a total over none is unknown rather than zero. */
export function sampledTotal(
  inventory: RaftInventory,
  groups: RaftGroup[],
  value: (sample: RaftSample) => number
) {
  if (!inventory.live_samples) return null
  const samples = groups.flatMap((g) => (g.local ? [g.local] : []))
  if (groups.length && !samples.length) return null
  return samples.reduce((sum, sample) => sum + value(sample), 0)
}

/** The fewest nodes that a topology operation can keep. */
export const smallestKeepSet = 4

/** A node that restarted keeps its state, and takes no new replica until it is
 * qualified again. */
export function unqualified({ state, process, qualified }: RaftNode) {
  return (
    (state === "Ready" || state === "Active") && process !== null && !qualified
  )
}

/** Says which nodes stopped renewing their lease: down, or cut off from the
 * bucket. A node's name in its lease is its catalog label, and the catalog,
 * which does not watch leases, keeps the node's state. A removed or evacuated
 * node is meant to be off. */
export function lostLease(leases: Page<Node> | undefined) {
  const expired = new Set(
    leases?.items.filter((node) => !node.lease_current).map((node) => node.id)
  )
  return ({ label, state }: RaftNode) =>
    state !== "Removed" && state !== "Evacuated" && expired.has(label)
}

/** The node hosting a group's leader, known only where the console node's
 * replica sample names one. */
export function leaderOf(group: RaftGroup) {
  const leader = group.local?.leader
  return group.replicas.find((r) => r.member === leader)?.node ?? null
}

/** Names the catalog in a dialog that asks about a change to it. */
export function catalogFact({
  catalog_id,
  observed_revision,
}: Pick<RaftStatus, "catalog_id" | "observed_revision">): [string, string] {
  return [
    "Catalog",
    `${short(catalog_id)} at revision ${observed_revision.toLocaleString()}`,
  ]
}

export function short(id: string | null | undefined) {
  return id ? `${id.slice(0, 8)}…` : "—"
}

/** Nodes in the order an operator reads them: the catalog lists them by ID. */
export function byLabel(nodes: RaftNode[]) {
  return nodes.toSorted(
    (a, b) =>
      a.label.localeCompare(b.label, undefined, { numeric: true }) ||
      a.node.localeCompare(b.node)
  )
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
  disruption_held: boolean
  generation: number
  phase: string
  mode: "active" | "observe_only" | "targeted_only"
  mode_basis: string | null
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
    managed_inbound_recent?: boolean
    managed_outbound_recent?: boolean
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
  feed_requests: number
  renewal_samples: number
  missing_requests: number
  missing_failures: number
  missing_deferred: number
  missing_growth_deferred?: number | null
  feed_replies: number
  backoff_reason: string | null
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
