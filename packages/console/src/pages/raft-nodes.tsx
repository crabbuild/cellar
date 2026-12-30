// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useEffect, useRef } from "react"
import { Link, useParams, useSearchParams } from "react-router-dom"
import {
  Ban,
  CheckCheck,
  CirclePower,
  LogOut,
  Plus,
  Power,
  Search,
  ShieldCheck,
  Trash2,
  Wrench,
} from "lucide-react"
import { Button } from "@/components/ui/button"
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card"
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import {
  CopyValue,
  Feedback,
  Nothing,
  PageHeading,
  Refresh,
  Status,
} from "@/components/console-ui"
import {
  RaftAction,
  RaftRead,
  RaftRequests,
  RaftUnsettled,
} from "@/components/raft-action"
import { fleetPath, useApi, type Node, type Page } from "@/lib/api"
import { newId } from "@/lib/ids"
import {
  byLabel,
  catalogFact,
  lostLease,
  unqualified,
  nodeTone,
  short,
  smallestKeepSet,
  useRaft,
  type RaftInventory,
  type RaftNode,
  type RaftStatus,
} from "@/lib/raft"

export default function RaftNodes() {
  const { fleet = "" } = useParams()
  return (
    <RaftRequests fleet={fleet}>
      <EnrolledNodes fleet={fleet} />
    </RaftRequests>
  )
}

function EnrolledNodes({ fleet }: { fleet: string }) {
  const inventory = useRaft<RaftInventory>(fleet, "/inventory?limit=1024")
  const [search, setSearch] = useSearchParams()
  const selected = search.get("node")
  const data = inventory.data
  const node = data?.nodes.find((n) => n.node === selected)
  const leases = useApi<Page<Node>>(fleetPath(fleet, "/nodes?limit=100"), {
    live: true,
  })
  const lost = lostLease(leases.data)
  const status = useRaft<RaftStatus>(fleet, "/status", { live: true })
  return (
    <div className="page-stack">
      <PageHeading
        title="Raft nodes"
        description="Rooted host enrollment, capacity and lifecycle. Registration grants no votes; only active nodes receive replicas."
      >
        {data ? (
          <RaftAction
            label="Register node"
            icon={<Plus data-icon="inline-start" />}
            title="Register a node"
            description="Enrol a trusted host identity. The node must then boot, be qualified with a capacity attestation and be activated before it can hold replicas. Nodes that run the same build and namespaces share a capability_digest: Inspect an enrolled node to copy it."
            permission="fleet_register"
            size="default"
            path="/nodes"
            facts={[catalogFact(data)]}
            template={() => ({
              catalog_id: data.catalog_id,
              request_id: newId(),
              expected_revision: data.observed_revision,
              descriptor: {
                node_id: newId(),
                disk_id: newId(),
                physical_host: newId(),
                label: "node-4",
                server_name: "node-4.cellule.internal",
                capability_digest: "",
                storage_instance: null,
              },
            })}
          />
        ) : null}
        <Refresh
          onClick={() => {
            void inventory.refetch()
            void leases.refetch()
            void status.refetch()
          }}
          busy={inventory.isFetching || leases.isFetching || status.isFetching}
        />
      </PageHeading>
      <RaftUnsettled />
      <Feedback query={inventory}>
        {data ? (
          <Card>
            <CardHeader>
              <CardTitle>Enrolled nodes</CardTitle>
              <CardDescription>
                Catalog revision {data.observed_revision.toLocaleString()}.
                Select a node to inspect it and run lifecycle operations.
                {leases.data?.next_cursor
                  ? " Leases are shown for the first 100 nodes only."
                  : ""}
              </CardDescription>
            </CardHeader>
            <CardContent>
              {data.nodes.length ? (
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Label</TableHead>
                      <TableHead>Node ID</TableHead>
                      <TableHead>State</TableHead>
                      <TableHead>Epoch</TableHead>
                      <TableHead>Voter memberships</TableHead>
                      <TableHead>Process</TableHead>
                      <TableHead>Operation</TableHead>
                      <TableHead>Server name</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {byLabel(data.nodes).map((n) => (
                      <TableRow
                        key={n.node}
                        data-state={
                          selected === n.node ? "selected" : undefined
                        }
                      >
                        <TableCell>
                          <Button
                            variant="link"
                            className="h-auto p-0"
                            onClick={() =>
                              setSearch({ node: n.node }, { replace: true })
                            }
                          >
                            {n.label}
                          </Button>
                        </TableCell>
                        <TableCell className="font-mono text-xs">
                          {short(n.node)}
                        </TableCell>
                        <TableCell>
                          <div className="flex flex-wrap gap-1">
                            <Status label={n.state} tone={nodeTone(n.state)} />
                            {lost(n) ? (
                              <Status label="Lease expired" tone="error" />
                            ) : null}
                            {unqualified(n) ? (
                              <Status label="Not qualified" tone="warning" />
                            ) : null}
                            {data.pending_maintenance?.node_id === n.node ? (
                              <Status label="Maintenance" tone="warning" />
                            ) : null}
                            {n.isolated ? (
                              <Status label="Isolated" tone="error" />
                            ) : null}
                          </div>
                        </TableCell>
                        <TableCell>{n.epoch}</TableCell>
                        <TableCell>{n.voters}</TableCell>
                        <TableCell className="font-mono text-xs">
                          {short(n.process)}
                        </TableCell>
                        <TableCell className="font-mono text-xs">
                          {short(n.operation)}
                        </TableCell>
                        <TableCell>{n.server_name}</TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              ) : (
                <Nothing description="No node is registered in this fleet catalog." />
              )}
            </CardContent>
          </Card>
        ) : null}
        {data && node ? (
          <NodeControls
            key={node.node}
            fleet={fleet}
            node={node}
            inventory={data}
            status={status.data}
            down={lost(node)}
          />
        ) : null}
      </Feedback>
    </div>
  )
}

/** The fleet accepts a step only in the phase that waits for it. */
const awaited: Record<string, "stop" | "return" | "resume"> = {
  ready: "stop",
  offline: "return",
  await_returned: "resume",
  verifying_resume: "resume",
}
/** Phases that still need the process the maintenance was prepared for. */
const beforeStop = new Set([
  "requested",
  "preparing",
  "gating",
  "settling",
  "verifying",
  "ready",
])
const steps = {
  stop: {
    title: "Stop for maintenance",
    description:
      "Stop the process that this maintenance was prepared for. The stop ID names this stop: keep it if you retry.",
    permission: "fleet_stop",
  },
  return: {
    title: "Return from maintenance",
    description:
      "Name the process generation that the node runs next. It differs from the one that stopped.",
    permission: "fleet_maintenance",
  },
  resume: {
    title: "Resume after maintenance",
    description:
      "Admit the node's returned boot. Supply its capacity attestation; the resume ID names this resume.",
    permission: "fleet_maintenance",
  },
} as const

function NodeControls({
  fleet,
  node,
  inventory,
  status,
  down,
}: {
  fleet: string
  node: RaftNode
  inventory: RaftInventory
  status?: RaftStatus
  down: boolean
}) {
  const card = useRef<HTMLDivElement>(null)
  // It opens below a list that can be long.
  useEffect(() => {
    card.current?.scrollIntoView({ block: "nearest" })
    card.current?.focus({ preventScroll: true })
  }, [])
  const path = (suffix: string) => `/nodes/${node.node}${suffix}`
  // The fleet runs one maintenance at a time.
  const open = inventory.pending_maintenance
  const maintenance = open?.node_id === node.node ? open : null
  const maintenanceElsewhere =
    open && !maintenance
      ? (inventory.nodes.find((n) => n.node === open.node_id)?.label ??
        short(open.node_id))
      : null
  const step = maintenance ? awaited[maintenance.phase] : undefined
  const replaced =
    !!maintenance &&
    !!node.process &&
    node.process !== maintenance.process &&
    beforeStop.has(maintenance.phase)
  // The fleet takes a node out only after a completed topology operation left
  // it out. Until the status is read, the server alone decides.
  const policy = status?.placement
  const leftOut =
    !status ||
    (policy?.phase === "complete" && !policy.keep.includes(node.node))
  const activeNodes = inventory.nodes.filter((n) => n.state === "Active").length
  const departing = node.state === "Draining" || node.state === "Finalizing"
  const finalizing = node.state === "Finalizing"
  const facts: [string, string][] = [
    ["Node", `${node.label} (${node.node})`],
    ["Process", node.process ?? "No boot"],
    ["State", node.state],
    catalogFact(inventory),
  ]
  const operation = (operation_id = node.operation ?? newId()) => ({
    catalog_id: inventory.catalog_id,
    operation_id,
    request_id: newId(),
    expected_revision: inventory.observed_revision,
  })
  const capacity = () => ({
    catalog_id: inventory.catalog_id,
    request_id: newId(),
    expected_revision: inventory.observed_revision,
    attestation: "Paste the capacity attestation JSON for this exact boot",
  })
  return (
    <Card
      ref={card}
      role="region"
      aria-label={node.label}
      tabIndex={-1}
      className="arrival"
    >
      <CardHeader>
        <CardTitle>{node.label}</CardTitle>
        <CardDescription>
          Every request names the catalog revision it was prepared against. A
          changed catalog rejects the request instead of applying it to a
          different topology.
        </CardDescription>
        <CardAction>
          <RaftRead
            fleet={fleet}
            label="Inspect"
            icon={<Search data-icon="inline-start" />}
            title={`Node ${node.label}`}
            description="Rooted descriptor, state and the capacity attested for its current boot."
            path={path("")}
            facts={facts}
          />
        </CardAction>
      </CardHeader>
      <CardContent className="space-y-5">
        <dl className="detail-grid">
          <dt>Node</dt>
          <dd className="font-mono text-xs">
            {node.node}
            <CopyValue value={node.node} />
          </dd>
          <dt>Disk</dt>
          <dd className="font-mono text-xs">{node.disk}</dd>
          <dt>Physical host</dt>
          <dd className="font-mono text-xs">{node.physical_host}</dd>
          <dt>Process generation</dt>
          <dd className="font-mono text-xs">{node.process ?? "No boot"}</dd>
          <dt>Lifecycle operation</dt>
          <dd className="font-mono text-xs">{node.operation ?? "None"}</dd>
        </dl>
        {down ? (
          <p className="text-sm text-destructive">
            This node stopped renewing its lease: it is down, or it cannot reach
            the bucket. The catalog keeps its state until an operator changes
            it.
          </p>
        ) : null}
        <section className="space-y-2">
          <h3 className="text-sm font-medium">Capacity</h3>
          {unqualified(node) ? (
            <p className="text-sm text-muted-foreground">
              No capacity attestation covers this boot. The node takes no new
              replicas until you qualify it and then activate it.
            </p>
          ) : null}
          <div className="flex flex-wrap gap-2">
            <RaftAction
              label="Qualify"
              icon={<ShieldCheck data-icon="inline-start" />}
              title="Qualify node capacity"
              description="Record a capacity attestation for the node's current boot. A ready node is qualified but receives no replicas."
              permission="fleet_capacity"
              path={path("/qualify")}
              facts={facts}
              template={capacity}
              disabled={!node.process}
            />
            <RaftAction
              label="Activate"
              icon={<CheckCheck data-icon="inline-start" />}
              title="Activate node"
              description="Admit the node to receive replicas and leadership. Supply the same attestation used to qualify this boot."
              permission="fleet_capacity"
              path={path("/activate")}
              facts={facts}
              template={capacity}
              disabled={!node.process}
            />
          </div>
        </section>
        <section className="space-y-2">
          <h3 className="text-sm font-medium">Maintenance</h3>
          {maintenance ? (
            <p className="text-sm break-words text-muted-foreground">
              Open maintenance{" "}
              <span className="font-mono text-xs">
                {maintenance.operation_id}
              </span>
              , {maintenance.phase.replaceAll("_", " ")}.
              {maintenance.phase === "requested"
                ? " Nothing has run it yet: a maintenance service in a Raft host does that."
                : step
                  ? ` It waits for a ${step} step.`
                  : " No step is awaited now."}
              {replaced
                ? " The node now runs another process than this maintenance was prepared for: cancel it, then prepare again."
                : null}
            </p>
          ) : maintenanceElsewhere ? (
            <p className="text-sm text-muted-foreground">
              Maintenance of {maintenanceElsewhere} is open. The fleet runs one
              at a time.
            </p>
          ) : null}
          <div className="flex flex-wrap gap-2">
            <RaftAction
              label="Prepare maintenance"
              icon={<Wrench data-icon="inline-start" />}
              title="Prepare planned maintenance"
              description="Move leadership away and fence this exact process for a planned restart. Pending births finish or cancel as chosen."
              permission="fleet_maintenance"
              path={path("/prepare-maintenance")}
              facts={facts}
              template={() => ({
                operation: operation(newId()),
                expected_process: node.process,
                grace_seconds: 30,
                birth_resolution: "finish",
              })}
              disabled={node.state !== "Active" || !node.process || !!open}
            />
            <RaftAction
              label="Maintenance step"
              icon={<CirclePower data-icon="inline-start" />}
              // Its own title for each step, so that a request that one step
              // left unsettled does not come back as the next step's.
              title={steps[step ?? "stop"].title}
              description={steps[step ?? "stop"].description}
              permission={steps[step ?? "stop"].permission}
              path={path("/maintenance-actions")}
              facts={facts}
              template={() => {
                const base = {
                  action: step,
                  operation: operation(maintenance?.operation_id),
                }
                if (step === "return")
                  return {
                    ...base,
                    next_process: "Paste the next run's process generation",
                  }
                if (step === "resume")
                  return {
                    ...base,
                    attestation:
                      "Paste the capacity attestation JSON for the returned boot",
                    resume_id: newId(),
                  }
                return {
                  ...base,
                  expected_process: maintenance?.process,
                  stop_id: newId(),
                }
              }}
              disabled={!step}
            />
            <RaftAction
              label="Cancel maintenance"
              icon={<Ban data-icon="inline-start" />}
              title="Cancel maintenance"
              description="Cancel this node's open maintenance. The fence ID names this cancellation: keep it if you retry."
              permission="fleet_cancel"
              path={path("/cancel-maintenance")}
              facts={facts}
              template={() => ({
                operation: operation(maintenance?.operation_id),
                fence_id: newId(),
              })}
              disabled={!maintenance || maintenance.phase.startsWith("cancel")}
            />
          </div>
        </section>
        <section className="space-y-2">
          <h3 className="text-sm font-medium">Evacuation and removal</h3>
          {node.state === "Active" && !leftOut ? (
            <p className="text-sm text-muted-foreground">
              Evacuation needs a completed topology operation that leaves this
              node out of its keep set.{" "}
              {activeNodes <= smallestKeepSet ? (
                "A keep set has at least four nodes, so this fleet needs five active ones."
              ) : (
                <Link className="underline" to="../raft/operations">
                  Run one on Raft operations.
                </Link>
              )}
            </p>
          ) : null}
          <div className="flex flex-wrap gap-2">
            <RaftAction
              label="Evacuate"
              icon={<LogOut data-icon="inline-start" />}
              title="Evacuate node"
              description="Exclude this node from placement and move every replica it holds to the remaining active nodes."
              permission="fleet_evacuate"
              path={path("/evacuate")}
              facts={facts}
              template={() => operation(newId())}
              destructive
              disabled={node.state !== "Active" || !leftOut}
            />
            <RaftAction
              label="Cancel evacuation"
              icon={<Ban data-icon="inline-start" />}
              title="Cancel evacuation"
              description="Before finalization neither selector is needed. After it, supply the exact process and child fence ID from the evacuation status."
              permission="fleet_cancel"
              path={path("/cancel-evacuation")}
              facts={facts}
              template={() => ({
                operation: operation(),
                expected_process: null,
                fence_id: null,
              })}
              disabled={!node.operation || !departing || node.isolated}
            />
            <RaftAction
              label="Prepare removal"
              icon={<ShieldCheck data-icon="inline-start" />}
              title="Prepare removal"
              description="Verify that the evacuated node holds no needed replica and finalize it for a guarded stop."
              permission="fleet_remove"
              path={path("/prepare-removal")}
              facts={facts}
              template={() => operation()}
              disabled={!node.operation || !departing}
            />
            <RaftAction
              label="Stop"
              icon={<Power data-icon="inline-start" />}
              title="Stop the finalized node"
              description="Stop the exact process shown by the finalization receipt."
              permission="fleet_stop"
              path={path("/stop")}
              facts={facts}
              template={() => ({
                operation: operation(),
                expected_process: node.process,
              })}
              destructive
              disabled={!node.operation || !finalizing}
            />
            <RaftAction
              label="Remove"
              icon={<Trash2 data-icon="inline-start" />}
              title="Remove node"
              description="Permanently retire the stopped node's identity. Supply the stop ID from the stop receipt."
              permission="fleet_remove"
              path={path("/remove")}
              facts={facts}
              template={() => ({ operation: operation(), stop_id: "" })}
              destructive
              disabled={!node.operation || !finalizing}
            />
          </div>
        </section>
      </CardContent>
    </Card>
  )
}
