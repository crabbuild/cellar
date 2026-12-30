// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import type { ReactNode } from "react"
import { Link, useParams } from "react-router-dom"
import {
  ArrowRight,
  Blocks,
  Box,
  CircleDot,
  Layers3,
  Server,
} from "lucide-react"
import {
  Attention,
  Metrics,
  reviewIssues,
  type Issue,
} from "@/components/attention"
import {
  Coverage,
  Feedback,
  Loading,
  Nothing,
  PageHeading,
  Refresh,
  Status,
  Time,
} from "@/components/console-ui"
import { cpu, NodeHealth } from "@/components/node-health"
import { RaftSummary } from "@/components/raft-summary"
import { Badge } from "@/components/ui/badge"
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
  bytes,
  fleetPath,
  useApi,
  type Application,
  type Node,
  type Page,
} from "@/lib/api"
import { bindingType } from "@/lib/bindings"
import type { OperationPage } from "@/lib/operations"
import { useRaft, useRaftAvailable, type RaftInventory } from "@/lib/raft"
import {
  needsAttention,
  nodeConditions,
  operationStatus,
  toneRank,
  words,
} from "@/lib/status"

const NODE_ROWS = 8

export default function Overview() {
  const { fleet = "" } = useParams()
  const raft = useRaftAvailable(fleet)
  const inventory = useRaft<RaftInventory>(fleet, "/inventory?limit=1024", {
    enabled: raft.available,
    live: true,
  })
  // A Raft fleet's catalog does not say which nodes are down, so both kinds of
  // fleet read the leases.
  const nodes = useApi<Page<Node>>(fleetPath(fleet, "/nodes?limit=100"), {
    enabled: !raft.pending && !raft.unknown,
    live: true,
  })
  const apps = useApi<Page<Application>>(
    fleetPath(fleet, "/applications?limit=100"),
    { live: true }
  )
  const operations = useApi<OperationPage>(
    fleetPath(fleet, "/operations?limit=5"),
    { live: true }
  )
  const review = {
    issues: reviewIssues(operations),
    checking: operations.isPending,
  }
  return (
    <div className="page-stack">
      <PageHeading
        title="Fleet overview"
        description="What needs attention, then what the fleet is running."
      >
        <Refresh
          live
          busy={[nodes, inventory, apps, operations].some(
            ({ isFetching }) => isFetching
          )}
          onClick={() => {
            if (raft.unknown) void raft.status.refetch()
            else {
              if (raft.available) void inventory.refetch()
              void nodes.refetch()
            }
            void apps.refetch()
            void operations.refetch()
          }}
        />
      </PageHeading>
      {raft.pending ? (
        <Loading />
      ) : raft.unknown ? (
        <Feedback query={raft.status} />
      ) : raft.available ? (
        <Feedback query={inventory}>
          {inventory.data ? (
            <RaftSummary
              data={inventory.data}
              leases={nodes.data}
              leasesUnread={nodes.isError}
              issues={review.issues}
              checking={review.checking || nodes.isPending}
            />
          ) : null}
        </Feedback>
      ) : (
        <Feedback query={nodes}>
          {nodes.data ? (
            <LeaseFleet nodes={nodes.data} apps={apps.data} {...review} />
          ) : null}
        </Feedback>
      )}
      <div className="overview-bottom">
        <Card>
          <CardHeader>
            <CardTitle>Applications</CardTitle>
            <CardDescription>What is published to this fleet.</CardDescription>
            <CardAction>
              <ViewAll to="../applications">View applications</ViewAll>
            </CardAction>
          </CardHeader>
          <CardContent>
            <Feedback query={apps}>
              {apps.data?.items.length ? (
                <div className="application-list">
                  {apps.data.items.slice(0, 6).map((app) => (
                    <Link
                      key={app.name}
                      to={`../applications/${encodeURIComponent(app.name)}`}
                    >
                      <span className="entity-icon">
                        <Blocks aria-hidden />
                      </span>
                      <div>
                        <strong>{app.name}</strong>
                        <small>
                          {app.bindings.length}{" "}
                          {app.bindings.length === 1 ? "binding" : "bindings"} ·{" "}
                          {app.classes.length}{" "}
                          {app.classes.length === 1 ? "class" : "classes"}
                        </small>
                      </div>
                      <Badge variant={app.primary ? "secondary" : "outline"}>
                        {app.primary ? "Primary" : "Cohosted"}
                      </Badge>
                      <ArrowRight aria-hidden />
                    </Link>
                  ))}
                </div>
              ) : (
                <Nothing
                  title="No applications found"
                  description="Publish a compiled application to this fleet to inspect its deployment and bindings."
                  unread={apps.data?.warnings}
                />
              )}
              {apps.data?.warnings.length ? (
                <Coverage page={apps.data} />
              ) : null}
            </Feedback>
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle>Recent operations</CardTitle>
            <CardDescription>
              The latest changes made through this console.
            </CardDescription>
            <CardAction>
              <ViewAll to="../operations">View operations</ViewAll>
            </CardAction>
          </CardHeader>
          <CardContent>
            <Feedback query={operations}>
              {operations.data?.items.length ? (
                <div className="operation-list">
                  {operations.data.items.slice(0, 5).map((operation) => {
                    const { label, tone, meaning } = operationStatus(
                      operation.status
                    )
                    return (
                      <div key={`${operation.actor}/${operation.id}`}>
                        <div>
                          <strong>{words(operation.action)}</strong>
                          <small>
                            {operation.target} · {operation.actor},{" "}
                            <Time value={operation.started_at} relative />
                          </small>
                        </div>
                        <Status label={label} tone={tone} title={meaning} />
                      </div>
                    )
                  })}
                </div>
              ) : (
                <Nothing
                  title="No operations recorded"
                  description="Changes that you make in the console appear here with their target and outcome."
                />
              )}
            </Feedback>
          </CardContent>
        </Card>
      </div>
    </div>
  )
}

function ViewAll({ to, children }: { to: string; children: ReactNode }) {
  return (
    <Button variant="ghost" size="sm" asChild>
      <Link to={to}>
        {children}
        <ArrowRight data-icon="inline-end" />
      </Link>
    </Button>
  )
}

function LeaseFleet({
  nodes,
  apps,
  issues,
  checking,
}: {
  nodes: Page<Node>
  apps?: Page<Application>
  /** What the rest of the fleet reports. */
  issues: Issue[]
  checking: boolean
}) {
  const rows = nodes.items.map((node) => ({
    node,
    conditions: nodeConditions(node, nodes.observed_at),
  }))
  const current = nodes.items.filter((node) => node.lease_current)
  const reporting = current.filter((node) => node.load.owned_cells != null)
  const owned = reporting.reduce(
    (sum, node) => sum + (node.load.owned_cells ?? 0),
    0
  )
  const residents = current.reduce(
    (sum, node) => sum + node.load.resident_cells,
    0
  )
  const partial = nodes.next_cursor !== null
  // The server names every node that it knows but could not read.
  const unread = nodes.warnings.length
  const known = nodes.items.length + unread
  const resources = apps?.items.reduce(
    (sum, app) =>
      sum + app.bindings.filter(({ kind }) => bindingType(kind).route).length,
    0
  )

  // One line for each kind of problem, however many nodes have it.
  const problems = new Map<string, Issue>()
  for (const condition of rows.flatMap(({ conditions }) =>
    conditions.filter(needsAttention)
  )) {
    const known = problems.get(condition.label)
    problems.set(condition.label, {
      tone: condition.tone,
      label: condition.label,
      count: (known?.count ?? 0) + 1,
      to: "../nodes?view=attention",
    })
  }
  if (unread)
    problems.set("unread", {
      tone: "warning",
      label: "Nodes that could not be read",
      count: unread,
      to: "../nodes",
    })
  const worstFirst = rows.toSorted(
    (a, b) =>
      toneRank(a.conditions[0]?.tone ?? "good") -
        toneRank(b.conditions[0]?.tone ?? "good") ||
      (b.node.load.owned_cells ?? 0) - (a.node.load.owned_cells ?? 0)
  )
  const scope = partial
    ? "On the first 100 nodes"
    : unread
      ? "On the nodes that could be read"
      : "Across the fleet"
  return (
    <>
      <Attention
        issues={[...problems.values(), ...issues]}
        checking={checking}
        calm={
          !nodes.items.length
            ? "Ready for the first node"
            : partial
              ? "Nothing needs attention on the first 100 nodes"
              : "Nothing needs attention"
        }
        observed={
          <>
            Observed <Time value={nodes.observed_at} />
            {partial ? ", first 100 nodes only" : ""}
          </>
        }
      />
      <Metrics
        items={[
          {
            label: "Nodes with a current lease",
            value: current.length.toLocaleString(),
            note:
              current.length === known
                ? scope
                : `Of ${known.toLocaleString()} known nodes`,
            icon: Server,
          },
          {
            label: "Owned cells",
            value: owned.toLocaleString(),
            note:
              reporting.length === current.length
                ? scope
                : `Reported by ${reporting.length} of ${current.length} nodes`,
            icon: Box,
          },
          {
            label: "Resident cells",
            value: residents.toLocaleString(),
            note: "In memory now",
            icon: CircleDot,
          },
          {
            label: "Resources",
            value: resources?.toLocaleString() ?? "—",
            note: apps?.next_cursor
              ? "In the first 100 applications"
              : apps?.warnings.length
                ? "In the applications that could be read"
                : "Databases, queues and other bindings",
            icon: Layers3,
          },
        ]}
      />
      <Card>
        <CardHeader>
          <CardTitle>Nodes</CardTitle>
          <CardDescription>
            {rows.length > NODE_ROWS
              ? `${NODE_ROWS} of ${rows.length}${partial ? "+" : ""}: those that need a look, then those with the most cells.`
              : "Those that need a look come first."}
          </CardDescription>
          <CardAction>
            <ViewAll to="../nodes">
              {rows.length > NODE_ROWS ? "View all nodes" : "View nodes"}
            </ViewAll>
          </CardAction>
        </CardHeader>
        <CardContent>
          {rows.length ? (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Node</TableHead>
                  <TableHead>Condition</TableHead>
                  <TableHead>Owned cells</TableHead>
                  <TableHead>Resident</TableHead>
                  <TableHead>Memory</TableHead>
                  <TableHead title="100% is one busy core">CPU</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {worstFirst.slice(0, NODE_ROWS).map(({ node, conditions }) => (
                  <TableRow key={node.id}>
                    <TableCell>
                      <Link
                        className="entity-link"
                        to={`../nodes/${encodeURIComponent(node.id)}`}
                      >
                        <span className="entity-icon">
                          <Server aria-hidden />
                        </span>
                        <span>
                          {node.id}
                          <small>{node.address}</small>
                        </span>
                      </Link>
                    </TableCell>
                    <TableCell>
                      <NodeHealth conditions={conditions} />
                    </TableCell>
                    <TableCell>
                      <div className="placement-number">
                        {node.load.owned_cells?.toLocaleString() ?? "—"}
                      </div>
                      {node.lease_current ? (
                        <div className="placement-track" aria-hidden>
                          <div
                            style={{
                              width: `${Math.min(100, ((node.load.owned_cells ?? 0) / Math.max(1, owned)) * 100)}%`,
                            }}
                          />
                        </div>
                      ) : null}
                    </TableCell>
                    <TableCell>
                      {node.load.resident_cells.toLocaleString()}
                    </TableCell>
                    <TableCell>{bytes(node.load.rss_bytes)}</TableCell>
                    <TableCell>{cpu(node.load)}</TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          ) : (
            <Nothing
              title="No node observations"
              description="Start a Cellule application with this fleet’s bucket. Its lease appears here when it is published."
              unread={nodes.warnings}
            />
          )}
          <Coverage page={nodes} />
        </CardContent>
      </Card>
    </>
  )
}
