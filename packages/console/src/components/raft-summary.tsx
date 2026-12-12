// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { Link } from "react-router-dom"
import {
  ArrowUpRight,
  Box,
  Database,
  Layers3,
  Network,
  Server,
} from "lucide-react"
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
import { Nothing, Status } from "@/components/console-ui"
import { bytes } from "@/lib/api"
import { leaderOf, nodeTone, short, type RaftInventory } from "@/lib/raft"

/** Overview of a Raft fleet: catalog nodes with their replica and leader
 * placement, and each namespace's applied cells. */
export function RaftSummary({ data }: { data: RaftInventory }) {
  const live = data.groups.filter((g) => g.state === "live")
  const cells = live.reduce((sum, g) => sum + (g.local?.cells ?? 0), 0)
  const size = live.reduce((sum, g) => sum + (g.local?.logical_bytes ?? 0), 0)
  const leaders = new Map<string, number>()
  for (const g of live) {
    const node = leaderOf(g)
    if (node) leaders.set(node, (leaders.get(node) ?? 0) + 1)
  }
  const replicas = new Map<string, number>()
  for (const g of live)
    for (const r of g.replicas)
      replicas.set(r.node, (replicas.get(r.node) ?? 0) + 1)
  const attention = data.nodes.filter(
    (n) => n.state !== "Active" || n.isolated
  ).length
  const unready = live.filter((g) => g.local && !g.local.ready).length
  return (
    <>
      <div className="fleet-summary">
        <div className="summary-signal">
          <Network />
          <div>
            <span className="eyebrow">Raft cell groups</span>
            <h2>
              {!data.nodes.length
                ? "Ready for your first voter"
                : attention
                  ? `${attention} node${attention === 1 ? " needs" : "s need"} attention`
                  : unready
                    ? `${unready} group${unready === 1 ? " is" : "s are"} not ready`
                    : "Your quorum fleet, at a glance"}
            </h2>
            <p>
              Catalog revision {data.observed_revision.toLocaleString()} ·
              replicas separated by {data.replica_separation.replace("_", " ")}
            </p>
          </div>
        </div>
        <Badge variant="outline">
          {data.live_samples ? "Live replica samples" : "Catalog only"}
        </Badge>
      </div>
      <div className="metric-grid">
        {[
          {
            label: "Active nodes",
            value: data.nodes.filter((n) => n.state === "Active").length,
            sub: `${data.nodes.length} registered in the fleet catalog`,
            icon: Server,
          },
          {
            label: "Live groups",
            value: live.length,
            sub: `Across ${data.namespaces.length} namespaces`,
            icon: Layers3,
          },
          {
            label: "Applied cells",
            value: cells.toLocaleString(),
            sub: "On replicas hosted by the console node",
            icon: Box,
          },
          {
            label: "Logical state",
            value: bytes(size),
            sub: "Applied cell bytes on sampled replicas",
            icon: Database,
          },
        ].map(({ label, value, sub, icon: Icon }) => (
          <Card key={label}>
            <CardHeader>
              <CardDescription>{label}</CardDescription>
              <CardAction>
                <Icon className="metric-icon" />
              </CardAction>
            </CardHeader>
            <CardContent>
              <div className="metric-value">{value}</div>
              <p className="metric-caption">{sub}</p>
            </CardContent>
          </Card>
        ))}
      </div>
      <Card>
        <CardHeader>
          <CardTitle>Replica placement</CardTitle>
          <CardDescription>
            Each node&apos;s live group replicas and the leaders it holds, from
            the fleet catalog and the console node&apos;s replica samples.
          </CardDescription>
          <CardAction>
            <Button asChild variant="ghost" size="sm">
              <Link to="../raft/topology">
                View groups
                <ArrowUpRight data-icon="inline-end" />
              </Link>
            </Button>
          </CardAction>
        </CardHeader>
        <CardContent>
          {data.nodes.length ? (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Node</TableHead>
                  <TableHead>Catalog state</TableHead>
                  <TableHead>Replicas</TableHead>
                  <TableHead>Leaders</TableHead>
                  <TableHead>Epoch</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {data.nodes.map((node) => {
                  const led = leaders.get(node.node) ?? 0
                  return (
                    <TableRow key={node.node}>
                      <TableCell>
                        <Link className="entity-link" to="../raft/nodes">
                          <span className="entity-icon">
                            <Server />
                          </span>
                          <span>
                            {node.label}
                            <small>
                              {node.server_name || short(node.node)}
                            </small>
                          </span>
                        </Link>
                      </TableCell>
                      <TableCell>
                        <Status
                          label={node.isolated ? "Isolated" : node.state}
                          tone={
                            node.isolated ? "warning" : nodeTone(node.state)
                          }
                        />
                      </TableCell>
                      <TableCell>
                        {(
                          replicas.get(node.node) ?? node.voters
                        ).toLocaleString()}
                      </TableCell>
                      <TableCell>
                        <div className="placement-number">{led}</div>
                        <div className="placement-track" aria-hidden>
                          <div
                            style={{
                              width: `${Math.min(100, (led / Math.max(1, live.length)) * 100)}%`,
                            }}
                          />
                        </div>
                      </TableCell>
                      <TableCell>{node.epoch}</TableCell>
                    </TableRow>
                  )
                })}
              </TableBody>
            </Table>
          ) : (
            <Nothing
              title="No voters registered"
              description="Register and admit voters to create this fleet's first cell groups."
            />
          )}
        </CardContent>
      </Card>
      <Card>
        <CardHeader>
          <CardTitle>Cells by namespace</CardTitle>
          <CardDescription>
            Each namespace binds one cell class to its own groups. Select a
            class to list its cells.
          </CardDescription>
        </CardHeader>
        <CardContent>
          {data.namespaces.length ? (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Class</TableHead>
                  <TableHead>Live groups</TableHead>
                  <TableHead>Applied cells</TableHead>
                  <TableHead>Logical size</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {data.namespaces.map((n) => {
                  const own = live.filter(
                    (g) => g.namespace_id === n.namespace_id
                  )
                  return (
                    <TableRow key={n.namespace_id}>
                      <TableCell>
                        {own[0] ? (
                          <Link
                            className="text-link"
                            to={`../cells?group=${own[0].group}`}
                          >
                            {n.class}
                          </Link>
                        ) : (
                          n.class
                        )}
                      </TableCell>
                      <TableCell>{own.length}</TableCell>
                      <TableCell>
                        {own
                          .reduce((s, g) => s + (g.local?.cells ?? 0), 0)
                          .toLocaleString()}
                      </TableCell>
                      <TableCell>
                        {bytes(
                          own.reduce(
                            (s, g) => s + (g.local?.logical_bytes ?? 0),
                            0
                          )
                        )}
                      </TableCell>
                    </TableRow>
                  )
                })}
              </TableBody>
            </Table>
          ) : (
            <Nothing description="No namespace is declared in this fleet catalog yet." />
          )}
        </CardContent>
      </Card>
    </>
  )
}
