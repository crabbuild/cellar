// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { Link } from "react-router-dom"
import { ArrowRight, Box, Database, Layers3, Server } from "lucide-react"
import { Attention, Metrics, type Issue } from "@/components/attention"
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
export function RaftSummary({
  data,
  issues: others,
  checking,
}: {
  data: RaftInventory
  /** What the rest of the fleet reports. */
  issues: Issue[]
  checking: boolean
}) {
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
  const isolated = data.nodes.filter((node) => node.isolated).length
  const moving = data.nodes.filter(
    (node) => !node.isolated && nodeTone(node.state) === "warning"
  ).length
  const unready = live.filter((g) => g.local && !g.local.ready).length
  const issues: Issue[] = [
    {
      tone: "error" as const,
      label: "Isolated nodes",
      count: isolated,
      to: "../raft/nodes",
    },
    {
      tone: "warning" as const,
      label: "Nodes in maintenance",
      count: moving,
      to: "../raft/nodes",
    },
    {
      tone: "warning" as const,
      label: "Groups not ready",
      count: unready,
      to: "../raft/topology",
    },
  ].filter(({ count }) => count > 0)
  return (
    <>
      <Attention
        issues={[...issues, ...others]}
        checking={checking}
        calm={
          !data.nodes.length
            ? "Ready for the first voter"
            : data.truncated
              ? "Nothing needs attention in the part shown"
              : "Nothing needs attention"
        }
        observed={[
          `Catalog revision ${data.observed_revision.toLocaleString()}`,
          `replicas on separate ${data.replica_separation.replace("_", " ")}`,
          ...(data.truncated ? ["only a part of a large catalog"] : []),
          ...(data.live_samples ? [] : ["no live samples"]),
        ].join(" · ")}
      />
      <Metrics
        items={[
          {
            label: "Active nodes",
            value: data.nodes
              .filter((node) => node.state === "Active")
              .length.toLocaleString(),
            note: `Of ${data.nodes.length} in the fleet catalog`,
            icon: Server,
          },
          {
            label: "Live groups",
            value: live.length.toLocaleString(),
            note: `Across ${data.namespaces.length} ${data.namespaces.length === 1 ? "namespace" : "namespaces"}`,
            icon: Layers3,
          },
          {
            label: "Applied cells",
            value: cells.toLocaleString(),
            note: "On the console node’s replicas",
            icon: Box,
          },
          {
            label: "Logical state",
            value: bytes(size),
            note: "On the console node’s replicas",
            icon: Database,
          },
        ]}
      />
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
                <ArrowRight data-icon="inline-end" />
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
                        <Link
                          className="entity-link"
                          to={`../raft/nodes?node=${encodeURIComponent(node.node)}`}
                        >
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
                          tone={node.isolated ? "error" : nodeTone(node.state)}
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
