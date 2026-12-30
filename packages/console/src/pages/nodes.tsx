// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useState } from "react"
import { Link, useLocation, useParams, useSearchParams } from "react-router-dom"
import { Server } from "lucide-react"
import { AddNodeGuide } from "@/components/add-node-guide"
import {
  Feedback,
  Nothing,
  PageHeading,
  Refresh,
  Time,
} from "@/components/console-ui"
import { cpu, NodeHealth } from "@/components/node-health"
import { Pager } from "@/components/pager"
import { SortHead } from "@/components/sort-head"
import { Button } from "@/components/ui/button"
import { Card, CardContent } from "@/components/ui/card"
import { Field, FieldLabel } from "@/components/ui/field"
import { Input } from "@/components/ui/input"
import {
  Table,
  TableBody,
  TableCell,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group"
import { bytes, fleetPath, useApi, type Node, type Page } from "@/lib/api"
import { sorted, type Sort } from "@/lib/sort"
import {
  needsAttention,
  nodeConditions,
  toneRank,
  type NodeCondition,
} from "@/lib/status"

type Row = { node: Node; conditions: NodeCondition[] }
type Column =
  "node" | "state" | "owned" | "resident" | "memory" | "cpu" | "sampled"

const values: Record<Column, (row: Row) => string | number | null> = {
  node: ({ node }) => node.id,
  state: ({ conditions }) => toneRank(conditions[0]?.tone ?? "good"),
  owned: ({ node }) => node.load.owned_cells,
  resident: ({ node }) => node.load.resident_cells,
  memory: ({ node }) => node.load.rss_bytes,
  cpu: ({ node }) => (node.load.sampled_ms ? node.load.cpu_percent_x100 : null),
  sampled: ({ node }) => node.load.sampled_ms || null,
}

export default function Nodes() {
  const { fleet = "" } = useParams()
  const [params, setParams] = useSearchParams()
  const { state } = useLocation()
  const [search, setSearch] = useState("")
  const [sort, setSort] = useState<Sort<Column>>({ by: "node", down: false })
  const cursor = params.get("cursor")
  const attention = params.get("view") === "attention"
  const query = new URLSearchParams({ limit: "100" })
  if (cursor) query.set("cursor", cursor)
  const data = useApi<Page<Node>>(fleetPath(fleet, `/nodes?${query}`), {
    live: true,
    keep: true,
  })
  const show = (view: string) =>
    setParams(
      (current) => {
        const next = new URLSearchParams(current)
        if (view === "attention") next.set("view", view)
        else next.delete("view")
        return next
      },
      // Both views are about the same page, so the way back to earlier ones stays.
      { replace: true, state }
    )

  const rows = (data.data?.items ?? []).map((node) => ({
    node,
    conditions: nodeConditions(node, data.data?.observed_at),
  }))
  const needing = rows.filter(({ conditions }) =>
    conditions.some(needsAttention)
  )
  const unread = data.data?.warnings ?? []
  const text = search.trim().toLowerCase()
  const shown = sorted(
    (attention ? needing : rows).filter(({ node, conditions }) =>
      [
        node.id,
        node.address,
        node.generation,
        ...conditions.map(({ label }) => label),
      ].some((value) => value.toLowerCase().includes(text))
    ),
    sort,
    values
  )
  const head = { sort, onSort: setSort }
  return (
    <div className="page-stack">
      <PageHeading
        title="Nodes"
        description="Every node that holds or held a lease in this fleet, with the condition and load that it last reported."
      >
        <AddNodeGuide />
        <Refresh
          live
          onClick={() => void data.refetch()}
          busy={data.isFetching}
        />
      </PageHeading>
      <Card>
        <CardContent>
          <div className="table-toolbar">
            <ToggleGroup
              type="single"
              variant="outline"
              value={attention ? "attention" : "all"}
              aria-label="Show nodes"
              onValueChange={(value) => {
                if (value) show(value)
              }}
            >
              <ToggleGroupItem value="all">
                All
                <Count of={data.data ? rows.length : undefined} />
              </ToggleGroupItem>
              <ToggleGroupItem value="attention">
                Needs attention
                <Count of={data.data ? needing.length : undefined} />
              </ToggleGroupItem>
            </ToggleGroup>
            <Field>
              <FieldLabel htmlFor="filter">Filter this page</FieldLabel>
              <Input
                id="filter"
                type="search"
                placeholder="Node, address or condition"
                value={search}
                onChange={(event) => setSearch(event.target.value)}
              />
            </Field>
          </div>
          <Feedback query={data}>
            {shown.length ? (
              <Table aria-busy={data.isPlaceholderData}>
                <TableHeader>
                  <TableRow>
                    <SortHead column="node" {...head}>
                      Node
                    </SortHead>
                    <SortHead column="state" {...head}>
                      Condition
                    </SortHead>
                    <SortHead
                      column="owned"
                      largestFirst
                      title="Cells whose owner is this node, whether they run or not"
                      {...head}
                    >
                      Owned cells
                    </SortHead>
                    <SortHead
                      column="resident"
                      largestFirst
                      title="Cells that are in memory now"
                      {...head}
                    >
                      Resident
                    </SortHead>
                    <SortHead column="memory" largestFirst {...head}>
                      Memory
                    </SortHead>
                    <SortHead
                      column="cpu"
                      largestFirst
                      title="100% is one busy core"
                      {...head}
                    >
                      CPU
                    </SortHead>
                    <SortHead column="sampled" largestFirst {...head}>
                      Reported
                    </SortHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {shown.map(({ node, conditions }) => (
                    <TableRow key={node.id}>
                      <TableCell>
                        <Link
                          className="entity-link"
                          to={encodeURIComponent(node.id)}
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
                        {node.load.owned_cells?.toLocaleString() ?? "—"}
                      </TableCell>
                      <TableCell>
                        {node.load.resident_cells.toLocaleString()}
                      </TableCell>
                      <TableCell>{bytes(node.load.rss_bytes)}</TableCell>
                      <TableCell>{cpu(node.load)}</TableCell>
                      <TableCell>
                        <Time
                          value={node.load.sampled_ms}
                          relative
                          fallback="Never"
                        />
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            ) : rows.length === 0 ? (
              <Nothing
                title={cursor ? "No more nodes" : "No nodes yet"}
                description="A node appears here when it starts with this fleet’s bucket and takes its lease."
                unread={unread}
              />
            ) : (
              <Nothing
                title={
                  text
                    ? "No node on this page matches"
                    : "No node on this page needs attention"
                }
                description={
                  text
                    ? "Try another word, or clear the filter."
                    : unread.length
                      ? "The nodes that could be read have a current lease and report nothing unusual. The notes below name the others."
                      : "Their leases are current, and they report nothing unusual."
                }
              >
                <Button
                  variant="outline"
                  onClick={() => {
                    setSearch("")
                    show("all")
                  }}
                >
                  Show all nodes
                </Button>
              </Nothing>
            )}
            <Pager page={data.data} noun="node" busy={data.isPlaceholderData} />
          </Feedback>
        </CardContent>
      </Card>
    </div>
  )
}

function Count({ of }: { of?: number }) {
  return of === undefined ? null : (
    <span className="toggle-count">{of.toLocaleString()}</span>
  )
}
