// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useMemo, useState } from "react"
import { useParams, useSearchParams } from "react-router-dom"
import { ArrowLeft, ArrowRight, Box } from "lucide-react"
import { Button } from "@/components/ui/button"
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card"
import { Field, FieldLabel } from "@/components/ui/field"
import { Input } from "@/components/ui/input"
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select"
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
  selectorHeader,
} from "@/components/console-ui"
import { bytes } from "@/lib/api"
import {
  short,
  useRaft,
  type RaftCellPage,
  type RaftInventory,
} from "@/lib/raft"
import { counted } from "@/lib/status"
import { range } from "@/pages/raft-topology"

const PAGE = 100

export default function RaftCells() {
  const { fleet = "" } = useParams()
  const [params, setParams] = useSearchParams()
  const [search, setSearch] = useState("")
  const inventory = useRaft<RaftInventory>(fleet, "/inventory?limit=1024")
  const classes = useMemo(
    () =>
      new Map(
        inventory.data?.namespaces.map((n) => [n.namespace_id, n.class]) ?? []
      ),
    [inventory.data]
  )
  const live = useMemo(
    () =>
      (inventory.data?.groups.filter((g) => g.state === "live") ?? []).sort(
        (a, b) =>
          (classes.get(a.namespace_id) ?? "").localeCompare(
            classes.get(b.namespace_id) ?? ""
          ) || (a.lower ?? "").localeCompare(b.lower ?? "")
      ),
    [inventory.data, classes]
  )
  // A replica lists its own group's cells. A standalone console has none, and
  // a node's console only those of the groups that are placed on the node.
  const hostsNone = inventory.data ? !inventory.data.live_samples : false
  const group =
    params.get("group") ?? (live.find((g) => g.local) ?? live[0])?.group ?? ""
  const start = Math.max(0, Number(params.get("start")) || 0)
  const page = useRaft<RaftCellPage>(
    fleet,
    `/groups/${encodeURIComponent(group)}/cells?start=${start}&limit=${PAGE}`,
    { enabled: Boolean(group) && !hostsNone, live: true }
  )
  const selected = live.find((g) => g.group === group)
  const items =
    page.data?.items.filter((item) =>
      item.cell.toLowerCase().includes(search.toLowerCase())
    ) ?? []
  const move = (to: number | null) => {
    if (to == null) return
    setParams({ group, ...(to ? { start: String(to) } : {}) })
  }
  return (
    <div className="page-stack">
      <PageHeading
        title="Cells"
        description="Applied cells of each Raft cell group, read from the console node's own replica of that group."
      >
        <Refresh
          busy={inventory.isFetching || page.isFetching}
          onClick={() => {
            void inventory.refetch()
            if (group && !hostsNone) void page.refetch()
          }}
        />
      </PageHeading>
      <Feedback query={inventory}>
        {hostsNone ? (
          <Nothing
            title="This console hosts no replicas"
            description="Cells are listed from a replica of their group. Open the console that runs inside a Raft node to see them."
          />
        ) : (
          <Card>
            <CardHeader className={selectorHeader.header}>
              <CardTitle>
                {selected
                  ? `${classes.get(selected.namespace_id) ?? "Group"} cells`
                  : "Group cells"}
              </CardTitle>
              <CardDescription>
                {page.data
                  ? `Group ${short(page.data.group)} · ${counted(page.data.cells, "cell")} applied at index ${page.data.applied} by the local ${page.data.role} replica`
                  : "Choose a live group to list its cells."}
              </CardDescription>
              <CardAction className={selectorHeader.action}>
                <Select
                  value={group}
                  onValueChange={(value) => setParams({ group: value })}
                >
                  <SelectTrigger
                    className={`w-72 ${selectorHeader.trigger}`}
                    aria-label="Cell group"
                  >
                    <SelectValue placeholder="Choose a group" />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectGroup>
                      {live.map((g) => (
                        <SelectItem key={g.group} value={g.group}>
                          {classes.get(g.namespace_id) ?? short(g.namespace_id)}{" "}
                          · {short(g.group)}
                          {g.lower || g.upper ? ` ${range(g)}` : ""}
                          {g.local ? ` · ${g.local.cells}` : ""}
                        </SelectItem>
                      ))}
                    </SelectGroup>
                  </SelectContent>
                </Select>
              </CardAction>
            </CardHeader>
            <CardContent>
              <div className="table-toolbar">
                <Field>
                  <FieldLabel htmlFor="cell-filter">
                    Filter this page
                  </FieldLabel>
                  <Input
                    id="cell-filter"
                    placeholder="Search cells on this page…"
                    value={search}
                    onChange={(e) => setSearch(e.target.value)}
                  />
                </Field>
              </div>
              {!live.length ? (
                <Nothing description="This fleet catalog has no live cell group yet." />
              ) : (
                <Feedback query={page}>
                  {items.length ? (
                    <Table>
                      <TableHeader>
                        <TableRow>
                          <TableHead>Cell</TableHead>
                          <TableHead>Manifest sequence</TableHead>
                          <TableHead>Logical size</TableHead>
                          <TableHead>Last mutation</TableHead>
                        </TableRow>
                      </TableHeader>
                      <TableBody>
                        {items.map((item) => (
                          <TableRow key={item.cell}>
                            <TableCell>
                              <span className="entity-link">
                                <span className="entity-icon">
                                  <Box />
                                </span>
                                <span className="scope-name">
                                  {item.cell}
                                  <small>
                                    {classes.get(page.data?.namespace_id ?? "")}
                                  </small>
                                </span>
                                <CopyValue value={item.cell} />
                              </span>
                            </TableCell>
                            <TableCell>
                              {item.sequence.toLocaleString()}
                            </TableCell>
                            <TableCell>{bytes(item.logical_bytes)}</TableCell>
                            <TableCell className="font-mono text-xs">
                              term {item.last_mutation_term} · index{" "}
                              {item.last_mutation_index}
                            </TableCell>
                          </TableRow>
                        ))}
                      </TableBody>
                    </Table>
                  ) : (
                    <Nothing
                      title="No cells found"
                      description={
                        search
                          ? "No cell on this page matches the filter."
                          : "This group has applied no cells yet. Run the application to create durable cells."
                      }
                    />
                  )}
                  {page.data && page.data.cells > PAGE ? (
                    <div className="flex items-center justify-end gap-2">
                      <span className="metric-caption">
                        {page.data.start + 1}–
                        {page.data.start + page.data.items.length} of{" "}
                        {page.data.cells.toLocaleString()}
                      </span>
                      <Button
                        variant="outline"
                        disabled={!start}
                        onClick={() => move(Math.max(0, start - PAGE))}
                      >
                        <ArrowLeft data-icon="inline-start" />
                        Previous
                      </Button>
                      <Button
                        variant="outline"
                        disabled={page.data.next == null}
                        onClick={() => move(page.data?.next ?? null)}
                      >
                        Next
                        <ArrowRight data-icon="inline-end" />
                      </Button>
                    </div>
                  ) : null}
                </Feedback>
              )}
            </CardContent>
          </Card>
        )}
      </Feedback>
    </div>
  )
}
