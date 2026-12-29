// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { useMemo, useState } from "react"
import { Link, useParams } from "react-router-dom"
import { Box, Crown, Layers3, Network, Server } from "lucide-react"
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert"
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
  JsonView,
  Nothing,
  PageHeading,
  Refresh,
  Status,
} from "@/components/console-ui"
import { bytes } from "@/lib/api"
import { RaftDiscoveryPanel } from "@/components/raft-discovery"
import {
  short,
  useRaft,
  type RaftGroup,
  type RaftInventory,
  type RaftStatus,
} from "@/lib/raft"

export function range(group: RaftGroup) {
  return `[${group.lower ?? "−∞"}, ${group.upper ?? "+∞"})`
}

const stateTone = {
  live: "good",
  reserved: "warning",
  retired: "neutral",
  cancelled: "error",
} as const

export default function RaftTopology() {
  const { fleet = "" } = useParams()
  const status = useRaft<RaftStatus>(fleet, "/status")
  const inventory = useRaft<RaftInventory>(fleet, "/inventory?limit=1024")
  const [namespace, setNamespace] = useState("all")
  const [selected, setSelected] = useState<string | null>(null)
  const data = inventory.data
  const labels = useMemo(
    () => new Map(data?.nodes.map((n) => [n.node, n.label]) ?? []),
    [data]
  )
  const classes = useMemo(
    () => new Map(data?.namespaces.map((n) => [n.namespace_id, n.class]) ?? []),
    [data]
  )
  const groups =
    data?.groups.filter(
      (g) => namespace === "all" || g.namespace_id === namespace
    ) ?? []
  const live = data?.groups.filter((g) => g.state === "live") ?? []
  const cells = live.reduce((sum, g) => sum + (g.local?.cells ?? 0), 0)
  const leaderNode = (group: RaftGroup) => {
    const leader = group.local?.leader
    const replica = group.replicas.find((r) => r.member === leader)
    return replica ? (labels.get(replica.node) ?? short(replica.node)) : null
  }
  const detail = data?.groups.find((g) => g.group === selected)
  return (
    <div className="page-stack">
      <PageHeading
        title="Cell groups"
        description="Namespaces, Raft groups and their replicas from the rooted fleet catalog, with live samples from replicas hosted by the console node."
      >
        <Refresh
          onClick={() => {
            void inventory.refetch()
            void status.refetch()
          }}
          busy={inventory.isFetching || status.isFetching}
        />
      </PageHeading>
      {status.data?.automation_hold ? (
        <Alert>
          <AlertTitle>Automation paused after overlapping failures</AlertTitle>
          <AlertDescription>
            <Link
              className="underline"
              to={`/fleets/${encodeURIComponent(fleet)}/raft/operations`}
            >
              Inspect the affected boots and review status in Raft operations
            </Link>
          </AlertDescription>
        </Alert>
      ) : null}
      <RaftDiscoveryPanel key={fleet} fleet={fleet} />
      <Feedback loading={inventory.isPending} error={inventory.error}>
        {data ? (
          <>
            <div className="metric-grid">
              {[
                {
                  label: "Catalog revision",
                  value: data.observed_revision.toLocaleString(),
                  sub: `Replica separation: ${data.replica_separation.replace("_", " ")}`,
                  icon: Network,
                },
                {
                  label: "Live groups",
                  value: live.length,
                  sub: `${data.groups.length} histories across ${data.namespaces.length} namespaces`,
                  icon: Layers3,
                },
                {
                  label: "Active nodes",
                  value: data.nodes.filter((n) => n.state === "Active").length,
                  sub: `${data.nodes.length} registered nodes`,
                  icon: Server,
                },
                {
                  label: "Sampled cells",
                  value: cells.toLocaleString(),
                  sub: data.live_samples
                    ? "Applied manifests on locally hosted replicas"
                    : "This server has no live observer",
                  icon: Box,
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
            {data.truncated ? (
              <Alert>
                <Layers3 />
                <AlertTitle>Partial group inventory</AlertTitle>
                <AlertDescription>
                  The catalog holds more histories than one response lists.
                </AlertDescription>
              </Alert>
            ) : null}
            <Card>
              <CardHeader>
                <CardTitle>Namespaces</CardTitle>
                <CardDescription>
                  Each compiled namespace binds one cell class to its own range
                  directory of groups.
                </CardDescription>
              </CardHeader>
              <CardContent>
                {data.namespaces.length ? (
                  <Table>
                    <TableHeader>
                      <TableRow>
                        <TableHead>Class</TableHead>
                        <TableHead>Namespace ID</TableHead>
                        <TableHead>Live groups</TableHead>
                        <TableHead>Sampled cells</TableHead>
                        <TableHead>Management</TableHead>
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      {data.namespaces.map((n) => {
                        const own = live.filter(
                          (g) => g.namespace_id === n.namespace_id
                        )
                        return (
                          <TableRow key={n.namespace_id}>
                            <TableCell className="font-medium">
                              <Button
                                variant="link"
                                className="h-auto p-0"
                                onClick={() => setNamespace(n.namespace_id)}
                              >
                                {n.class}
                              </Button>
                            </TableCell>
                            <TableCell className="font-mono text-xs">
                              {short(n.namespace_id)}
                              <CopyValue value={n.namespace_id} />
                            </TableCell>
                            <TableCell>{own.length}</TableCell>
                            <TableCell>
                              {own
                                .reduce((s, g) => s + (g.local?.cells ?? 0), 0)
                                .toLocaleString()}
                            </TableCell>
                            <TableCell>
                              <Status
                                label={n.managed ? "Managed" : "Observed"}
                                tone={n.managed ? "good" : "neutral"}
                              />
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
            <Card>
              <CardHeader>
                <CardTitle>Groups and replicas</CardTitle>
                <CardDescription>
                  Catalog membership with the console node&apos;s replica
                  sample. Leader progress appears only where that replica leads.
                </CardDescription>
                <CardAction>
                  <Select value={namespace} onValueChange={setNamespace}>
                    <SelectTrigger
                      className="w-56"
                      aria-label="Filter by namespace"
                    >
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectGroup>
                        <SelectItem value="all">All namespaces</SelectItem>
                        {data.namespaces.map((n) => (
                          <SelectItem
                            key={n.namespace_id}
                            value={n.namespace_id}
                          >
                            {n.class}
                          </SelectItem>
                        ))}
                      </SelectGroup>
                    </SelectContent>
                  </Select>
                </CardAction>
              </CardHeader>
              <CardContent>
                {groups.length ? (
                  <Table>
                    <TableHeader>
                      <TableRow>
                        <TableHead>Namespace</TableHead>
                        <TableHead>Group</TableHead>
                        <TableHead>Range</TableHead>
                        <TableHead>State</TableHead>
                        <TableHead>Leader</TableHead>
                        <TableHead>Term</TableHead>
                        <TableHead>Applied / committed</TableHead>
                        <TableHead>Cells</TableHead>
                        <TableHead>Size</TableHead>
                        <TableHead>Replicas</TableHead>
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      {groups.map((g) => (
                        <TableRow
                          key={`${g.group}-${g.incarnation}`}
                          data-state={
                            selected === g.group ? "selected" : undefined
                          }
                          className="cursor-pointer"
                          onClick={() =>
                            setSelected(selected === g.group ? null : g.group)
                          }
                        >
                          <TableCell>
                            {classes.get(g.namespace_id) ??
                              short(g.namespace_id)}
                          </TableCell>
                          <TableCell className="font-mono text-xs">
                            {short(g.group)}
                          </TableCell>
                          <TableCell className="font-mono text-xs">
                            {range(g)}
                          </TableCell>
                          <TableCell>
                            <Status label={g.state} tone={stateTone[g.state]} />
                          </TableCell>
                          <TableCell>{leaderNode(g) ?? "—"}</TableCell>
                          <TableCell>{g.local?.term ?? "—"}</TableCell>
                          <TableCell>
                            {g.local
                              ? `${g.local.applied} / ${g.local.committed}`
                              : "—"}
                          </TableCell>
                          <TableCell>
                            {g.local && g.state === "live" ? (
                              <Link
                                className="text-link"
                                to={`../../cells?group=${g.group}`}
                                onClick={(e) => e.stopPropagation()}
                              >
                                {g.local.cells}
                              </Link>
                            ) : (
                              (g.local?.cells ?? "—")
                            )}
                          </TableCell>
                          <TableCell>
                            {g.local?.logical_bytes != null
                              ? bytes(g.local.logical_bytes)
                              : "—"}
                          </TableCell>
                          <TableCell>
                            <div className="flex flex-wrap gap-1">
                              {g.replicas.map((r) => (
                                <Badge
                                  key={r.member}
                                  variant={
                                    r.recent_active === false
                                      ? "destructive"
                                      : "outline"
                                  }
                                  title={`member ${r.member}${r.matched != null ? ` · matched ${r.matched}` : ""}`}
                                >
                                  {g.local?.leader === r.member ? (
                                    <Crown data-icon="inline-start" />
                                  ) : null}
                                  {labels.get(r.node) ?? short(r.node)}
                                  {r.voter ? "" : " (learner)"}
                                </Badge>
                              ))}
                            </div>
                          </TableCell>
                        </TableRow>
                      ))}
                    </TableBody>
                  </Table>
                ) : (
                  <Nothing description="No group history matches this namespace." />
                )}
              </CardContent>
            </Card>
            {detail ? (
              <Card>
                <CardHeader>
                  <CardTitle>
                    {classes.get(detail.namespace_id) ?? "Group"}{" "}
                    {short(detail.group)}
                  </CardTitle>
                  <CardDescription>
                    Range {range(detail)} · epoch {detail.epoch}
                    {detail.closed_by
                      ? ` · closed by ${short(detail.closed_by)}`
                      : ""}
                  </CardDescription>
                </CardHeader>
                <CardContent className="space-y-4">
                  <Table>
                    <TableHeader>
                      <TableRow>
                        <TableHead>Member</TableHead>
                        <TableHead>Node</TableHead>
                        <TableHead>Role</TableHead>
                        <TableHead>Matched index</TableHead>
                        <TableHead>Recently active</TableHead>
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      {detail.replicas.map((r) => (
                        <TableRow key={r.member}>
                          <TableCell>{r.member}</TableCell>
                          <TableCell>
                            {labels.get(r.node) ?? short(r.node)}
                          </TableCell>
                          <TableCell>
                            {detail.local?.leader === r.member
                              ? "Leader"
                              : r.voter
                                ? "Voter"
                                : "Learner"}
                          </TableCell>
                          <TableCell>{r.matched ?? "Not sampled"}</TableCell>
                          <TableCell>
                            {r.recent_active == null
                              ? "Not sampled"
                              : r.recent_active
                                ? "Yes"
                                : "No"}
                          </TableCell>
                        </TableRow>
                      ))}
                    </TableBody>
                  </Table>
                  {detail.local ? (
                    <dl className="detail-grid">
                      <dt>Local replica</dt>
                      <dd>
                        member {detail.local.member} · {detail.local.role}
                        {detail.local.ready ? " · ready" : " · not ready"}
                      </dd>
                      <dt>Persisted / retained</dt>
                      <dd>
                        {detail.local.persisted} ·{" "}
                        {detail.local.retained_entries} entries after checkpoint
                      </dd>
                      <dt>Membership revision</dt>
                      <dd>{detail.local.membership_revision}</dd>
                      <dt>Largest cell</dt>
                      <dd>
                        {detail.local.largest_cell
                          ? `${detail.local.largest_cell} (${bytes(detail.local.largest_cell_bytes)})`
                          : "—"}
                      </dd>
                      <dt>Hottest writer</dt>
                      <dd>{detail.local.hot_cell ?? "—"}</dd>
                      <dt>Archive lag</dt>
                      <dd>
                        {detail.local.archive_lag_entries != null
                          ? `${detail.local.archive_lag_entries} entries`
                          : "Not reported"}
                      </dd>
                    </dl>
                  ) : (
                    <Nothing
                      title="No local replica"
                      description="The console node hosts no replica of this group, so no live sample is available."
                    />
                  )}
                  <JsonView value={detail} />
                </CardContent>
              </Card>
            ) : null}
          </>
        ) : null}
      </Feedback>
    </div>
  )
}
