// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useMemo, useState } from "react"
import { Link, useParams, useSearchParams } from "react-router-dom"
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
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from "@/components/ui/sheet"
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
  selectorHeader,
  Status,
} from "@/components/console-ui"
import { Metrics } from "@/components/attention"
import { bytes, fleetPath, useApi, type Node, type Page } from "@/lib/api"
import { RaftDiscoveryPanel } from "@/components/raft-discovery"
import {
  lostLease,
  sampledTotal,
  short,
  useRaft,
  type RaftGroup,
  type RaftInventory,
  type RaftSample,
  type RaftStatus,
} from "@/lib/raft"
import { counted, words } from "@/lib/status"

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
  // Only a leader says which of its followers answer, so the lease is what shows
  // that a replica of another group is down.
  const leases = useApi<Page<Node>>(fleetPath(fleet, "/nodes?limit=100"), {
    live: true,
  })
  const [namespace, setNamespace] = useState("all")
  const [search, setSearch] = useSearchParams()
  const selected = search.get("group")
  const open = (group: string | null) =>
    setSearch(group ? { group } : {}, { replace: true })
  const data = inventory.data
  const lost = new Set(
    data?.nodes.filter(lostLease(leases.data)).map((n) => n.node)
  )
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
  const cells = data ? sampledTotal(data, live, (s) => s.cells) : null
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
            void leases.refetch()
          }}
          busy={inventory.isFetching || status.isFetching || leases.isFetching}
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
      <Feedback query={inventory}>
        {data ? (
          <>
            <Metrics
              items={[
                {
                  label: "Catalog revision",
                  value: data.observed_revision.toLocaleString(),
                  note: `Replicas on separate ${data.replica_separation.replace("_", " ")}`,
                  icon: Network,
                },
                {
                  label: "Live groups",
                  value: live.length.toLocaleString(),
                  note: `Of ${data.groups.length.toLocaleString()} recorded, in ${counted(data.namespaces.length, "namespace")}`,
                  icon: Layers3,
                },
                {
                  label: "Active nodes",
                  value: data.nodes
                    .filter((n) => n.state === "Active")
                    .length.toLocaleString(),
                  note: `Of ${data.nodes.length} in the fleet catalog`,
                  icon: Server,
                },
                {
                  label: "Sampled cells",
                  value: cells?.toLocaleString() ?? "Not reported",
                  note: !data.live_samples
                    ? "The console node has no live observer"
                    : cells === null
                      ? "The console node hosts none of these groups"
                      : "On the console node’s replicas",
                  icon: Box,
                },
              ]}
            />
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
                        const ownCells = sampledTotal(data, own, (s) => s.cells)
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
                              <span className="inline-flex items-center gap-1">
                                {short(n.namespace_id)}
                                <CopyValue value={n.namespace_id} />
                              </span>
                            </TableCell>
                            <TableCell>{own.length}</TableCell>
                            <TableCell>
                              {ownCells?.toLocaleString() ?? "—"}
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
              <CardHeader className={selectorHeader.header}>
                <CardTitle>Groups and replicas</CardTitle>
                <CardDescription>
                  Catalog membership with the console node&apos;s replica
                  sample. Leader progress appears only where that replica leads.
                </CardDescription>
                <CardAction className={selectorHeader.action}>
                  <Select value={namespace} onValueChange={setNamespace}>
                    <SelectTrigger
                      className={`w-56 ${selectorHeader.trigger}`}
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
                        <TableHead>State</TableHead>
                        <TableHead>Leader</TableHead>
                        <TableHead>Applied / committed</TableHead>
                        <TableHead>Cells</TableHead>
                        <TableHead>Replicas</TableHead>
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      {groups.map((g) => (
                        <TableRow key={`${g.group}-${g.incarnation}`}>
                          <TableCell>
                            {classes.get(g.namespace_id) ??
                              short(g.namespace_id)}
                          </TableCell>
                          <TableCell>
                            <Button
                              variant="link"
                              className="h-auto p-0 font-mono text-xs"
                              aria-label={`Open group ${short(g.group)}`}
                              onClick={() => open(g.group)}
                            >
                              {short(g.group)}
                            </Button>
                            <div className="font-mono text-xs text-muted-foreground">
                              {range(g)}
                            </div>
                          </TableCell>
                          <TableCell>
                            <Status
                              label={words(g.state)}
                              tone={stateTone[g.state]}
                            />
                          </TableCell>
                          <TableCell>
                            {leaderNode(g) ??
                              (g.state === "live" &&
                              g.local?.leader === null ? (
                                <Status label="No leader" tone="error" />
                              ) : (
                                "—"
                              ))}
                            {g.local ? (
                              <div className="text-xs text-muted-foreground">
                                term {g.local.term}
                              </div>
                            ) : null}
                          </TableCell>
                          <TableCell>
                            {g.local
                              ? `${g.local.applied.toLocaleString()} / ${g.local.committed.toLocaleString()}`
                              : "—"}
                          </TableCell>
                          <TableCell>
                            {g.local && g.state === "live" ? (
                              <Link
                                className="text-link"
                                to={`../../cells?group=${g.group}`}
                              >
                                {g.local.cells.toLocaleString()}
                              </Link>
                            ) : (
                              (g.local?.cells.toLocaleString() ?? "—")
                            )}
                            {g.local?.logical_bytes != null ? (
                              <div className="text-xs text-muted-foreground">
                                {bytes(g.local.logical_bytes)}
                              </div>
                            ) : null}
                          </TableCell>
                          <TableCell>
                            <div className="flex flex-wrap gap-1">
                              {g.replicas.map((r) => {
                                const label =
                                  labels.get(r.node) ?? short(r.node)
                                const down = lost.has(r.node)
                                return (
                                  <Badge
                                    key={r.member}
                                    variant={
                                      down || r.recent_active === false
                                        ? "destructive"
                                        : "outline"
                                    }
                                    title={`member ${r.member}${r.matched != null ? ` · matched ${r.matched}` : ""}`}
                                  >
                                    {g.local?.leader === r.member ? (
                                      <Crown data-icon="inline-start" />
                                    ) : null}
                                    {label}
                                    {r.voter ? "" : " (learner)"}
                                    {down
                                      ? " (lease expired)"
                                      : r.recent_active === false
                                        ? " (not active)"
                                        : ""}
                                  </Badge>
                                )
                              })}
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
            <Sheet
              open={detail !== undefined}
              onOpenChange={(shown) => {
                if (!shown) open(null)
              }}
            >
              <SheetContent className="resource-detail-sheet">
                {detail ? (
                  <GroupDetails
                    group={detail}
                    namespace={classes.get(detail.namespace_id)}
                    label={(node) => labels.get(node) ?? short(node)}
                    lost={lost}
                  />
                ) : null}
              </SheetContent>
            </Sheet>
          </>
        ) : null}
      </Feedback>
    </div>
  )
}

/** What a replica knows of its group. Only a leader admits work, so only a
 * leader is ready or not; any other replica follows one, or knows of none. */
function standing({ leader, role, ready }: RaftSample) {
  if (leader === null) return "no leader"
  if (role !== "leader") return `follows member ${leader}`
  return ready ? "ready" : "not ready"
}

function GroupDetails({
  group,
  namespace,
  label,
  lost,
}: {
  group: RaftGroup
  namespace?: string
  label: (node: string) => string
  /** The IDs of the nodes that lost their lease. */
  lost: Set<string>
}) {
  const { local } = group
  return (
    <>
      <SheetHeader>
        <SheetTitle>
          {namespace ?? "Group"} {short(group.group)}
        </SheetTitle>
        <SheetDescription>
          Range {range(group)} · epoch {group.epoch}
          {group.closed_by ? ` · closed by ${short(group.closed_by)}` : ""}
        </SheetDescription>
      </SheetHeader>
      <div className="resource-detail-body">
        <dl className="detail-grid">
          <dt>State</dt>
          <dd>
            <Status label={words(group.state)} tone={stateTone[group.state]} />
          </dd>
          <dt>Group ID</dt>
          <dd className="flex items-center gap-1">
            <code className="break-all">{group.group}</code>
            <CopyValue value={group.group} />
          </dd>
        </dl>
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
            {group.replicas.map((r) => (
              <TableRow key={r.member}>
                <TableCell>{r.member}</TableCell>
                <TableCell>
                  <div className="flex flex-wrap items-center gap-1">
                    {label(r.node)}
                    {lost.has(r.node) ? (
                      <Status label="Lease expired" tone="error" />
                    ) : null}
                  </div>
                </TableCell>
                <TableCell>
                  {local?.leader === r.member
                    ? "Leader"
                    : r.voter
                      ? "Voter"
                      : "Learner"}
                </TableCell>
                <TableCell>
                  {r.matched?.toLocaleString() ?? "Not sampled"}
                </TableCell>
                <TableCell>
                  {r.recent_active == null ? (
                    "Not sampled"
                  ) : (
                    <Status
                      label={r.recent_active ? "Yes" : "No"}
                      tone={r.recent_active ? "good" : "error"}
                    />
                  )}
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
        {local ? (
          <dl className="detail-grid">
            <dt>Replica of the console node</dt>
            <dd>
              Member {local.member} · {local.role} · {standing(local)}
            </dd>
            <dt>Persisted / retained</dt>
            <dd>
              {local.persisted.toLocaleString()} ·{" "}
              {local.retained_entries.toLocaleString()} entries after checkpoint
            </dd>
            <dt>Membership revision</dt>
            <dd>{local.membership_revision}</dd>
            <dt>Largest cell</dt>
            <dd>
              {local.largest_cell
                ? `${local.largest_cell} (${bytes(local.largest_cell_bytes)})`
                : "—"}
            </dd>
            <dt>Hottest writer</dt>
            <dd>{local.hot_cell ?? "—"}</dd>
            <dt>Archive lag</dt>
            <dd>
              {local.archive_lag_entries != null
                ? `${local.archive_lag_entries.toLocaleString()} entries`
                : "Not reported"}
            </dd>
          </dl>
        ) : (
          <Nothing
            title="No live sample"
            description="The console node hosts no replica of this group."
          />
        )}
        <JsonView value={group} />
      </div>
    </>
  )
}
