// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { Fragment } from "react"
import { useMutation } from "@tanstack/react-query"
import { useParams, useSearchParams } from "react-router-dom"
import { Radio } from "lucide-react"
import { toast } from "sonner"
import { NodeEvents } from "@/components/cell-events"
import {
  CopyValue,
  Feedback,
  JsonView,
  Nothing,
  PageHeading,
  Refresh,
  Time,
} from "@/components/console-ui"
import { NodeCells } from "@/components/node-cells"
import { NodeControls } from "@/components/node-controls"
import { cpu, NodeConditions } from "@/components/node-health"
import { Button } from "@/components/ui/button"
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card"
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs"
import { bytes, fleetPath, request, useApi, type Node } from "@/lib/api"
import { useCan, useSession } from "@/lib/session"
import { nodeConditions, sentence } from "@/lib/status"

export default function NodePage() {
  const { fleet = "", id = "" } = useParams()
  const can = useCan(fleet)
  const [params, setParams] = useSearchParams()
  const data = useApi<Node>(
    fleetPath(fleet, `/nodes/${encodeURIComponent(id)}`),
    { live: true }
  )
  const node = data.data
  return (
    <div className="page-stack">
      <PageHeading
        title={id}
        description="What this node last reported about itself, and the controls that act on it."
        back={{
          to: `/fleets/${encodeURIComponent(fleet)}/nodes`,
          label: "Nodes",
        }}
      >
        <CopyValue value={id} />
        <Refresh
          live
          onClick={() => void data.refetch()}
          busy={data.isFetching}
        />
      </PageHeading>
      <Feedback query={data}>
        {node ? (
          <Tabs
            value={params.get("tab") ?? "overview"}
            onValueChange={(tab) => setParams({ tab })}
          >
            <TabsList variant="line">
              <TabsTrigger value="overview">Overview</TabsTrigger>
              <TabsTrigger value="events">Event activity</TabsTrigger>
              <TabsTrigger value="observation">Raw record</TabsTrigger>
            </TabsList>
            <TabsContent value="overview" className="page-stack">
              {/* An answer about one process may not show under another. */}
              <Fragment key={`${node.id}@${node.generation}`}>
                <Condition
                  fleet={fleet}
                  node={node}
                  observedAt={data.dataUpdatedAt}
                />
                <Load node={node} />
                {node.load.linux_runtime ? (
                  <LinuxLoad load={node.load.linux_runtime} />
                ) : null}
                <NodeControls fleet={fleet} node={node} />
                <NodeCells fleet={fleet} node={node} />
              </Fragment>
            </TabsContent>
            <TabsContent value="events">
              {can("data_read") ? (
                <NodeEvents
                  key={`${fleet}:${node.id}:${node.generation}`}
                  fleet={fleet}
                  node={node}
                />
              ) : (
                <Nothing
                  title="Event inspection requires data access"
                  description="Ask your console administrator for data_read access to this fleet."
                />
              )}
            </TabsContent>
            <TabsContent value="observation">
              <JsonView value={node} />
            </TabsContent>
          </Tabs>
        ) : null}
      </Feedback>
    </div>
  )
}

function Condition({
  fleet,
  node,
  observedAt,
}: {
  fleet: string
  node: Node
  observedAt: number
}) {
  const { token } = useSession()
  const probe = useMutation({
    mutationFn: () =>
      request(
        token,
        fleetPath(fleet, `/nodes/${encodeURIComponent(node.id)}/probe`),
        { method: "POST" }
      ),
  })
  return (
    <Card>
      <CardHeader>
        <CardTitle>Condition</CardTitle>
        <CardDescription>
          From the lease that the node renews in the bucket. A probe asks the
          node itself.
        </CardDescription>
        <CardAction>
          <Button
            variant="outline"
            disabled={probe.isPending}
            onClick={() =>
              // Not after the operator left, because it speaks of this node.
              probe.mutate(undefined, {
                onSuccess: () =>
                  toast.success(
                    "Signed probe confirmed this node is reachable"
                  ),
                onError: (error) =>
                  toast.error("The signed probe failed", {
                    description: `Error: ${sentence(error.message)}`,
                  }),
              })
            }
          >
            <Radio data-icon="inline-start" />
            {probe.isPending ? "Probing…" : "Run signed probe"}
          </Button>
        </CardAction>
      </CardHeader>
      <CardContent>
        <NodeConditions conditions={nodeConditions(node, observedAt)} />
        <dl className="detail-grid mt-5">
          <dt>Lease expires</dt>
          <dd>
            <Time value={node.lease_expires_at} />
          </dd>
          <dt>Process generation</dt>
          <dd>
            <code>{node.generation}</code>
          </dd>
          <dt>Advertised address</dt>
          <dd>{node.address}</dd>
          <dt>Balancing</dt>
          <dd>
            {node.load.rebalance_paused == null
              ? "Not reported"
              : node.load.rebalance_paused
                ? "Paused here, which stops it in the whole fleet"
                : "Not paused by this node"}
          </dd>
        </dl>
      </CardContent>
    </Card>
  )
}

function Load({ node: { load } }: { node: Node }) {
  // Hosts count their files on Linux only. A limit beyond any count is no limit.
  const files = load.open_fds
    ? {
        open: load.open_fds,
        limit: Number.isSafeInteger(load.fd_limit) ? load.fd_limit : undefined,
      }
    : null
  return (
    <Card>
      <CardHeader>
        <CardTitle>Load</CardTitle>
        <CardDescription>
          Reported <Time value={load.sampled_ms} relative fallback="never" />.
          These are the latest figures. Use your own telemetry for their
          history.
        </CardDescription>
      </CardHeader>
      <CardContent>
        <dl className="detail-grid">
          <dt>Owned cells</dt>
          <dd>{load.owned_cells?.toLocaleString() ?? "Not reported"}</dd>
          <dt>Resident cells</dt>
          <dd>{load.resident_cells.toLocaleString()} in memory</dd>
          <dt>Waiting to start</dt>
          <dd>{load.restoring.toLocaleString()} cells</dd>
          {load.shed_cells === undefined ? null : (
            <>
              <dt>Evicted under pressure</dt>
              <dd>{load.shed_cells.toLocaleString()} since the start</dd>
            </>
          )}
          <dt>Memory · RSS</dt>
          <dd>{bytes(load.rss_bytes)}</dd>
          {load.cgroup_working_set_bytes == null ? null : (
            <>
              <dt>Container working set</dt>
              <dd>{bytes(load.cgroup_working_set_bytes)}</dd>
            </>
          )}
          <dt>CPU</dt>
          <dd>{cpu(load)} · 100% is one busy core</dd>
          {files ? (
            <>
              <dt>Open files</dt>
              <dd>
                {files.open.toLocaleString()}
                {files.limit ? (
                  <>
                    {" "}
                    of {files.limit.toLocaleString()}
                    <div className="placement-track" aria-hidden>
                      <div
                        style={{
                          width: `${Math.min(100, (files.open / files.limit) * 100)}%`,
                        }}
                      />
                    </div>
                  </>
                ) : (
                  " · no limit"
                )}
              </dd>
            </>
          ) : null}
          {load.host_websockets === undefined ? null : (
            <>
              <dt>Open WebSockets</dt>
              <dd>{load.host_websockets.toLocaleString()}</dd>
            </>
          )}
          {load.placement_weight == null ? null : (
            <>
              <dt>Placement weight</dt>
              <dd>
                {load.placement_weight.toLocaleString()} · its share of cells,
                relative to the other nodes
              </dd>
            </>
          )}
        </dl>
      </CardContent>
    </Card>
  )
}

/** The mean of a total in microseconds, or a dash before the first one. */
function mean(total: number, count: number) {
  return count ? `${(total / count / 1000).toFixed(1)} ms` : "—"
}

function LinuxLoad({
  load,
}: {
  load: NonNullable<Node["load"]["linux_runtime"]>
}) {
  const facts: [string, string][] = [
    ["Linux guests / vCPUs", `${load.guests} / ${load.vcpus}`],
    ["Linux reserved memory", bytes(load.memory_bytes)],
    ["Of which checkpoints", bytes(load.checkpoint_bytes)],
    ["Refusals / CPU stops", `${load.refusals} / ${load.cpu_interruptions}`],
    [
      "Sandbox calls in flight / finished",
      `${load.sandbox_in_flight} / ${load.sandbox_finished}`,
    ],
    [
      "Mean sandbox call time",
      mean(load.sandbox_elapsed_us, load.sandbox_finished),
    ],
    [
      "Nonzero exits / fenced or missing",
      `${load.sandbox_nonzero} / ${load.sandbox_fenced}`,
    ],
    [
      "Sandbox errors / dropped calls",
      `${load.sandbox_errors} / ${load.sandbox_dropped}`,
    ],
    ["Workspace commits / forks", `${load.commits} / ${load.forks}`],
    [
      "RAM read / reused",
      `${bytes(load.bytes_read)} / ${bytes(load.bytes_reused)}`,
    ],
    ["Mean capture", mean(load.capture_us, load.commits)],
  ]
  return (
    <Card>
      <CardHeader>
        <CardTitle>Linux sandboxes</CardTitle>
        <CardDescription>
          Guests are the ones running now. Counts cover the life of this
          process.
        </CardDescription>
      </CardHeader>
      <CardContent>
        <dl className="detail-grid">
          {facts.flatMap(([label, value]) => [
            <dt key={label}>{label}</dt>,
            <dd key={`${label}:`}>{value}</dd>,
          ])}
        </dl>
      </CardContent>
    </Card>
  )
}
