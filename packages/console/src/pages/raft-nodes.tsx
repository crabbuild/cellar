// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { useEffect, useRef } from "react"
import { useParams, useSearchParams } from "react-router-dom"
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
import { RaftAction, RaftRead } from "@/components/raft-action"
import { newId } from "@/lib/ids"
import {
  catalogFact,
  nodeTone,
  short,
  useRaft,
  type RaftInventory,
  type RaftNode,
} from "@/lib/raft"

export default function RaftNodes() {
  const { fleet = "" } = useParams()
  const inventory = useRaft<RaftInventory>(fleet, "/inventory?limit=1024")
  const [search, setSearch] = useSearchParams()
  const selected = search.get("node")
  const data = inventory.data
  const node = data?.nodes.find((n) => n.node === selected)
  return (
    <div className="page-stack">
      <PageHeading
        title="Raft nodes"
        description="Rooted host enrollment, capacity and lifecycle. Registration grants no votes; only active nodes receive replicas."
      >
        {data ? (
          <RaftAction
            fleet={fleet}
            label="Register node"
            icon={<Plus data-icon="inline-start" />}
            title="Register a node"
            description="Enrol a trusted host identity. The node must then boot, be qualified with a capacity attestation and be activated before it can hold replicas."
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
                server_name: "node-4.cellar.internal",
                capability_digest: "",
                storage_instance: null,
              },
            })}
          />
        ) : null}
        <Refresh
          onClick={() => void inventory.refetch()}
          busy={inventory.isFetching}
        />
      </PageHeading>
      <Feedback query={inventory}>
        {data ? (
          <Card>
            <CardHeader>
              <CardTitle>Enrolled nodes</CardTitle>
              <CardDescription>
                Catalog revision {data.observed_revision.toLocaleString()}.
                Select a node to inspect it and run lifecycle operations.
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
                    {data.nodes.map((n) => (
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
          />
        ) : null}
      </Feedback>
    </div>
  )
}

function NodeControls({
  fleet,
  node,
  inventory,
}: {
  fleet: string
  node: RaftNode
  inventory: RaftInventory
}) {
  const card = useRef<HTMLDivElement>(null)
  // It opens below a list that can be long.
  useEffect(() => {
    card.current?.scrollIntoView({ block: "nearest" })
    card.current?.focus({ preventScroll: true })
  }, [])
  const path = (suffix: string) => `/nodes/${node.node}${suffix}`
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
        <section className="space-y-2">
          <h3 className="text-sm font-medium">Capacity</h3>
          <div className="flex flex-wrap gap-2">
            <RaftAction
              fleet={fleet}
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
              fleet={fleet}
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
          <div className="flex flex-wrap gap-2">
            <RaftAction
              fleet={fleet}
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
              disabled={!node.process}
            />
            <RaftAction
              fleet={fleet}
              label="Maintenance step"
              icon={<CirclePower data-icon="inline-start" />}
              title="Advance maintenance"
              description={
                <>
                  Choose <code>stop</code>, <code>return</code> (with the next
                  process generation) or <code>resume</code> (with a capacity
                  attestation) for the operation shown on this node.
                </>
              }
              permission="fleet_maintenance"
              path={path("/maintenance-actions")}
              facts={facts}
              template={() => ({
                action: "stop",
                operation: operation(),
                expected_process: node.process,
                stop_id: newId(),
              })}
              disabled={!node.operation}
            />
            <RaftAction
              fleet={fleet}
              label="Cancel maintenance"
              icon={<Ban data-icon="inline-start" />}
              title="Cancel maintenance"
              description="Cancel the planned maintenance fence. Use the fence ID from the maintenance status."
              permission="fleet_cancel"
              path={path("/cancel-maintenance")}
              facts={facts}
              template={() => ({ operation: operation(), fence_id: "" })}
              disabled={!node.operation}
            />
          </div>
        </section>
        <section className="space-y-2">
          <h3 className="text-sm font-medium">Evacuation and removal</h3>
          <div className="flex flex-wrap gap-2">
            <RaftAction
              fleet={fleet}
              label="Evacuate"
              icon={<LogOut data-icon="inline-start" />}
              title="Evacuate node"
              description="Exclude this node from placement and move every replica it holds to the remaining active nodes."
              permission="fleet_evacuate"
              path={path("/evacuate")}
              facts={facts}
              template={() => operation(newId())}
              destructive
              disabled={node.state !== "Active"}
            />
            <RaftAction
              fleet={fleet}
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
              disabled={!node.operation}
            />
            <RaftAction
              fleet={fleet}
              label="Prepare removal"
              icon={<ShieldCheck data-icon="inline-start" />}
              title="Prepare removal"
              description="Verify that the evacuated node holds no needed replica and finalize it for a guarded stop."
              permission="fleet_remove"
              path={path("/prepare-removal")}
              facts={facts}
              template={() => operation()}
              disabled={!node.operation}
            />
            <RaftAction
              fleet={fleet}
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
              disabled={!node.operation}
            />
            <RaftAction
              fleet={fleet}
              label="Remove"
              icon={<Trash2 data-icon="inline-start" />}
              title="Remove node"
              description="Permanently retire the stopped node's identity. Supply the stop ID from the stop receipt."
              permission="fleet_remove"
              path={path("/remove")}
              facts={facts}
              template={() => ({ operation: operation(), stop_id: "" })}
              destructive
              disabled={!node.operation}
            />
          </div>
        </section>
      </CardContent>
    </Card>
  )
}
