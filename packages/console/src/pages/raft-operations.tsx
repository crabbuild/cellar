// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useState } from "react"
import { useParams } from "react-router-dom"
import { Ban, Moon, Play, Search, Sprout, Sun, Workflow } from "lucide-react"
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert"
import { Button } from "@/components/ui/button"
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card"
import { Field, FieldGroup, FieldLabel } from "@/components/ui/field"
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
  Feedback,
  JsonView,
  Nothing,
  PageHeading,
  Refresh,
  Status,
  ToneIcon,
} from "@/components/console-ui"
import {
  RaftAction,
  RaftRead,
  RaftRequests,
  RaftUnsettled,
} from "@/components/raft-action"
import { newId } from "@/lib/ids"
import {
  byLabel,
  catalogFact,
  short,
  smallestKeepSet,
  unqualified,
  useRaft,
  type RaftController,
  type RaftInventory,
  type RaftOperation,
  type RaftPendingPark,
  type RaftStatus,
} from "@/lib/raft"
import { useSession } from "@/lib/session"
import { ago, elapsed, useNow } from "@/lib/time"
import { useKept } from "@/lib/workspaces"
import { range } from "@/pages/raft-topology"

const lookups = {
  operation: ["Topology operation", (id: string) => `/operations/${id}`],
  movements: [
    "Operation movements",
    (id: string) => `/operations/${id}/movements`,
  ],
  evacuation: ["Evacuation", (id: string) => `/evacuations/${id}`],
  maintenance: ["Maintenance", (id: string) => `/maintenance/${id}`],
} as const
type Lookup = keyof typeof lookups

/** The fewest nodes that a topology operation may keep. */

/** In the order of the runbook. `setup-child` runs once more before
 * `verify-child-archives`. */
const transitionSteps = [
  "admit",
  "prepare",
  "authorize-seal",
  "seal-source",
  "capture-source",
  "setup-child",
  "verify-archive",
  "publish",
  "activate",
  "verify-child-archives",
  "retire-source",
  "resume",
] as const

/** What a step's request adds to the envelope. The server refuses any field
 * that the step does not take, so each step names its own. */
function stepFields(
  step: (typeof transitionSteps)[number],
  revision: number,
  group: { group_id: string; incarnation_id: string },
  cls: string
) {
  const plan = { plan_digest: "" }
  const unnamed = { group_id: "", incarnation_id: "" }
  switch (step) {
    case "admit":
      return {
        expected_fleet_revision: revision,
        expected_directory_digest: "",
        class: cls,
        partition: { split: { parent: group, pivot_cell: "" } },
        children: [],
      }
    case "authorize-seal":
      return { ...plan, preparation_digest: "" }
    case "seal-source":
    case "retire-source":
    case "capture-source":
      return { ...plan, source: group }
    case "setup-child":
      return { ...plan, child: unnamed, step: "install" }
    case "publish":
      return { ...plan, archive_digest: "" }
    case "activate":
      return { ...plan, ...unnamed }
    case "resume":
      return {
        ...plan,
        expected_revision: revision,
        step: "confirm_children",
      }
    default:
      return plan
  }
}

export default function RaftOperations() {
  const { fleet = "" } = useParams()
  return (
    <RaftRequests fleet={fleet}>
      <FleetWork fleet={fleet} />
    </RaftRequests>
  )
}

function FleetWork({ fleet }: { fleet: string }) {
  const status = useRaft<RaftStatus>(fleet, "/status", { live: true })
  const inventory = useRaft<RaftInventory>(fleet, "/inventory?limit=1024")
  const data = inventory.data
  return (
    <div className="page-stack">
      <PageHeading
        title="Raft operations"
        description="Rooted topology operations, node lifecycle progress and namespace group workflows. Every mutation is audited and names its expected catalog revision."
      >
        <Refresh
          onClick={() => {
            void status.refetch()
            void inventory.refetch()
          }}
          busy={status.isFetching || inventory.isFetching}
        />
      </PageHeading>
      <RaftUnsettled />
      {data?.pending_park ? (
        <UnfinishedPark inventory={data} park={data.pending_park} />
      ) : null}
      <Feedback query={status}>
        {status.data ? (
          <TopologyStatus
            status={status.data}
            inventory={data}
            received={status.dataUpdatedAt}
          />
        ) : null}
      </Feedback>
      <LookupCard fleet={fleet} />
      {data ? <NamespaceWork fleet={fleet} inventory={data} /> : null}
    </div>
  )
}

function OperationSummary({ value }: { value: RaftOperation }) {
  return (
    <dl className="detail-grid">
      <dt>Operation</dt>
      <dd className="font-mono text-xs">{value.operation_id}</dd>
      <dt>Phase</dt>
      <dd>
        <Status
          label={value.phase}
          tone={
            value.converged ? "good" : value.terminal ? "neutral" : "warning"
          }
        />
      </dd>
      <dt>Principal</dt>
      <dd>{value.principal}</dd>
      <dt>Keep set</dt>
      <dd>{value.keep.map(short).join(", ")}</dd>
      <dt>Admitted movements</dt>
      <dd>{value.admitted_movements}</dd>
      <dt>Applied / observed revision</dt>
      <dd>
        {value.applied_revision} / {value.observed_revision}
      </dd>
    </dl>
  )
}

/** A park holds the fleet's one disruption slot until it settles. The plan may be
 * lost with a reload, so the wake is built from what the fleet kept of it. */
function UnfinishedPark({
  inventory,
  park,
}: {
  inventory: RaftInventory
  park: RaftPendingPark
}) {
  const { session } = useSession()
  const { group_id } = park.group
  const cls =
    inventory.namespaces.find((n) => n.namespace_id === park.namespace_id)
      ?.class ?? short(park.namespace_id)
  const mine = session.user === park.principal
  return (
    <Alert>
      <ToneIcon tone="warning" />
      <AlertTitle>A group park is not finished</AlertTitle>
      <AlertDescription className="space-y-3">
        <p>
          The park of group {short(group_id)} in {cls} holds up the fleet: until
          it ends, the fleet refuses maintenance, evacuation, topology changes
          and other parks. Waking the group ends it.
          {mine
            ? ""
            : ` Only ${park.principal}, who asked for the park, can wake it.`}
        </p>
        <RaftAction
          label="Wake this group"
          icon={<Sun data-icon="inline-start" />}
          title={`Group ${short(group_id)}: wake`}
          description="Waking restores the group from its archive and ends the park."
          permission="fleet_topology"
          path={`/namespaces/${park.namespace_id}/parks/${park.operation_id}/wake`}
          facts={[
            ["Group", group_id],
            ["Namespace", `${cls} (${park.namespace_id})`],
            ["Operation", park.operation_id],
            catalogFact(inventory),
          ]}
          disabled={!mine}
          template={() => ({
            catalog_id: inventory.catalog_id,
            namespace_id: park.namespace_id,
            operation_id: park.operation_id,
            request_id: park.request_id,
            group: park.group,
            settlement_request_id: newId(),
            expected_revision: park.expected_revision,
          })}
        />
      </AlertDescription>
    </Alert>
  )
}

function ControllerSnapshot({
  view,
  received,
}: {
  view: RaftController
  received: number
}) {
  const now = useNow()
  const { repair, witness } = view
  const age = view.request_ms + Math.max(0, now - received)
  const stale =
    !view.matches_control ||
    view.round_age_ms === null ||
    view.round_age_ms + age > 5000
  return (
    <section aria-label="Direct probes" className="space-y-2 text-sm">
      <div className="flex flex-wrap items-center gap-2">
        <h3 className="font-medium">Direct probes</h3>
        <span className="text-muted-foreground">
          Observer {short(view.observer)} · revision {view.probe_revision} ·
          received {ago(received, now)}
        </span>
      </div>
      {stale ? (
        <p>
          Probe evidence is stale or incomplete. Refresh the status and check
          the controller before investigating peers.
        </p>
      ) : (
        <>
          <p>
            {view.active_peers} active peers · {view.healthy} healthy ·{" "}
            {view.suspect} suspect · {view.unavailable} unavailable ·{" "}
            {view.unknown} unknown
          </p>
          {witness && witness.age_ms + age <= 5000 ? (
            <p>
              Witness {short(witness.witness)} recorded {witness.failures}{" "}
              direct failures for {short(witness.target)}. The sample was{" "}
              {elapsed(witness.age_ms)} old at collection.
            </p>
          ) : null}
          {view.clean_elapsed_ms !== null ? (
            <p>
              Verified {Math.floor(view.clean_elapsed_ms / 1000)} seconds toward
              the five-minute review window. The hold stays in effect until the
              catalog confirms release.
            </p>
          ) : null}
        </>
      )}
      {view.consecutive_round_failures > 0 ? (
        <p>
          Consecutive controller failures · {view.consecutive_round_failures}
        </p>
      ) : null}
      {repair ? (
        <p className="break-all">
          Last repair for {short(repair.node)} ·{" "}
          {repair.phase.replaceAll("_", " ")} · {repair.verified_histories} of{" "}
          {repair.total_histories} histories verified.
          {repair.removed_revision !== null
            ? ` Removal recorded at revision ${repair.removed_revision}.`
            : null}{" "}
          Operation <code>{repair.operation_id}</code>
        </p>
      ) : null}
    </section>
  )
}

function TopologyStatus({
  status,
  inventory,
  received,
}: {
  status: RaftStatus
  inventory?: RaftInventory
  received: number
}) {
  const hold = status.automation_hold
  const active = inventory?.nodes.filter((n) => n.state === "Active") ?? []
  const tooFew = inventory !== undefined && active.length < smallestKeepSet
  const unfit = byLabel(active.filter(unqualified)).map((n) => n.label)
  return (
    <Card>
      <CardHeader>
        <CardTitle>Fleet topology</CardTitle>
        <CardDescription>
          Catalog {short(status.catalog_id)} at revision{" "}
          {status.observed_revision}. A topology operation keeps the named nodes
          and moves replicas until placement converges.
        </CardDescription>
      </CardHeader>
      <CardContent className="space-y-5">
        {hold ? (
          <section className="space-y-2">
            <Status label="Automation paused" tone="warning" />
            <p className="text-sm">
              Hold <code className="break-all">{hold.hold_id}</code> raised at
              revision {hold.raised_revision} by {short(hold.observer)}. New
              automatic isolation and elective placement are paused. Existing
              repairs retain their authority.
            </p>
            <ul className="space-y-1 font-mono text-xs break-all">
              {hold.failures.map((peer) => (
                <li key={peer.node}>
                  Node {peer.node} · boot {peer.boot} · epoch {peer.epoch} ·
                  process {peer.process}
                </li>
              ))}
            </ul>
            {hold.reviewed_revision === null ? (
              <RaftAction
                label="Review hold"
                title="Confirm investigation of both failures"
                description="Check platform isolation and quorum status first. Review starts a five-minute health check. It cannot restore a majority or release the hold by itself."
                permission="fleet_topology"
                path="/automation-hold/review"
                facts={[["Hold", hold.hold_id], catalogFact(status)]}
                template={() => ({
                  catalog_id: status.catalog_id,
                  request_id: newId(),
                  hold_id: hold.hold_id,
                  expected_revision: status.observed_revision,
                })}
              />
            ) : (
              <p className="text-sm">
                Reviewed at revision {hold.reviewed_revision}. Waiting for five
                minutes of verified health across all active peers.
              </p>
            )}
          </section>
        ) : null}
        {status.controller ? (
          <ControllerSnapshot view={status.controller} received={received} />
        ) : hold ? (
          <p className="text-sm text-muted-foreground">
            No local probe report. Check a management endpoint on the active
            recovery controller.
          </p>
        ) : null}
        {status.active ? (
          <section className="space-y-2">
            <h3 className="text-sm font-medium">Active operation</h3>
            <OperationSummary value={status.active} />
            {status.active.phase === "cancelling" ? (
              <p className="text-sm text-muted-foreground">
                Cancellation was requested. The operation ends once the
                movements already admitted have settled.
              </p>
            ) : null}
            <RaftAction
              label="Cancel operation"
              icon={<Ban data-icon="inline-start" />}
              title="Cancel topology operation"
              description="Stop admitting new movements. Movements already admitted settle before the operation reports cancelled."
              permission="fleet_cancel"
              disabled={status.active.phase === "cancelling"}
              path={`/operations/${status.active.operation_id}/cancel`}
              facts={[
                ["Operation", status.active.operation_id],
                catalogFact(status),
              ]}
              destructive
              template={() => ({
                catalog_id: status.catalog_id,
                request_id: newId(),
                expected_revision: status.observed_revision,
              })}
            />
          </section>
        ) : (
          <Nothing
            title="No active topology operation"
            description={
              hold
                ? "Wait for the catalog to release the hold before starting a rebalance."
                : tooFew
                  ? `Placement is idle. An operation needs at least four active nodes to keep, and this fleet has ${active.length}.`
                  : "Placement is idle. Begin an operation to rebalance across a keep set of at least four active nodes."
            }
          />
        )}
        {status.placement && !status.active ? (
          <section className="space-y-2">
            <h3 className="text-sm font-medium">Retained placement policy</h3>
            <OperationSummary value={status.placement} />
          </section>
        ) : null}
        <RaftAction
          label="Begin topology operation"
          icon={<Play data-icon="inline-start" />}
          variant="default"
          title="Begin topology operation"
          description="Rebalance replicas onto the keep set. The keep set needs 4–1,024 distinct active nodes and a higher policy revision."
          permission="fleet_topology"
          path="/operations"
          facts={[
            ...(unfit.length
              ? [["Not qualified", unfit.join(", ")] as [string, string]]
              : []),
            catalogFact(status),
          ]}
          disabled={
            Boolean(status.active || hold) || active.length < smallestKeepSet
          }
          template={() => ({
            catalog_id: status.catalog_id,
            operation_id: newId(),
            expected_revision: status.observed_revision,
            keep: active.map((n) => n.node).sort(),
            policy: {
              revision: (status.placement?.policy.revision ?? 0) + 1,
              distinct_zones: false,
              distinct_regions: false,
              max_work: 1000,
            },
          })}
        />
      </CardContent>
    </Card>
  )
}

function LookupCard({ fleet }: { fleet: string }) {
  const [kind, setKind] = useState<Lookup>("operation")
  const [id, setId] = useState("")
  const [path, setPath] = useState<string | null>(null)
  const result = useRaft<unknown>(fleet, path ?? "", {
    enabled: Boolean(path),
    live: true,
  })
  return (
    <Card>
      <CardHeader>
        <CardTitle>Operation status</CardTitle>
        <CardDescription>
          Look up any topology, evacuation or maintenance operation by its ID.
        </CardDescription>
      </CardHeader>
      <CardContent className="space-y-4">
        <form
          onSubmit={(e) => {
            e.preventDefault()
            setPath(lookups[kind][1](id.trim()))
          }}
        >
          <FieldGroup className="flex-row flex-wrap items-end">
            <Field className="w-56">
              <FieldLabel htmlFor="lookup-kind">Kind</FieldLabel>
              <Select value={kind} onValueChange={(v) => setKind(v as Lookup)}>
                <SelectTrigger id="lookup-kind">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectGroup>
                    {(Object.keys(lookups) as Lookup[]).map((k) => (
                      <SelectItem key={k} value={k}>
                        {lookups[k][0]}
                      </SelectItem>
                    ))}
                  </SelectGroup>
                </SelectContent>
              </Select>
            </Field>
            <Field className="min-w-72 flex-1">
              <FieldLabel htmlFor="lookup-id">Operation ID</FieldLabel>
              <Input
                id="lookup-id"
                className="font-mono"
                placeholder="32 lowercase hexadecimal digits"
                value={id}
                onChange={(e) => setId(e.target.value)}
              />
            </Field>
            <Button type="submit" variant="outline" disabled={!id.trim()}>
              <Search data-icon="inline-start" />
              Look up
            </Button>
          </FieldGroup>
        </form>
        {path ? (
          <Feedback query={result}>
            {result.data !== undefined ? (
              <JsonView value={result.data} />
            ) : null}
          </Feedback>
        ) : null}
      </CardContent>
    </Card>
  )
}

/** Plans that later steps have to repeat word for word, by the operation that they
 * belong to. */
type Plans = Record<string, unknown>
const noPlans: Plans = {}

function NamespaceWork({
  fleet,
  inventory,
}: {
  fleet: string
  inventory: RaftInventory
}) {
  const [namespace, setNamespace] = useState(
    inventory.namespaces[0]?.namespace_id ?? ""
  )
  const [group, setGroup] = useState("")
  const [operation, setOperation] = useState("")
  const [plans, setPlans] = useKept(`raft plans ${fleet}`, noPlans)
  const groups = inventory.groups.filter(
    (g) => g.namespace_id === namespace && g.state === "live"
  )
  const target = groups.find((g) => g.group === group)
  const active = inventory.nodes.filter((n) => n.state === "Active")
  const base = `/namespaces/${namespace}`
  const cls = inventory.namespaces.find(
    (n) => n.namespace_id === namespace
  )?.class
  const place: [string, string] = ["Namespace", `${cls} (${namespace})`]
  const facts: [string, string][] = [
    place,
    ["Operation", operation],
    catalogFact(inventory),
  ]
  const park = `park ${namespace} ${group} ${operation}`
  const remember = (operation: string, plan: unknown) =>
    setPlans((plans) => ({ ...plans, [operation]: plan }))
  const identity = () => ({
    catalog_id: inventory.catalog_id,
    namespace_id: namespace,
    operation_id: operation || newId(),
    request_id: newId(),
  })
  if (!inventory.namespaces.length) return null
  return (
    <Card>
      <CardHeader>
        <CardTitle>Namespace groups</CardTitle>
        <CardDescription>
          First-group placement, group hibernation and range transitions for one
          namespace.
        </CardDescription>
      </CardHeader>
      <CardContent className="space-y-6">
        <FieldGroup className="flex-row flex-wrap items-end">
          <Field className="w-56">
            <FieldLabel htmlFor="ns-select">Namespace</FieldLabel>
            <Select
              value={namespace}
              onValueChange={(v) => {
                setNamespace(v)
                setGroup("")
              }}
            >
              <SelectTrigger id="ns-select">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectGroup>
                  {inventory.namespaces.map((n) => (
                    <SelectItem key={n.namespace_id} value={n.namespace_id}>
                      {n.class}
                    </SelectItem>
                  ))}
                </SelectGroup>
              </SelectContent>
            </Select>
          </Field>
          <Field className="w-72">
            <FieldLabel htmlFor="group-select">Live group</FieldLabel>
            <Select value={group} onValueChange={setGroup}>
              <SelectTrigger id="group-select">
                <SelectValue placeholder="Choose a group" />
              </SelectTrigger>
              <SelectContent>
                <SelectGroup>
                  {groups.map((g) => (
                    <SelectItem key={g.group} value={g.group}>
                      {short(g.group)} {range(g)}
                    </SelectItem>
                  ))}
                </SelectGroup>
              </SelectContent>
            </Select>
          </Field>
          <Field className="min-w-72 flex-1">
            <FieldLabel htmlFor="ns-operation">Group operation ID</FieldLabel>
            <div className="flex gap-2">
              <Input
                id="ns-operation"
                className="font-mono"
                placeholder="32 lowercase hexadecimal digits"
                value={operation}
                onChange={(e) => setOperation(e.target.value.trim())}
              />
              {/* Offered only when blank: it never replaces an ID that a later
                  step has to repeat. */}
              {operation ? null : (
                <Button
                  type="button"
                  variant="outline"
                  onClick={() => setOperation(newId())}
                >
                  New ID
                </Button>
              )}
            </div>
          </Field>
        </FieldGroup>
        <section className="space-y-2">
          <h3 className="text-sm font-medium">First group</h3>
          <div className="flex flex-wrap gap-2">
            <RaftRead
              fleet={fleet}
              label="Standby"
              icon={<Search data-icon="inline-start" />}
              title="First-group standby"
              description="The standby digest a first-group plan must name."
              path={`${base}/first-group/standby`}
              facts={[place]}
            />
            {(["reserve", "publish", "archive"] as const).map((step) => (
              <RaftAction
                key={step}
                label={step[0].toUpperCase() + step.slice(1)}
                icon={<Sprout data-icon="inline-start" />}
                title={`First group: ${step}`}
                description={
                  step === "reserve"
                    ? "Reserve the namespace's first group on three active voters. Publish and archive repeat this plan. The console remembers it until you reload or sign out, so keep a copy."
                    : "Repeat the reserved plan with a new request ID and the current revision."
                }
                permission="fleet_topology"
                path={`${base}/first-group/${step}`}
                facts={[place, catalogFact(inventory)]}
                onAccepted={
                  step === "reserve"
                    ? (plan) => remember(`first group ${namespace}`, plan)
                    : undefined
                }
                template={() => {
                  const plan = {
                    catalog_id: inventory.catalog_id,
                    namespace_id: namespace,
                    standby: "",
                    request_id: newId(),
                    operation_id: operation || newId(),
                    expected_revision: inventory.observed_revision,
                    publication_id: newId(),
                    group_id: newId(),
                    incarnation_id: newId(),
                    creation_id: newId(),
                    voters: active.slice(0, 3).map((n, i) => ({
                      node_id: n.node,
                      member_id: i + 1,
                    })),
                  }
                  return step === "reserve"
                    ? plan
                    : {
                        plan: plans[`first group ${namespace}`] ?? plan,
                        request_id: newId(),
                        expected_revision: inventory.observed_revision,
                      }
                }}
              />
            ))}
          </div>
        </section>
        <section className="space-y-2">
          <h3 className="text-sm font-medium">Hibernation</h3>
          {target && operation ? null : (
            <p className="text-sm text-muted-foreground">
              Choose a live group and enter an operation ID to park or wake it.
            </p>
          )}
          {target ? (
            <div className="flex flex-wrap gap-2">
              {(
                [
                  ["status", Search, "metadata_read"],
                  ["park", Moon, "fleet_topology"],
                  ["wake", Sun, "fleet_topology"],
                ] as const
              ).map(([action, Icon, permission]) => (
                <RaftAction
                  key={action}
                  label={action[0].toUpperCase() + action.slice(1)}
                  icon={<Icon data-icon="inline-start" />}
                  title={`Group ${short(target.group)}: ${action}`}
                  description="Parking archives an idle group and releases its replicas; waking restores it from the archive. A wake also ends a park that stays “negotiating”. Status and wake need the exact plan of the park, from the same user. The console remembers it until you reload or sign out, so keep a copy."
                  permission={permission}
                  path={`${base}/parks/${operation}/${action}`}
                  facts={[
                    ["Group", `${target.group} ${range(target)}`],
                    ...facts,
                  ]}
                  reads={action === "status"}
                  onAccepted={(plan) => remember(park, plan)}
                  disabled={!operation}
                  template={() =>
                    (action !== "park" && plans[park]) || {
                      ...identity(),
                      group: {
                        group_id: target.group,
                        incarnation_id: target.incarnation,
                      },
                      settlement_request_id: newId(),
                      expected_revision: inventory.observed_revision,
                    }
                  }
                />
              ))}
            </div>
          ) : null}
        </section>
        <section className="space-y-2">
          <h3 className="text-sm font-medium">Range transitions</h3>
          <p className="text-sm text-muted-foreground">
            Split or merge ranges step by step, in the order of the buttons,
            with setup-child once more before verify-child-archives. Start from
            the transition basis and the transition status. The status and every
            step need the operation ID. An admitted split or merge holds the
            fleet's disruption slot until it finishes or is cancelled.
          </p>
          <div className="flex flex-wrap gap-2">
            <RaftRead
              fleet={fleet}
              label="Transition basis"
              icon={<Search data-icon="inline-start" />}
              title="Transition basis"
              description="The directory digest and revision that a new transition must name."
              path={`${base}/transition-basis`}
              facts={[place]}
            />
            <RaftRead
              fleet={fleet}
              label="Transition status"
              icon={<Search data-icon="inline-start" />}
              title="Transition status"
              description="Progress of the named transition."
              path={`${base}/transitions/${operation}`}
              facts={[place, ["Operation", operation]]}
              disabled={!operation}
            />
            {transitionSteps.map((step) => (
              <RaftAction
                key={step}
                label={step}
                icon={<Workflow data-icon="inline-start" />}
                title={`Transition step: ${step}`}
                description={
                  step === "admit"
                    ? "Fill in the empty fields before submitting. Once admitted, no maintenance, park or topology operation can start until this split or merge finishes or is cancelled."
                    : "Fill in the empty fields before submitting."
                }
                permission="fleet_topology"
                path={`${base}/transitions/${operation}/${step}`}
                facts={facts}
                disabled={!operation}
                template={() => ({
                  ...identity(),
                  ...stepFields(
                    step,
                    inventory.observed_revision,
                    {
                      group_id: target?.group ?? "",
                      incarnation_id: target?.incarnation ?? "",
                    },
                    cls ?? ""
                  ),
                })}
              />
            ))}
            <RaftAction
              label="Cancel split or merge"
              icon={<Ban data-icon="inline-start" />}
              title="Cancel split or merge"
              description="Give up an admitted split or merge. This works only before authorize-seal, and releases the fleet's disruption slot. The child groups stay reserved, so a new split or merge needs new IDs. Copy plan_digest from the transition status."
              permission="fleet_cancel"
              destructive
              path={`${base}/transitions/${operation}/cancel`}
              facts={facts}
              disabled={!operation}
              template={() => ({
                ...identity(),
                expected_revision: inventory.observed_revision,
                plan_digest: "",
              })}
            />
          </div>
        </section>
      </CardContent>
    </Card>
  )
}
