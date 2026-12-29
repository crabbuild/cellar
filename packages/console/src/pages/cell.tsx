// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { Fragment, type ReactNode } from "react"
import { Link, useParams, useSearchParams } from "react-router-dom"
import { CellBindings } from "@/components/cell-bindings"
import { CellControls } from "@/components/cell-controls"
import { CellEventState, CellOutbox } from "@/components/cell-events"
import { CellWebSockets } from "@/components/cell-websockets"
import {
  CopyValue,
  Feedback,
  JsonView,
  Nothing,
  PageHeading,
  Refresh,
  Status,
  Time,
} from "@/components/console-ui"
import { NodeHealth } from "@/components/node-health"
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card"
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs"
import { fleetPath, useApi, type Cell, type Node } from "@/lib/api"
import { useCan } from "@/lib/session"
import { nodeConditions } from "@/lib/status"

export default function CellPage() {
  const { fleet = "", id = "" } = useParams()
  const can = useCan(fleet)
  const [params, setParams] = useSearchParams()
  const data = useApi<Cell>(
    fleetPath(fleet, `/cells/${encodeURIComponent(id)}`),
    // This reads the ownership record in the bucket, so it never starts the cell.
    { live: true }
  )
  const cell = data.data
  const owner = useApi<Node>(
    fleetPath(fleet, `/nodes/${encodeURIComponent(cell?.owner ?? "")}`),
    { enabled: Boolean(cell?.owner), live: true }
  )
  const key = `${fleet}:${id}`
  const inside = (subject: string, content: ReactNode) =>
    can("data_read") ? (
      content
    ) : (
      <Nothing
        title={`${subject} inspection requires data access`}
        description="Ask your console administrator for data_read access to this fleet."
      />
    )
  return (
    <div className="page-stack">
      <PageHeading
        title={id}
        description="A durable cell. Its scope stays the same when another node takes it over."
        back={{
          to: `/fleets/${encodeURIComponent(fleet)}/cells`,
          label: "Cells",
        }}
      >
        <CopyValue value={id} />
        <Refresh
          live
          onClick={() => {
            void data.refetch()
            if (cell?.owner) void owner.refetch()
          }}
          busy={data.isFetching || owner.isFetching}
        />
      </PageHeading>
      <Feedback query={data}>
        {cell ? (
          <Tabs
            value={params.get("tab") ?? "overview"}
            onValueChange={(tab) => setParams({ tab })}
          >
            <TabsList variant="line">
              <TabsTrigger value="overview">Overview</TabsTrigger>
              {["event_stream", "event_catalog"].includes(cell.kind) ? null : (
                <TabsTrigger value="outbox">Outbox</TabsTrigger>
              )}
              <TabsTrigger value="events">Event state</TabsTrigger>
              <TabsTrigger value="websockets">WebSockets</TabsTrigger>
              <TabsTrigger value="observation">Raw record</TabsTrigger>
            </TabsList>
            <TabsContent value="overview" className="page-stack">
              <Ownership
                fleet={fleet}
                cell={cell}
                health={
                  owner.data ? (
                    <NodeHealth
                      conditions={nodeConditions(
                        owner.data,
                        owner.dataUpdatedAt
                      )}
                    />
                  ) : null
                }
                failure={owner.error}
              />
              <Fragment key={key}>
                <CellBindings fleet={fleet} cell={cell} />
                <CellControls fleet={fleet} cell={cell} />
              </Fragment>
            </TabsContent>
            <TabsContent value="outbox">
              {inside(
                "Event",
                <CellOutbox key={key} fleet={fleet} scope={cell.scope} />
              )}
            </TabsContent>
            <TabsContent value="events">
              {inside(
                "Event",
                <CellEventState key={key} fleet={fleet} scope={cell.scope} />
              )}
            </TabsContent>
            <TabsContent value="websockets">
              {inside(
                "Session",
                <CellWebSockets key={key} fleet={fleet} scope={cell.scope} />
              )}
            </TabsContent>
            <TabsContent value="observation">
              <JsonView value={cell} />
            </TabsContent>
          </Tabs>
        ) : null}
      </Feedback>
    </div>
  )
}

function Ownership({
  fleet,
  cell,
  health,
  failure,
}: {
  fleet: string
  cell: Cell
  /** How the owner was when it was last read. */
  health: ReactNode
  /** Why the owner could not be read now. */
  failure: Error | null
}) {
  const base = `/fleets/${encodeURIComponent(fleet)}`
  return (
    <Card>
      <CardHeader>
        <CardTitle>Ownership</CardTitle>
        <CardDescription>
          Read from the cell’s record in the bucket, without starting the cell.
        </CardDescription>
      </CardHeader>
      <CardContent>
        <dl className="detail-grid">
          <dt>Class</dt>
          <dd>{cell.class ?? "Unclassified"}</dd>
          <dt>Kind</dt>
          <dd>{cell.kind.replaceAll("_", " ")}</dd>
          {cell.group ? (
            <>
              <dt>Cell group</dt>
              <dd>
                <Link
                  className="text-link"
                  to={`${base}/cells?group=${encodeURIComponent(cell.group)}`}
                >
                  {cell.group}
                </Link>
              </dd>
            </>
          ) : (
            <>
              <dt>Owner</dt>
              <dd className="flex flex-wrap items-center gap-3">
                {cell.owner ? (
                  <Link
                    className="text-link"
                    to={`${base}/nodes/${encodeURIComponent(cell.owner)}`}
                  >
                    {cell.owner}
                  </Link>
                ) : cell.epoch === null ? (
                  "Never owned"
                ) : (
                  "None now. The next request starts the cell on a node."
                )}
                {health}
                {failure ? (
                  <Status
                    tone="warning"
                    label={health ? "Health not refreshed" : "Health not read"}
                    title={failure.message}
                  />
                ) : null}
              </dd>
            </>
          )}
          <dt>Epoch</dt>
          <dd>{cell.epoch ?? "None"}</dd>
          <dt>Observed</dt>
          <dd>
            <Time value={cell.observed_at} />
          </dd>
          {cell.error ? (
            <>
              <dt>Note</dt>
              <dd>{cell.error}</dd>
            </>
          ) : null}
        </dl>
      </CardContent>
    </Card>
  )
}
