// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useState } from "react"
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
  Feedback,
  Nothing,
  Refresh,
  Status,
  Time,
} from "@/components/console-ui"
import { bytes, fleetPath, useApi } from "@/lib/api"

type WebSocketSession = {
  id: string
  owner_node: string
  protocol: string | null
  tags: string[]
  opened_ms: number
  attachment_bytes: number
  lost: boolean
}

type WebSocketPage = {
  sessions: WebSocketSession[]
  live: number
  lost: number
  auto_response: { request: string; response: string } | null
  next: string | null
}

const PAGE = 50

/** Replicated hibernatable sessions of one shared-group cell, in id order. */
export function CellWebSockets({
  fleet,
  scope,
}: {
  fleet: string
  scope: string
}) {
  const [cursors, setCursors] = useState<string[]>([])
  const after = cursors.at(-1)
  const query = new URLSearchParams({ limit: String(PAGE) })
  if (after) query.set("after", after)
  const page = useApi<WebSocketPage>(
    fleetPath(fleet, `/cells/${encodeURIComponent(scope)}/websockets?${query}`)
  )
  const data = page.data
  return (
    <Card>
      <CardHeader>
        <CardTitle>WebSocket sessions</CardTitle>
        <CardDescription>
          Hibernatable sessions replicated with this cell's shared group.
          Attachments stay in the cell; only their sizes appear here.
        </CardDescription>
        <CardAction>
          <Refresh onClick={() => void page.refetch()} busy={page.isFetching} />
        </CardAction>
      </CardHeader>
      <CardContent className="flex flex-col gap-4">
        <Feedback query={page}>
          {data ? (
            <>
              <dl className="detail-grid">
                <dt>Live</dt>
                <dd>{data.live}</dd>
                <dt>Lost</dt>
                <dd>{data.lost}</dd>
                <dt>Automatic response</dt>
                <dd>
                  {data.auto_response ? (
                    <code>
                      {data.auto_response.request} →{" "}
                      {data.auto_response.response}
                    </code>
                  ) : (
                    "Not configured"
                  )}
                </dd>
              </dl>
              {data.sessions.length ? (
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Session</TableHead>
                      <TableHead>State</TableHead>
                      <TableHead>Protocol</TableHead>
                      <TableHead>Tags</TableHead>
                      <TableHead>Owner node</TableHead>
                      <TableHead>Opened</TableHead>
                      <TableHead>Attachment</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {data.sessions.map((session) => (
                      <TableRow key={session.id}>
                        <TableCell>
                          <code>{session.id}</code>
                        </TableCell>
                        <TableCell>
                          <Status
                            label={session.lost ? "Lost" : "Live"}
                            tone={session.lost ? "warning" : "good"}
                          />
                        </TableCell>
                        <TableCell>{session.protocol || "None"}</TableCell>
                        <TableCell>
                          {session.tags.length
                            ? session.tags.join(", ")
                            : "None"}
                        </TableCell>
                        <TableCell>
                          <code title={session.owner_node}>
                            {session.owner_node.slice(0, 12)}
                          </code>
                        </TableCell>
                        <TableCell>
                          <Time value={session.opened_ms} />
                        </TableCell>
                        <TableCell>{bytes(session.attachment_bytes)}</TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              ) : (
                <Nothing
                  title="No sessions on this page"
                  description="Sessions appear once a client upgrades through this cell and hibernates."
                />
              )}
              <div className="flex gap-2">
                <Button
                  variant="outline"
                  disabled={!cursors.length || page.isFetching}
                  onClick={() => setCursors((list) => list.slice(0, -1))}
                >
                  Previous
                </Button>
                <Button
                  variant="outline"
                  disabled={!data.next || page.isFetching}
                  onClick={() =>
                    data.next && setCursors((list) => [...list, data.next!])
                  }
                >
                  Next
                </Button>
              </div>
            </>
          ) : null}
        </Feedback>
      </CardContent>
    </Card>
  )
}
