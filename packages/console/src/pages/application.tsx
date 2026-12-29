// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { Link, useParams } from "react-router-dom"
import { ArrowRight, Box } from "lucide-react"
import { BindingGroups } from "@/components/cell-bindings"
import {
  CopyValue,
  Feedback,
  Nothing,
  PageHeading,
  Refresh,
} from "@/components/console-ui"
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
import { fleetPath, useApi, type Application } from "@/lib/api"
import { useRaftAvailable } from "@/lib/raft"

export default function ApplicationPage() {
  const { fleet = "", id = "" } = useParams()
  const base = `/fleets/${encodeURIComponent(fleet)}`
  const data = useApi<Application>(
    fleetPath(fleet, `/applications/${encodeURIComponent(id)}`),
    { live: true }
  )
  const { available: raft } = useRaftAvailable(fleet)
  const app = data.data
  const schedules = app
    ? [
        ...app.crons.map((expression) => ({ expression, binding: null })),
        ...app.bindings.flatMap(({ name, schedules }) =>
          schedules.map((expression) => ({ expression, binding: name }))
        ),
      ]
    : []
  return (
    <div className="page-stack">
      <PageHeading
        title={id}
        description="What is deployed, the resources it can use, and the cells it runs."
        back={{ to: `${base}/applications`, label: "Applications" }}
      >
        <Refresh
          live
          onClick={() => void data.refetch()}
          busy={data.isFetching}
        />
      </PageHeading>
      <Feedback query={data}>
        {app ? (
          <>
            <Card>
              <CardHeader>
                <CardTitle>Current deployment</CardTitle>
                <CardDescription>
                  The published version. A node can still run an older one until
                  it loads this one.
                </CardDescription>
              </CardHeader>
              <CardContent>
                <dl className="detail-grid">
                  <dt>Version</dt>
                  <dd className="flex items-center gap-1">
                    <code>{app.version}</code>
                    <CopyValue value={app.version} />
                  </dd>
                  <dt>Published as</dt>
                  <dd>
                    {app.revision === "declared" ? (
                      "Compiled into the executable"
                    ) : (
                      <>
                        Revision <code>{app.revision}</code>
                      </>
                    )}
                  </dd>
                  <dt>Role</dt>
                  <dd>
                    {app.primary
                      ? "Primary: receives the fleet’s public requests"
                      : "Cohosted: reached through service bindings and queues"}
                  </dd>
                </dl>
              </CardContent>
            </Card>
            <Card>
              <CardHeader>
                <CardTitle>Resources</CardTitle>
                <CardDescription>
                  Every cell of the application can use these bindings. A
                  binding is shared: it is not a private copy for each cell.
                </CardDescription>
              </CardHeader>
              <CardContent>
                {app.bindings.length ? (
                  <div className="binding-application">
                    <BindingGroups
                      fleet={fleet}
                      app={app.name}
                      bindings={app.bindings}
                    />
                  </div>
                ) : (
                  <Nothing
                    title="No resource bindings"
                    description="The application’s configuration declares none."
                  />
                )}
              </CardContent>
            </Card>
            <Card>
              <CardHeader>
                <CardTitle>Cell classes</CardTitle>
                <CardDescription>
                  The kinds of cell that this version of the application
                  exports.
                </CardDescription>
              </CardHeader>
              <CardContent>
                {app.classes.length ? (
                  <ul className="class-list">
                    {app.classes.map((name) => (
                      <li key={name}>
                        {raft ? (
                          <span>
                            <Box aria-hidden />
                            <code>{name}</code>
                          </span>
                        ) : (
                          <Link
                            to={`${base}/cells?prefix=${encodeURIComponent(`${name}:`)}`}
                          >
                            <Box aria-hidden />
                            <code>{name}</code>
                            <span className="sr-only">cells</span>
                            <ArrowRight aria-hidden />
                          </Link>
                        )}
                      </li>
                    ))}
                  </ul>
                ) : (
                  <Nothing
                    title="No cell classes"
                    description="The application answers requests without durable cells of its own."
                  />
                )}
              </CardContent>
            </Card>
            <Card>
              <CardHeader>
                <CardTitle>Cron schedules</CardTitle>
                <CardDescription>
                  Declared by the published application, in UTC. The schedule
                  page shows the ones in effect and their runs.
                </CardDescription>
                <CardAction>
                  <Button variant="ghost" size="sm" asChild>
                    <Link
                      to={`${base}/cron/${encodeURIComponent(app.name)}/${encodeURIComponent(app.name)}`}
                    >
                      Open schedules
                      <ArrowRight data-icon="inline-end" />
                    </Link>
                  </Button>
                </CardAction>
              </CardHeader>
              <CardContent>
                {schedules.length ? (
                  <ul className="class-list">
                    {schedules.map(({ expression, binding }) => (
                      <li key={`${binding}/${expression}`}>
                        <span>
                          <code>{expression}</code>
                          {binding ? (
                            <Badge variant="outline">{binding}</Badge>
                          ) : null}
                        </span>
                      </li>
                    ))}
                  </ul>
                ) : (
                  <p className="text-sm text-muted-foreground">
                    The published application declares none.
                  </p>
                )}
              </CardContent>
            </Card>
          </>
        ) : null}
      </Feedback>
    </div>
  )
}
