// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { lazy, Suspense } from "react"
import { Link, useParams } from "react-router-dom"
import {
  Feedback,
  Loading,
  Nothing,
  PageHeading,
} from "@/components/console-ui"
import { CronWorkspace } from "@/components/cron-workspace"
import { QueueWorkspace } from "@/components/queue-workspace"
import { Badge } from "@/components/ui/badge"
import { WorkflowWorkspace } from "@/components/workflow-workspace"
import { fleetPath, useApi, type Application, type Binding } from "@/lib/api"
import { bindingType } from "@/lib/bindings"
import type { ResourceTarget } from "@/lib/resource"
import { useCan } from "@/lib/session"

const SqlWorkbench = lazy(() => import("@/components/sql-workbench"))
const KvWorkspace = lazy(() => import("@/components/kv-workspace"))
const BlobWorkspace = lazy(() => import("@/components/blob-workspace"))

/** Each page of a resource, by its place in the address. */
const kinds: Record<string, { list: string; binding: string }> = {
  sql: { list: "SQL databases", binding: "sql" },
  kv: { list: "Key-value namespaces", binding: "kv" },
  blobs: { list: "Blob buckets", binding: "blob_bucket" },
  queues: { list: "Queues", binding: "queue" },
  workflows: { list: "Workflows", binding: "workflow" },
  cron: { list: "Cron schedules", binding: "" },
}

export default function Workspace({ kind }: { kind: string }) {
  const { fleet, application, binding } = useParams()
  return (
    <ResourceWorkspace
      key={JSON.stringify([fleet, application, binding, kind])}
      kind={kind}
    />
  )
}

function ResourceWorkspace({ kind }: { kind: string }) {
  const { fleet = "", application = "", binding = "" } = useParams()
  const app = useApi<Application>(
    fleetPath(fleet, `/applications/${encodeURIComponent(application)}`)
  )
  const base = `/fleets/${encodeURIComponent(fleet)}`
  const { list, binding: type } = kinds[kind]
  const resource = app.data?.bindings.find(
    (item) => item.name === binding && item.kind === type
  )
  return (
    <div className="page-stack">
      <PageHeading
        title={binding}
        description={
          kind === "cron" ? (
            "Schedules of this application, in UTC"
          ) : (
            <>
              {bindingType(type).label} of{" "}
              <Link
                className="text-link"
                to={`${base}/applications/${encodeURIComponent(application)}`}
              >
                {application}
              </Link>
            </>
          )
        }
        back={{ to: `${base}/${kind}`, label: list }}
      />
      <Feedback query={app}>
        {!app.data ? null : kind === "cron" ? (
          <CronWorkspace fleet={fleet} application={app.data} />
        ) : resource ? (
          <>
            <div className="flex flex-wrap items-center gap-3 text-sm">
              <Badge variant="outline">
                {kind === "workflows"
                  ? "Used by this application only"
                  : "Shared by every application that binds it"}
              </Badge>
              <code className="break-all">{resource.identity}</code>
              {resource.scope ? (
                <Link
                  className="lone-link text-link"
                  to={`${base}/cells/${encodeURIComponent(resource.scope)}`}
                >
                  Inspect backing cell →
                </Link>
              ) : null}
            </div>
            <Suspense fallback={<Loading />}>
              <Resource
                kind={kind}
                resource={resource}
                target={{
                  fleet,
                  application,
                  binding,
                  identity: resource.identity,
                }}
              />
            </Suspense>
          </>
        ) : (
          <Nothing
            title={`${application} has no such binding now`}
            description={`Its current revision declares no ${bindingType(type).label.toLowerCase()} named ${binding}. A deployment may have renamed or removed it.`}
          />
        )}
      </Feedback>
    </div>
  )
}

function Resource({
  kind,
  resource,
  target,
}: {
  kind: string
  resource: Binding
  target: ResourceTarget
}) {
  const can = useCan(target.fleet)
  const access = {
    target,
    canRead: can("data_read"),
    canWrite: can("data_write"),
  }
  switch (kind) {
    case "sql":
      return <SqlWorkbench {...access} />
    case "kv":
      return <KvWorkspace {...access} />
    case "blobs":
      return <BlobWorkspace {...access} />
    case "queues":
      return <QueueWorkspace {...access} />
    default:
      return <WorkflowWorkspace {...access} definition={resource.definition} />
  }
}
