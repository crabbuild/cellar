// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useState } from "react"
import { useSearchParams } from "react-router-dom"
import { ArrowRight, Boxes, RadioTower } from "lucide-react"
import {
  Feedback,
  Nothing,
  PageHeading,
  Refresh,
  Time,
} from "@/components/console-ui"
import { Pager } from "@/components/pager"
import { Badge } from "@/components/ui/badge"
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card"
import { Input } from "@/components/ui/input"
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import { fleetPath, useApi, type Page } from "@/lib/api"
import { useFleet } from "@/lib/fleet"

type Route = {
  verified: number
  failed: number
  rejected: number
  skipped: number
  in_flight: number
  circuits: number
}

type Report = {
  reporter: string
  updated_ms: number
  stale: boolean
  observation: {
    namespace: string
    managed: boolean
    instances: { service: string; ready: boolean }[]
    dependencies: Record<string, Route | null>
  }
}

function names(report: Report) {
  return [...new Set(report.observation.instances.map((item) => item.service))]
}

function Dependencies({ report }: { report: Report }) {
  const { namespace, managed, instances, dependencies } = report.observation
  const edges = Object.entries(dependencies)
  return (
    <Card>
      <CardHeader>
        <CardTitle>Dependency graph</CardTitle>
        <CardDescription>
          {namespace} / {report.reporter} ·{" "}
          {managed ? "Managed catalog" : "Fleet lease"} ·{" "}
          <Time value={report.updated_ms} relative />
        </CardDescription>
      </CardHeader>
      <CardContent className="space-y-5">
        {report.stale && (
          <Badge variant="warning">Stale report · current health unknown</Badge>
        )}
        <div
          className="grid items-center gap-3 rounded-lg border bg-muted/30 p-4 sm:grid-cols-[1fr_auto_1fr]"
          aria-label="Declared service dependencies"
        >
          <div className="min-w-0 rounded-md border bg-card p-3 shadow-sm">
            <div className="mb-2 flex items-center gap-2 text-xs text-muted-foreground">
              <RadioTower className="size-4" aria-hidden />
              Published services
            </div>
            {names(report).map((name) => {
              const members = instances.filter((item) => item.service === name)
              return (
                <div
                  key={name}
                  className="flex flex-wrap items-center justify-between gap-2 py-1"
                >
                  <strong className="break-all">{name}</strong>
                  <span className="text-xs text-muted-foreground">
                    {report.stale
                      ? "Unknown"
                      : `${members.filter((i) => i.ready).length}/${members.length} ready`}
                  </span>
                </div>
              )
            })}
          </div>
          <div className="flex items-center justify-center gap-2 text-xs text-muted-foreground">
            Requires{" "}
            <ArrowRight aria-hidden className="size-4 rotate-90 sm:rotate-0" />
          </div>
          <div className="grid min-w-0 gap-2">
            {edges.map(([name, route]) => (
              <div
                key={name}
                className="flex flex-wrap items-center gap-2 rounded-md border bg-card p-3"
              >
                <Boxes className="size-4 text-muted-foreground" aria-hidden />
                <strong className="mr-auto break-all">{name}</strong>
                {report.stale || !route ? (
                  <Badge variant="secondary">Unknown</Badge>
                ) : route.circuits ? (
                  <Badge variant="warning">{route.circuits} open</Badge>
                ) : route.in_flight ? (
                  <Badge variant="info">{route.in_flight} in flight</Badge>
                ) : (
                  <Badge variant="outline">Idle</Badge>
                )}
              </div>
            ))}
            {!edges.length && (
              <span className="text-muted-foreground">
                No declared dependencies
              </span>
            )}
          </div>
        </div>
        {!!edges.length && (
          <>
            <p className="text-muted-foreground">
              Assignment counts since routing began. A verified connection says
              nothing about the outcome of a business operation.
            </p>
            <Table>
              <TableHeader>
                <TableRow>
                  {[
                    "Dependency",
                    "In flight",
                    "Verified",
                    "Failed dials",
                    "Rejected",
                    "Circuit skips",
                    "Open circuits",
                  ].map((column) => (
                    <TableHead
                      key={column}
                      className="text-right first:text-left"
                    >
                      {column}
                    </TableHead>
                  ))}
                </TableRow>
              </TableHeader>
              <TableBody>
                {edges.map(([name, r]) => (
                  <TableRow key={name}>
                    <TableCell className="font-medium">{name}</TableCell>
                    {[
                      r?.in_flight,
                      r?.verified,
                      r?.failed,
                      r?.rejected,
                      r?.skipped,
                      r?.circuits,
                    ].map((v, index) => (
                      <TableCell
                        className="text-right tabular-nums"
                        key={index}
                      >
                        {v?.toLocaleString() ?? "—"}
                      </TableCell>
                    ))}
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </>
        )}
      </CardContent>
    </Card>
  )
}

export default function Services() {
  const { id } = useFleet()
  const [params] = useSearchParams()
  const cursor = params.get("cursor")
  const [filter, setFilter] = useState("")
  const [selected, select] = useState("")
  const data = useApi<Page<Report>>(
    fleetPath(
      id,
      "/services?limit=32" +
        (cursor ? "&cursor=" + encodeURIComponent(cursor) : "")
    ),
    { live: true }
  )
  const reports =
    data.data?.items.filter((r) =>
      [
        r.reporter,
        r.observation.namespace,
        ...names(r),
        ...Object.keys(r.observation.dependencies),
      ].some((name) => name.toLowerCase().includes(filter.trim().toLowerCase()))
    ) ?? []
  const active = reports.find((r) => r.reporter === selected) ?? reports[0]
  return (
    <div className="page-stack">
      <PageHeading
        title="Services"
        description="Select a reporter to inspect its published services and outgoing dependencies. Reports older than one minute are stale."
      >
        <Refresh
          onClick={() => void data.refetch()}
          busy={data.isFetching}
          live
        />
      </PageHeading>
      <Feedback query={data}>
        {data.data && (
          <>
            <Card>
              <CardContent className="space-y-4">
                <div className="table-toolbar">
                  <h2 className="font-medium">Service topology</h2>
                  <Input
                    className="sm:max-w-72"
                    type="search"
                    aria-label="Filter reports on this page"
                    value={filter}
                    placeholder="Service, namespace or reporter"
                    onChange={(event) => setFilter(event.target.value)}
                  />
                </div>
                {reports.length ? (
                  <Table>
                    <TableHeader>
                      <TableRow>
                        {[
                          "Reporter",
                          "Namespace",
                          "Services",
                          "Readiness",
                          "Dependencies",
                          "Last report",
                        ].map((c) => (
                          <TableHead key={c}>{c}</TableHead>
                        ))}
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      {reports.map((report) => {
                        const { namespace, instances, dependencies } =
                          report.observation
                        const ready = instances.filter(
                          (instance) => instance.ready
                        ).length
                        return (
                          <TableRow
                            key={report.reporter}
                            data-state={
                              report === active ? "selected" : undefined
                            }
                          >
                            <TableCell>
                              <button
                                className="cursor-pointer font-medium text-info hover:underline"
                                aria-pressed={report === active}
                                onClick={() => select(report.reporter)}
                              >
                                {report.reporter}
                              </button>
                            </TableCell>
                            <TableCell>{namespace}</TableCell>
                            <TableCell className="max-w-72 break-all whitespace-normal">
                              {names(report).join(", ")}
                            </TableCell>
                            <TableCell>
                              {report.stale ? (
                                <Badge variant="warning">Stale</Badge>
                              ) : (
                                <Badge
                                  variant={
                                    ready === instances.length
                                      ? "success"
                                      : "warning"
                                  }
                                >
                                  {ready}/{instances.length} ready
                                </Badge>
                              )}
                            </TableCell>
                            <TableCell>
                              {Object.keys(dependencies).length}
                            </TableCell>
                            <TableCell>
                              <Time value={report.updated_ms} relative />
                            </TableCell>
                          </TableRow>
                        )
                      })}
                    </TableBody>
                  </Table>
                ) : (
                  <Nothing
                    title={
                      filter ? "No matching reports" : "No service reports"
                    }
                    description={
                      filter
                        ? "Try a different filter on this page."
                        : "Enable service reporting on an application host to see its dependencies."
                    }
                    unread={data.data.warnings}
                  />
                )}
                <Pager page={data.data} noun="reporter" />
              </CardContent>
            </Card>
            {active && <Dependencies report={active} />}
          </>
        )}
      </Feedback>
    </div>
  )
}
