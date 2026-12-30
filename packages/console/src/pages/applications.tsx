// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useState } from "react"
import { Link, useParams, useSearchParams } from "react-router-dom"
import { Blocks } from "lucide-react"
import {
  Feedback,
  Nothing,
  PageHeading,
  Refresh,
} from "@/components/console-ui"
import { Pager } from "@/components/pager"
import { Badge } from "@/components/ui/badge"
import { Card, CardContent } from "@/components/ui/card"
import { Field, FieldLabel } from "@/components/ui/field"
import { Input } from "@/components/ui/input"
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import { fleetPath, useApi, type Application, type Page } from "@/lib/api"

export default function Applications() {
  const { fleet = "" } = useParams()
  const [params] = useSearchParams()
  const [search, setSearch] = useState("")
  const cursor = params.get("cursor")
  const data = useApi<Page<Application>>(
    fleetPath(
      fleet,
      `/applications?limit=100${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`
    ),
    { live: true, keep: true }
  )
  const items = data.data?.items ?? []
  const text = search.trim().toLowerCase()
  const shown = items.filter((app) =>
    [
      app.name,
      app.version,
      ...app.classes,
      ...app.bindings.flatMap(({ name, identity }) => [name, identity]),
    ].some((value) => value.toLowerCase().includes(text))
  )
  return (
    <div className="page-stack">
      <PageHeading
        title="Applications"
        description="What is published to this fleet: versions, cell classes and resource bindings."
      >
        <Refresh
          live
          onClick={() => void data.refetch()}
          busy={data.isFetching}
        />
      </PageHeading>
      <Card>
        <CardContent>
          <div className="table-toolbar">
            <Field>
              <FieldLabel htmlFor="filter">Filter this page</FieldLabel>
              <Input
                id="filter"
                type="search"
                placeholder="Application, cell class or binding"
                value={search}
                onChange={(event) => setSearch(event.target.value)}
              />
            </Field>
          </div>
          <Feedback query={data}>
            {shown.length ? (
              <Table aria-busy={data.isPlaceholderData}>
                <TableHeader>
                  <TableRow>
                    {[
                      "Application",
                      "Version",
                      "Classes",
                      "Bindings",
                      "Role",
                    ].map((label) => (
                      <TableHead key={label}>{label}</TableHead>
                    ))}
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {shown.map((app) => (
                    <TableRow key={app.name}>
                      <TableCell>
                        <Link
                          className="entity-link"
                          to={encodeURIComponent(app.name)}
                        >
                          <span className="entity-icon">
                            <Blocks aria-hidden />
                          </span>
                          {app.name}
                        </Link>
                      </TableCell>
                      <TableCell>
                        <code title={app.version}>
                          {app.version.length > 16
                            ? `${app.version.slice(0, 16)}…`
                            : app.version}
                        </code>
                      </TableCell>
                      <TableCell>{app.classes.length}</TableCell>
                      <TableCell>{app.bindings.length}</TableCell>
                      <TableCell>
                        <Badge variant={app.primary ? "secondary" : "outline"}>
                          {app.primary ? "Primary" : "Cohosted"}
                        </Badge>
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            ) : (
              <Nothing
                title={
                  items.length
                    ? "No application on this page matches"
                    : "No applications yet"
                }
                description={
                  items.length
                    ? "Try another word, or clear the filter."
                    : "Publish a compiled application to this fleet, and it appears here."
                }
                unread={items.length ? [] : data.data?.warnings}
              />
            )}
            <Pager
              page={data.data}
              noun="application"
              busy={data.isPlaceholderData}
            />
          </Feedback>
        </CardContent>
      </Card>
    </div>
  )
}
