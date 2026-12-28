// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { useState } from "react"
import { Link, useNavigate, useParams, useSearchParams } from "react-router-dom"
import { ArrowRight, Box, Search } from "lucide-react"
import {
  Feedback,
  Nothing,
  PageHeading,
  Refresh,
  Status,
} from "@/components/console-ui"
import { Pager } from "@/components/pager"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card, CardContent } from "@/components/ui/card"
import { Field, FieldDescription, FieldLabel } from "@/components/ui/field"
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
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import {
  fleetPath,
  useApi,
  type Application,
  type Cell,
  type Page,
} from "@/lib/api"

const ANY = "any"

export default function Cells() {
  const { fleet = "" } = useParams()
  const navigate = useNavigate()
  const [params, setParams] = useSearchParams()
  const applied = params.get("prefix") ?? ""
  const cursor = params.get("cursor")
  const [prefix, setPrefix] = useState(applied)
  const query = new URLSearchParams()
  if (applied) query.set("prefix", applied)
  if (cursor) query.set("cursor", cursor)
  const data = useApi<Page<Cell>>(fleetPath(fleet, `/cells?${query}`), {
    live: true,
    keep: true,
  })
  const apps = useApi<Page<Application>>(
    fleetPath(fleet, "/applications?limit=100")
  )
  const classes = [
    ...new Set(apps.data?.items.flatMap((app) => app.classes) ?? []),
  ].sort()
  const find = (value: string) => {
    setPrefix(value)
    setParams(value ? { prefix: value } : {})
  }
  const scope = prefix.trim()
  const exact = /^[^:\s]+:\S/.test(scope)
  return (
    <div className="page-stack">
      <PageHeading
        title="Cells"
        description="Find a cell, and follow which node owns it. Listing cells never starts one."
      >
        <Refresh
          live
          onClick={() => void data.refetch()}
          busy={data.isFetching}
        />
      </PageHeading>
      <Card>
        <CardContent>
          <form
            className="find-cells"
            onSubmit={(event) => {
              event.preventDefault()
              find(scope)
            }}
          >
            <Field>
              <FieldLabel htmlFor="class">Cell class</FieldLabel>
              <Select
                value={
                  classes.find((name) => applied.startsWith(`${name}:`)) ?? ANY
                }
                onValueChange={(name) => find(name === ANY ? "" : `${name}:`)}
              >
                <SelectTrigger id="class">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent position="popper">
                  <SelectGroup>
                    <SelectItem value={ANY}>Any class</SelectItem>
                    {classes.map((name) => (
                      <SelectItem key={name} value={name}>
                        {name}
                      </SelectItem>
                    ))}
                  </SelectGroup>
                </SelectContent>
              </Select>
            </Field>
            <Field>
              <FieldLabel htmlFor="prefix">Cell scope or its start</FieldLabel>
              <Input
                id="prefix"
                autoComplete="off"
                spellCheck={false}
                placeholder="Customer:alpha"
                aria-describedby="prefix-help"
                value={prefix}
                onChange={(event) => setPrefix(event.target.value)}
              />
            </Field>
            <Button type="submit" variant="outline">
              <Search data-icon="inline-start" />
              Find cells
            </Button>
            <Button
              variant="outline"
              disabled={!exact}
              onClick={() => void navigate(encodeURIComponent(scope))}
            >
              Open this cell
              <ArrowRight data-icon="inline-end" />
            </Button>
            <FieldDescription id="prefix-help">
              A scope is the class, a colon and the cell’s ID. Upper and lower
              case are different.
            </FieldDescription>
          </form>
          <Feedback query={data}>
            {data.data?.items.length ? (
              <Table>
                <TableHeader>
                  <TableRow>
                    {["Cell", "Kind", "Owner", "Epoch"].map((label) => (
                      <TableHead key={label}>{label}</TableHead>
                    ))}
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {data.data.items.map((cell) => (
                    <TableRow key={cell.scope}>
                      <TableCell>
                        <Link
                          className="entity-link"
                          to={encodeURIComponent(cell.scope)}
                        >
                          <span className="entity-icon">
                            <Box aria-hidden />
                          </span>
                          <span className="scope-name" title={cell.scope}>
                            {cell.scope}
                          </span>
                        </Link>
                      </TableCell>
                      <TableCell>
                        <Badge variant="outline">
                          {cell.kind.replaceAll("_", " ")}
                        </Badge>
                      </TableCell>
                      <TableCell>
                        <Owner cell={cell} />
                      </TableCell>
                      <TableCell>{cell.epoch ?? "—"}</TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            ) : (
              <Nothing
                title={applied ? "No cell starts with this" : "No cells yet"}
                description={
                  applied
                    ? `Nothing in the bucket starts with “${applied}”. A cell appears after its first owner takes it.`
                    : "A cell appears here after its first owner takes it."
                }
              >
                {applied ? (
                  <Button variant="outline" onClick={() => find("")}>
                    Show all cells
                  </Button>
                ) : null}
              </Nothing>
            )}
            <Pager
              key={applied}
              page={data.data}
              cursor={cursor}
              noun="cell"
              onMove={(next) =>
                setParams({
                  ...(applied ? { prefix: applied } : {}),
                  ...(next ? { cursor: next } : {}),
                })
              }
            />
          </Feedback>
        </CardContent>
      </Card>
    </div>
  )
}

function Owner({ cell }: { cell: Cell }) {
  if (cell.owner)
    return (
      <Link
        className="text-link"
        to={`../nodes/${encodeURIComponent(cell.owner)}`}
      >
        {cell.owner}
      </Link>
    )
  return (
    <Status
      label={cell.error ? "Not observed" : "No owner"}
      tone={cell.error ? "warning" : "neutral"}
      title={
        cell.error ?? "The next request starts the cell on one of the nodes."
      }
    />
  )
}
