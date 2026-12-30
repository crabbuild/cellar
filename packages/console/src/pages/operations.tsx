// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useEffect, useRef, useState } from "react"
import { useMutation } from "@tanstack/react-query"
import { Link, useParams, useSearchParams } from "react-router-dom"
import { Download } from "lucide-react"
import { toast } from "sonner"
import {
  Feedback,
  Nothing,
  PageHeading,
  Refresh,
  Status,
  Time,
} from "@/components/console-ui"
import { OperationDetails } from "@/components/operation-details"
import { Pager } from "@/components/pager"
import { Button } from "@/components/ui/button"
import { Card, CardContent } from "@/components/ui/card"
import { Field, FieldLabel } from "@/components/ui/field"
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
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group"
import { useIsMobile } from "@/hooks/use-mobile"
import { fleetPath, request, useApi, type Operation } from "@/lib/api"
import { operationsCsv, targetPath, type OperationPage } from "@/lib/operations"
import { download } from "@/lib/resource"
import { useSession } from "@/lib/session"
import {
  counted,
  duration,
  operationStatus,
  unresolvedStatuses,
  words,
} from "@/lib/status"
import { elapsed } from "@/lib/time"

const views = [
  { id: "all", label: "All", statuses: [] as readonly string[] },
  { id: "review", label: "Needs review", statuses: unresolvedStatuses },
  { id: "running", label: "Accepted", statuses: ["accepted"] },
  { id: "done", label: "Succeeded", statuses: ["succeeded"] },
] as const

const ranges = [
  { id: "any", label: "Any time", ms: null },
  { id: "hour", label: "Last hour", ms: 3_600_000 },
  { id: "day", label: "Last 24 hours", ms: 86_400_000 },
  { id: "week", label: "Last 7 days", ms: 604_800_000 },
] as const

const PAGE = 50
const EXPORT_LIMIT = 5000

export default function Operations() {
  const { fleet = "" } = useParams()
  const phone = useIsMobile()
  const { token, workspaces } = useSession()
  const [params, setParams] = useSearchParams()
  const [selected, setSelected] = useState<Operation | null>(null)
  const view = views.find((item) => item.id === params.get("view")) ?? views[0]
  const range =
    ranges.find((item) => item.id === params.get("range")) ?? ranges[0]
  const text = params.get("search") ?? ""

  const update = (changes: Record<string, string>) =>
    setParams(
      (current) => {
        const next = new URLSearchParams(current)
        // Another filter is another list, so its pages start over.
        next.delete("cursor")
        for (const [name, value] of Object.entries(changes))
          if (value) next.set(name, value)
          else next.delete(name)
        return next
      },
      { replace: true }
    )
  const filters = new URLSearchParams()
  if (view.statuses.length) filters.set("status", view.statuses.join(","))
  if (range.ms) filters.set("within_ms", String(range.ms))
  if (text) filters.set("search", text)
  const query = new URLSearchParams(filters)
  query.set("limit", String(PAGE))
  const cursor = params.get("cursor")
  if (cursor) query.set("cursor", cursor)
  const data = useApi<OperationPage>(fleetPath(fleet, `/operations?${query}`), {
    live: true,
    keep: true,
  })
  const items = data.data?.items ?? []
  const counts = data.data?.counts ?? {}
  const total = (statuses: readonly string[]) =>
    Object.entries(counts).reduce(
      (sum, [status, count]) =>
        statuses.length === 0 || statuses.includes(status) ? sum + count : sum,
      0
    )

  const exporting = useMutation({
    mutationFn: async () => {
      const all: Operation[] = []
      let next: string | null = null
      do {
        const page = new URLSearchParams(filters)
        page.set("limit", "100")
        if (next) page.set("cursor", next)
        const reply: OperationPage = await request<OperationPage>(
          token,
          fleetPath(fleet, `/operations?${page}`)
        )
        all.push(...reply.items)
        next = reply.next_cursor
      } while (next && all.length < EXPORT_LIMIT && workspaces.open)
      // The operator can be on another fleet's page by the time this ends.
      return { name: `${fleet}-operations.csv`, all, more: next !== null }
    },
    onSuccess: ({ name, all, more }) => {
      // Whoever sits here after a sign-out must not get the file.
      if (!workspaces.open) return
      download(name, operationsCsv(all), "text/csv")
      toast.success(
        more
          ? `Exported the newest ${counted(all.length, "operation")}. Narrow the filters to reach older ones.`
          : `Exported ${counted(all.length, "operation")}`
      )
    },
    onError: (error) => {
      if (workspaces.open) toast.error(`Export failed. ${error.message}`)
    },
  })

  return (
    <div className="page-stack">
      <PageHeading
        title="Operations"
        description="Every change that was made through this console, with who made it and what became of it."
      >
        <Button
          variant="outline"
          disabled={exporting.isPending || items.length === 0}
          onClick={() => exporting.mutate()}
        >
          <Download data-icon="inline-start" />
          {exporting.isPending ? "Exporting…" : "Export CSV"}
        </Button>
        <Refresh
          live
          onClick={() => void data.refetch()}
          busy={data.isFetching}
        />
      </PageHeading>
      <Card>
        <CardContent>
          <div className="table-toolbar">
            <ToggleGroup
              type="single"
              variant="outline"
              value={view.id}
              aria-label="Show operations"
              onValueChange={(value) => {
                if (value) update({ view: value === "all" ? "" : value })
              }}
            >
              {views.map((item) => (
                <ToggleGroupItem key={item.id} value={item.id}>
                  {item.label}
                  {data.data ? (
                    <span className="toggle-count">
                      {total(item.statuses).toLocaleString()}
                    </span>
                  ) : null}
                </ToggleGroupItem>
              ))}
            </ToggleGroup>
            <div className="toolbar-fields">
              <SearchField
                value={text}
                onSearch={(search) => update({ search })}
              />
              <Field>
                <FieldLabel htmlFor="operation-range">Started</FieldLabel>
                <Select
                  value={range.id}
                  onValueChange={(value) =>
                    update({ range: value === "any" ? "" : value })
                  }
                >
                  <SelectTrigger id="operation-range">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent position="popper">
                    <SelectGroup>
                      {ranges.map((item) => (
                        <SelectItem key={item.id} value={item.id}>
                          {item.label}
                        </SelectItem>
                      ))}
                    </SelectGroup>
                  </SelectContent>
                </Select>
              </Field>
            </div>
          </div>
          <Feedback query={data}>
            {items.length ? (
              <Table aria-busy={data.isPlaceholderData}>
                <TableHeader>
                  <TableRow>
                    <TableHead>Result</TableHead>
                    <TableHead>Action</TableHead>
                    {phone ? null : <TableHead>Target</TableHead>}
                    <TableHead>By</TableHead>
                    <TableHead>Started</TableHead>
                    <TableHead>Took</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {items.map((item) => (
                    <Row
                      key={`${item.actor}/${item.id}`}
                      phone={phone}
                      fleet={fleet}
                      item={item}
                      onOpen={() => setSelected(item)}
                    />
                  ))}
                </TableBody>
              </Table>
            ) : (
              <Nothing
                title={
                  view.id === "review" && !text && !range.ms
                    ? "Nothing needs review"
                    : filters.size
                      ? "No operation matches"
                      : "No operations recorded"
                }
                description={
                  view.id === "review" && !text && !range.ms
                    ? "Every recorded change has a known, successful or pending result."
                    : filters.size
                      ? "Try another word, a longer period or a different result."
                      : "Changes made through this console appear here. Changes made with the CLI or by applications do not."
                }
              >
                {filters.size ? (
                  <Button
                    variant="outline"
                    onClick={() => update({ view: "", range: "", search: "" })}
                  >
                    Clear the filters
                  </Button>
                ) : null}
              </Nothing>
            )}
            <Pager
              page={data.data}
              noun="operation"
              busy={data.isPlaceholderData}
            />
          </Feedback>
        </CardContent>
      </Card>
      <OperationDetails
        fleet={fleet}
        operation={selected}
        onClose={() => {
          setSelected(null)
          // Reading a receipt can settle the record.
          void data.refetch()
        }}
      />
    </div>
  )
}

/** Searches after a short pause in typing, so not every key is a request. */
function SearchField({
  value,
  onSearch,
}: {
  value: string
  onSearch: (text: string) => void
}) {
  const input = useRef<HTMLInputElement>(null)
  const timer = useRef<ReturnType<typeof setTimeout>>(undefined)
  // The address also changes without typing, such as when the filters are cleared.
  useEffect(() => {
    if (input.current && input.current !== document.activeElement)
      input.current.value = value
  }, [value])
  useEffect(() => () => clearTimeout(timer.current), [])
  const apply = () => {
    clearTimeout(timer.current)
    const text = input.current?.value.trim() ?? ""
    if (text !== value) onSearch(text)
  }
  return (
    <Field>
      <FieldLabel htmlFor="operation-search">Search</FieldLabel>
      <Input
        ref={input}
        id="operation-search"
        type="search"
        placeholder="Target, action, person or operation ID"
        defaultValue={value}
        onChange={() => {
          clearTimeout(timer.current)
          timer.current = setTimeout(apply, 300)
        }}
        onBlur={apply}
        onKeyDown={(event) => {
          if (event.key === "Enter") apply()
        }}
      />
    </Field>
  )
}

function Row({
  phone,
  fleet,
  item,
  onOpen,
}: {
  /** Puts the target under its action, so both stay in view. */
  phone: boolean
  fleet: string
  item: Operation
  onOpen: () => void
}) {
  const { label, tone, meaning } = operationStatus(item.status)
  const took = duration(item)
  const path = targetPath(fleet, item)
  const target = (
    <div
      className={
        phone ? "w-36 wrap-anywhere whitespace-normal" : "operation-target"
      }
    >
      {path ? (
        <Link className="text-link" to={path}>
          {item.target}
        </Link>
      ) : (
        item.target
      )}
    </div>
  )
  return (
    <TableRow>
      <TableCell>
        <Status label={label} tone={tone} title={meaning} />
      </TableCell>
      {/* The names of Raft changes are long, and would push the last columns
          out of view. */}
      <TableCell className="whitespace-normal">
        <Button
          variant="link"
          className="h-auto p-0 text-left whitespace-normal"
          aria-label={`Details of ${words(item.action)} on ${item.target}`}
          onClick={onOpen}
        >
          {words(item.action)}
        </Button>
        {phone ? target : null}
      </TableCell>
      {phone ? null : <TableCell>{target}</TableCell>}
      <TableCell>{item.actor}</TableCell>
      <TableCell>
        <Time value={item.started_at} />
      </TableCell>
      <TableCell>{took === null ? "—" : elapsed(took)}</TableCell>
    </TableRow>
  )
}
