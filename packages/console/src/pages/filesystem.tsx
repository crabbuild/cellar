// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { useMemo, useState } from "react"
import { useQuery } from "@tanstack/react-query"
import { Link, useParams, useSearchParams } from "react-router-dom"
import { ArrowUp, Download, File as FileIcon, Folder, FolderOpen } from "lucide-react"
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card"
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Field, FieldLabel } from "@/components/ui/field"
import { Progress } from "@/components/ui/progress"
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
  Feedback,
  NextPage,
  Nothing,
  PageHeading,
  Refresh,
} from "@/components/console-ui"
import {
  bytes,
  date,
  fleetPath,
  useApi,
  type Application,
  type Page,
} from "@/lib/api"
import {
  asText,
  browse,
  decodeBase64,
  hexDump,
  joinPath,
  parentPath,
  permissions,
  READ_CHUNK,
  type FilesystemCellPage,
  type FilesystemEntry,
  type FilesystemReply,
  type FilesystemRequest,
} from "@/lib/filesystem"
import { download } from "@/lib/resource"
import { useSession } from "@/lib/session"

export default function Filesystem() {
  const { fleet = "" } = useParams()
  const { session } = useSession()
  const [params, setParams] = useSearchParams()
  const cls = params.get("class") ?? ""
  const scope = params.get("cell") ?? ""
  const path = params.get("path") ?? "/"
  const canRead = session.grants[fleet]?.includes("data_read") ?? false
  const apps = useApi<Page<Application>>(fleetPath(fleet, "/applications"))
  const classes = useMemo(
    () =>
      [...new Set(apps.data?.items.flatMap((app) => app.classes) ?? [])].sort(),
    [apps.data]
  )
  const update = (next: Record<string, string | null>) => {
    const merged = new URLSearchParams(params)
    for (const [key, value] of Object.entries(next))
      if (value === null) merged.delete(key)
      else merged.set(key, value)
    setParams(merged)
  }
  return (
    <div className="page-stack">
      <PageHeading
        title="Filesystem"
        description="Browse a cell's durable files read-only. Raft cells answer from a quorum-confirmed image; other cells answer from their owner."
      >
        <Refresh busy={apps.isFetching} onClick={() => void apps.refetch()} />
      </PageHeading>
      {!canRead ? (
        <Alert>
          <AlertTitle>Data access required</AlertTitle>
          <AlertDescription>
            Browsing files needs data read access to this fleet. You can still
            list cells.
          </AlertDescription>
        </Alert>
      ) : null}
      <Feedback loading={apps.isPending} error={apps.error}>
        <Card>
          <CardHeader>
            <CardTitle>Cell class</CardTitle>
            <CardDescription>
              Classes declared by applications on this page of the inventory.
              Only classes with a filesystem policy hold files.
            </CardDescription>
          </CardHeader>
          <CardContent>
            <Field>
              <FieldLabel htmlFor="filesystem-class">Class</FieldLabel>
              <Select
                value={cls}
                onValueChange={(value) =>
                  update({ class: value, cell: null, path: null, cursor: null })
                }
              >
                <SelectTrigger id="filesystem-class" className="w-72">
                  <SelectValue placeholder="Choose a class" />
                </SelectTrigger>
                <SelectContent>
                  <SelectGroup>
                    {classes.map((name) => (
                      <SelectItem key={name} value={name}>
                        {name}
                      </SelectItem>
                    ))}
                  </SelectGroup>
                </SelectContent>
              </Select>
            </Field>
          </CardContent>
        </Card>
        {cls ? (
          <CellPicker
            key={cls}
            fleet={fleet}
            cls={cls}
            selected={scope}
            cursor={params.get("cursor")}
            onCursor={(cursor) => update({ cursor })}
            onSelect={(cell) => update({ cell, path: null })}
          />
        ) : null}
        {scope && canRead ? (
          <CellFilesystem
            key={scope}
            fleet={fleet}
            scope={scope}
            path={path}
            onPath={(next) => update({ path: next === "/" ? null : next })}
          />
        ) : null}
      </Feedback>
    </div>
  )
}

function CellPicker({
  fleet,
  cls,
  selected,
  cursor,
  onCursor,
  onSelect,
}: {
  fleet: string
  cls: string
  selected: string
  cursor: string | null
  onCursor: (cursor: string) => void
  onSelect: (scope: string) => void
}) {
  const query = new URLSearchParams({ class: cls })
  if (cursor) query.set("cursor", cursor)
  const cells = useApi<FilesystemCellPage>(
    fleetPath(fleet, `/filesystem/cells?${query}`)
  )
  return (
    <Card>
      <CardHeader>
        <CardTitle>Cells</CardTitle>
        <CardDescription>
          Cells of {cls}, from Raft group replicas or ownership records.
        </CardDescription>
        <CardAction>
          <Refresh
            busy={cells.isFetching}
            onClick={() => void cells.refetch()}
          />
        </CardAction>
      </CardHeader>
      <CardContent>
        <Feedback loading={cells.isPending} error={cells.error}>
          {cells.data?.scopes.length ? (
            <div className="flex flex-wrap gap-2">
              {cells.data.scopes.map((scope) => (
                <Button
                  key={scope}
                  size="sm"
                  variant={scope === selected ? "default" : "outline"}
                  className="font-mono"
                  onClick={() => onSelect(scope)}
                >
                  {scope.slice(cls.length + 1)}
                </Button>
              ))}
            </div>
          ) : (
            <Nothing
              title="No cells"
              description="No cell of this class has been created yet."
            />
          )}
          {cells.data?.warnings.map((warning) => (
            <p key={warning} className="mt-3 text-sm text-muted-foreground">
              {warning}
            </p>
          ))}
          <div className="mt-3">
            <NextPage cursor={cells.data?.next_cursor} onNext={onCursor} />
          </div>
        </Feedback>
      </CardContent>
    </Card>
  )
}

function useBrowse(
  fleet: string,
  scope: string,
  body: FilesystemRequest,
  enabled = true
) {
  const { token } = useSession()
  return useQuery({
    queryKey: ["filesystem", fleet, scope, body],
    queryFn: ({ signal }) => browse(token, fleet, scope, body, signal),
    enabled,
    staleTime: 15_000,
    retry: false,
  })
}

function Refused({ reply }: { reply?: FilesystemReply }) {
  if (reply?.op !== "refused") return null
  return (
    <Alert variant="destructive">
      <AlertTitle>{reply.errno}</AlertTitle>
      <AlertDescription>{reply.message}</AlertDescription>
    </Alert>
  )
}

function CellFilesystem({
  fleet,
  scope,
  path,
  onPath,
}: {
  fleet: string
  scope: string
  path: string
  onPath: (path: string) => void
}) {
  const usage = useBrowse(fleet, scope, { op: "usage" })
  const reply = usage.data
  return (
    <>
      <Card>
        <CardHeader>
          <CardTitle>{scope}</CardTitle>
          <CardDescription>
            Aggregate usage against the class's captured quotas.{" "}
            <Link
              className="text-link"
              to={`/fleets/${encodeURIComponent(fleet)}/cells/${encodeURIComponent(scope)}`}
            >
              Inspect cell →
            </Link>
          </CardDescription>
          <CardAction>
            <Refresh
              busy={usage.isFetching}
              onClick={() => void usage.refetch()}
            />
          </CardAction>
        </CardHeader>
        <CardContent>
          <Feedback loading={usage.isPending} error={usage.error}>
            <Refused reply={reply} />
            {reply?.op === "usage" && !reply.usage ? (
              <Nothing
                title="No filesystem"
                description="This cell has never initialized its filesystem."
              />
            ) : null}
            {reply?.op === "usage" && reply.usage ? (
              <div className="grid gap-4 sm:grid-cols-3">
                <Meter
                  label="Logical bytes"
                  used={reply.usage.logical_bytes}
                  limit={reply.quotas.max_logical_bytes}
                  format={bytes}
                />
                <Meter
                  label="Allocated bytes"
                  used={reply.usage.allocated_bytes}
                  limit={reply.quotas.max_allocated_bytes}
                  format={bytes}
                />
                <Meter
                  label="Inodes"
                  used={reply.usage.inodes}
                  limit={reply.quotas.max_inodes}
                  format={(value) => (value ?? 0).toLocaleString()}
                />
                <p className="text-sm text-muted-foreground sm:col-span-3">
                  Revision {reply.usage.revision} · max file{" "}
                  {bytes(Number(reply.quotas.max_file_bytes))} ·{" "}
                  {reply.usage.unlinked_inodes} unlinked inodes retaining{" "}
                  {bytes(Number(reply.usage.unlinked_allocated_bytes))} ·{" "}
                  {reply.usage.discarded_ranges} discarded ranges
                </p>
              </div>
            ) : null}
          </Feedback>
        </CardContent>
      </Card>
      {reply?.op === "usage" && reply.usage ? (
        <Browser
          key={path}
          fleet={fleet}
          scope={scope}
          path={path}
          onPath={onPath}
        />
      ) : null}
    </>
  )
}

function Meter({
  label,
  used,
  limit,
  format,
}: {
  label: string
  used: string
  limit: string
  format: (value: number | null | undefined) => string
}) {
  const ratio = Number(limit) > 0 ? (Number(used) / Number(limit)) * 100 : 0
  return (
    <div className="flex flex-col gap-2">
      <span className="text-sm font-medium">{label}</span>
      <Progress value={Math.min(ratio, 100)} aria-label={label} />
      <span className="text-xs text-muted-foreground">
        {format(Number(used))} of {format(Number(limit))}
      </span>
    </div>
  )
}

function Browser({
  fleet,
  scope,
  path,
  onPath,
}: {
  fleet: string
  scope: string
  path: string
  onPath: (path: string) => void
}) {
  const [after, setAfter] = useState<string | undefined>()
  const listing = useBrowse(fleet, scope, { op: "list", path, after })
  const reply = listing.data
  const isFile = reply?.op === "list" && reply.entry.kind === "file"
  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2 font-mono">
          <FolderOpen aria-hidden />
          {path}
        </CardTitle>
        <CardDescription>
          {reply?.op === "list"
            ? `Revision ${reply.revision}${isFile ? " · file" : ` · ${reply.entries.length} entries on this page`}`
            : "Directory listing"}
        </CardDescription>
        <CardAction className="flex gap-2">
          <Button
            variant="outline"
            disabled={path === "/"}
            onClick={() => onPath(parentPath(path))}
          >
            <ArrowUp data-icon="inline-start" />
            Up
          </Button>
          <Refresh
            busy={listing.isFetching}
            onClick={() => void listing.refetch()}
          />
        </CardAction>
      </CardHeader>
      <CardContent>
        <Feedback loading={listing.isPending} error={listing.error}>
          <Refused reply={reply} />
          {reply?.op === "list" && isFile ? (
            <FileViewer
              fleet={fleet}
              scope={scope}
              path={path}
              entry={reply.entry}
            />
          ) : null}
          {reply?.op === "list" && !isFile ? (
            reply.entries.length ? (
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>Name</TableHead>
                    <TableHead>Size</TableHead>
                    <TableHead>Mode</TableHead>
                    <TableHead>Modified</TableHead>
                    <TableHead>Inode</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {reply.entries.map((entry) => (
                    <EntryRow
                      key={entry.inode + entry.name}
                      entry={entry}
                      onOpen={() => onPath(joinPath(path, entry.name))}
                    />
                  ))}
                </TableBody>
              </Table>
            ) : (
              <Nothing title="Empty directory" description="No entries." />
            )
          ) : null}
          {reply?.op === "list" && reply.next ? (
            <div className="mt-3">
              <NextPage cursor={reply.next} onNext={setAfter} />
            </div>
          ) : null}
        </Feedback>
      </CardContent>
    </Card>
  )
}

function EntryRow({
  entry,
  onOpen,
}: {
  entry: FilesystemEntry
  onOpen: () => void
}) {
  const Icon = entry.kind === "directory" ? Folder : FileIcon
  return (
    <TableRow>
      <TableCell>
        {entry.name_base64 ? (
          <span className="flex items-center gap-2 font-mono">
            <Icon aria-hidden />
            {entry.name}
            <Badge variant="outline">non-UTF-8 name</Badge>
          </span>
        ) : (
          <Button
            variant="link"
            className="h-auto p-0 font-mono"
            onClick={onOpen}
          >
            <Icon data-icon="inline-start" aria-hidden />
            {entry.name}
          </Button>
        )}
      </TableCell>
      <TableCell>
        {entry.kind === "directory" ? "—" : bytes(Number(entry.size))}
      </TableCell>
      <TableCell className="font-mono text-xs">
        {entry.kind === "directory" ? "d" : "-"}
        {permissions(entry.mode)}
      </TableCell>
      <TableCell>{date(entry.mtime_ms)}</TableCell>
      <TableCell className="font-mono text-xs">{entry.inode}</TableCell>
    </TableRow>
  )
}

function FileViewer({
  fleet,
  scope,
  path,
  entry,
}: {
  fleet: string
  scope: string
  path: string
  entry: FilesystemEntry
}) {
  const [offset, setOffset] = useState(0)
  const [hex, setHex] = useState(false)
  const size = Number(entry.size)
  const read = useBrowse(fleet, scope, {
    op: "read",
    path,
    offset: String(offset),
    length: READ_CHUNK,
  })
  const reply = read.data
  const data = reply?.op === "read" ? decodeBase64(reply.data_base64) : null
  const text = data && !hex ? asText(data) : null
  const name = path.slice(path.lastIndexOf("/") + 1) || "file"
  return (
    <div className="flex flex-col gap-3">
      <div className="flex flex-wrap items-center gap-3 text-sm">
        <Badge variant="outline">{bytes(size)}</Badge>
        <span className="font-mono text-xs">
          -{permissions(entry.mode)} · inode {entry.inode} · version{" "}
          {entry.version} · {date(entry.mtime_ms)}
        </span>
      </div>
      <Feedback loading={read.isPending} error={read.error}>
        <Refused reply={reply} />
        {data ? (
          <>
            <div className="flex flex-wrap items-center gap-2">
              <span className="text-sm text-muted-foreground" role="status">
                Bytes {offset.toLocaleString()}–
                {(offset + data.length).toLocaleString()} of{" "}
                {size.toLocaleString()}
              </span>
              <Button
                size="sm"
                variant="outline"
                disabled={offset === 0}
                onClick={() => setOffset(Math.max(0, offset - READ_CHUNK))}
              >
                Previous
              </Button>
              <Button
                size="sm"
                variant="outline"
                disabled={reply?.op !== "read" || reply.eof}
                onClick={() => setOffset(offset + data.length)}
              >
                Next
              </Button>
              <Button size="sm" variant="ghost" onClick={() => setHex(!hex)}>
                {hex ? "Show text" : "Show hex"}
              </Button>
              <Button
                size="sm"
                variant="ghost"
                onClick={() =>
                  download(name, data, "application/octet-stream")
                }
              >
                <Download data-icon="inline-start" />
                Download this range
              </Button>
            </div>
            <pre className="json-view" tabIndex={0}>
              {text ?? hexDump(data, offset)}
            </pre>
          </>
        ) : null}
      </Feedback>
    </div>
  )
}
