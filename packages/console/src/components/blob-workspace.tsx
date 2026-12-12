// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { useState } from "react"
import { useQuery } from "@tanstack/react-query"
import { ArrowUp, Download, File as FileIcon, Folder, Trash2 } from "lucide-react"
import { toast } from "sonner"
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card"
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert"
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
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
import {
  Feedback,
  JsonView,
  NextPage,
  Nothing,
  Refresh,
} from "@/components/console-ui"
import { bytes, date } from "@/lib/api"
import { asText, decodeBase64, hexDump } from "@/lib/filesystem"
import {
  download,
  resourceRequest,
  useResourceAction,
  type ResourceTarget,
} from "@/lib/resource"
import { useSession } from "@/lib/session"

/** Bytes rendered inline; downloads carry everything that was read. */
const PREVIEW_BYTES = 64 * 1024

type BlobObject = {
  key: string
  size: number
  version: string | null
  etag: string | null
  uploaded: number
  http: Record<string, string | null | undefined>
  custom: Record<string, string>
  checksums: Record<string, string>
  storageClass: string
}
type BlobPage = {
  objects: BlobObject[]
  prefixes: string[]
  truncated: boolean
  cursor: string | null
}
type BlobDownload = BlobObject & {
  range: { offset: number; length: number }
  truncated: boolean
  data_base64: string
}

export default function BlobWorkspace({
  target,
  canRead,
  canWrite,
}: {
  target: ResourceTarget
  canRead: boolean
  canWrite: boolean
}) {
  const { token } = useSession()
  const [prefix, setPrefix] = useState("")
  const [draft, setDraft] = useState("")
  const [cursor, setCursor] = useState<string | null>(null)
  const [selected, setSelected] = useState<string | null>(null)
  const listing = useQuery({
    queryKey: ["blob", target, prefix, cursor],
    queryFn: ({ signal }) =>
      resourceRequest(
        token,
        target,
        { action: "blob_list", prefix, cursor, delimiter: "/" },
        signal
      ).then((reply) => reply.result as BlobPage),
    enabled: canRead && Boolean(target.identity),
    retry: false,
  })
  const open = (next: string) => {
    setPrefix(next)
    setDraft(next)
    setCursor(null)
    setSelected(null)
  }
  const parent = prefix.replace(/[^/]*\/?$/, "")
  if (!canRead)
    return (
      <Alert>
        <AlertTitle>Data access required</AlertTitle>
        <AlertDescription>
          Listing objects needs data read access to this fleet.
        </AlertDescription>
      </Alert>
    )
  return (
    <>
      <Card>
        <CardHeader>
          <CardTitle>Objects</CardTitle>
          <CardDescription>
            Keys in this binding's bucket, grouped by “/”. Reads use the same
            key scoping as the application binding.
          </CardDescription>
          <CardAction className="flex gap-2">
            <Button
              variant="outline"
              disabled={!prefix}
              onClick={() => open(parent)}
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
        <CardContent className="flex flex-col gap-4">
          <form
            className="flex items-end gap-2"
            onSubmit={(event) => {
              event.preventDefault()
              open(draft)
            }}
          >
            <Field>
              <FieldLabel htmlFor="blob-prefix">Prefix</FieldLabel>
              <Input
                id="blob-prefix"
                className="w-96 font-mono"
                placeholder="reports/2026/"
                value={draft}
                onChange={(event) => setDraft(event.target.value)}
              />
            </Field>
            <Button type="submit" variant="outline">
              List
            </Button>
          </form>
          <Feedback loading={listing.isPending} error={listing.error}>
            {listing.data &&
            (listing.data.prefixes.length || listing.data.objects.length) ? (
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>Key</TableHead>
                    <TableHead>Size</TableHead>
                    <TableHead>Content type</TableHead>
                    <TableHead>Uploaded</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {listing.data.prefixes.map((name) => (
                    <TableRow key={`prefix:${name}`}>
                      <TableCell>
                        <Button
                          variant="link"
                          className="h-auto p-0 font-mono"
                          onClick={() => open(name)}
                        >
                          <Folder data-icon="inline-start" aria-hidden />
                          {name.slice(prefix.length)}
                        </Button>
                      </TableCell>
                      <TableCell>—</TableCell>
                      <TableCell>—</TableCell>
                      <TableCell>—</TableCell>
                    </TableRow>
                  ))}
                  {listing.data.objects.map((object) => (
                    <TableRow
                      key={object.key}
                      data-state={
                        object.key === selected ? "selected" : undefined
                      }
                    >
                      <TableCell>
                        <Button
                          variant="link"
                          className="h-auto p-0 font-mono"
                          onClick={() => setSelected(object.key)}
                        >
                          <FileIcon data-icon="inline-start" aria-hidden />
                          {object.key.slice(prefix.length)}
                        </Button>
                      </TableCell>
                      <TableCell>{bytes(object.size)}</TableCell>
                      <TableCell className="font-mono text-xs">
                        {object.http?.contentType ?? "—"}
                      </TableCell>
                      <TableCell>{date(object.uploaded)}</TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            ) : (
              <Nothing
                title="No objects"
                description={
                  prefix
                    ? "No keys start with this prefix."
                    : "This bucket holds no objects yet."
                }
              />
            )}
            <NextPage
              cursor={listing.data?.truncated ? listing.data.cursor : null}
              onNext={setCursor}
            />
          </Feedback>
        </CardContent>
      </Card>
      {selected ? (
        <BlobObjectCard
          key={selected}
          target={target}
          objectKey={selected}
          canWrite={canWrite}
          onDeleted={() => {
            setSelected(null)
            void listing.refetch()
          }}
        />
      ) : null}
    </>
  )
}

function BlobObjectCard({
  target,
  objectKey,
  canWrite,
  onDeleted,
}: {
  target: ResourceTarget
  objectKey: string
  canWrite: boolean
  onDeleted: () => void
}) {
  const { token } = useSession()
  const [confirming, setConfirming] = useState(false)
  const [hex, setHex] = useState(false)
  const object = useQuery({
    queryKey: ["blob-object", target, objectKey],
    queryFn: ({ signal }) =>
      resourceRequest(
        token,
        target,
        { action: "blob_get", key: objectKey },
        signal
      ).then((reply) => reply.result as BlobDownload | null),
    retry: false,
  })
  const remove = useResourceAction(target)
  const data = object.data ? decodeBase64(object.data.data_base64) : null
  const preview = data?.subarray(0, PREVIEW_BYTES)
  const text = preview && !hex ? asText(preview) : null
  const name = objectKey.slice(objectKey.lastIndexOf("/") + 1) || "object"
  return (
    <Card>
      <CardHeader>
        <CardTitle className="font-mono break-all">{objectKey}</CardTitle>
        <CardDescription>
          {object.data
            ? `${bytes(object.data.size)} · ${object.data.storageClass} · uploaded ${date(object.data.uploaded)}`
            : "Object"}
        </CardDescription>
        <CardAction className="flex gap-2">
          <Button
            variant="destructive"
            disabled={!canWrite || remove.isPending}
            onClick={() => setConfirming(true)}
          >
            <Trash2 data-icon="inline-start" />
            Delete
          </Button>
        </CardAction>
      </CardHeader>
      <CardContent className="flex flex-col gap-4">
        <Feedback loading={object.isPending} error={object.error}>
          {object.data === null ? (
            <Nothing
              title="Object not found"
              description="It was deleted after the listing."
            />
          ) : null}
          {object.data && data ? (
            <>
              <JsonView
                value={{
                  etag: object.data.etag,
                  version: object.data.version,
                  http: object.data.http,
                  custom: object.data.custom,
                  checksums: object.data.checksums,
                }}
              />
              <div className="flex flex-wrap items-center gap-2">
                {data.length > PREVIEW_BYTES ? (
                  <Badge variant="outline">
                    Previewing the first {bytes(PREVIEW_BYTES)}
                  </Badge>
                ) : null}
                {object.data.truncated ? (
                  <Badge variant="warning">
                    Downloaded the first {bytes(data.length)}
                  </Badge>
                ) : null}
                <Button size="sm" variant="ghost" onClick={() => setHex(!hex)}>
                  {hex ? "Show text" : "Show hex"}
                </Button>
                <Button
                  size="sm"
                  variant="ghost"
                  onClick={() =>
                    download(
                      name,
                      data,
                      object.data?.http?.contentType ??
                        "application/octet-stream"
                    )
                  }
                >
                  <Download data-icon="inline-start" />
                  {object.data.truncated ? "Download shown bytes" : "Download"}
                </Button>
              </div>
              <pre className="json-view" tabIndex={0}>
                {text ?? hexDump(data.subarray(0, PREVIEW_BYTES), 0)}
              </pre>
            </>
          ) : null}
        </Feedback>
      </CardContent>
      <AlertDialog open={confirming} onOpenChange={setConfirming}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Delete object</AlertDialogTitle>
            <AlertDialogDescription>
              Permanently delete {objectKey} from {target.application} /{" "}
              {target.binding}. Applications reading this key will no longer
              find it.
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>Cancel</AlertDialogCancel>
            <AlertDialogAction
              onClick={() =>
                remove.mutate(
                  { action: "blob_delete", key: objectKey },
                  {
                    onSuccess: (reply) => {
                      if (reply.replayed)
                        toast.info("This delete was already recorded.")
                      else toast.success("Object deleted")
                      onDeleted()
                    },
                    onError: (error: Error) => toast.error(error.message),
                  }
                )
              }
            >
              Delete object
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </Card>
  )
}
