// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { Link } from "react-router-dom"
import { ArrowRight } from "lucide-react"
import { CopyValue, Status, Time } from "@/components/console-ui"
import { StopReceiptView } from "@/components/stop-receipt"
import { Button } from "@/components/ui/button"
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from "@/components/ui/sheet"
import type { Operation } from "@/lib/api"
import { eventReceiptPath, stopLocator, targetPath } from "@/lib/operations"
import { useSession } from "@/lib/session"
import { duration, operationStatus, words } from "@/lib/status"
import { elapsed } from "@/lib/time"

/** One recorded change: what it did, what its result means, and where to look. */
export function OperationDetails({
  fleet,
  operation,
  onClose,
}: {
  fleet: string
  operation: Operation | null
  onClose: () => void
}) {
  return (
    <Sheet
      open={operation !== null}
      onOpenChange={(open) => {
        if (!open) onClose()
      }}
    >
      <SheetContent className="resource-detail-sheet">
        {operation ? <Details fleet={fleet} operation={operation} /> : null}
      </SheetContent>
    </Sheet>
  )
}

function Details({
  fleet,
  operation,
}: {
  fleet: string
  operation: Operation
}) {
  const { session } = useSession()
  const { label, tone, meaning } = operationStatus(operation.status)
  const took = duration(operation)
  const target = targetPath(fleet, operation)
  const receipt =
    operation.actor === session.user ? eventReceiptPath(fleet, operation) : null
  const stop = stopLocator(operation)
  return (
    <>
      <SheetHeader>
        <SheetTitle>{words(operation.action)}</SheetTitle>
        <SheetDescription className="break-all">
          {operation.target}
        </SheetDescription>
      </SheetHeader>
      <div className="resource-detail-body">
        <div className="operation-meaning" data-tone={tone}>
          <Status label={label} tone={tone} />
          <p>{meaning}</p>
        </div>
        <div className="flex flex-wrap gap-2">
          {target ? (
            <Button variant="outline" asChild>
              <Link to={target}>
                Open the target
                <ArrowRight data-icon="inline-end" />
              </Link>
            </Button>
          ) : null}
          {receipt ? (
            <Button variant="outline" asChild>
              <Link to={receipt}>Look up the durable receipt</Link>
            </Button>
          ) : null}
        </div>
        <dl className="detail-grid">
          <dt>Started</dt>
          <dd>
            <Time value={operation.started_at} />
          </dd>
          <dt>Outcome recorded</dt>
          <dd>
            {took === null ? (
              "Not recorded"
            ) : (
              <>
                <Time value={operation.finished_at} /> · after {elapsed(took)}
              </>
            )}
          </dd>
          <dt>Changed by</dt>
          <dd>{operation.actor}</dd>
          <dt>Operation ID</dt>
          <dd className="flex items-center gap-1">
            <code>{operation.id}</code>
            <CopyValue value={operation.id} />
          </dd>
        </dl>
        {stop ? <StopReceiptView fleet={fleet} target={stop} /> : null}
        <p className="text-xs text-muted-foreground">
          The record leaves out values, keys and credentials.
        </p>
      </div>
    </>
  )
}
