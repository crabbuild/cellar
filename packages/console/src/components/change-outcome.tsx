// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import type { ReactNode } from "react"
import { Link, useParams } from "react-router-dom"
import { ToneIcon } from "@/components/console-ui"
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert"
import { ApiError, type Operation } from "@/lib/api"
import type { ResourceReply } from "@/lib/resource"

/** What the last change on this page did. It stays until the next change. */
export function ChangeOutcome({
  change,
  children,
}: {
  change: { data?: ResourceReply; error: Error | null }
  /** What happened, for a change that succeeded. */
  children?: ReactNode
}) {
  const { data, error } = change
  if (error) {
    const record = error instanceof ApiError ? error.operation : undefined
    return (
      <Alert variant="destructive">
        <ToneIcon tone="error" />
        <AlertTitle>
          {record ? "The outcome is not known" : "The change was not made"}
        </AlertTitle>
        <AlertDescription>
          {error.message}{" "}
          {record ? (
            <>
              The change may have happened anyway. Check the result here before
              you repeat it. <Recorded operation={record} />
            </>
          ) : null}
        </AlertDescription>
      </Alert>
    )
  }
  if (!data) return null
  return (
    <Alert>
      <ToneIcon tone={data.replayed ? "neutral" : "good"} />
      <AlertTitle>
        {data.replayed
          ? "This change was already recorded, so it was not sent again"
          : children}
      </AlertTitle>
      {data.operation ? (
        <AlertDescription>
          <Recorded operation={data.operation} />
        </AlertDescription>
      ) : null}
    </Alert>
  )
}

function Recorded({ operation }: { operation: Operation }) {
  const { fleet = "" } = useParams()
  return (
    <Link
      to={`/fleets/${encodeURIComponent(fleet)}/operations?search=${encodeURIComponent(operation.id)}`}
    >
      See the record
    </Link>
  )
}
