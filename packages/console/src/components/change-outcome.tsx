// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import type { ReactNode } from "react"
import { Link, useParams } from "react-router-dom"
import { ToneIcon } from "@/components/console-ui"
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert"
import { ApiError, outcomeUnknown, type Operation } from "@/lib/api"
import type { ResourceReply } from "@/lib/resource"
import { sentence } from "@/lib/status"

/** The button that makes a change can be far below this message on a phone. Only the
 * first message moves the page: a jump half a minute later could cause a wrong click. */
const reveal = (message: HTMLElement | null) =>
  message?.scrollIntoView({ block: "nearest" })

/** Says that a change is still under way. A node can take half a minute to answer. */
export function ChangePending() {
  return (
    <Alert role="status" ref={reveal}>
      <ToneIcon tone="active" />
      <AlertTitle>The change is under way. Waiting for its result…</AlertTitle>
    </Alert>
  )
}

/** Why a change failed, and whether it can have happened anyway. */
export function ChangeFailure({
  error,
  unknown = outcomeUnknown(error),
  children,
}: {
  error: Error
  /** Set it if an earlier try of the same change can have happened. */
  unknown?: boolean
  /** How to go on, when there is something better than to look at the result. */
  children?: ReactNode
}) {
  const record = error instanceof ApiError ? error.operation : undefined
  return (
    <Alert variant="destructive">
      <ToneIcon tone="error" />
      <AlertTitle>
        {unknown ? "The outcome is not known" : "The change was not made"}
      </AlertTitle>
      <AlertDescription>
        {unknown ? null : `${sentence(error.message)} `}
        {children ??
          (unknown
            ? "The change may have happened anyway. Check the result before you repeat it. "
            : null)}
        {unknown || record ? <Recorded operation={record} /> : null}
        {/* What to do comes first, because this can be any words from any layer. */}
        {unknown ? (
          <span className="block">Error: {sentence(error.message)}</span>
        ) : null}
      </AlertDescription>
    </Alert>
  )
}

/** What the last change on this page did. It stays until the next change. */
export function ChangeOutcome({
  change,
  children,
}: {
  change: { data?: ResourceReply; error: Error | null; isPending: boolean }
  /** What happened, for a change that succeeded. */
  children?: ReactNode
}) {
  const { data, error, isPending } = change
  if (isPending) return <ChangePending />
  if (error) return <ChangeFailure error={error} />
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

/** A reply that got lost names no operation, but the log can still have it. */
function Recorded({ operation }: { operation?: Operation }) {
  const { fleet = "" } = useParams()
  const log = `/fleets/${encodeURIComponent(fleet)}/operations`
  return operation ? (
    <Link to={`${log}?search=${encodeURIComponent(operation.id)}`}>
      See the record
    </Link>
  ) : (
    <Link to={log}>Open Operations</Link>
  )
}
