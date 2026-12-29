// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import type { ReactNode } from "react"
import { Link } from "react-router-dom"
import { ArrowRight, type LucideIcon } from "lucide-react"
import { ToneIcon } from "@/components/console-ui"
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
} from "@/components/ui/card"
import type { OperationPage } from "@/lib/operations"
import { bySeverity, unresolvedStatuses, type Tone } from "@/lib/status"

export type Issue = {
  tone: Tone
  label: string
  /** How many there are, if anyone knows. */
  count?: number
  to: string
}

/** The first thing on an overview: what to look at now, or that there is nothing. */
export function Attention({
  issues,
  checking,
  calm,
  observed,
}: {
  issues: Issue[]
  /** A part of what `issues` covers is still loading. */
  checking: boolean
  /** The heading when nothing needs attention. */
  calm: string
  observed: ReactNode
}) {
  const worstFirst = issues.toSorted(bySeverity)
  return (
    <section className="attention" aria-labelledby="attention-title">
      <div>
        <h2 id="attention-title">
          <ToneIcon
            tone={worstFirst[0]?.tone ?? (checking ? "neutral" : "good")}
          />
          {worstFirst.length
            ? "Needs attention"
            : checking
              ? "Still checking the operations…"
              : calm}
        </h2>
        <p>{observed}</p>
      </div>
      {worstFirst.length ? (
        <ul>
          {worstFirst.map(({ tone, label, count, to }) => (
            <li key={label}>
              <Link to={to}>
                <ToneIcon tone={tone} />
                <span>{label}</span>
                {count === undefined ? null : (
                  <strong>{count.toLocaleString()}</strong>
                )}
                <ArrowRight aria-hidden />
              </Link>
            </li>
          ))}
        </ul>
      ) : null}
    </section>
  )
}

/** The recorded changes that someone should check. A log that cannot be read is an
 * issue of its own, because its silence would look like good news. */
export function reviewIssues({
  data,
  error,
}: {
  data?: OperationPage
  error: Error | null
}): Issue[] {
  if (!data)
    return error
      ? [
          {
            tone: "warning",
            label: "Operations could not be checked",
            to: "../operations?view=review",
          },
        ]
      : []
  const count = unresolvedStatuses.reduce(
    (sum, status) => sum + (data.counts?.[status] ?? 0),
    0
  )
  return count
    ? [
        {
          tone: "warning",
          label: "Operations to review",
          count,
          to: "../operations?view=review",
        },
      ]
    : []
}

export function Metrics({
  items,
}: {
  items: {
    label: string
    value: ReactNode
    note: ReactNode
    icon: LucideIcon
  }[]
}) {
  return (
    <div className="metric-grid">
      {items.map(({ label, value, note, icon: Icon }) => (
        <Card key={label}>
          <CardHeader>
            <CardDescription>{label}</CardDescription>
            <CardAction>
              <Icon className="metric-icon" aria-hidden />
            </CardAction>
          </CardHeader>
          <CardContent>
            <div className="metric-value">{value}</div>
            <p className="metric-caption">{note}</p>
          </CardContent>
        </Card>
      ))}
    </div>
  )
}
