// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { Status, Time } from "@/components/console-ui"
import { bytes } from "@/lib/api"
import { words } from "@/lib/status"
import { elapsed, useNow } from "@/lib/time"

type Source = "fleet" | "bucket" | "unknown"
type Totals = {
  accepted: number
  rejected: number
  released_outputs: number
  refused_outputs: number
}
export type DurabilitySample = {
  generation: string
  sampled_ms: number
  completeness: "partial" | "complete"
  authoritative: boolean
  owner?: {
    mode: "fleet" | "bucket"
    target: number
    minimum: number
    assignment_changes?: number
    reduced_width_ms?: number
    receiver_declines?: number
    /** Of the last 5 seconds: disk share, bytes/s, p99 fsync in µs, appends now. */
    receiver_pressure?: number[] | null
    installed: number
    eligible: number
    reason: string
    distinct_domains?: number | null
    outstanding_rows?: number | null
    outstanding_bytes?: number | null
    oldest_ms?: number | null
    reserved_bytes?: number | null
    blocked_recovery_phase?: string | null
    last_coverage?: number | null
  } | null
  adapter?: { started: number; fleet: number; bucket: number; errors: number }
  decisions?: { default: Partial<Record<Source, Totals>> }
}

const sources: Source[] = ["fleet", "bucket", "unknown"]
type Reading = number | null | undefined
const reading = (value: Reading, print: (value: number) => string) =>
  typeof value === "number" && Number.isSafeInteger(value) && value >= 0
    ? print(value)
    : "Unknown"
const count = (value: Reading) =>
  reading(value, (value) => value.toLocaleString())
const size = (value: Reading) => reading(value, bytes)
const time = (ms: Reading) => reading(ms, elapsed)

export function NodeDurability({
  sample,
  generation,
  current,
}: {
  sample?: DurabilitySample | null
  generation: string
  current: boolean
}) {
  const now = useNow()
  if (!sample || !Number.isSafeInteger(sample.sampled_ms)) {
    return <p>Durability sample unavailable</p>
  }
  if (sample.generation !== generation) {
    return <p>Node generation changed. Inspect live state again.</p>
  }
  const stale = !current || Math.abs(now - sample.sampled_ms) > 30_000
  const owner = sample.owner
  return (
    <section className="space-y-3 border-t pt-4" aria-label="Durability">
      <div className="flex flex-wrap items-center gap-2">
        <h3 className="font-medium">Durability</h3>
        {stale && <Status label="Stale sample" tone="warning" />}
        {sample.completeness !== "complete" && (
          <Status label="Partial sample" tone="warning" />
        )}
        {!sample.authoritative && (
          <Status label="Authority unconfirmed" tone="warning" />
        )}
      </div>
      <p className="text-sm break-all text-muted-foreground">
        <Time value={sample.sampled_ms} /> · Generation {sample.generation}
      </p>
      <dl className="detail-grid">
        <dt>Owner policy</dt>
        <dd>
          {owner
            ? [owner.mode, owner.reason].filter(Boolean).map(words).join(" · ")
            : "Unknown"}
        </dd>
        <dt>Installed / eligible followers</dt>
        <dd>
          {count(owner?.installed)} / {count(owner?.eligible)}
        </dd>
        <dt>Minimum / target followers</dt>
        <dd>
          {count(owner?.minimum)} / {count(owner?.target)}
        </dd>
        <dt>Distinct failure domains</dt>
        <dd>{count(owner?.distinct_domains)}</dd>
        <dt>Time below target</dt>
        <dd>{time(owner?.reduced_width_ms)}</dd>
        <dt>Follower changes</dt>
        <dd>{count(owner?.assignment_changes)}</dd>
        <dt>Rows waiting for the bucket</dt>
        <dd>
          {count(owner?.outstanding_rows)} · {size(owner?.outstanding_bytes)}
        </dd>
        <dt>Oldest waiting row</dt>
        <dd>{time(owner?.oldest_ms)}</dd>
        <dt>Received from other nodes</dt>
        <dd>
          {reading(
            owner?.receiver_pressure?.[1],
            (value) => `${bytes(value)} per second`
          )}
        </dd>
        <dt>Slowest disk flushes (p99)</dt>
        <dd>
          {reading(owner?.receiver_pressure?.[2], (value) =>
            elapsed(value / 1000)
          )}
        </dd>
        <dt>Appends refused for others</dt>
        <dd>{count(owner?.receiver_declines)}</dd>
        <dt>Send buffer in use</dt>
        <dd>{size(owner?.reserved_bytes)}</dd>
        <dt>Last coverage</dt>
        <dd>{count(owner?.last_coverage)}</dd>
        <dt>Blocked recovery phase</dt>
        <dd>
          {owner?.blocked_recovery_phase
            ? words(owner.blocked_recovery_phase)
            : "Unknown"}
        </dd>
        <dt>Adapter waits / errors</dt>
        <dd>
          {count(sample.adapter?.started)} / {count(sample.adapter?.errors)}
        </dd>
      </dl>
      <div className="overflow-x-auto">
        <table className="w-full text-left text-sm tabular-nums">
          <caption className="pb-2 text-left text-muted-foreground">
            Default requirement · Cumulative since startup
          </caption>
          <thead>
            <tr>
              {[
                "Source",
                "Adapter successes",
                "Accepted barriers",
                "Rejected barriers",
                "Released outputs",
                "Refused outputs",
              ].map((label) => (
                <th key={label} className="py-2 pr-4 font-medium">
                  {label}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {sources.map((source) => {
              const row = sample.decisions?.default?.[source]
              return (
                <tr className="border-t" key={source}>
                  <th scope="row" className="py-2 pr-4 font-medium capitalize">
                    {source}
                  </th>
                  <td>
                    {source === "unknown"
                      ? "—"
                      : count(sample.adapter?.[source])}
                  </td>
                  <td>{count(row?.accepted)}</td>
                  <td>{count(row?.rejected)}</td>
                  <td>{count(row?.released_outputs)}</td>
                  <td>{count(row?.refused_outputs)}</td>
                </tr>
              )
            })}
          </tbody>
        </table>
      </div>
      <p className="text-sm text-muted-foreground">
        A single barrier can release multiple outputs. Client delivery requires
        receipt verification.
      </p>
    </section>
  )
}
