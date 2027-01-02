// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useState } from "react"
import { useQuery } from "@tanstack/react-query"
import { ApiError } from "@/lib/api"
import { short, raftRequest, type RaftDiscovery } from "@/lib/raft"
import { useSession } from "@/lib/session"
import { Refresh, Status } from "@/components/console-ui"
import { DiscoveryMode } from "@/components/raft-discovery-mode"
import { Button } from "@/components/ui/button"
import {
  Card,
  CardHeader,
  CardAction,
  CardTitle,
  CardDescription,
  CardContent,
} from "@/components/ui/card"
import {
  Table,
  TableHead,
  TableHeader,
  TableBody,
  TableRow,
  TableCell,
} from "@/components/ui/table"

export function RaftDiscoveryPanel({ fleet }: { fleet: string }) {
  const [cursor, setCursor] = useState("")
  const { token } = useSession()
  const path =
    "/discovery?limit=32" +
    (cursor ? "&cursor=" + encodeURIComponent(cursor) : "")
  const query = useQuery({
    queryKey: ["raft", fleet, path],
    queryFn: async ({ signal }) => {
      // Include the whole round trip in the age bound. The browser and the
      // observer do not share a clock, and a slow response can arrive stale.
      const start = performance.now()
      const page = await raftRequest<RaftDiscovery>(token, fleet, path, {
        signal,
      })
      const elapsed = Math.ceil(performance.now() - start)
      return { page, validFor: Math.max(0, 5000 - page.trust_age_ms - elapsed) }
    },
    staleTime: (q) => q.state.data?.validFor ?? 0,
    refetchInterval: (q) => (q.state.status === "success" ? 3000 : false),
    retry: false,
  })
  const page = query.data?.page
  if (
    query.isPending ||
    (query.error instanceof ApiError && query.error.status === 501)
  )
    return null
  const expired = page?.fresh && query.isStale
  const degraded =
    page &&
    (expired ||
      !page.fresh ||
      page.phase !== "active" ||
      page.revoked_peers > 0 ||
      page.observed_peers < page.eligible_peers ||
      page.exchange_age_ms === null ||
      page.exchange_age_ms > 30000)
  return (
    <Card>
      <CardHeader>
        <CardTitle>Foca discovery</CardTitle>
        <CardDescription>
          Local observations at sample time. Check each group separately for
          quorum.
        </CardDescription>
        <CardAction>
          <Refresh
            busy={query.isFetching}
            onClick={() => {
              if (cursor) setCursor("")
              else void query.refetch()
            }}
          />
        </CardAction>
      </CardHeader>
      <CardContent className="space-y-3">
        <DiscoveryMode
          key={fleet}
          fleet={fleet}
          page={query.error ? undefined : page}
          expired={query.isStale}
          refresh={() => {
            if (cursor) setCursor("")
            else void query.refetch()
          }}
        />
        {!page || query.error ? (
          <p role="alert">
            Discovery sample unavailable. Refresh from the first page.
          </p>
        ) : (
          <>
            <div className="flex flex-wrap items-center gap-3">
              <Status
                tone={degraded ? "warning" : "good"}
                label={expired ? "Sample expired" : page.phase}
              />
              <span title={page.observer}>
                Observer {short(page.observer)} · generation {page.generation}
              </span>
              <span>
                {page.observed_peers} of {page.eligible_peers} peers observed
              </span>
              <span>
                Partition {page.partition} · {page.partitions} total ·{" "}
                {page.remote_participants} remote participants
              </span>
              <span>
                Revision {page.observed_revision} · trust age{" "}
                {page.trust_age_ms} ms
              </span>
            </div>
            <p className="text-sm">
              Mode · {page.mode.replaceAll("_", " ")} ·{" "}
              {page.proposed_refreshes} proposed refreshes ·{" "}
              {page.suppressed_refreshes} suppressed
            </p>
            {!expired &&
              page.fresh &&
              page.disruption_held &&
              page.mode === "targeted_only" && (
                <p role="status">
                  Wait for the fleet operation to release the disruption slot
                  before resuming gossip.
                </p>
              )}
            {degraded ? (
              <p role="alert">
                {expired
                  ? "Waiting for a current sample. Check the observer connection."
                  : !page.fresh
                    ? "Restore catalog access and check the local boot."
                    : page.phase === "revoked" || page.revoked_peers > 0
                      ? "Replace revoked discovery certificates. Verify quorum separately."
                      : page.mode === "targeted_only"
                        ? "Foca is suspended. Check targeted endpoint resolution and each quorum separately."
                        : !page.eligible_peers
                          ? "No other discovery participants are enrolled in this partition."
                          : "Check certificates, listener reachability and peer generations. Verify missing endpoints directly."}
              </p>
            ) : null}
            <p className="text-sm text-muted-foreground">
              Last exchange{" "}
              {page.exchange_age_ms === null
                ? "unknown"
                : page.exchange_age_ms + " ms before sample"}{" "}
              · {page.renewals} renewals ({page.automatic_renewals} automatic,{" "}
              {page.rollout_steps} rollout steps) · {page.failed_connections}{" "}
              failed connections · {page.rejected_frames} rejected frames ·{" "}
              {page.dropped_frames} dropped frames
            </p>
            <p className="text-sm text-muted-foreground">
              Roster since startup · {page.feed_requests} requests (
              {page.renewal_samples} supplemental) · {page.feed_replies}{" "}
              accepted replies
            </p>
            {(page.missing_requests > 0 || page.missing_deferred > 0) && (
              <p className="text-sm text-muted-foreground">
                Missing peers since startup · {page.missing_requests} direct
                requests · {page.missing_failures} failed ·{" "}
                {page.missing_deferred} deferred
                {page.missing_growth_deferred != null &&
                  ` (${page.missing_growth_deferred} while membership grew)`}
              </p>
            )}
            {page.backoff_reason && page.fresh && !expired && (
              <p className="text-sm">
                Local gossip backoff ·{" "}
                {page.backoff_reason.replaceAll("_", " ")}
              </p>
            )}
            {page.last_renewal && (
              <p className="text-sm">
                Last renewal · {page.last_renewal.replaceAll("_", " ")}
              </p>
            )}
            {page.failed_connections > 0 && (
              <details className="text-sm">
                <summary className="cursor-pointer">
                  Connection failures since startup
                </summary>
                <dl className="mt-2 grid grid-cols-[auto_1fr] gap-x-4 gap-y-1">
                  <dt>Inbound</dt>
                  <dd>
                    {page.connection_failures.inbound_timeouts} timeouts ·{" "}
                    {page.connection_failures.inbound_errors} other failures
                  </dd>
                  <dt>Outbound</dt>
                  <dd>
                    {page.connection_failures.outbound_timeouts} timeouts ·{" "}
                    {page.connection_failures.outbound_errors} other failures
                  </dd>
                </dl>
              </details>
            )}
            {page.rollout ? (
              <section className="space-y-1 text-sm">
                <h3 className="font-medium">
                  Trust rollout ·{" "}
                  {page.fresh && !expired
                    ? page.rollout.retired === page.rollout.participants
                      ? "Complete"
                      : page.rollout.paused_for_disruption
                        ? "Paused during disruption"
                        : "In progress"
                    : "Last known state"}
                </h3>
                <p>
                  Of {page.rollout.participants} boots,{" "}
                  {page.rollout.overlap_ready} accepted the overlap,{" "}
                  {page.rollout.leaves_ready} verified new leaves and{" "}
                  {page.rollout.retired} retired old roots.
                </p>
                {page.fresh &&
                  !expired &&
                  page.rollout.managed_inbound_recent != null &&
                  page.rollout.managed_outbound_recent != null && (
                    <p>
                      Managed traffic in the last 30 seconds · inbound{" "}
                      {page.rollout.managed_inbound_recent ? "seen" : "missing"}{" "}
                      · outbound{" "}
                      {page.rollout.managed_outbound_recent
                        ? "seen"
                        : "missing"}
                    </p>
                  )}
                <p className="text-xs break-all text-muted-foreground">
                  Operation {page.rollout.operation_id}
                </p>
              </section>
            ) : null}
            <details>
              <summary className="cursor-pointer">
                Observer credentials at sample time
              </summary>
              <dl className="mt-2 grid gap-1 text-sm">
                <dt>Observer</dt>
                <dd className="font-mono break-all">{page.observer}</dd>
                <dt>Certificate SHA-256</dt>
                <dd className="font-mono break-all">
                  {page.certificate_sha256}
                </dd>
                <dt>Trust bundle SHA-256</dt>
                <dd className="font-mono break-all">{page.trust_bundle}</dd>
              </dl>
            </details>
            {page.members.length ? (
              <details>
                <summary className="cursor-pointer">Eligible peers</summary>
                {page.members.some((member) => member.service_only) ? (
                  <p className="mt-2 text-sm text-muted-foreground">
                    Service-only peers cannot vote or replace a failed voter.
                    Resolve the service by node ID in the catalog and verify
                    application readiness before routing traffic.
                  </p>
                ) : null}
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Node</TableHead>
                      <TableHead>Role</TableHead>
                      <TableHead>Boot epoch</TableHead>
                      <TableHead>Generation</TableHead>
                      {page.rollout ? <TableHead>Trust stage</TableHead> : null}
                      <TableHead>Observed</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {page.members.map((m) => (
                      <TableRow key={m.node}>
                        <TableCell className="font-mono">{m.node}</TableCell>
                        <TableCell>
                          {m.service_only ? "Service only" : "Managed host"}
                        </TableCell>
                        <TableCell>{m.epoch}</TableCell>
                        <TableCell>{m.generation}</TableCell>
                        {page.rollout ? (
                          <TableCell>
                            {m.service_only
                              ? "Outside managed rollout"
                              : (m.trust_stage ?? "Unknown")}
                          </TableCell>
                        ) : null}
                        <TableCell>
                          {m.revoked
                            ? "Revoked"
                            : m.observed
                              ? "Yes"
                              : "Unknown"}
                        </TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              </details>
            ) : null}
            {page.next_cursor ? (
              <Button
                size="sm"
                variant="outline"
                onClick={() => setCursor(page.next_cursor ?? "")}
              >
                Next peers
              </Button>
            ) : null}
          </>
        )}
        {cursor ? (
          <Button size="sm" variant="outline" onClick={() => setCursor("")}>
            First page
          </Button>
        ) : null}
      </CardContent>
    </Card>
  )
}
