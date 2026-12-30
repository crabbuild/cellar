// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import {
  NodeDurability,
  type DurabilitySample,
} from "@/components/node-durability"
import { NodeRetirement } from "@/components/node-retirement"
import { NodeStopControls } from "@/components/node-stop-controls"
import { useState } from "react"
import { useMutation, useQueryClient } from "@tanstack/react-query"
import { Activity, Pause, Play, RotateCw } from "lucide-react"
import { Button } from "@/components/ui/button"
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card"
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert"
import { ChangeOutcome } from "@/components/change-outcome"
import { ConfirmDialog } from "@/components/confirm-dialog"
import { Status, Time } from "@/components/console-ui"
import { fleetPath, request, type Node } from "@/lib/api"
import { newId } from "@/lib/ids"
import { useMissedFailure, type ResourceReply } from "@/lib/resource"
import { useCan, useSession } from "@/lib/session"

type Live = {
  durability?: DurabilitySample | null
  generation: string
  authoritative: boolean
  fleet_ready: boolean
  draining: boolean
  observed_at: number
  capabilities: { balancing: boolean; reload: boolean; stop?: boolean }
  deployment: { version: string; generation: number } | null
}
type Action = "state" | "pause_balancing" | "resume_balancing" | "reload"
const labels: Record<Action, string> = {
  state: "Inspect live state",
  pause_balancing: "Pause balancing",
  resume_balancing: "Resume balancing",
  reload: "Reload deployment",
}
/** What the node did, once it answers. */
function outcome(action: Action, reply?: ResourceReply) {
  if (action !== "reload")
    return `${action === "pause_balancing" ? "Pause" : "Resume"} requested. The fleet sees it when the node next renews its lease.`
  const { outcome, version } = (reply?.result ?? {}) as {
    outcome?: string
    version?: string
  }
  return `The node ${outcome === "unchanged" ? "already runs" : "now runs"} deployment ${version}.`
}

export function NodeControls({ fleet, node }: { fleet: string; node: Node }) {
  const { token } = useSession()
  const can = useCan(fleet)
  const cache = useQueryClient()
  const [live, setLive] = useState<Live | null>(null)
  const [confirmation, setConfirmation] = useState<Action | null>(null)
  const missed = useMissedFailure(fleet, `Node ${node.id}`)
  const mutation = useMutation({
    mutationFn: (action: Action) =>
      request<ResourceReply>(
        token,
        fleetPath(fleet, `/nodes/${encodeURIComponent(node.id)}/action`),
        {
          method: "POST",
          body: JSON.stringify({
            generation: node.generation,
            action,
            operation_id: newId(),
          }),
        }
      ),
    onSuccess: (reply, action) => {
      if (action === "state") setLive(reply.result as Live)
    },
    onError: (error, action) => {
      if (action !== "state") missed(error)
    },
    onSettled: (_reply, _error, action) => {
      if (action !== "state")
        void cache.invalidateQueries({
          queryKey: [fleetPath(fleet, "/operations")],
        })
    },
  })
  const observed = live?.generation === node.generation ? live : null
  return (
    <Card>
      <CardHeader>
        <CardTitle>Live state and controls</CardTitle>
        <CardDescription>
          Commands target this exact node generation. Inspect the host to
          discover its supported controls.
        </CardDescription>
      </CardHeader>
      <CardContent className="space-y-4">
        <div className="flex flex-wrap gap-2">
          <Button
            variant="outline"
            disabled={mutation.isPending || !node.lease_current}
            onClick={() => mutation.mutate("state")}
          >
            <Activity data-icon="inline-start" />
            Inspect live state
          </Button>
          {(
            [
              { action: "pause_balancing", icon: Pause },
              { action: "resume_balancing", icon: Play },
              { action: "reload", icon: RotateCw },
            ] as const
          ).map(({ action, icon: Icon }) => (
            <Button
              key={action}
              variant="outline"
              disabled={
                !can("operate") ||
                mutation.isPending ||
                !node.lease_current ||
                !observed?.authoritative ||
                observed.draining ||
                !(action === "reload"
                  ? observed.capabilities.reload
                  : observed.capabilities.balancing)
              }
              onClick={() => setConfirmation(action)}
            >
              <Icon data-icon="inline-start" />
              {labels[action]}
            </Button>
          ))}
        </div>
        {mutation.error && mutation.variables === "state" ? (
          <Alert variant="destructive">
            <AlertTitle>The node could not be inspected</AlertTitle>
            <AlertDescription>{mutation.error.message}</AlertDescription>
          </Alert>
        ) : null}
        {mutation.variables && mutation.variables !== "state" ? (
          <ChangeOutcome change={mutation}>
            {outcome(mutation.variables, mutation.data)}
          </ChangeOutcome>
        ) : null}
        {observed ? (
          <dl className="detail-grid">
            <dt>Node authority</dt>
            <dd>
              <Status
                label={observed.authoritative ? "Confirmed" : "Unavailable"}
                tone={observed.authoritative ? "good" : "warning"}
              />
            </dd>
            <dt>Fleet readiness gate</dt>
            <dd>{observed.fleet_ready ? "Opened" : "Waiting"}</dd>
            <dt>Draining</dt>
            <dd>{observed.draining ? "Yes" : "No"}</dd>
            <dt>Deployment</dt>
            <dd>{observed.deployment?.version ?? "No application runtime"}</dd>
            <dt>Observed at</dt>
            <dd>
              <Time value={observed.observed_at} />
            </dd>
            {!observed.capabilities.reload ? (
              <>
                <dt>Reload</dt>
                <dd>
                  Managed by the embedding host; no deployment watcher is
                  configured.
                </dd>
              </>
            ) : null}
          </dl>
        ) : null}
        {observed && (
          <NodeDurability
            key={observed.observed_at}
            generation={node.generation}
            sample={observed.durability}
            current={node.lease_current && !mutation.error}
          />
        )}
        <NodeRetirement
          key={JSON.stringify([fleet, node.id, node.generation])}
          fleet={fleet}
          node={node}
        />
        <NodeStopControls
          fleet={fleet}
          node={node}
          available={
            !!observed?.capabilities.stop &&
            observed.authoritative &&
            !observed.draining &&
            node.lease_current
          }
        />
        <ConfirmDialog
          open={confirmation !== null}
          onClose={() => setConfirmation(null)}
          title={confirmation ? `${labels[confirmation]}?` : ""}
          description={
            confirmation === "pause_balancing"
              ? "One paused node stops every donor in the fleet from balancing. Resume from this same node to clear its preference."
              : confirmation === "resume_balancing"
                ? "Clear this node’s pause preference. Another paused node can keep fleet balancing paused."
                : "Ask this host to load its current deployment pointer. The existing generation continues serving if the new deployment fails to load."
          }
          facts={[
            ["Node", node.id],
            ["Generation", node.generation],
          ]}
          confirm="Confirm node action"
          onConfirm={() => {
            if (confirmation) mutation.mutate(confirmation)
            setConfirmation(null)
          }}
        />
      </CardContent>
    </Card>
  )
}
