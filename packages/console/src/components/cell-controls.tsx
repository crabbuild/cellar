// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useState } from "react"
import { useMutation, useQueryClient } from "@tanstack/react-query"
import { LogOut } from "lucide-react"
import { Button } from "@/components/ui/button"
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card"
import { ChangeOutcome } from "@/components/change-outcome"
import { ConfirmDialog } from "@/components/confirm-dialog"
import { fleetPath, request, useApi, type Cell, type Node } from "@/lib/api"
import { newId } from "@/lib/ids"
import { useMissedFailure, type ResourceReply } from "@/lib/resource"
import { useCan, useSession } from "@/lib/session"
import { sentence } from "@/lib/status"

/** What the owner did, once it answers. */
const evicted = (reply?: ResourceReply) =>
  (reply?.result as { outcome?: string } | null)?.outcome === "already_absent"
    ? "The cell was not running, so there was nothing to evict."
    : "The cell was evicted. The next request starts it again."

export function CellControls({ fleet, cell }: { fleet: string; cell: Cell }) {
  const { token } = useSession()
  const can = useCan(fleet)
  const cache = useQueryClient()
  const owner = useApi<Node>(
    fleetPath(fleet, `/nodes/${encodeURIComponent(cell.owner ?? "")}`),
    { enabled: Boolean(cell.owner) }
  )
  const [target, setTarget] = useState<{
    node: string
    generation: string
    scope: string
    epoch: number
  } | null>(null)
  const mutation = useMutation({
    mutationFn: (selected: NonNullable<typeof target>) =>
      request<ResourceReply>(
        token,
        fleetPath(fleet, `/nodes/${encodeURIComponent(selected.node)}/action`),
        {
          method: "POST",
          body: JSON.stringify({
            generation: selected.generation,
            action: { evict: { scope: selected.scope, epoch: selected.epoch } },
            operation_id: newId(),
          }),
        }
      ),
    onError: useMissedFailure(fleet, `Eviction of ${cell.scope}`),
    // A lost reply says nothing, so look at the cell again in any case.
    onSettled: () => {
      void cache.invalidateQueries({
        queryKey: [
          fleetPath(fleet, `/cells/${encodeURIComponent(cell.scope)}`),
        ],
      })
      void cache.invalidateQueries({
        queryKey: [fleetPath(fleet, "/operations")],
      })
    },
  })
  return (
    <Card>
      <CardHeader>
        <CardTitle>Cell lifecycle</CardTitle>
        <CardDescription>
          Release the active runtime after its durability checks pass. Stored
          data remains available, and a later request can activate the cell
          again.
        </CardDescription>
      </CardHeader>
      <CardContent className="space-y-4">
        <Button
          variant="outline"
          disabled={
            !can("operate") ||
            mutation.isPending ||
            !owner.data?.lease_current ||
            cell.epoch == null ||
            !!cell.error
          }
          onClick={() => {
            if (owner.data && cell.epoch != null)
              setTarget({
                node: owner.data.id,
                generation: owner.data.generation,
                scope: cell.scope,
                epoch: cell.epoch,
              })
          }}
        >
          <LogOut data-icon="inline-start" />
          Evict cell
        </Button>
        {owner.error ? (
          <p className="text-sm text-muted-foreground">
            Owner unavailable: {sentence(owner.error.message)}
          </p>
        ) : null}
        <ChangeOutcome change={mutation}>
          {evicted(mutation.data)}
        </ChangeOutcome>
        <ConfirmDialog
          open={target !== null}
          onClose={() => setTarget(null)}
          title="Evict this cell?"
          description="The owner checks the exact epoch and waits for eviction to finish. Active work or pending alarms may prevent eviction. This does not delete data or force a move to another node."
          facts={[
            ["Cell", target?.scope],
            ["Epoch", target?.epoch],
            ["Owner", target?.node],
            ["Node generation", target?.generation],
          ]}
          confirm="Confirm eviction"
          onConfirm={() => {
            if (target) mutation.mutate(target)
            setTarget(null)
          }}
        />
      </CardContent>
    </Card>
  )
}
