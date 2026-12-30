// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useMutation } from "@tanstack/react-query"
import { Button } from "@/components/ui/button"
import { fleetPath, request, type Node } from "@/lib/api"
import { useSession } from "@/lib/session"

type Inspection = {
  generation: string
  disk: string
  revision: number
  step: string | null
  blocked: string | null
  dependencies: { owner: string; epoch: number }[]
  outbound: string | null
  retirement: { operation_id: string; history: [number, string][] } | null
}

export function NodeRetirement({ fleet, node }: { fleet: string; node: Node }) {
  const { token } = useSession()
  const inspect = useMutation({
    mutationFn: () =>
      request<Inspection>(
        token,
        fleetPath(fleet, `/nodes/${encodeURIComponent(node.id)}/retirement`),
        { method: "POST", body: JSON.stringify({ action: "inspect" }) }
      ),
  })
  const result = inspect.data
  return (
    <section className="space-y-2 border-t pt-4" aria-label="Disk retirement">
      <Button
        variant="outline"
        disabled={inspect.isPending}
        onClick={() => inspect.mutate()}
      >
        Inspect disk retirement
      </Button>
      {inspect.error && <p role="alert">{inspect.error.message}</p>}
      {result &&
        (result.generation !== node.generation ? (
          <p>Generation changed. Refresh the node inventory.</p>
        ) : (
          <div className="space-y-1 text-sm">
            <p className="break-all">
              Disk {result.disk} · Revision {result.revision}
            </p>
            <p>Last verified step · {result.step ?? "No retirement started"}</p>
            {result.blocked && <p>Blocked on {result.blocked}</p>}
            <p>Outbound log · {result.outbound ?? "None"}</p>
            <p>Incoming reservations · {result.dependencies.length}</p>
            <ul>
              {result.dependencies.map((entry, index) => (
                <li key={index}>
                  {entry.owner} · Epoch {entry.epoch}
                </li>
              ))}
            </ul>
            {result.retirement && (
              <p className="break-all">
                Operation {result.retirement.operation_id} ·{" "}
                {result.retirement.history.map(([, step]) => step).join(" → ")}
              </p>
            )}
            <p>Recheck deployment exclusion before acting on a receipt.</p>
          </div>
        ))}
    </section>
  )
}
