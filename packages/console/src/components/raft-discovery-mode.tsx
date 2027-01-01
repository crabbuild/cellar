// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useState } from "react"
import { Button } from "@/components/ui/button"
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog"
import { Input } from "@/components/ui/input"
import { newId } from "@/lib/ids"
import { RaftError, raftRequest, type RaftDiscovery } from "@/lib/raft"
import { useCan, useSession } from "@/lib/session"

const choices = [
  [
    "targeted_only",
    "Targeted only",
    "Stop gossip and use verified direct lookups.",
  ],
  [
    "observe_only",
    "Observe only",
    "Exchange gossip without scheduling refreshes from hints.",
  ],
  ["active", "Active", "Allow hints to schedule verified refreshes."],
] as const

export function DiscoveryMode({
  fleet,
  page,
  expired,
  refresh,
}: {
  fleet: string
  page?: RaftDiscovery
  expired: boolean
  refresh: () => void
}) {
  const { token } = useSession()
  const allowed = useCan(fleet)("fleet_discovery")
  // Never rebase an open confirmation onto a newer observer or policy.
  const [sample, setSample] = useState<RaftDiscovery>()
  const [mode, setMode] = useState<RaftDiscovery["mode"]>()
  const [reason, setReason] = useState("")
  const [pending, setPending] = useState(false)
  const [result, setResult] = useState("")
  if (!allowed) return null

  const changed =
    !page ||
    !sample?.mode_basis ||
    sample.mode_basis !== page.mode_basis ||
    sample.catalog_id !== page.catalog_id ||
    sample.observer !== page.observer ||
    sample.observed_revision !== page.observed_revision
  const resumeBlocked = page?.mode === "targeted_only" && page.disruption_held
  const offline =
    resumeBlocked ||
    expired ||
    !page?.fresh ||
    ["revoked", "renewing", "stopped"].includes(page.phase)
  const enabled = (choice: RaftDiscovery["mode"]) =>
    !pending &&
    !changed &&
    (!offline || choice === "targeted_only") &&
    (choice !== sample?.mode ||
      (choice === "targeted_only" && page.phase === "renewing"))
  const valid =
    reason.trim().length > 0 &&
    new TextEncoder().encode(reason.trim()).length <= 160

  async function submit() {
    if (!sample?.mode_basis || !mode || !enabled(mode) || !valid) return
    const request = {
      catalog_id: sample.catalog_id,
      observer: sample.observer,
      expected_revision: sample.observed_revision,
      mode_basis: sample.mode_basis,
      mode,
      request_id: newId(),
      reason: reason.trim(),
    }
    setPending(true)
    setResult("")
    let message
    try {
      const reply = await raftRequest<typeof request>(
        token,
        fleet,
        "/discovery/mode",
        {
          method: "POST",
          body: JSON.stringify(request),
          signal: AbortSignal.timeout(30000),
        }
      )
      for (const key of Object.keys(request) as (keyof typeof request)[]) {
        if (reply[key] !== request[key]) throw new Error("Unconfirmed reply")
      }
      message = "Discovery change acknowledged. Verify the mode and generation."
    } catch (error) {
      message =
        error instanceof RaftError && error.outcome === "not_submitted"
          ? "Change refused. " + error.message
          : "Outcome unknown. Check this observer’s mode, generation and audit log before another change."
    }
    setResult(message + " Request " + request.request_id)
    setPending(false)
    setSample(undefined)
    refresh()
  }

  return (
    <>
      {page?.mode_basis && Number.isSafeInteger(page.observed_revision) && (
        <Button
          variant="outline"
          size="sm"
          disabled={resumeBlocked && page.phase !== "renewing"}
          onClick={() => {
            setMode(undefined)
            setReason("")
            setSample(page)
          }}
        >
          Change discovery mode
        </Button>
      )}
      {result && (
        <p className="text-sm break-all" role="status">
          {result}
        </p>
      )}
      <Dialog
        open={!!sample}
        onOpenChange={(open) => {
          if (!open && !pending) setSample(undefined)
        }}
      >
        {sample && (
          <DialogContent showCloseButton={!pending}>
            <DialogHeader>
              <DialogTitle>Change discovery mode</DialogTitle>
              <DialogDescription>
                This change applies only to the current observer. Raft
                membership and safety checks stay unchanged.
              </DialogDescription>
            </DialogHeader>
            <p className="break-all">
              Observer {sample.observer} · generation {sample.generation} ·
              revision {sample.observed_revision} ·{" "}
              {sample.mode.replaceAll("_", " ")}
            </p>
            {changed ? (
              <p role="alert">
                The discovery sample changed or is unavailable. Close and
                inspect it again.
              </p>
            ) : (
              offline && (
                <p>
                  Only suspension is available until the observer has a current
                  identity.
                </p>
              )
            )}
            <fieldset className="space-y-2">
              <legend className="mb-2 font-medium">New mode</legend>
              {choices.map(([value, name, description]) => (
                <label
                  key={value}
                  className="flex gap-2 has-disabled:opacity-60"
                >
                  <input
                    type="radio"
                    name="mode"
                    checked={mode === value}
                    disabled={!enabled(value)}
                    onChange={() => setMode(value)}
                  />
                  <span>
                    {name}
                    <span className="block text-muted-foreground">
                      {description}
                    </span>
                  </span>
                </label>
              ))}
            </fieldset>
            <label>
              Audit reason (up to 160 bytes)
              <Input
                value={reason}
                disabled={pending}
                onChange={(event) => setReason(event.target.value)}
              />
            </label>
            <DialogFooter>
              <Button
                variant="outline"
                disabled={pending}
                onClick={() => setSample(undefined)}
              >
                Cancel
              </Button>
              <Button
                disabled={!mode || !enabled(mode) || !valid}
                onClick={() => void submit()}
              >
                {pending ? "Applying…" : "Apply mode"}
              </Button>
            </DialogFooter>
          </DialogContent>
        )}
      </Dialog>
    </>
  )
}
