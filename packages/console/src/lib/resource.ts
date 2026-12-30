// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useEffect, useRef } from "react"
import { useMutation, useQueryClient } from "@tanstack/react-query"
import { toast } from "sonner"
import { fleetPath, outcomeUnknown, request, type Operation } from "@/lib/api"
import { newId } from "@/lib/ids"
import { useSession } from "@/lib/session"
import { sentence } from "@/lib/status"

export type ResourceTarget = {
  fleet: string
  application: string
  binding: string
  identity?: string
}
export type ResourceReply = {
  result?: unknown
  operation?: Operation
  replayed?: boolean
}

export function resourceRequest(
  token: string,
  target: ResourceTarget,
  command: Record<string, unknown>,
  signal?: AbortSignal
) {
  return request<ResourceReply>(
    token,
    fleetPath(target.fleet, "/resources/action"),
    {
      method: "POST",
      signal,
      body: JSON.stringify({
        application: target.application,
        binding: target.binding,
        expected_identity: target.identity,
        operation_id: newId(),
        command,
      }),
    }
  )
}

/** Whether the page is still there when an answer comes. */
export function useShown() {
  const shown = useRef(false)
  useEffect(() => {
    shown.current = true
    return () => {
      shown.current = false
    }
  }, [])
  return shown
}

/** Tells an operator who has left the page that a change they made there failed.
 * Otherwise they would take it for done. Pass the result to `onError`. */
export function useMissedFailure(fleet: string, target: string) {
  const { workspaces } = useSession()
  const shown = useShown()
  return (error: Error) => {
    if (shown.current || !workspaces.open) return
    const reason = sentence(error.message)
    if (outcomeUnknown(error))
      toast.error(
        `${target} in fleet ${fleet}: the outcome of your change is not known`,
        { description: `Error: ${reason}` }
      )
    else
      toast.error(`${target} in fleet ${fleet}: your change was not made`, {
        description: reason,
      })
  }
}

export function useResourceAction(target: ResourceTarget) {
  const { token } = useSession()
  const cache = useQueryClient()
  const missed = useMissedFailure(
    target.fleet,
    `${target.application} / ${target.binding}`
  )
  return useMutation({
    mutationFn: (command: Record<string, unknown>) =>
      resourceRequest(token, target, command),
    retry: false,
    // A failed query changed nothing, and its tab keeps the failure.
    onError: (error, command) => {
      if (!command.readonly) missed(error)
    },
    onSettled: () =>
      void cache.invalidateQueries({
        queryKey: [fleetPath(target.fleet, "/operations")],
      }),
  })
}

export function download(
  name: string,
  content: string | Uint8Array,
  type: string
) {
  const url = URL.createObjectURL(
    new Blob(
      [typeof content === "string" ? content : Uint8Array.from(content)],
      { type }
    )
  )
  const anchor = document.createElement("a")
  anchor.href = url
  anchor.download = name
  anchor.click()
  URL.revokeObjectURL(url)
}
