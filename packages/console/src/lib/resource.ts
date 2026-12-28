// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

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

/** Tells an operator who has left the page that a change they made there failed.
 * Otherwise they would take it for done. Pass the result to `onError`. */
export function useMissedFailure(target: string) {
  const { workspaces } = useSession()
  const shown = useRef(false)
  useEffect(() => {
    shown.current = true
    return () => {
      shown.current = false
    }
  }, [])
  return (error: Error) => {
    if (!shown.current && workspaces.open)
      toast.error(
        `${target}: ${outcomeUnknown(error) ? "the outcome of your change is not known" : "your change was not made"}`,
        { description: sentence(error.message) }
      )
  }
}

export function useResourceAction(target: ResourceTarget) {
  const { token } = useSession()
  const cache = useQueryClient()
  const missed = useMissedFailure(`${target.application} / ${target.binding}`)
  return useMutation({
    mutationFn: (command: Record<string, unknown>) =>
      resourceRequest(token, target, command),
    retry: false,
    // A query tab keeps its own result until the operator comes back.
    onError: (error, command) => {
      if (command.action !== "sql") missed(error)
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
