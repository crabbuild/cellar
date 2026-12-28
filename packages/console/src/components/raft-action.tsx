// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { useState, type ReactNode } from "react"
import { useMutation, useQueryClient } from "@tanstack/react-query"
import { AlertCircle } from "lucide-react"
import { toast } from "sonner"
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert"
import { Button } from "@/components/ui/button"
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog"
import { Field, FieldDescription, FieldLabel } from "@/components/ui/field"
import { Textarea } from "@/components/ui/textarea"
import { ChangeTarget } from "@/components/confirm-dialog"
import { JsonView } from "@/components/console-ui"
import type { Permission } from "@/lib/api"
import { RaftError, raftRequest } from "@/lib/raft"
import { useSession } from "@/lib/session"

/** One audited Raft management request. The body is built once when the
 * dialog opens and kept across retries: a lost response does not establish
 * whether the mutation committed, so a retry must resend the same IDs. */
export function RaftAction({
  fleet,
  label,
  icon,
  title,
  description,
  permission,
  path,
  method = "POST",
  template,
  destructive,
  disabled,
  variant = "outline",
  size = "sm",
}: {
  fleet: string
  label: string
  icon?: ReactNode
  title: string
  description: ReactNode
  permission: Permission
  path: string
  method?: "GET" | "POST"
  template?: () => unknown
  destructive?: boolean
  disabled?: boolean
  variant?: "outline" | "default" | "destructive" | "ghost"
  size?: "sm" | "default"
}) {
  const { token, session } = useSession()
  const cache = useQueryClient()
  const [open, setOpen] = useState(false)
  const [body, setBody] = useState("")
  const [parseError, setParseError] = useState<string | null>(null)
  const granted = session.grants[fleet]?.includes(permission) ?? false
  const mutation = useMutation({
    mutationFn: (payload: string | undefined) =>
      raftRequest<unknown>(token, fleet, path, {
        method,
        body: payload,
      }),
    onSuccess: () => {
      toast.success(`${label}: request accepted`)
      void cache.invalidateQueries({ queryKey: ["raft", fleet] })
    },
  })
  const failure = mutation.error
  return (
    <>
      <Button
        variant={variant}
        size={size}
        disabled={disabled || !granted}
        title={granted ? undefined : `Requires the ${permission} permission`}
        onClick={() => {
          mutation.reset()
          setParseError(null)
          setBody(template ? JSON.stringify(template(), null, 2) : "")
          setOpen(true)
        }}
      >
        {icon}
        {label}
      </Button>
      <Dialog open={open} onOpenChange={setOpen}>
        <DialogContent className="sm:max-w-2xl">
          <DialogHeader>
            <DialogTitle>{title}</DialogTitle>
            <DialogDescription>{description}</DialogDescription>
          </DialogHeader>
          {method === "POST" ? <ChangeTarget facts={[]} /> : null}
          {template ? (
            <Field>
              <FieldLabel htmlFor="raft-action-body">Request</FieldLabel>
              <Textarea
                id="raft-action-body"
                className="min-h-56 font-mono text-xs"
                spellCheck={false}
                value={body}
                onChange={(e) => setBody(e.target.value)}
              />
              <FieldDescription>
                Review the IDs and expected revision. Retrying sends this exact
                request again; reopen the dialog to start a new request.
              </FieldDescription>
            </Field>
          ) : null}
          {parseError ? (
            <Alert variant="destructive">
              <AlertCircle />
              <AlertTitle>Invalid JSON</AlertTitle>
              <AlertDescription>{parseError}</AlertDescription>
            </Alert>
          ) : null}
          {failure ? (
            <Alert variant="destructive">
              <AlertCircle />
              <AlertTitle>
                {failure instanceof RaftError
                  ? `${failure.code} · outcome ${failure.outcome}`
                  : "Request failed"}
              </AlertTitle>
              <AlertDescription>
                {failure.message}
                {failure instanceof RaftError && failure.outcome === "unknown"
                  ? " The request may have been applied; retry it unchanged to reconcile."
                  : null}
              </AlertDescription>
            </Alert>
          ) : null}
          {mutation.data !== undefined ? (
            <JsonView value={mutation.data} />
          ) : null}
          <DialogFooter>
            <Button variant="ghost" onClick={() => setOpen(false)}>
              Close
            </Button>
            <Button
              variant={destructive ? "destructive" : "default"}
              disabled={mutation.isPending}
              onClick={() => {
                setParseError(null)
                let payload: string | undefined
                if (template) {
                  try {
                    payload = JSON.stringify(JSON.parse(body))
                  } catch (error) {
                    setParseError((error as Error).message)
                    return
                  }
                }
                mutation.mutate(payload)
              }}
            >
              {mutation.isPending
                ? "Submitting…"
                : failure
                  ? "Retry unchanged"
                  : mutation.data !== undefined
                    ? "Submit again"
                    : "Submit"}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </>
  )
}
