// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { useEffect, useId, useRef, useState, type ReactNode } from "react"
import { useQueryClient } from "@tanstack/react-query"
import { toast } from "sonner"
import { ChangeFailure } from "@/components/change-outcome"
import { ChangeTarget } from "@/components/confirm-dialog"
import { Feedback, JsonView, Refresh } from "@/components/console-ui"
import { Button } from "@/components/ui/button"
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog"
import {
  Field,
  FieldDescription,
  FieldError,
  FieldLabel,
} from "@/components/ui/field"
import { Textarea } from "@/components/ui/textarea"
import { fleetPath, outcomeUnknown, type Permission } from "@/lib/api"
import { RaftError, raftRequest, useRaft } from "@/lib/raft"
import { useCan, useSession } from "@/lib/session"
import { useKept } from "@/lib/workspaces"

type Fact = [string, string]

/** A request for the fleet catalog, from when it was built until it is settled. */
type Draft = {
  title: string
  /** The target, as it was when this request was built. */
  facts: Fact[]
  /** The text as it was built, to see whether the operator changed it. */
  built: string
  text: string
  /** The exact text of the last try. */
  sent?: string
  failure?: Error
  done?: boolean
  result?: unknown
}

const waiting = ({ sent, done, failure }: Draft) =>
  sent !== undefined && !done && !failure
const unsettled = (draft: Draft) =>
  waiting(draft) || Boolean(draft.failure && outcomeUnknown(draft.failure))

function unfinished(draft: Draft | null) {
  if (!draft || draft.done) return null
  if (unsettled(draft))
    return `“${draft.title}” was sent, and its outcome is not known. You need its request to find out.`
  return draft.text === draft.built
    ? null
    : `Your request “${draft.title}” is not finished.`
}

/**
 * One audited request to the fleet catalog, which the operator can read and edit
 * before it goes out.
 *
 * The catalog applies the same request only once. So a request that was sent keeps
 * its IDs until its outcome is known, also when the operator closes the dialog or
 * leaves the page: a retry then finds out what happened, and cannot repeat it.
 */
export function RaftAction({
  fleet,
  label,
  icon,
  title,
  description,
  permission,
  path,
  facts,
  template,
  reads = false,
  onAccepted,
  destructive,
  disabled,
  variant = "outline",
  size = "sm",
}: {
  fleet: string
  label: string
  icon?: ReactNode
  /** Together with `path`, this tells one request from another. */
  title: string
  description: ReactNode
  permission: Permission
  path: string
  facts: Fact[]
  template: () => unknown
  /** The request only reads, but it needs a body. */
  reads?: boolean
  /** Gets a request that the catalog accepted, or can have accepted, for later steps
   * that have to repeat it. */
  onAccepted?: (request: unknown) => void
  destructive?: boolean
  disabled?: boolean
  variant?: "outline" | "default"
  size?: "sm" | "default"
}) {
  const { token } = useSession()
  const granted = useCan(fleet)(permission)
  const cache = useQueryClient()
  const field = useId()
  const [open, setOpen] = useState(false)
  const [invalid, setInvalid] = useState<string | null>(null)
  // The dialog shows what became of a request. Whoever closed it gets a message.
  const watched = useRef(false)
  useEffect(() => {
    watched.current = open
    return () => {
      watched.current = false
    }
  }, [open])
  const [draft, setDraft] = useKept<Draft | null>(
    JSON.stringify(["raft", fleet, path, title]),
    null,
    reads ? undefined : unfinished
  )
  const build = () => {
    const text = JSON.stringify(template(), null, 2)
    setInvalid(null)
    setDraft({ title, facts, built: text, text })
  }
  const submit = async (text: string) => {
    let request: unknown
    try {
      request = JSON.parse(text)
    } catch (error) {
      setInvalid((error as Error).message)
      return
    }
    // An answer can come after the operator started another request.
    const settle = (change: Partial<Draft>) =>
      setDraft((draft) =>
        draft?.sent === text ? { ...draft, ...change } : draft
      )
    setInvalid(null)
    setDraft((draft) => draft && { ...draft, sent: text, failure: undefined })
    try {
      const result = await raftRequest<unknown>(token, fleet, path, {
        method: "POST",
        body: text,
      })
      settle({ result, done: true })
      onAccepted?.(request)
      if (!reads && !watched.current)
        toast.success(`${title}: request accepted`)
    } catch (error) {
      const failure = error as Error
      settle({ failure })
      if (reads) return
      if (outcomeUnknown(failure)) onAccepted?.(request)
      if (!watched.current)
        toast.error(
          `${title}: ${outcomeUnknown(failure) ? "the outcome is not known" : "the change was not made"}`
        )
    }
    if (reads) return
    void cache.invalidateQueries({ queryKey: ["raft", fleet] })
    void cache.invalidateQueries({
      queryKey: [fleetPath(fleet, "/operations")],
    })
  }
  return (
    <>
      <Button
        variant={variant}
        size={size}
        disabled={disabled || !granted}
        title={granted ? undefined : `Requires the ${permission} permission`}
        onClick={() => {
          if (
            !draft ||
            draft.done ||
            (!draft.sent && draft.text === draft.built)
          )
            build()
          setOpen(true)
        }}
      >
        {icon}
        {label}
      </Button>
      {draft ? (
        <Dialog open={open} onOpenChange={setOpen}>
          <DialogContent className="confirm-dialog" data-wide="true">
            <DialogHeader>
              <DialogTitle>{title}</DialogTitle>
              <DialogDescription>{description}</DialogDescription>
            </DialogHeader>
            <ChangeTarget facts={draft.facts} />
            <Field data-invalid={invalid !== null}>
              <FieldLabel htmlFor={field}>Request (JSON)</FieldLabel>
              <Textarea
                id={field}
                className="min-h-56 font-mono text-xs"
                spellCheck={false}
                readOnly={waiting(draft) || (draft.done && !reads)}
                aria-invalid={invalid !== null}
                value={draft.text}
                onChange={(event) => {
                  const text = event.target.value
                  setDraft((draft) => draft && { ...draft, text })
                }}
              />
              {invalid !== null ? <FieldError>{invalid}</FieldError> : null}
              {reads || draft.sent ? null : (
                <FieldDescription>
                  Check the IDs and the expected revision before you submit.
                </FieldDescription>
              )}
            </Field>
            {!draft.failure ? null : reads ? (
              <Feedback
                query={{
                  data: undefined,
                  error: draft.failure,
                  isPending: false,
                }}
              />
            ) : (
              <ChangeFailure error={draft.failure}>
                {draft.failure instanceof RaftError ? (
                  <>
                    Code: <code>{draft.failure.code}</code>.{" "}
                  </>
                ) : null}
                {unsettled(draft)
                  ? "Retry it unchanged to find out, because the catalog applies the same request only once. A new request can repeat the change. "
                  : null}
              </ChangeFailure>
            )}
            {draft.done ? <JsonView value={draft.result} /> : null}
            <DialogFooter>
              <Button variant="ghost" onClick={() => setOpen(false)}>
                Close
              </Button>
              {draft.failure && !reads ? (
                <Button variant="outline" onClick={build}>
                  Start a new request
                </Button>
              ) : null}
              {draft.done && !reads ? null : (
                <Button
                  variant={destructive ? "destructive" : "default"}
                  disabled={waiting(draft)}
                  onClick={() => void submit(draft.text)}
                >
                  {reads
                    ? waiting(draft)
                      ? "Reading…"
                      : "Read"
                    : waiting(draft)
                      ? "Submitting…"
                      : draft.failure && draft.text === draft.sent
                        ? "Retry unchanged"
                        : "Submit"}
                </Button>
              )}
            </DialogFooter>
          </DialogContent>
        </Dialog>
      ) : null}
    </>
  )
}

/** Reads one record of the fleet catalog into a dialog. */
export function RaftRead({
  fleet,
  label,
  icon,
  title,
  description,
  path,
  facts,
  disabled,
}: {
  fleet: string
  label: string
  icon?: ReactNode
  title: string
  description: ReactNode
  path: string
  facts: Fact[]
  disabled?: boolean
}) {
  const [open, setOpen] = useState(false)
  const record = useRaft<unknown>(fleet, path, { enabled: open })
  return (
    <>
      <Button
        variant="outline"
        size="sm"
        disabled={disabled}
        onClick={() => setOpen(true)}
      >
        {icon}
        {label}
      </Button>
      <Dialog open={open} onOpenChange={setOpen}>
        <DialogContent className="confirm-dialog" data-wide="true">
          <DialogHeader>
            <DialogTitle>{title}</DialogTitle>
            <DialogDescription>{description}</DialogDescription>
          </DialogHeader>
          <ChangeTarget facts={facts} />
          <Feedback query={record}>
            <JsonView value={record.data} />
          </Feedback>
          <DialogFooter>
            <Button variant="ghost" onClick={() => setOpen(false)}>
              Close
            </Button>
            <Refresh
              busy={record.isFetching}
              onClick={() => void record.refetch()}
            />
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </>
  )
}
