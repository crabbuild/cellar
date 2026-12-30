// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import {
  createContext,
  useContext,
  useEffect,
  useId,
  useRef,
  useState,
  type ReactNode,
} from "react"
import { useQueryClient } from "@tanstack/react-query"
import { toast } from "sonner"
import { ChangeFailure } from "@/components/change-outcome"
import { ChangeTarget } from "@/components/confirm-dialog"
import { Feedback, JsonView, Refresh, ToneIcon } from "@/components/console-ui"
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

type Action = {
  /** Together with `path`, this tells one request from another. */
  title: string
  description: ReactNode
  path: string
  /** The target, as it was when the request was built. */
  facts: Fact[]
  destructive?: boolean
  /** The request only reads, but it needs a body. */
  reads?: boolean
  /** Gets a request that the catalog accepted, or can have accepted, for later steps
   * that have to repeat it. */
  onAccepted?: (request: unknown) => void
}

/** A request for the fleet catalog, from when it was built until another replaces it. */
type Draft = Action & {
  /** The text as it was built, to see whether the operator changed it. */
  built: string
  text: string
  /** Why the text is not JSON. */
  invalid?: string
  /** The exact text of the last try. */
  sent?: string
  /** What the last try came back with. */
  failure?: Error
  /** A try can have reached the catalog. A later refusal does not take that back. */
  unknown?: boolean
  done?: boolean
  result?: unknown
}
type Drafts = Record<string, Draft>
const noDrafts: Drafts = {}

const waiting = ({ sent, done, failure }: Draft) =>
  sent !== undefined && !done && !failure
const unsettled = (draft: Draft) =>
  !draft.done && (waiting(draft) || Boolean(draft.unknown))
/** Whether a new request in its place would lose something. */
const wanted = (draft: Draft) =>
  unsettled(draft) || (!draft.done && draft.text !== draft.built)

/** What signing out would lose. */
function unfinished(drafts: Drafts) {
  const lost = Object.values(drafts)
    .filter((draft) => !draft.reads && wanted(draft))
    .map((draft) =>
      unsettled(draft)
        ? `“${draft.title}” was sent, and its outcome is not known. You need its request to find out.`
        : `Your request “${draft.title}” is not finished.`
    )
  return lost.length ? [...new Set(lost)].join(" ") : null
}

const Requests = createContext<{
  fleet: string
  drafts: Drafts
  /** The request in the open dialog. */
  shown: string | null
  show: (id: string) => void
  build: (id: string, action: Action, body: unknown) => void
} | null>(null)

function useRequests() {
  const requests = useContext(Requests)
  if (!requests) throw new Error("Put RaftRequests around this page.")
  return requests
}

/**
 * Goes around a page with `RaftAction`s. It keeps their requests, and shows the one
 * that is open.
 *
 * The catalog applies the same request only once. So a request that was sent keeps
 * its IDs until its outcome is known, also when the operator closes the dialog or
 * leaves the page: a retry then finds out what happened, and cannot repeat it.
 *
 * The dialog belongs to the page and not to its button. A request can change the fleet
 * so that the page no longer has the button, and the outcome must stay readable.
 */
export function RaftRequests({
  fleet,
  children,
}: {
  fleet: string
  children: ReactNode
}) {
  const { token, workspaces } = useSession()
  const cache = useQueryClient()
  const field = useId()
  const [drafts, setDrafts] = useKept(
    `raft requests ${fleet}`,
    noDrafts,
    unfinished
  )
  const [open, setOpen] = useState(false)
  // It outlives `open`, so that the dialog can fade out with its text.
  const [id, setId] = useState("")
  const draft: Draft | undefined = drafts[id]
  const advice = draft ? advise(draft) : null
  const shown = open && draft ? id : null
  // The dialog shows what became of its request. Whoever closed it gets a message.
  const watched = useRef<string | null>(null)
  useEffect(() => {
    watched.current = shown
    return () => {
      watched.current = null
    }
  }, [shown])

  const change = (id: string, values: Partial<Draft>) =>
    setDrafts((drafts) => ({ ...drafts, [id]: { ...drafts[id], ...values } }))
  const submit = async (id: string, draft: Draft) => {
    const { title, path, text, reads, onAccepted } = draft
    let request: unknown
    try {
      request = JSON.parse(text)
    } catch (error) {
      change(id, { invalid: (error as Error).message })
      return
    }
    change(id, {
      sent: text,
      failure: undefined,
      invalid: undefined,
      // A read can be repeated.
      done: false,
      result: undefined,
    })
    // An answer can come after the operator started another request.
    const settle = (values: Partial<Draft>) =>
      setDrafts((drafts) =>
        drafts[id]?.sent === text
          ? { ...drafts, [id]: { ...drafts[id], ...values } }
          : drafts
      )
    const missed = () => watched.current !== id && workspaces.open
    try {
      const result = await raftRequest<unknown>(token, fleet, path, {
        method: "POST",
        body: text,
      })
      settle({ result, done: true })
      if (reads) return
      onAccepted?.(request)
      if (missed())
        toast.success(`${title} in fleet ${fleet}: request accepted`)
    } catch (error) {
      const failure = error as Error
      if (reads) {
        settle({ failure })
        return
      }
      const unknown = Boolean(draft.unknown) || outcomeUnknown(failure)
      settle({ failure, unknown })
      if (unknown) onAccepted?.(request)
      if (missed())
        toast.error(
          `${title} in fleet ${fleet}: ${unknown ? "the outcome is not known" : "the change was not made"}`
        )
    }
    void cache.invalidateQueries({ queryKey: ["raft", fleet] })
    void cache.invalidateQueries({
      queryKey: [fleetPath(fleet, "/operations")],
    })
  }
  const discard = () => {
    setOpen(false)
    setDrafts((drafts) =>
      Object.fromEntries(Object.entries(drafts).filter(([key]) => key !== id))
    )
  }
  return (
    <Requests.Provider
      value={{
        fleet,
        drafts,
        shown,
        show: (id) => {
          setId(id)
          setOpen(true)
        },
        build: (id, action, body) => {
          const text = JSON.stringify(body, null, 2)
          setDrafts((drafts) => ({
            ...drafts,
            [id]: { ...action, built: text, text },
          }))
        },
      }}
    >
      {children}
      {draft ? (
        <Dialog open={open} onOpenChange={setOpen}>
          <DialogContent className="confirm-dialog" data-wide="true">
            <DialogHeader>
              <DialogTitle>{draft.title}</DialogTitle>
              <DialogDescription>{draft.description}</DialogDescription>
            </DialogHeader>
            <ChangeTarget facts={draft.facts} />
            <Field data-invalid={draft.invalid !== undefined}>
              <FieldLabel htmlFor={field}>Request (JSON)</FieldLabel>
              <Textarea
                id={field}
                className="min-h-56 font-mono text-xs"
                spellCheck={false}
                // Another text under the same IDs could not find out what happened.
                readOnly={unsettled(draft) || (draft.done && !draft.reads)}
                aria-invalid={draft.invalid !== undefined}
                value={draft.text}
                onChange={(event) =>
                  change(id, { text: event.target.value, invalid: undefined })
                }
              />
              {draft.invalid !== undefined ? (
                <FieldError>{draft.invalid}</FieldError>
              ) : null}
              {advice ? <FieldDescription>{advice}</FieldDescription> : null}
            </Field>
            <Failure draft={draft} />
            {draft.done ? <JsonView value={draft.result} /> : null}
            <DialogFooter>
              <Button variant="ghost" onClick={() => setOpen(false)}>
                Close
              </Button>
              {!draft.reads && wanted(draft) && !waiting(draft) ? (
                <Button variant="outline" onClick={discard}>
                  Discard this request
                </Button>
              ) : null}
              {draft.done && !draft.reads ? null : (
                <Button
                  variant={draft.destructive ? "destructive" : "default"}
                  disabled={waiting(draft)}
                  onClick={() => void submit(id, draft)}
                >
                  {sending(draft)}
                </Button>
              )}
            </DialogFooter>
          </DialogContent>
        </Dialog>
      ) : null}
    </Requests.Provider>
  )
}

/** What to know about the text before it goes out. */
function advise(draft: Draft) {
  if (draft.reads || draft.done) return null
  if (unsettled(draft))
    return "The request stays as you sent it until its outcome is known."
  if (!draft.sent)
    return "Check the IDs and the expected revision before you submit."
  if (draft.text === draft.sent) return null
  // The one that the log of the console knows the request by.
  const id = draft.text.includes('"request_id"') ? "request_id" : "operation_id"
  const given = valueOf(draft.text, id)
  if (given !== undefined && given !== valueOf(draft.sent, id)) return null
  return `You changed the request after you sent it, so it also needs a new ${id}.`
}

/** The value of a key at any depth of a JSON text, if it can be read. */
function valueOf(text: string, key: string) {
  let found: unknown
  try {
    JSON.parse(text, (name, value) => {
      if (name === key) found = value
      return value
    })
  } catch {
    return undefined
  }
  return found
}

function sending(draft: Draft) {
  if (draft.reads) return waiting(draft) ? "Reading…" : "Read"
  if (waiting(draft)) return "Submitting…"
  return draft.failure && draft.text === draft.sent
    ? "Retry unchanged"
    : "Submit"
}

function Failure({ draft: { failure, reads, unknown } }: { draft: Draft }) {
  if (!failure) return null
  if (reads)
    return (
      <Feedback query={{ data: undefined, error: failure, isPending: false }} />
    )
  return (
    <ChangeFailure error={failure} unknown={unknown}>
      {unknown && !outcomeUnknown(failure)
        ? "The last try was refused, but an earlier one may have gone through. "
        : null}
      {unknown
        ? "Retry it unchanged to find out, because the catalog applies the same request only once. A new request can repeat the change. "
        : "To build it again from fresh data, close this and choose the action once more. "}
      {failure instanceof RaftError ? (
        <>
          Code: <code>{failure.code}</code>.{" "}
        </>
      ) : null}
    </ChangeFailure>
  )
}

/** Leads to the requests whose outcome is not known. Their own buttons can be gone, or
 * need an ID that the page has forgotten. Put it below the heading. */
export function RaftUnsettled() {
  const { drafts, shown, show } = useRequests()
  const left = Object.entries(drafts).filter(
    ([id, draft]) => id !== shown && !draft.reads && unsettled(draft)
  )
  if (!left.length) return null
  return (
    <Alert>
      <ToneIcon tone="warning" />
      <AlertTitle>
        {left.length === 1
          ? "The outcome of a request is not known"
          : `The outcome of ${left.length} requests is not known`}
      </AlertTitle>
      <AlertDescription>
        <ul className="unsettled-requests">
          {left.map(([id, { title, facts }]) => (
            <li key={id}>
              <span>
                {title} · {facts[0][0]}: {facts[0][1]}
              </span>
              <Button
                size="sm"
                variant="outline"
                className="text-foreground"
                aria-label={`Open the request “${title}”`}
                onClick={() => show(id)}
              >
                Open request
              </Button>
            </li>
          ))}
        </ul>
      </AlertDescription>
    </Alert>
  )
}

/** Builds one audited request to the fleet catalog, which the operator can read and
 * edit before it goes out. */
export function RaftAction({
  label,
  icon,
  permission,
  template,
  disabled,
  variant = "outline",
  size = "sm",
  ...action
}: Action & {
  label: string
  icon?: ReactNode
  permission: Permission
  template: () => unknown
  disabled?: boolean
  variant?: "outline" | "default"
  size?: "sm" | "default"
}) {
  const { fleet, drafts, build, show } = useRequests()
  const granted = useCan(fleet)(permission)
  return (
    <Button
      variant={variant}
      size={size}
      disabled={disabled || !granted}
      title={granted ? undefined : `Requires the ${permission} permission`}
      onClick={() => {
        const id = JSON.stringify([action.path, action.title])
        if (!drafts[id] || !wanted(drafts[id])) build(id, action, template())
        show(id)
      }}
    >
      {icon}
      {label}
    </Button>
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
