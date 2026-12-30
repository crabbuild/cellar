// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import {
  useEffect,
  useId,
  useRef,
  useState,
  type FormEvent,
  type ReactNode,
} from "react"
import { useSearchParams } from "react-router-dom"
import {
  useInfiniteQuery,
  useMutation,
  useQuery,
  useQueryClient,
} from "@tanstack/react-query"
import {
  Clock3,
  History,
  List,
  Pause,
  Play,
  RotateCcw,
  Search,
  Send,
  Square,
  TriangleAlert,
} from "lucide-react"
import { ChangeOutcome } from "@/components/change-outcome"
import { ChangeTarget, ConfirmDialog } from "@/components/confirm-dialog"
import {
  CopyValue,
  Feedback,
  JsonView,
  Nothing,
  Status,
  Time,
} from "@/components/console-ui"
import { SortHead } from "@/components/sort-head"
import { Button } from "@/components/ui/button"
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card"
import { Checkbox } from "@/components/ui/checkbox"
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
  FieldContent,
  FieldDescription,
  FieldError,
  FieldLabel,
} from "@/components/ui/field"
import { Input } from "@/components/ui/input"
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select"
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import { Textarea } from "@/components/ui/textarea"
import {
  WorkflowDefinition,
  WorkflowExecution,
  type Definition,
  type ExecutionHistory,
} from "@/components/workflow-visual"
import type { Page } from "@/lib/api"
import { newId } from "@/lib/ids"
import { parseJson } from "@/lib/json"
import {
  resourceRequest,
  useResourceAction,
  type ResourceTarget,
} from "@/lib/resource"
import { useSession } from "@/lib/session"
import { sorted, type Sort } from "@/lib/sort"
import { workflowStatus } from "@/lib/status"
import { mergeHistory } from "@/lib/workflow-inspection"
import { useKept } from "@/lib/workspaces"

type Instance = {
  instanceId: string
  status: string
  /** Changes with every restart. A change names the one it was decided on. */
  generation: string
  createdMs?: number
  endedMs?: number | null
  expiresMs?: number | null
  retention_expired?: boolean
  error?: unknown
  output?: unknown
  params?: unknown
  rollback?: unknown
}
type Control = "pause" | "resume" | "restart" | "terminate"

const ended = (status: string) =>
  ["complete", "errored", "terminated"].includes(status)
const paused = (status: string) =>
  ["paused", "waitingForPause"].includes(status)

const controls: Record<
  Control,
  {
    label: string
    icon: typeof Pause
    /** Whether the owning cell accepts it in this status. */
    fits: (status: string) => boolean
    description: string
    done: string
  }
> = {
  pause: {
    label: "Pause",
    icon: Pause,
    fits: (status) => !ended(status) && !paused(status),
    description:
      "A running step finishes first. Then the instance stands still, with its timers, until you resume it.",
    done: "The instance is pausing",
  },
  resume: {
    label: "Resume",
    icon: Play,
    fits: paused,
    description:
      "The instance goes on from where it paused. Its timers move by the time that it stood still.",
    done: "The instance is running again",
  },
  restart: {
    label: "Restart",
    icon: RotateCcw,
    fits: () => true,
    description:
      "The instance starts again from its first step, with the same parameters. Steps that already ran will run again, with their effects outside Cellule.",
    done: "The instance started again",
  },
  terminate: {
    label: "Terminate",
    icon: Square,
    fits: (status) => !ended(status),
    description:
      "The instance ends now, and its remaining steps do not run. You can restart it later, but not resume it.",
    done: "The instance is ending",
  },
}

/** Lists, opens and controls the instances of one workflow. Every read contacts the
 * cells that own the instances and starts them, so each one waits for a click. */
export function WorkflowWorkspace({
  target,
  definition,
  canRead,
  canWrite,
}: {
  target: ResourceTarget
  definition?: Definition | null
  canRead: boolean
  canWrite: boolean
}) {
  const { token } = useSession()
  const cache = useQueryClient()
  const section = useRef<HTMLDivElement>(null)
  const [search, setSearch] = useSearchParams()
  const opened = search.get("instance") ?? ""
  const [typed, setTyped] = useState(opened)
  const here = useRef({ opened, typed })
  useEffect(() => {
    here.current = { opened, typed }
  }, [opened, typed])
  const [after, setAfter] = useState("0")
  const [asked, setAsked] = useState<Control | null>(null)
  const [form, setForm] = useState<"start" | "event" | null>(null)
  const [rollback, setRollback] = useState(false)
  const [history, setHistory] = useState<ExecutionHistory | null>(null)

  const statusOf = (id: string) => ["workflow", target, "status", id]
  const instance = useQuery({
    queryKey: statusOf(opened),
    queryFn: async ({ signal }) => {
      const reply = await resourceRequest(
        token,
        target,
        {
          action: "workflow",
          instance: opened,
          command: { operation: "status" },
        },
        signal
      )
      const found = reply.result as Instance | null
      if (typeof found?.status !== "string")
        throw new Error("The owning cell did not report this instance.")
      return found
    },
    enabled: canRead && Boolean(opened),
    // Going back to an instance must not show how it was before.
    gcTime: 0,
    retry: false,
  })
  const load = useMutation({
    mutationFn: async ({ id, cursor }: { id: string; cursor: number }) => {
      const reply = await resourceRequest(token, target, {
        action: "workflow",
        instance: id,
        command: { operation: "history", cursor },
      })
      const page = reply.result as ExecutionHistory
      if (!Array.isArray(page?.events))
        throw new Error("The owning cell did not return a history.")
      return page
    },
    retry: false,
  })
  const change = useResourceAction(target)

  const open = (id: string) => {
    setTyped(id)
    if (id === opened) void instance.refetch()
    else
      setSearch(
        (current) => {
          const next = new URLSearchParams(current)
          next.set("instance", id)
          return next
        },
        { replace: true }
      )
  }
  /** The list can be long, and what it opens is shown above it. */
  const arrive = () => {
    section.current?.scrollIntoView({ block: "start" })
    section.current?.focus({ preventScroll: true })
  }
  // Only the last history that was asked for counts, whichever answer comes first.
  const loadHistory = (id: string, cursor: number) =>
    load.mutate(
      { id, cursor },
      {
        onSuccess: (page) =>
          setHistory((previous) => mergeHistory(previous, page)),
      }
    )
  /** Resolves to whether the change went through. `change` shows why it did not. */
  const send = (id: string, command: Record<string, unknown>) => {
    const { operation } = command
    const from = here.current
    return change
      .mutateAsync(
        {
          action: "workflow",
          instance: id,
          ...(operation === "start"
            ? {}
            : { expected_generation: instance.data?.generation ?? null }),
          command,
        },
        {
          onSettled: () => {
            // Show what was started, unless the operator went on to something else.
            if (canRead && operation === "start" && here.current === from)
              open(id)
            else void cache.invalidateQueries({ queryKey: statusOf(id) })
          },
        }
      )
      .then(
        () => true,
        () => false
      )
  }
  const current =
    instance.data?.instanceId === typed ? instance.data : undefined
  const failure =
    load.error && load.variables
      ? { id: load.variables.id, error: load.error }
      : null
  const shown =
    history && (!load.variables || history.instanceId === load.variables.id)
      ? history
      : null
  return (
    <>
      <ChangeOutcome change={change}>
        {describe(change.variables)}
      </ChangeOutcome>
      <Card
        ref={section}
        role="region"
        aria-label="Instance"
        tabIndex={-1}
        className="arrival"
      >
        <CardHeader>
          <CardTitle>Instance</CardTitle>
          <CardDescription>
            Open one instance by its exact ID to see its state and control it.
          </CardDescription>
          <CardAction>
            <Button
              variant="outline"
              disabled={!canWrite || change.isPending}
              title={
                canWrite ? undefined : "Requires the data_write permission"
              }
              onClick={() => setForm("start")}
            >
              <Play data-icon="inline-start" />
              Start instance…
            </Button>
          </CardAction>
        </CardHeader>
        <CardContent className="flex flex-col gap-5">
          <form
            className="instance-form"
            onSubmit={(event) => {
              event.preventDefault()
              if (typed.trim()) open(typed.trim())
            }}
          >
            <Field>
              <FieldLabel htmlFor="instance-id">Instance ID</FieldLabel>
              <Input
                id="instance-id"
                value={typed}
                onChange={(event) => setTyped(event.target.value)}
                placeholder="order-1042"
                maxLength={256}
                autoComplete="off"
                spellCheck={false}
              />
            </Field>
            <Button
              type="submit"
              variant="outline"
              disabled={!canRead || !typed.trim() || instance.isFetching}
            >
              <Search data-icon="inline-start" />
              Inspect instance
            </Button>
            <Field>
              <FieldLabel htmlFor="history-cursor">
                History after event
              </FieldLabel>
              <Input
                id="history-cursor"
                inputMode="numeric"
                value={after}
                onChange={(event) => setAfter(event.target.value)}
              />
            </Field>
            <Button
              type="button"
              variant="outline"
              disabled={
                !canRead ||
                !typed.trim() ||
                load.isPending ||
                !/^\d{1,15}$/.test(after)
              }
              onClick={() => loadHistory(typed.trim(), Number(after))}
            >
              <History data-icon="inline-start" />
              Load history
            </Button>
          </form>
          {opened && typed === opened ? (
            <Feedback query={instance}>
              {current ? (
                <InstanceState
                  instance={current}
                  observedAt={instance.dataUpdatedAt}
                  busy={!canWrite || change.isPending || instance.isFetching}
                  title={
                    canWrite ? undefined : "Requires the data_write permission"
                  }
                  onControl={(control) => {
                    setRollback(false)
                    setAsked(control)
                  }}
                  onEvent={() => setForm("event")}
                />
              ) : null}
            </Feedback>
          ) : null}
        </CardContent>
      </Card>
      {shown || load.isPending || failure ? (
        <Card>
          <CardContent className="flex flex-col gap-4">
            {failure ? (
              <Feedback
                query={{
                  data: shown ?? undefined,
                  error: failure.error,
                  isPending: false,
                }}
              />
            ) : null}
            {load.isPending && !shown ? (
              <p role="status" className="text-sm text-muted-foreground">
                Loading the history of {load.variables?.id}…
              </p>
            ) : null}
            {shown ? (
              <WorkflowExecution
                key={shown.scope ?? shown.instanceId}
                target={target}
                history={shown}
                pending={load.isPending}
                onNext={(cursor) => loadHistory(shown.instanceId, cursor)}
              />
            ) : null}
          </CardContent>
        </Card>
      ) : null}
      <Instances
        target={target}
        canRead={canRead}
        onOpen={(id) => {
          open(id)
          arrive()
        }}
        onHistory={(id) => {
          setAfter("0")
          open(id)
          loadHistory(id, 0)
          arrive()
        }}
      />
      <WorkflowDefinition definition={definition} />
      {asked && current ? (
        <ConfirmDialog
          open
          onClose={() => setAsked(null)}
          title={`${controls[asked].label} this instance?`}
          description={controls[asked].description}
          facts={[
            ["Instance", current.instanceId],
            ["Workflow", `${target.application} / ${target.binding}`],
            ["Status", workflowStatus(current.status).label],
            ["Execution", current.generation],
          ]}
          confirm={`${controls[asked].label} instance`}
          destructive={asked === "terminate"}
          onConfirm={() => {
            void send(current.instanceId, {
              operation: asked,
              ...(asked === "terminate" && rollback ? { rollback } : {}),
            })
            setAsked(null)
          }}
        >
          {asked === "terminate" ? (
            <Field orientation="horizontal">
              <Checkbox
                id="workflow-rollback"
                checked={rollback}
                onCheckedChange={(checked) => setRollback(checked === true)}
              />
              <FieldContent>
                <FieldLabel htmlFor="workflow-rollback">
                  Roll back finished steps first
                </FieldLabel>
                <FieldDescription>
                  Runs the rollback of every finished step that has one, the
                  newest step first.
                </FieldDescription>
              </FieldContent>
            </Field>
          ) : null}
        </ConfirmDialog>
      ) : null}
      {form === "start" ? (
        <PayloadDialog
          kept={JSON.stringify(["workflow start", target])}
          title="Start an instance"
          description="Creates an instance with the workflow’s own retention. The ID must not belong to an instance that is still kept."
          facts={[["Workflow", `${target.application} / ${target.binding}`]]}
          name={{
            label: "ID",
            placeholder: "order-1042",
            help: "Up to 100 letters, digits, hyphens and underscores, not starting with a hyphen.",
            pattern: /^[A-Za-z0-9_][A-Za-z0-9_-]{0,99}$/,
          }}
          payload="Parameters"
          confirm="Start instance"
          onClose={() => setForm(null)}
          onConfirm={(id, params) => send(id, { operation: "start", params })}
        />
      ) : form === "event" && current ? (
        <PayloadDialog
          kept={JSON.stringify(["workflow event", target, current.instanceId])}
          title="Send an event"
          description="A step that waits for this type of event receives the payload and goes on."
          facts={[
            ["Instance", current.instanceId],
            ["Workflow", `${target.application} / ${target.binding}`],
            ["Execution", current.generation],
          ]}
          name={{ label: "Event type", placeholder: "approval" }}
          payload="Payload"
          confirm="Send event"
          onClose={() => setForm(null)}
          onConfirm={(event_type, payload) =>
            send(current.instanceId, {
              operation: "send_event",
              event_type,
              payload,
            })
          }
        />
      ) : null}
    </>
  )
}

function describe(variables: Record<string, unknown> | undefined): string {
  const { operation } = (variables?.command ?? {}) as { operation?: string }
  if (operation === "start") return `${String(variables?.instance)} was started`
  if (operation === "send_event") return "The event was sent"
  return operation && operation in controls
    ? controls[operation as Control].done
    : "The change was made"
}

type Column = "instance" | "status" | "created" | "ended"
const values: Record<Column, (item: Instance) => string | number | null> = {
  instance: (item) => item.instanceId,
  status: (item) => workflowStatus(item.status).label,
  created: (item) => item.createdMs ?? null,
  ended: (item) => item.endedMs ?? null,
}

function Instances({
  target,
  canRead,
  onOpen,
  onHistory,
}: {
  target: ResourceTarget
  canRead: boolean
  onOpen: (instance: string) => void
  onHistory: (instance: string) => void
}) {
  const { token } = useSession()
  // Each new round starts again at the first page. Its name is new as well, so that
  // coming back to this page never shows an earlier list as the present one.
  const [round, setRound] = useState<string | null>(null)
  const [status, setStatus] = useState("all")
  const [text, setText] = useState("")
  const [sort, setSort] = useState<Sort<Column>>({ by: "created", down: true })
  const list = useInfiniteQuery({
    queryKey: ["workflow", target, "instances", round],
    queryFn: async ({ pageParam, signal }) => {
      const reply = await resourceRequest(
        token,
        target,
        { action: "workflow_list", cursor: pageParam },
        signal
      )
      return reply.result as Page<Instance>
    },
    initialPageParam: null as string | null,
    getNextPageParam: (page) => page.next_cursor,
    enabled: canRead && round !== null,
    staleTime: Infinity,
    retry: false,
  })
  const pages = list.data?.pages ?? []
  const items = [
    ...new Map(
      pages.flatMap((page) => page.items).map((item) => [item.instanceId, item])
    ).values(),
  ]
  const warnings = pages.flatMap((page) => page.warnings)
  const found = new Map<string, number>()
  for (const item of items)
    found.set(item.status, (found.get(item.status) ?? 0) + 1)
  // A status can leave the list when it is loaded again.
  const wanted = found.has(status) ? status : "all"
  const rows = sorted(
    items.filter(
      (item) =>
        (wanted === "all" || item.status === wanted) &&
        item.instanceId.toLowerCase().includes(text.trim().toLowerCase())
    ),
    sort,
    values
  )
  const head = { sort, onSort: setSort }
  return (
    <Card>
      <CardHeader>
        <CardTitle>Instances</CardTitle>
        <CardDescription>
          The instances that Cellule still keeps. Each step of the list asks up
          to 20 workflow cells of this application, and starts the ones that are
          not running.
        </CardDescription>
        <CardAction>
          <Button
            variant="outline"
            disabled={!canRead || list.isFetching}
            onClick={() => setRound(newId())}
          >
            <List data-icon="inline-start" />
            {round ? "Load again" : "Load instances"}
          </Button>
        </CardAction>
      </CardHeader>
      {!canRead ? (
        <CardContent>
          <Nothing
            title="Data access required"
            description="Instances and their history need the data_read permission."
          />
        </CardContent>
      ) : round ? (
        <CardContent>
          <Feedback query={list}>
            {items.length ? (
              <>
                <div className="table-toolbar">
                  <Field>
                    <FieldLabel htmlFor="instance-filter">
                      Filter loaded instances
                    </FieldLabel>
                    <Input
                      id="instance-filter"
                      type="search"
                      placeholder="Part of an ID"
                      value={text}
                      onChange={(event) => setText(event.target.value)}
                    />
                  </Field>
                  <Select value={wanted} onValueChange={setStatus}>
                    <SelectTrigger aria-label="Status">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent position="popper" align="end">
                      <SelectGroup>
                        <SelectItem value="all">
                          All statuses ({items.length})
                        </SelectItem>
                        {[...found].map(([value, count]) => (
                          <SelectItem key={value} value={value}>
                            {workflowStatus(value).label} ({count})
                          </SelectItem>
                        ))}
                      </SelectGroup>
                    </SelectContent>
                  </Select>
                </div>
                {rows.length ? (
                  <Table>
                    <TableHeader>
                      <TableRow>
                        <SortHead column="instance" {...head}>
                          Instance
                        </SortHead>
                        <SortHead column="status" {...head}>
                          Status
                        </SortHead>
                        <SortHead column="created" largestFirst {...head}>
                          Created
                        </SortHead>
                        <SortHead column="ended" largestFirst {...head}>
                          Ended
                        </SortHead>
                        <TableHead>Execution</TableHead>
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      {rows.map((item) => (
                        <TableRow key={item.instanceId}>
                          <TableCell>
                            <Button
                              variant="link"
                              className="h-auto p-0"
                              onClick={() => onOpen(item.instanceId)}
                            >
                              {item.instanceId}
                            </Button>
                          </TableCell>
                          <TableCell>
                            <Status {...workflowStatus(item.status)} />
                          </TableCell>
                          <TableCell>
                            <Time value={item.createdMs} relative />
                          </TableCell>
                          <TableCell>
                            <Time value={item.endedMs} relative fallback="—" />
                          </TableCell>
                          <TableCell>
                            <Button
                              variant="link"
                              className="h-auto p-0"
                              aria-label={`View execution of ${item.instanceId}`}
                              onClick={() => onHistory(item.instanceId)}
                            >
                              <History data-icon="inline-start" />
                              View execution
                            </Button>
                          </TableCell>
                        </TableRow>
                      ))}
                    </TableBody>
                  </Table>
                ) : (
                  <Nothing
                    title="No loaded instance matches"
                    description="Clear the filter, or load more instances."
                  />
                )}
              </>
            ) : (
              <Nothing
                title="No instances found so far"
                description={
                  list.hasNextPage
                    ? "The cells asked so far belong to other workflows of this application. Load more to go on."
                    : "This workflow has no instance that Cellule still keeps."
                }
                unread={warnings}
              />
            )}
            <div className="pager">
              <div className="observation">
                <span>
                  <Clock3 aria-hidden />
                  Observed{" "}
                  <Time
                    value={Math.min(...pages.map((page) => page.observed_at))}
                  />
                </span>
                <span>
                  {items.length.toLocaleString()} loaded ·{" "}
                  {list.hasNextPage
                    ? "more follow"
                    : warnings.length
                      ? "some cells could not be read"
                      : "the complete list"}
                </span>
                {warnings.map((warning) => (
                  <span key={warning}>
                    <TriangleAlert aria-hidden />
                    {warning}
                  </span>
                ))}
              </div>
              {list.hasNextPage ? (
                <Button
                  variant="outline"
                  disabled={list.isFetching}
                  onClick={() => void list.fetchNextPage()}
                >
                  {list.isFetchingNextPage ? "Loading…" : "Load more"}
                </Button>
              ) : null}
            </div>
          </Feedback>
        </CardContent>
      ) : null}
    </Card>
  )
}

function InstanceState({
  instance,
  observedAt,
  busy,
  title,
  onControl,
  onEvent,
}: {
  instance: Instance
  observedAt: number
  busy: boolean
  title?: string
  onControl: (control: Control) => void
  onEvent: () => void
}) {
  const values: [string, unknown][] = [
    ["Error", instance.error],
    ["Output", instance.output],
    ["Rollback", instance.rollback],
    ["Parameters", instance.params],
  ]
  return (
    <div className="flex flex-col gap-4">
      <dl className="detail-grid">
        <dt>Status</dt>
        <dd>
          <Status {...workflowStatus(instance.status)} />
        </dd>
        <dt>Observed</dt>
        <dd>
          <Time value={observedAt} relative />
        </dd>
        <dt>Execution</dt>
        <dd className="flex items-center gap-1">
          <code>{instance.generation}</code>
          <CopyValue value={instance.generation} />
        </dd>
        <dt>Created</dt>
        <dd>
          <Time value={instance.createdMs} />
        </dd>
        <dt>Ended</dt>
        <dd>
          <Time value={instance.endedMs} fallback="Not yet" />
        </dd>
        <dt>Kept until</dt>
        <dd>
          {instance.retention_expired ? (
            "Expired, and removed at the next clean-up"
          ) : (
            <Time
              value={instance.expiresMs}
              fallback={
                ended(instance.status) ? "No expiry recorded" : "It has ended"
              }
            />
          )}
        </dd>
      </dl>
      <div className="flex flex-wrap gap-2">
        {(Object.keys(controls) as Control[])
          .filter((control) => controls[control].fits(instance.status))
          .map((control) => {
            const { label, icon: Icon } = controls[control]
            return (
              <Button
                key={control}
                variant={control === "terminate" ? "destructive" : "outline"}
                disabled={busy}
                title={title}
                onClick={() => onControl(control)}
              >
                <Icon data-icon="inline-start" />
                {label}
              </Button>
            )
          })}
        {ended(instance.status) ? null : (
          <Button
            variant="outline"
            disabled={busy}
            title={title}
            onClick={onEvent}
          >
            <Send data-icon="inline-start" />
            Send event…
          </Button>
        )}
      </div>
      {values
        .filter(([, value]) => value !== undefined && value !== null)
        .map(([label, value]) => (
          <details key={label} open={label === "Error"} className="value-fold">
            <summary>{label}</summary>
            <JsonView value={value} />
          </details>
        ))}
    </div>
  )
}

type Payload = { text: string; json: string }
const noPayload: Payload = { text: "", json: "{}" }
const unsentPayload = ({ text, json }: Payload) =>
  text.trim() || json.trim() !== noPayload.json
    ? "A payload for a workflow is not sent."
    : null

/**
 * Asks for a name and a JSON payload, beside the target that will receive them.
 *
 * What was typed stays when the dialog closes, and comes back when sending it fails.
 */
function PayloadDialog({
  kept,
  title,
  description,
  facts,
  name,
  payload,
  confirm,
  onClose,
  onConfirm,
}: {
  /** The key of the draft. */
  kept: string
  title: string
  description: string
  facts: [string, ReactNode][]
  name: { label: string; placeholder: string; help?: string; pattern?: RegExp }
  payload: string
  confirm: string
  onClose: () => void
  /** Resolves to whether the change went through. */
  onConfirm: (name: string, payload: unknown) => Promise<boolean>
}) {
  const id = useId()
  const [draft, setDraft] = useKept(kept, noPayload, unsentPayload)
  const { text, json } = draft
  const [submitted, setSubmitted] = useState(false)
  const parsed = parseJson(json)
  const nameError = !text.trim()
    ? "Enter a value."
    : name.pattern && !name.pattern.test(text.trim())
      ? name.help
      : undefined
  const submit = (event: FormEvent) => {
    event.preventDefault()
    setSubmitted(true)
    if (nameError || parsed.error !== undefined) return
    setDraft(noPayload)
    void onConfirm(text.trim(), parsed.value).then((sent) => {
      if (!sent) setDraft((now) => (now === noPayload ? draft : now))
    })
    onClose()
  }
  return (
    <Dialog open onOpenChange={(open) => (open ? null : onClose())}>
      <DialogContent className="confirm-dialog">
        <form className="grid gap-4" noValidate onSubmit={submit}>
          <DialogHeader>
            <DialogTitle>{title}</DialogTitle>
            <DialogDescription>{description}</DialogDescription>
          </DialogHeader>
          <ChangeTarget facts={facts} />
          <Field data-invalid={submitted && Boolean(nameError)}>
            <FieldLabel htmlFor={`${id}-name`}>{name.label}</FieldLabel>
            <Input
              id={`${id}-name`}
              value={text}
              placeholder={name.placeholder}
              autoComplete="off"
              spellCheck={false}
              aria-invalid={submitted && Boolean(nameError)}
              onChange={(event) => setDraft({ text: event.target.value, json })}
            />
            {submitted && nameError ? (
              <FieldError>{nameError}</FieldError>
            ) : name.help ? (
              <FieldDescription>{name.help}</FieldDescription>
            ) : null}
          </Field>
          <Field data-invalid={submitted && parsed.error !== undefined}>
            <FieldLabel htmlFor={`${id}-payload`}>{payload} (JSON)</FieldLabel>
            <Textarea
              id={`${id}-payload`}
              className="min-h-32 font-mono"
              spellCheck={false}
              value={json}
              aria-invalid={submitted && parsed.error !== undefined}
              onChange={(event) => setDraft({ text, json: event.target.value })}
            />
            {submitted && parsed.error !== undefined ? (
              <FieldError>{parsed.error}</FieldError>
            ) : null}
          </Field>
          <DialogFooter>
            <Button type="button" variant="outline" onClick={onClose}>
              Cancel
            </Button>
            <Button type="submit">{confirm}</Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
