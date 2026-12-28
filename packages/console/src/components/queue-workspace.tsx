// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { useRef, useState } from "react"
import { useQuery } from "@tanstack/react-query"
import {
  Clock3,
  Eye,
  HardDrive,
  Layers3,
  Pause,
  Play,
  Radio,
  Trash2,
  Undo2,
} from "lucide-react"
import { Metrics } from "@/components/attention"
import { ChangeOutcome } from "@/components/change-outcome"
import { ConfirmDialog } from "@/components/confirm-dialog"
import {
  Feedback,
  Nothing,
  Refresh,
  Status,
  Time,
} from "@/components/console-ui"
import {
  messageState,
  QueueMessagePanel,
  type QueueMessage,
} from "@/components/queue-message"
import { Button } from "@/components/ui/button"
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card"
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import { bytes } from "@/lib/api"
import {
  resourceRequest,
  useResourceAction,
  type ResourceTarget,
} from "@/lib/resource"
import { useSession } from "@/lib/session"

/** The most that the console asks a broker for in one request. */
const LIMIT = 100

type Info = {
  backlogCount: number
  backlogBytes: number
  oldestMessageTimestamp: number | null
  /** Also counts messages that expired or are being removed. */
  stored?: number
  paused?: boolean
}
type Peek = {
  messages: QueueMessage[]
  truncated?: boolean
  observedAt?: number
}
type Change = "pause" | "resume" | "redrive" | "purge"

const count = (value: number, noun: string) =>
  `${value.toLocaleString()} ${noun}${value === 1 ? "" : "s"}`

const changes: Record<
  Change,
  { title: string; description: string; confirm: string }
> = {
  pause: {
    title: "Pause delivery?",
    description:
      "Consumers get no new messages until you resume. They finish what they already hold, and producers can still send, so the backlog grows.",
    confirm: "Pause delivery",
  },
  resume: {
    title: "Resume delivery?",
    description: "Consumers start to receive the backlog at once.",
    confirm: "Resume delivery",
  },
  redrive: {
    title: "Send dead letters back?",
    description: `Moves up to ${LIMIT} dead letters from this queue back to the queues that they came from. Consumers there process them again.`,
    confirm: "Send back",
  },
  purge: {
    title: "Purge this queue?",
    description:
      "Deletes every message that no consumer holds. A message that a consumer holds now is removed when the consumer finishes. You cannot undo this.",
    confirm: "Purge messages",
  },
}

function outcome(change: Change, result: unknown) {
  const { deleted, leased, redriven } = (result ?? {}) as {
    deleted?: number
    leased?: number
    redriven?: number
  }
  switch (change) {
    case "pause":
      return "Delivery is paused"
    case "resume":
      return "Delivery is running"
    case "redrive":
      return redriven
        ? `${count(redriven, "message")} sent back`
        : "This queue holds no dead letters to send back"
    case "purge":
      return `${count(deleted ?? 0, "message")} deleted${
        leased
          ? `, and ${leased.toLocaleString()} more will go when a consumer finishes with them`
          : ""
      }`
  }
}

export function QueueWorkspace({
  target,
  canRead,
  canWrite,
}: {
  target: ResourceTarget
  canRead: boolean
  canWrite: boolean
}) {
  const { token } = useSession()
  const [asked, setAsked] = useState<Change | null>(null)
  const read = <T,>(operation: "info" | "peek", signal: AbortSignal) =>
    resourceRequest(
      token,
      target,
      { action: "queue", operation, limit: LIMIT },
      signal
    ).then((reply) => reply.result as T)
  const info = useQuery({
    queryKey: ["queue", target, "info"],
    queryFn: async ({ signal }) => {
      const state = await read<Info | null>("info", signal)
      if (typeof state?.backlogCount !== "number")
        throw new Error("The broker of this queue did not report its state.")
      return { ...state, observedAt: Date.now() }
    },
    enabled: canRead,
    retry: false,
  })
  const peek = useQuery({
    queryKey: ["queue", target, "peek"],
    queryFn: ({ signal }) => read<Peek>("peek", signal),
    // Payloads are business data, so nobody sees them without asking.
    enabled: false,
    retry: false,
  })
  const change = useResourceAction(target)
  const refresh = () => {
    if (!canRead) return
    void info.refetch()
    if (peek.data) void peek.refetch()
  }
  const paused = info.data?.paused
  const button = (operation: Change) => ({
    disabled: !canWrite || change.isPending,
    title: canWrite ? undefined : "Requires the data_write permission",
    onClick: () => setAsked(operation),
  })
  return (
    <>
      <ChangeOutcome change={change}>
        {outcome(change.variables?.operation as Change, change.data?.result)}
      </ChangeOutcome>
      <section aria-labelledby="queue-state" className="flex flex-col gap-4">
        <div className="section-heading">
          <div>
            <h2 id="queue-state">Queue state</h2>
            <p>
              {info.data ? (
                <>
                  Observed <Time value={info.data.observedAt} />
                </>
              ) : (
                "Reading a queue starts its broker cell if it is not running."
              )}
            </p>
          </div>
          {canRead ? (
            <Refresh busy={info.isFetching} onClick={refresh} />
          ) : null}
        </div>
        {canRead ? (
          <Feedback query={info}>
            {info.data ? (
              <Metrics
                items={[
                  {
                    label: "Delivery",
                    value:
                      paused === undefined ? (
                        "Not reported"
                      ) : (
                        <Status
                          label={paused ? "Paused" : "Running"}
                          tone={paused ? "warning" : "good"}
                        />
                      ),
                    note: paused
                      ? "Consumers get nothing until you resume"
                      : "Consumers get messages as they become due",
                    icon: Radio,
                  },
                  {
                    label: "Backlog",
                    value: info.data.backlogCount.toLocaleString(),
                    note:
                      info.data.stored !== undefined &&
                      info.data.stored > info.data.backlogCount
                        ? `${(info.data.stored - info.data.backlogCount).toLocaleString()} more expired or being removed`
                        : "Messages that are not finished yet",
                    icon: Layers3,
                  },
                  {
                    label: "Backlog size",
                    value: bytes(info.data.backlogBytes),
                    note: "Payloads of the backlog",
                    icon: HardDrive,
                  },
                  {
                    label: "Oldest message",
                    value: (
                      <Time
                        value={info.data.oldestMessageTimestamp}
                        relative
                        fallback="None"
                      />
                    ),
                    note: info.data.oldestMessageTimestamp ? (
                      <>
                        Sent <Time value={info.data.oldestMessageTimestamp} />
                      </>
                    ) : (
                      "The backlog is empty"
                    ),
                    icon: Clock3,
                  },
                ]}
              />
            ) : null}
          </Feedback>
        ) : (
          <Nothing
            title="Data access required"
            description="The backlog and the messages of a queue need the data_read permission."
          />
        )}
      </section>
      <Card>
        <CardHeader>
          <CardTitle>Controls</CardTitle>
          <CardDescription>
            These changes reach every application that uses this queue.
          </CardDescription>
        </CardHeader>
        <CardContent>
          <ul className="action-list">
            {paused !== true ? (
              <li>
                <div>
                  <strong>Pause delivery</strong>
                  <p>Stop consumers while you repair them. Nothing is lost.</p>
                </div>
                <Button variant="outline" {...button("pause")}>
                  <Pause data-icon="inline-start" />
                  Pause delivery
                </Button>
              </li>
            ) : null}
            {paused !== false ? (
              <li>
                <div>
                  <strong>Resume delivery</strong>
                  <p>Let consumers receive messages again.</p>
                </div>
                <Button variant="outline" {...button("resume")}>
                  <Play data-icon="inline-start" />
                  Resume delivery
                </Button>
              </li>
            ) : null}
            <li>
              <div>
                <strong>Send dead letters back</strong>
                <p>
                  For a dead-letter queue: return messages to the queues that
                  they came from, after you fix what made them fail.
                </p>
              </div>
              <Button variant="outline" {...button("redrive")}>
                <Undo2 data-icon="inline-start" />
                Send back…
              </Button>
            </li>
            <li>
              <div>
                <strong>Purge the queue</strong>
                <p>Delete the whole backlog. You cannot undo this.</p>
              </div>
              <Button variant="destructive" {...button("purge")}>
                <Trash2 data-icon="inline-start" />
                Purge…
              </Button>
            </li>
          </ul>
        </CardContent>
      </Card>
      <Card>
        <CardHeader>
          <CardTitle>Messages</CardTitle>
          <CardDescription>
            Up to {LIMIT} messages, in the order that consumers get them.
            Looking does not consume a message or count as an attempt.
          </CardDescription>
          <CardAction>
            <Button
              variant="outline"
              disabled={!canRead || peek.isFetching}
              onClick={() => void peek.refetch()}
            >
              <Eye data-icon="inline-start" />
              {peek.data ? "Peek again" : "Peek messages"}
            </Button>
          </CardAction>
        </CardHeader>
        {peek.data || peek.error || peek.isFetching ? (
          <CardContent>
            <Feedback query={peek}>
              {peek.data ? <Messages page={peek.data} /> : null}
            </Feedback>
          </CardContent>
        ) : null}
      </Card>
      {asked ? (
        <ConfirmDialog
          open
          onClose={() => setAsked(null)}
          {...changes[asked]}
          destructive={asked === "purge"}
          phrase={asked === "purge" ? target.binding : undefined}
          facts={[
            ["Queue", target.identity],
            ["Binding", `${target.application} / ${target.binding}`],
            ...(info.data
              ? ([
                  [
                    "Backlog",
                    <>
                      {count(info.data.backlogCount, "message")} at{" "}
                      <Time value={info.data.observedAt} />
                    </>,
                  ],
                ] as [string, React.ReactNode][])
              : []),
          ]}
          onConfirm={() => {
            change.mutate(
              { action: "queue", operation: asked, limit: LIMIT },
              { onSettled: refresh }
            )
            setAsked(null)
          }}
        />
      ) : null}
    </>
  )
}

function Messages({ page }: { page: Peek }) {
  const opener = useRef<HTMLButtonElement | null>(null)
  const [selected, setSelected] = useState<QueueMessage | null>(null)
  const { messages, truncated, observedAt } = page
  if (!messages?.length)
    return (
      <Nothing
        title="No messages"
        description={
          truncated
            ? "The first message is larger than the preview allows."
            : "The backlog was empty when the broker answered."
        }
      />
    )
  return (
    <>
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Message</TableHead>
            <TableHead>State</TableHead>
            <TableHead>Sent</TableHead>
            <TableHead>Attempts</TableHead>
            <TableHead>Due</TableHead>
            <TableHead>Payload</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {messages.map((message) => (
            <TableRow key={message.id}>
              <TableCell>
                <Button
                  variant="link"
                  className="h-auto p-0 font-mono"
                  onClick={(event) => {
                    opener.current = event.currentTarget
                    setSelected(message)
                  }}
                >
                  {message.id}
                </Button>
              </TableCell>
              <TableCell>
                <Status {...messageState(message.state)} />
              </TableCell>
              <TableCell>
                <Time value={message.enqueuedAt} relative />
              </TableCell>
              <TableCell>
                {(
                  message.deliveryAttempts ?? message.attempts
                ).toLocaleString()}
              </TableCell>
              <TableCell>
                <Time value={message.visibleAt} relative />
              </TableCell>
              <TableCell>
                {message.contentType} · {bytes(message.size)}
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
      <p className="observation">
        <span>{count(messages.length, "message")}</span>
        {observedAt ? (
          <span>
            Observed <Time value={observedAt} />
          </span>
        ) : null}
        {truncated ? (
          <span>The preview stopped at 512 KiB of payloads; more follow.</span>
        ) : null}
      </p>
      <QueueMessagePanel
        message={selected}
        observedAt={observedAt}
        onClose={() => setSelected(null)}
        returnFocus={() => opener.current?.focus()}
      />
    </>
  )
}
