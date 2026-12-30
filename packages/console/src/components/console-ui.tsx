// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useEffect, type ReactNode } from "react"
import { Link } from "react-router-dom"
import {
  ArrowLeft,
  ArrowRight,
  CircleCheck,
  CircleDashed,
  CircleDot,
  CircleX,
  Clock3,
  Copy,
  Inbox,
  RefreshCw,
  ShieldAlert,
  TriangleAlert,
} from "lucide-react"
import { toast } from "sonner"
import {
  Alert,
  AlertAction,
  AlertDescription,
  AlertTitle,
} from "@/components/ui/alert"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import {
  Empty,
  EmptyContent,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from "@/components/ui/empty"
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select"
import { Skeleton } from "@/components/ui/skeleton"
import { ApiError, type Page } from "@/lib/api"
import { copyText } from "@/lib/clipboard"
import { useFleet } from "@/lib/fleet"
import {
  refreshInterval,
  refreshIntervals,
  useRefreshInterval,
  useTimeZone,
  type RefreshInterval,
} from "@/lib/preferences"
import { counted, sentence, type Tone } from "@/lib/status"
import { ago, formatTime, useNow } from "@/lib/time"

export function PageHeading({
  title,
  description,
  back,
  children,
}: {
  title: string
  description: ReactNode
  /** Where a detail page came from. */
  back?: { to: string; label: string }
  children?: ReactNode
}) {
  const { name } = useFleet()
  useEffect(() => {
    document.title = `${title} · ${name} · Cellule`
  }, [title, name])
  return (
    <div className="page-heading">
      <div>
        {back ? (
          <Link className="back-link" to={back.to}>
            <ArrowLeft aria-hidden />
            {back.label}
          </Link>
        ) : null}
        <h1>{title}</h1>
        <p>{description}</p>
      </div>
      {children ? <div className="page-actions">{children}</div> : null}
    </div>
  )
}

/** What a view needs to know about a request. Pass the query or mutation itself. */
export type Observed = {
  data?: unknown
  error: Error | null
  isPending: boolean
  isFetching?: boolean
  dataUpdatedAt?: number
  refetch?: () => unknown
}

export function Loading() {
  return (
    <div className="flex flex-col gap-4" role="status" aria-label="Loading">
      <Skeleton className="h-12 w-1/3" />
      <Skeleton className="h-64 w-full" />
    </div>
  )
}

/**
 * Shows a request's progress and failures around its data.
 *
 * Children appear only when there is something to show. After a failure without any
 * data, an empty list would read as "this fleet has none", which nobody checked.
 */
export function Feedback({
  query,
  children,
}: {
  query: Observed
  children?: ReactNode
}) {
  const { data, error, isFetching, dataUpdatedAt, refetch } = query
  const absent = data === undefined
  if (absent && !error && query.isPending && isFetching !== false)
    return <Loading />
  const denied = error instanceof ApiError && error.status === 403
  return (
    <>
      {error ? (
        <Alert variant="destructive">
          <CircleX aria-hidden />
          <AlertTitle>
            {denied
              ? "Your access does not cover this"
              : absent
                ? "Could not load this view"
                : "Could not refresh this view"}
          </AlertTitle>
          <AlertDescription>
            {sentence(error.message)}{" "}
            {denied ? (
              "Ask your console administrator for the permission."
            ) : !absent && dataUpdatedAt ? (
              <>
                The data below is from <Time value={dataUpdatedAt} relative />.
              </>
            ) : null}
          </AlertDescription>
          {refetch && !denied ? (
            <AlertAction>
              <Button
                size="sm"
                variant="outline"
                disabled={isFetching}
                onClick={() => void refetch()}
              >
                Try again
              </Button>
            </AlertAction>
          ) : null}
        </Alert>
      ) : null}
      {error && absent ? null : children}
    </>
  )
}

export function Nothing({
  unread = [],
  children,
  ...text
}: {
  title?: string
  description: string
  /** The `warnings` of the page that came back empty. An empty list with gaps does
   * not mean that there is nothing. */
  unread?: string[]
  children?: ReactNode
}) {
  const { title = "Nothing here yet", description } = unread.length
    ? {
        title: "Not everything could be read",
        description:
          "This list is empty, but the console could not read some of the records. The notes below name them.",
      }
    : text
  return (
    <Empty>
      <EmptyHeader>
        <EmptyMedia variant="icon">
          <Inbox />
        </EmptyMedia>
        <EmptyTitle>{title}</EmptyTitle>
        <EmptyDescription>{description}</EmptyDescription>
      </EmptyHeader>
      {children ? <EmptyContent>{children}</EmptyContent> : null}
    </Empty>
  )
}

const tones = {
  good: { variant: "success", icon: CircleCheck },
  warning: { variant: "warning", icon: TriangleAlert },
  error: { variant: "destructive", icon: CircleX },
  active: { variant: "info", icon: CircleDot },
  neutral: { variant: "secondary", icon: CircleDashed },
} as const satisfies Record<Tone, unknown>

export function ToneIcon({ tone }: { tone: Tone }) {
  const Icon = tones[tone].icon
  return <Icon className="tone-icon" data-tone={tone} aria-hidden />
}

export function Status({
  label,
  tone = "neutral",
  title,
}: {
  label: string
  tone?: Tone
  title?: string
}) {
  const { variant, icon: Icon } = tones[tone]
  return (
    <Badge variant={variant} title={title}>
      <Icon data-icon="inline-start" aria-hidden />
      {label}
    </Badge>
  )
}

/** Production is filled in, so it never looks like any other environment. */
export function EnvironmentBadge({ environment }: { environment: string }) {
  const production = /^(prod|live)/i.test(environment)
  return (
    <Badge variant={production ? "default" : "outline"}>
      {production ? <ShieldAlert data-icon="inline-start" aria-hidden /> : null}
      {environment}
    </Badge>
  )
}

/**
 * The fleet that a change will reach. Show it in every confirmation. The ID comes
 * first because it is what the change is sent to, and two fleets can share a name.
 */
export function FleetScope() {
  const { id, name, environment } = useFleet()
  return (
    <span className="fleet-scope">
      <span>{name && name !== id ? `${id} · ${name}` : id}</span>
      {environment ? <EnvironmentBadge environment={environment} /> : null}
    </span>
  )
}

export function Time({
  value,
  relative,
  fallback = "Not reported",
}: {
  value: number | null | undefined
  /** Show the age, with the exact time in the tooltip. */
  relative?: boolean
  fallback?: string
}) {
  const zone = useTimeZone()
  if (!value) return <>{fallback}</>
  const exact = formatTime(value, zone)
  const time = new Date(value)
  const machine = Number.isNaN(time.getTime()) ? undefined : time.toISOString()
  return (
    <time dateTime={machine} title={relative ? exact : undefined}>
      {relative ? <Age value={value} /> : exact}
    </time>
  )
}
function Age({ value }: { value: number }) {
  return <>{ago(value, useNow())}</>
}

const intervalLabels: Record<RefreshInterval, string> = {
  "0": "Off",
  "10": "Every 10 s",
  "30": "Every 30 s",
  "60": "Every minute",
}

/** Reads the page again. Set `live` where the page's own reads are safe to repeat;
 * it then also offers auto-refresh. */
/** A card header whose action is a selector. On a phone it takes its own row,
 * or the heading beside it wraps to a word or two a line. */
export const selectorHeader = {
  header: "max-sm:has-data-[slot=card-action]:grid-cols-1",
  action:
    "max-sm:col-span-full max-sm:col-start-1 max-sm:row-span-1 max-sm:row-start-3 max-sm:justify-self-stretch",
  trigger: "max-sm:w-full",
}

export function Refresh({
  onClick,
  busy,
  live,
}: {
  onClick: () => void
  busy?: boolean
  live?: boolean
}) {
  const interval = useRefreshInterval()
  const button = (
    <Button variant="outline" disabled={busy} onClick={onClick}>
      <RefreshCw
        data-icon="inline-start"
        className={busy ? "animate-spin" : undefined}
      />
      Refresh
    </Button>
  )
  if (!live) return button
  return (
    <div className="refresh-group">
      {button}
      <Select
        value={interval}
        onValueChange={(value) => refreshInterval.set(value as RefreshInterval)}
      >
        <SelectTrigger aria-label="Auto-refresh">
          <span className="refresh-prefix">Auto</span>
          <SelectValue />
        </SelectTrigger>
        <SelectContent position="popper" align="end">
          <SelectGroup>
            {refreshIntervals.map((value) => (
              <SelectItem key={value} value={value}>
                {intervalLabels[value]}
              </SelectItem>
            ))}
          </SelectGroup>
        </SelectContent>
      </Select>
    </div>
  )
}

export function Coverage<T>({ page }: { page?: Page<T> }) {
  if (!page) return null
  return (
    <div className="observation">
      <span>
        <Clock3 aria-hidden />
        Observed <Time value={page.observed_at} />
      </span>
      <span>
        {counted(page.items.length, "record")} ·{" "}
        {page.coverage === "complete"
          ? "Complete page set"
          : "Partial inventory"}
      </span>
      {page.warnings.map((warning) => (
        <span key={warning}>
          <TriangleAlert aria-hidden />
          {warning}
        </span>
      ))}
    </div>
  )
}

export function NextPage({
  cursor,
  onNext,
}: {
  cursor?: string | null
  onNext: (value: string) => void
}) {
  return cursor ? (
    <Button variant="outline" onClick={() => onNext(cursor)}>
      Next page
      <ArrowRight data-icon="inline-end" />
    </Button>
  ) : null
}

export function CopyValue({ value }: { value: string }) {
  return (
    <Button
      variant="ghost"
      size="icon-sm"
      aria-label={`Copy ${value}`}
      onClick={(event) => {
        void copyText(value, event.currentTarget).then(
          () => toast.success("Copied to clipboard"),
          () => toast.error("The browser did not allow copying")
        )
      }}
    >
      <Copy />
    </Button>
  )
}

export function JsonView({ value }: { value: unknown }) {
  return (
    <pre className="json-view" tabIndex={0}>
      {JSON.stringify(value, null, 2)}
    </pre>
  )
}
