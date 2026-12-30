// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import type { ReactNode } from "react"
import { useLocation, useSearchParams } from "react-router-dom"
import { ArrowLeft, ArrowRight, Clock3, TriangleAlert } from "lucide-react"
import { Time } from "@/components/console-ui"
import { Button } from "@/components/ui/button"
import type { Page } from "@/lib/api"
import { counted } from "@/lib/status"

/**
 * Moves through a list that the server hands out one page at a time, and says how
 * much of it is on screen. The page is the `cursor` of the address, so a filter that
 * starts a new list only has to delete that.
 *
 * The server knows just the next page. The way back is in the history entry, where
 * the browser's own buttons keep it right. A link to a later page has none, and then
 * "Previous page" goes to the start.
 */
export function Pager<T>({
  page,
  noun,
  busy,
}: {
  page?: Page<T>
  /** What one record is called, such as "node". */
  noun: string
  /** `page` is still the last one, because the page of the address is loading. */
  busy?: boolean
}) {
  const [params, setParams] = useSearchParams()
  const { state } = useLocation()
  if (!page) return null
  const cursor = params.get("cursor")
  const trail: (string | null)[] = Array.isArray(state?.trail)
    ? state.trail
    : []
  const count = page.items.length
  const move = (to: string | null, trail: (string | null)[]) => {
    setParams(
      (current) => {
        const next = new URLSearchParams(current)
        if (to) next.set("cursor", to)
        else next.delete("cursor")
        return next
      },
      { state: { trail } }
    )
    document.getElementById("main")?.scrollIntoView()
  }
  return (
    <div className="pager">
      <div className="observation">
        <span>
          <Clock3 aria-hidden />
          Observed <Time value={page.observed_at} />
        </span>
        <span role="status">
          {busy
            ? "Loading…"
            : `${counted(count, noun)} · ${extent(page, cursor, trail)}`}
        </span>
        {page.warnings.map((warning) => (
          <span key={warning}>
            <TriangleAlert aria-hidden />
            {warning}
          </span>
        ))}
      </div>
      {cursor !== null || page.next_cursor ? (
        <div className="pager-actions">
          <Turn
            onClick={
              cursor === null
                ? undefined
                : () => move(trail.at(-1) ?? null, trail.slice(0, -1))
            }
          >
            <ArrowLeft data-icon="inline-start" />
            Previous page
          </Turn>
          <Turn
            onClick={
              busy || !page.next_cursor
                ? undefined
                : () => move(page.next_cursor, [...trail, cursor])
            }
          >
            Next page
            <ArrowRight data-icon="inline-end" />
          </Turn>
        </div>
      ) : null}
    </div>
  )
}

function extent<T>(
  page: Page<T>,
  cursor: string | null,
  trail: (string | null)[]
) {
  if (cursor === null && !page.next_cursor)
    return page.warnings.length
      ? "some records could not be read"
      : "the complete list"
  if (cursor !== null && trail.length === 0) return "a later page"
  return `page ${trail.length + 1}, ${page.next_cursor ? "more follow" : "the last one"}`
}

/** A button that is off keeps the keyboard focus, so paging goes on from there. */
function Turn({
  onClick,
  children,
}: {
  onClick?: () => void
  children: ReactNode
}) {
  return (
    <Button
      variant="outline"
      className="aria-disabled:pointer-events-none aria-disabled:opacity-50"
      aria-disabled={!onClick}
      onClick={onClick}
    >
      {children}
    </Button>
  )
}
