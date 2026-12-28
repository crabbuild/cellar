// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { useState } from "react"
import { ArrowLeft, ArrowRight, Clock3, TriangleAlert } from "lucide-react"
import { Time } from "@/components/console-ui"
import { Button } from "@/components/ui/button"
import type { Page } from "@/lib/api"

/**
 * Moves through a list that the server hands out one page at a time, and says how
 * much of it is on screen. The server only knows the next page, so the way back is
 * remembered here: after opening a link to a later page, "Previous" goes to the start.
 */
export function Pager<T>({
  page,
  cursor,
  noun,
  onMove,
}: {
  page?: Page<T>
  /** The cursor of the page on screen, or null for the first one. */
  cursor: string | null
  /** What one record is called, such as "node". */
  noun: string
  onMove: (cursor: string | null) => void
}) {
  const [trail, setTrail] = useState<(string | null)[]>([])
  if (!page) return null
  const count = page.items.length
  const position = trail.length + 1
  const move = (next: string | null) => {
    onMove(next)
    document.getElementById("main")?.scrollIntoView()
  }
  return (
    <div className="pager">
      <div className="observation">
        <span>
          <Clock3 aria-hidden />
          Observed <Time value={page.observed_at} />
        </span>
        <span>
          {count.toLocaleString()} {count === 1 ? noun : `${noun}s`}
          {cursor === null && !page.next_cursor
            ? " · the complete list"
            : cursor !== null && trail.length === 0
              ? " · a later page"
              : ` · page ${position}${page.next_cursor ? ", more follow" : ", the last one"}`}
        </span>
        {(page.warnings ?? []).map((warning) => (
          <span key={warning}>
            <TriangleAlert aria-hidden />
            {warning}
          </span>
        ))}
      </div>
      {cursor !== null || page.next_cursor ? (
        <div className="pager-actions">
          <Button
            variant="outline"
            disabled={cursor === null}
            onClick={() => {
              const back = trail.at(-1) ?? null
              setTrail(trail.slice(0, -1))
              move(back)
            }}
          >
            <ArrowLeft data-icon="inline-start" />
            Previous page
          </Button>
          <Button
            variant="outline"
            disabled={!page.next_cursor}
            onClick={() => {
              setTrail([...trail, cursor])
              move(page.next_cursor)
            }}
          >
            Next page
            <ArrowRight data-icon="inline-end" />
          </Button>
        </div>
      ) : null}
    </div>
  )
}
