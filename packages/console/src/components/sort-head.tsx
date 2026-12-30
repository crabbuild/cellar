// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import type { ReactNode } from "react"
import { ArrowDown, ArrowUp, ChevronsUpDown } from "lucide-react"
import { TableHead } from "@/components/ui/table"
import type { Sort } from "@/lib/sort"

/** A column header that sorts the rows on screen. */
export function SortHead<Column extends string>({
  column,
  sort,
  onSort,
  largestFirst,
  title,
  children,
}: {
  column: Column
  sort: Sort<Column>
  onSort: (sort: Sort<Column>) => void
  /** For figures: the first click brings the largest up. */
  largestFirst?: boolean
  title?: string
  children: ReactNode
}) {
  const active = sort.by === column
  const Icon = !active ? ChevronsUpDown : sort.down ? ArrowDown : ArrowUp
  return (
    <TableHead
      title={title}
      aria-sort={active ? (sort.down ? "descending" : "ascending") : undefined}
    >
      <button
        type="button"
        className="sort-head"
        onClick={() =>
          onSort({
            by: column,
            down: active ? !sort.down : Boolean(largestFirst),
          })
        }
      >
        {children}
        <Icon aria-hidden />
      </button>
    </TableHead>
  )
}
