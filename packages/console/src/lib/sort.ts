// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

export type Sort<Column extends string> = { by: Column; down: boolean }

type Value = string | number | null | undefined

/** Orders the rows on screen. Missing values stay last in both directions, because
 * a figure that nobody reported is not the smallest one. */
export function sorted<Row, Column extends string>(
  rows: Row[],
  { by, down }: Sort<Column>,
  values: Record<Column, (row: Row) => Value>
) {
  return rows.toSorted((a, b) => {
    const [left, right] = [values[by](a), values[by](b)]
    if (left == null || right == null)
      return Number(left == null) - Number(right == null)
    const order =
      typeof left === "string"
        ? left.localeCompare(String(right), undefined, { numeric: true })
        : left - Number(right)
    return down ? -order : order
  })
}
