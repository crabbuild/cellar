// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

/**
 * Reads JSON that an operator typed. A browser rounds a whole number beyond 2^53
 * without a warning, so such a number is refused: the cell would get another value
 * than the one on screen.
 */
export function parseJson(
  text: string
): { value: unknown; error?: undefined } | { error: string } {
  let value: unknown
  try {
    value = JSON.parse(text)
  } catch {
    return { error: "Enter valid JSON. Text needs double quotes." }
  }
  const withoutText = text.replace(/"(?:[^"\\]|\\.)*"/g, "")
  const rounded = (withoutText.match(/-?\d[\d.eE+-]*/g) ?? []).find(
    (number) => /^-?\d+$/.test(number) && !Number.isSafeInteger(Number(number))
  )
  return rounded
    ? {
        error: `The browser cannot send ${rounded} exactly. Write it as text, in double quotes.`,
      }
    : { value }
}
