// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useSyncExternalStore } from "react"
import type { TimeZone } from "@/lib/preferences"

const local = new Intl.DateTimeFormat(undefined, {
  dateStyle: "medium",
  timeStyle: "medium",
})

export function formatTime(value: number, zone: TimeZone) {
  const time = new Date(value)
  if (Number.isNaN(time.getTime())) return `${value} ms`
  return zone === "utc"
    ? time
        .toISOString()
        .replace("T", " ")
        .replace(/\.\d+Z$/, " UTC")
    : local.format(time)
}

const units = [
  ["d", 86_400_000],
  ["h", 3_600_000],
  ["min", 60_000],
  ["s", 1000],
] as const

/** How long something took, such as "2.45 s" or "1.5 h". */
export function elapsed(ms: number | null | undefined) {
  if (ms == null || !Number.isFinite(ms)) return "Not recorded"
  if (ms < 1000) return `${Math.max(0, ms).toFixed(0)} ms`
  if (ms < 60_000) return `${(ms / 1000).toFixed(2)} s`
  if (ms < 3_600_000) return `${(ms / 60_000).toFixed(1)} min`
  if (ms < 86_400_000) return `${(ms / 3_600_000).toFixed(1)} h`
  return `${(ms / 86_400_000).toFixed(1)} days`
}

/** The largest whole unit of a length of time, such as "4 min". */
function span(ms: number) {
  const size = Math.abs(ms)
  const [unit, length] = units.find(([, length]) => size >= length) ?? ["ms", 1]
  return `${Math.floor(size / length)} ${unit}`
}

export function ago(value: number, now: number) {
  const difference = now - value
  if (Math.abs(difference) < 1000) return "just now"
  return difference > 0 ? `${span(difference)} ago` : `in ${span(difference)}`
}

// One shared clock, running only while something on the page shows an age.
let now = Date.now()
let timer: ReturnType<typeof setInterval> | undefined
const listeners = new Set<() => void>()
function subscribe(listener: () => void) {
  listeners.add(listener)
  if (timer === undefined) {
    now = Date.now()
    timer = setInterval(() => {
      now = Date.now()
      listeners.forEach((listener) => listener())
    }, 1000)
  }
  return () => {
    listeners.delete(listener)
    if (listeners.size === 0) {
      clearInterval(timer)
      timer = undefined
    }
  }
}

/** The current time, updated every second. */
export function useNow() {
  return useSyncExternalStore(subscribe, () => now)
}
