// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useSyncExternalStore } from "react"

/** Display choices kept on this device. Never keep a token or fleet data here. */
type Preference<T extends string> = {
  get: () => T
  set: (value: T) => void
  subscribe: (listener: () => void) => () => void
}

/** Storage can be blocked or full. A choice then lasts until the page closes. */
export function readStored(key: string) {
  try {
    return localStorage.getItem(key)
  } catch {
    return null
  }
}
export function writeStored(key: string, value: string) {
  try {
    localStorage.setItem(key, value)
  } catch {
    // The choice still applies to this page.
  }
}

function preference<T extends string>(
  key: string,
  values: readonly T[],
  fallback: T
): Preference<T> {
  const accept = (value: string | null) =>
    values.find((candidate) => candidate === value) ?? fallback
  let current = accept(readStored(key))
  const listeners = new Set<() => void>()
  const change = (value: T) => {
    current = value
    listeners.forEach((listener) => listener())
  }
  // Follow a change made in another tab.
  window.addEventListener("storage", (event) => {
    if (event.key === key) change(accept(event.newValue))
  })
  return {
    get: () => current,
    set: (value) => {
      writeStored(key, value)
      change(value)
    },
    subscribe: (listener) => {
      listeners.add(listener)
      return () => listeners.delete(listener)
    },
  }
}

function usePreference<T extends string>(preference: Preference<T>) {
  return useSyncExternalStore(preference.subscribe, preference.get)
}

export const timeZones = ["local", "utc"] as const
export type TimeZone = (typeof timeZones)[number]
export const timeZone = preference("cellule-time-zone", timeZones, "local")
export const useTimeZone = () => usePreference(timeZone)

/** Seconds between automatic refreshes. Off until someone asks for it. */
export const refreshIntervals = ["0", "10", "30", "60"] as const
export type RefreshInterval = (typeof refreshIntervals)[number]
export const refreshInterval = preference(
  "cellule-refresh-seconds",
  refreshIntervals,
  "0"
)
export const useRefreshInterval = () => usePreference(refreshInterval)
