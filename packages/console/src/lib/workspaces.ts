// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { useCallback, useSyncExternalStore } from "react"
import { useSession } from "@/lib/session"

/** Unsent work, such as open query tabs, that stays while the operator moves between
 * pages. It lives in memory only and is dropped at sign-out. */
export class Workspaces {
  private values = new Map<string, unknown>()
  private listeners = new Set<() => void>()
  get = (key: string) => this.values.get(key)
  set = (key: string, value: unknown) => {
    this.values.set(key, value)
    for (const listener of this.listeners) listener()
  }
  subscribe = (listener: () => void) => {
    this.listeners.add(listener)
    return () => this.listeners.delete(listener)
  }
}

/** Like `useState`, but the value outlives the page. An answer that arrives after
 * the operator left is there when they come back. `initial` must keep its identity. */
export function useKept<T>(key: string, initial: T) {
  const { workspaces } = useSession()
  const read = useCallback(
    () => (workspaces.get(key) as T | undefined) ?? initial,
    [workspaces, key, initial]
  )
  const value = useSyncExternalStore(workspaces.subscribe, read)
  const set = useCallback(
    (update: T | ((previous: T) => T)) =>
      workspaces.set(
        key,
        typeof update === "function"
          ? (update as (previous: T) => T)(read())
          : update
      ),
    [workspaces, key, read]
  )
  return [value, set] as const
}
