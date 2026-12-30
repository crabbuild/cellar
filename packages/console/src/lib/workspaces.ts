// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useCallback, useEffect, useSyncExternalStore } from "react"
import { useLocation, useNavigate } from "react-router-dom"
import { newId } from "@/lib/ids"
import { useSession } from "@/lib/session"

/** Says what would be lost, or null while there is nothing to lose. */
type Unsaved = () => string | null

/** Unsent work, such as open query tabs, that stays while the operator moves between
 * pages. It lives in memory only and is dropped at sign-out. */
export class Workspaces {
  private values = new Map<string, unknown>()
  private guards = new Map<string, Unsaved>()
  private listeners = new Set<() => void>()
  /** False after sign-out. A late answer then has nobody to report to. */
  open = true
  close = () => {
    this.open = false
  }
  get = (key: string) => this.values.get(key)
  set = (key: string, value: unknown) => {
    this.values.set(key, value)
    for (const listener of this.listeners) listener()
  }
  subscribe = (listener: () => void) => {
    this.listeners.add(listener)
    return () => this.listeners.delete(listener)
  }
  /** Makes signing out, a reload and a closed tab ask first. */
  guard = (key: string, unsaved: Unsaved) => {
    this.guards.set(key, unsaved)
    return () => {
      if (this.guards.get(key) === unsaved) this.guards.delete(key)
    }
  }
  /** Everything that would be lost now, wherever it was typed. */
  unsaved = () => [
    ...new Set(
      [...this.guards.values()]
        .map((unsaved) => unsaved())
        .filter((lost) => lost !== null)
    ),
  ]
}

/**
 * Like `useState`, but the value outlives the page. An answer that arrives after the
 * operator left is there when they come back.
 *
 * `unsaved` says what a value would lose at sign-out. It and `initial` must keep
 * their identity.
 */
export function useKept<T>(
  key: string,
  initial: T,
  unsaved?: (value: T) => string | null
) {
  const { workspaces } = useSession()
  const read = useCallback(
    () => (workspaces.get(key) as T | undefined) ?? initial,
    [workspaces, key, initial]
  )
  const value = useSyncExternalStore(workspaces.subscribe, read)
  // The value stays when the page goes, and so does its guard.
  useEffect(() => {
    if (unsaved) workspaces.guard(key, () => unsaved(read()))
  }, [workspaces, key, read, unsaved])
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

/**
 * Where the operator is inside a page, such as an open folder, when its name must
 * stay out of the address. The back button follows it.
 *
 * A browser keeps the state of a history entry after sign-out, so the entry holds
 * only a random key. The place itself is kept, and dropped, with the other work.
 */
export function usePlace<T>(start: T) {
  const { workspaces } = useSession()
  const { pathname, search: current, state } = useLocation()
  const navigate = useNavigate()
  const key: unknown = state?.place
  const place =
    typeof key === "string" ? (workspaces.get(key) as T | undefined) : undefined
  const visit = (
    next: T,
    { search = current, replace }: { search?: string; replace?: boolean } = {}
  ) => {
    const key = `place ${newId()}`
    workspaces.set(key, next)
    void navigate({ pathname, search }, { replace, state: { place: key } })
  }
  return [place ?? start, visit] as const
}
