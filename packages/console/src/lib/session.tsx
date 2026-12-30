// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { createContext, useContext } from "react"
import type { Permission, Session } from "@/lib/api"
import type { Workspaces } from "@/lib/workspaces"

export const SessionContext = createContext<{
  token: string
  session: Session
  /** Asks first if that would lose unsaved work. */
  logout: () => void
  workspaces: Workspaces
} | null>(null)
export function useSession() {
  const session = useContext(SessionContext)
  if (!session) throw new Error("Session provider missing")
  return session
}

/** Whether the signed-in user holds a grant. Use it to explain or hide a control;
 * the server checks every request itself. */
export function useCan(fleet: string) {
  const { session } = useSession()
  return (permission: Permission) =>
    session.grants[fleet]?.includes(permission) ?? false
}
