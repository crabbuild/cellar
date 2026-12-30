// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useEffect, useId, type ReactNode } from "react"
import { useBlocker } from "react-router-dom"
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog"
import { useSession } from "@/lib/session"

/**
 * Asks before a draft of this page is lost to a link, the back button, a reload, a
 * closed tab or signing out. Render at most one per page.
 *
 * Work that `useKept` holds survives a change of page, so it needs no question then.
 * Pass `unsaved` to `useKept` for the other cases.
 */
export function UnsavedChanges({
  when,
  what,
}: {
  when: boolean
  what: string
}) {
  const { workspaces } = useSession()
  const id = useId()
  const blocker = useBlocker(
    ({ currentLocation, nextLocation }) =>
      when && currentLocation.pathname !== nextLocation.pathname
  )
  useEffect(
    () => (when ? workspaces.guard(id, () => what) : undefined),
    [workspaces, id, when, what]
  )
  return (
    <DiscardDialog
      open={blocker.state === "blocked"}
      title="Leave without saving?"
      stay="Stay on this page"
      leave="Discard and leave"
      onStay={() => blocker.reset?.()}
      onLeave={() => blocker.proceed?.()}
    >
      {what} If you leave this page, this work is lost.
    </DiscardDialog>
  )
}

/** Signing out drops the work of every page, so it names all of it. */
export function SignOutDialog({
  lost,
  onStay,
  onLeave,
}: {
  lost: string[]
  onStay: () => void
  onLeave: () => void
}) {
  return (
    <DiscardDialog
      open
      title="Sign out without saving?"
      stay="Stay signed in"
      leave="Discard and sign out"
      onStay={onStay}
      onLeave={onLeave}
    >
      {lost.join(" ")} If you sign out, this work is lost.
    </DiscardDialog>
  )
}

function DiscardDialog({
  open,
  title,
  stay,
  leave,
  onStay,
  onLeave,
  children,
}: {
  open: boolean
  title: string
  stay: string
  leave: string
  onStay: () => void
  onLeave: () => void
  children: ReactNode
}) {
  return (
    <AlertDialog
      open={open}
      onOpenChange={(open) => {
        if (!open) onStay()
      }}
    >
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>{title}</AlertDialogTitle>
          <AlertDialogDescription>{children}</AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>{stay}</AlertDialogCancel>
          <AlertDialogAction
            variant="destructive"
            onClick={(event) => {
              // Leaving closes this dialog. If the click closed it as well, that
              // would call off a step back, which the browser takes a moment later.
              event.preventDefault()
              onLeave()
            }}
          >
            {leave}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  )
}
