// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { useEffect } from "react"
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

/** Lets the browser ask before a reload or a closed tab loses unsaved work. */
export function useWarnBeforeUnload(when: boolean) {
  useEffect(() => {
    if (!when) return
    const warn = (event: BeforeUnloadEvent) => event.preventDefault()
    window.addEventListener("beforeunload", warn)
    return () => window.removeEventListener("beforeunload", warn)
  }, [when])
}

/** Asks before unsaved work is lost to a link, the back button, a reload or a
 * closed tab. Render at most one per page. */
export function UnsavedChanges({
  when,
  what,
}: {
  when: boolean
  what: string
}) {
  const blocker = useBlocker(
    ({ currentLocation, nextLocation }) =>
      when && currentLocation.pathname !== nextLocation.pathname
  )
  useWarnBeforeUnload(when)
  return (
    <AlertDialog
      open={blocker.state === "blocked"}
      onOpenChange={(open) => {
        if (!open) blocker.reset?.()
      }}
    >
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>Leave without saving?</AlertDialogTitle>
          <AlertDialogDescription>
            {what} Leaving this page discards it.
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>Stay on this page</AlertDialogCancel>
          <AlertDialogAction
            variant="destructive"
            onClick={(event) => {
              // Leaving closes this dialog. If the click closed it as well, that
              // would call off a step back, which the browser takes a moment later.
              event.preventDefault()
              blocker.proceed?.()
            }}
          >
            Discard and leave
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  )
}
