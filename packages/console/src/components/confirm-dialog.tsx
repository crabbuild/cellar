// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useId, useState, type ReactNode } from "react"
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
import { Field, FieldLabel } from "@/components/ui/field"
import { Input } from "@/components/ui/input"
import { FleetScope } from "@/components/console-ui"

/** The fleet and the exact target of a change, for a dialog that asks about it. */
export function ChangeTarget({ facts }: { facts: [string, ReactNode][] }) {
  return (
    <dl className="change-target">
      <div>
        <dt>Fleet:</dt>{" "}
        <dd>
          <FleetScope />
        </dd>
      </div>
      {facts.map(([label, value]) => (
        <div key={label}>
          <dt>{label}:</dt> <dd>{value}</dd>
        </div>
      ))}
    </dl>
  )
}

/**
 * Asks before a change, and names the fleet, its environment and the target. For a
 * change that destroys data, also pass `phrase`: the operator then has to type it.
 */
export function ConfirmDialog({
  open,
  onClose,
  title,
  description,
  facts,
  children,
  phrase,
  confirm,
  destructive,
  wide,
  onConfirm,
}: {
  open: boolean
  onClose: () => void
  title: string
  description: ReactNode
  facts: [string, ReactNode][]
  children?: ReactNode
  phrase?: string
  confirm: string
  destructive?: boolean
  /** For content that needs two columns. */
  wide?: boolean
  onConfirm: () => void
}) {
  const field = useId()
  const [typed, setTyped] = useState("")
  const close = () => {
    setTyped("")
    onClose()
  }
  return (
    <AlertDialog open={open} onOpenChange={(open) => (open ? null : close())}>
      <AlertDialogContent className="confirm-dialog" data-wide={wide}>
        <AlertDialogHeader>
          <AlertDialogTitle>{title}</AlertDialogTitle>
          <AlertDialogDescription>{description}</AlertDialogDescription>
        </AlertDialogHeader>
        <ChangeTarget facts={facts} />
        {children}
        {phrase ? (
          <Field>
            <FieldLabel htmlFor={field}>
              <span>
                Type <code>{phrase}</code> to confirm
              </span>
            </FieldLabel>
            <Input
              id={field}
              autoComplete="off"
              spellCheck={false}
              value={typed}
              onChange={(event) => setTyped(event.target.value)}
            />
          </Field>
        ) : null}
        <AlertDialogFooter>
          <AlertDialogCancel>Cancel</AlertDialogCancel>
          <AlertDialogAction
            variant={destructive ? "destructive" : "default"}
            disabled={phrase !== undefined && typed.trim() !== phrase}
            onClick={() => {
              setTyped("")
              onConfirm()
            }}
          >
            {confirm}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  )
}
