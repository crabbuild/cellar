// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useEffect, useState } from "react"
import { Box, KeyRound, LogOut, Server, Workflow } from "lucide-react"
import { CelluleMark } from "@/components/cellule-mark"
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert"
import { Button } from "@/components/ui/button"
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog"
import {
  Field,
  FieldDescription,
  FieldGroup,
  FieldLabel,
} from "@/components/ui/field"
import { Input } from "@/components/ui/input"
import { ApiError, request, type Session } from "@/lib/api"

export type Credentials = { token: string; session: Session }

function SignInForm({
  submit,
  onSignIn,
  children,
}: {
  submit: string
  onSignIn: (credentials: Credentials) => void
  children?: React.ReactNode
}) {
  const [token, setToken] = useState("")
  const [error, setError] = useState<string | null>(null)
  const [pending, setPending] = useState(false)
  return (
    <form
      onSubmit={(event) => {
        event.preventDefault()
        setPending(true)
        setError(null)
        void request<Session>(token, "/session")
          .then((session) => onSignIn({ token, session }))
          .catch((error: Error) =>
            setError(
              error instanceof ApiError && error.status === 401
                ? "The console does not know this token. Check that you copied all of it."
                : error.message
            )
          )
          .finally(() => setPending(false))
      }}
    >
      <FieldGroup>
        {window.isSecureContext ? null : (
          <Alert variant="destructive">
            <AlertTitle>This connection is not encrypted</AlertTitle>
            <AlertDescription>
              Anyone on the network between you and the console can read your
              token. Open the console over HTTPS.
            </AlertDescription>
          </Alert>
        )}
        <Field data-invalid={Boolean(error)}>
          <FieldLabel htmlFor="access-token">Dashboard access token</FieldLabel>
          <Input
            id="access-token"
            type="password"
            autoComplete="off"
            placeholder="Paste your access token"
            value={token}
            onChange={(event) => setToken(event.target.value)}
            aria-invalid={Boolean(error)}
            required
          />
          <FieldDescription>
            Your token is held in memory and cleared when you close or reload
            this page.
          </FieldDescription>
        </Field>
        {error ? (
          <Alert variant="destructive">
            <AlertTitle>Could not sign in</AlertTitle>
            <AlertDescription>{error}</AlertDescription>
          </Alert>
        ) : null}
        <Button type="submit" disabled={pending || !token} size="lg">
          <KeyRound data-icon="inline-start" />
          {pending ? "Connecting…" : submit}
        </Button>
        {children}
      </FieldGroup>
    </form>
  )
}

export function SignIn({
  onSignIn,
}: {
  onSignIn: (credentials: Credentials) => void
}) {
  useEffect(() => {
    document.title = "Sign in · Cellule"
  }, [])
  return (
    <div className="login-shell">
      <aside className="login-story">
        <div className="brand">
          <CelluleMark />
          <span>
            cellule<span className="brand-caption">FLEET CONSOLE</span>
          </span>
        </div>
        <div>
          <span className="eyebrow">Built for application builders</span>
          <h1 className="mt-5">
            Your infrastructure.
            <br />
            Every cell in view.
          </h1>
          <p>
            Follow ownership, inspect durable state, and manage the work running
            across your fleet.
          </p>
          <div className="login-topology">
            <span>
              <Server />
              Nodes
            </span>
            <span>
              <Box />
              Cells
            </span>
            <span>
              <Workflow />
              Workflows
            </span>
          </div>
        </div>
        <small>Native execution. Durable state. Clear ownership.</small>
      </aside>
      <main className="login-form">
        <div>
          <h2>Connect to your console</h2>
          <p>
            Use the access token issued by your console administrator. Your
            permissions determine which fleets and resources you can manage.
          </p>
          <SignInForm submit="Connect to fleet console" onSignIn={onSignIn} />
        </div>
      </main>
    </div>
  )
}

/** Covers the page when the console stops accepting the token. The page stays
 * mounted underneath, so an unsaved draft survives. */
export function SignInAgain({
  user,
  onSignIn,
  onSignOut,
}: {
  user: string
  onSignIn: (credentials: Credentials) => void
  onSignOut: () => void
}) {
  return (
    <Dialog open>
      <DialogContent showCloseButton={false}>
        <DialogHeader>
          <DialogTitle>Sign in again</DialogTitle>
          <DialogDescription>
            The console no longer accepts the token of {user}. It was replaced
            or removed. Sign in to continue: this page and anything you typed
            stay as they are.
          </DialogDescription>
        </DialogHeader>
        <SignInForm submit="Continue" onSignIn={onSignIn}>
          <Button type="button" variant="ghost" onClick={onSignOut}>
            <LogOut data-icon="inline-start" />
            Sign out and discard this page
          </Button>
        </SignInForm>
      </DialogContent>
    </Dialog>
  )
}
