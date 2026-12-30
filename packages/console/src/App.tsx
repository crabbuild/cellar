// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useEffect, useState } from "react"
import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { RouterProvider } from "react-router-dom"
import { toast } from "sonner"
import { SignIn, SignInAgain, type Credentials } from "@/components/sign-in"
import { Toaster } from "@/components/ui/sonner"
import { TooltipProvider } from "@/components/ui/tooltip"
import { SignOutDialog } from "@/components/unsaved-changes"
import { onUnauthorized } from "@/lib/api"
import { SessionContext } from "@/lib/session"
import { Workspaces } from "@/lib/workspaces"
import { router } from "@/routes"

type Auth = Credentials & { workspaces: Workspaces }

export default function App() {
  const [auth, setAuth] = useState<Auth | null>(null)
  const [expired, setExpired] = useState(false)
  // What signing out would lose, while the operator decides.
  const [leaving, setLeaving] = useState<string[] | null>(null)
  const [client] = useState(
    () =>
      new QueryClient({
        defaultOptions: {
          // Always ask the console: it can be on a network that the browser
          // calls offline. A change is never sent twice.
          // Reads that look inside a cell start it, so nothing repeats them
          // by itself; `useApi` opts live metadata reads back in.
          queries: { networkMode: "always", refetchOnWindowFocus: false },
          mutations: { networkMode: "always", retry: false },
        },
      })
  )
  const session = auth?.session
  const token = auth?.token
  const workspaces = auth?.workspaces
  useEffect(
    () =>
      onUnauthorized((refused) => {
        // A wrong token typed into a sign-in form is not this session's.
        if (refused === token) setExpired(true)
      }),
    [token]
  )
  useEffect(() => {
    // After signing in again, repeat only the reads that failed.
    if (session)
      void client.refetchQueries({
        type: "active",
        predicate: (query) => query.state.status === "error",
      })
  }, [client, session])

  useEffect(() => {
    if (!workspaces) return
    // A reload or a closed tab loses the same work as signing out.
    const warn = (event: BeforeUnloadEvent) => {
      if (workspaces.unsaved().length) event.preventDefault()
    }
    window.addEventListener("beforeunload", warn)
    return () => window.removeEventListener("beforeunload", warn)
  }, [workspaces])

  const signOut = () => {
    setLeaving(null)
    setExpired(false)
    client.clear()
    toast.dismiss()
    workspaces?.close()
    setAuth(null)
  }
  const signIn = (credentials: Credentials) => {
    setExpired(false)
    if (auth?.session.user === credentials.session.user)
      setAuth({ ...auth, ...credentials })
    else {
      signOut()
      setAuth({ ...credentials, workspaces: new Workspaces() })
    }
  }
  const logout = () => {
    const lost = workspaces?.unsaved() ?? []
    if (lost.length) setLeaving(lost)
    else signOut()
  }
  return (
    <TooltipProvider>
      <Toaster />
      {auth ? (
        <SessionContext.Provider value={{ ...auth, logout }}>
          <QueryClientProvider client={client}>
            {/* Another person's session starts from a clean page. */}
            <RouterProvider key={auth.session.user} router={router} />
          </QueryClientProvider>
          {expired ? (
            <SignInAgain
              user={auth.session.user}
              onSignIn={signIn}
              onSignOut={signOut}
            />
          ) : null}
          {leaving ? (
            <SignOutDialog
              lost={leaving}
              onStay={() => setLeaving(null)}
              onLeave={signOut}
            />
          ) : null}
        </SessionContext.Provider>
      ) : (
        <SignIn onSignIn={signIn} />
      )}
    </TooltipProvider>
  )
}
