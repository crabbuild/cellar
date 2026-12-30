// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { Component, type ReactNode } from "react"
import { useLocation, useNavigate, useRouteError } from "react-router-dom"
import { RotateCcw, TriangleAlert } from "lucide-react"
import { Button } from "@/components/ui/button"
import {
  Empty,
  EmptyContent,
  EmptyDescription,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from "@/components/ui/empty"

/** A page's code is fetched when you first open it, so it can be missing after the
 * console was upgraded or while the network is down. */
const missingCode =
  /dynamically imported module|importing a module script|module script failed|unable to preload/i

function ErrorPage({ error, retry }: { error: unknown; retry?: () => void }) {
  const message = error instanceof Error ? error.message : String(error)
  const missing = missingCode.test(message)
  return (
    <Empty className="error-page" role="alert">
      <EmptyHeader>
        <EmptyMedia variant="icon">
          <TriangleAlert aria-hidden />
        </EmptyMedia>
        <EmptyTitle>
          {missing ? "This page did not load" : "This page stopped working"}
        </EmptyTitle>
        <EmptyDescription>
          {missing
            ? "The console may have been upgraded, or the connection was lost. Reload to get the current version."
            : "The console hit an error of its own. If you had just made a change, check Operations for its result."}
        </EmptyDescription>
      </EmptyHeader>
      <EmptyContent>
        <div className="flex flex-wrap justify-center gap-2">
          {retry && !missing ? (
            <Button variant="outline" onClick={retry}>
              Try again
            </Button>
          ) : null}
          <Button onClick={() => window.location.reload()}>
            <RotateCcw data-icon="inline-start" />
            Reload the console
          </Button>
        </div>
        <p className="text-xs text-muted-foreground">
          Reloading signs you out, because your token is kept in memory only.
        </p>
        <details>
          <summary>Error details</summary>
          <pre className="json-view">{message}</pre>
        </details>
      </EmptyContent>
    </Empty>
  )
}

/** Keeps a broken page from taking the navigation down with it. */
export function RouteError() {
  const error = useRouteError()
  const navigate = useNavigate()
  const { pathname, search } = useLocation()
  return (
    <ErrorPage
      error={error}
      retry={() => void navigate({ pathname, search }, { replace: true })}
    />
  )
}

/** The last resort, for a failure outside every page. */
export class ErrorBoundary extends Component<
  { children: ReactNode },
  { error: unknown }
> {
  state = { error: undefined as unknown }
  static getDerivedStateFromError(error: unknown) {
    return { error: error ?? new Error("Unknown error") }
  }
  render() {
    return this.state.error === undefined ? (
      this.props.children
    ) : (
      <ErrorPage error={this.state.error} />
    )
  }
}
