// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useState } from "react"
import { Link } from "react-router-dom"
import { ArrowRight, ArrowUpRight, Boxes, ChevronRight } from "lucide-react"
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card"
import { Button } from "@/components/ui/button"
import { Badge } from "@/components/ui/badge"
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from "@/components/ui/collapsible"
import { Feedback, Coverage, Nothing } from "@/components/console-ui"
import {
  fleetPath,
  useApi,
  type Page,
  type Application,
  type Binding,
  type Cell,
} from "@/lib/api"
import { bindingPath, bindingType, resourceGroups } from "@/lib/bindings"

function cellRelation(binding: Binding, cell: Cell) {
  if (binding.scope === cell.scope) return "Backing cell"
  if (
    binding.kind === "durable_object_namespace" &&
    binding.identity === cell.class
  )
    return "Cell class"
  return null
}

function BindingRow({
  fleet,
  app,
  binding,
  relation,
}: {
  fleet: string
  app: string
  binding: Binding
  relation?: string | null
}) {
  const { label, icon: Icon } = bindingType(binding.kind)
  const path = bindingPath(fleet, app, binding)
  const content = (
    <>
      <span className="binding-icon" aria-hidden>
        <Icon />
      </span>
      <span className="binding-details">
        <code className="binding-name">{binding.name}</code>
        <span className="binding-description">
          {label}
          <span aria-hidden> · </span>
          {binding.identity || binding.event?.resource.name}
        </span>
      </span>
      {relation ? <Badge variant="secondary">{relation}</Badge> : null}
      {path ? <ArrowRight className="binding-arrow" aria-hidden /> : null}
    </>
  )
  return (
    <li className="binding-row">
      {path ? (
        <Link
          className="binding-resource-link"
          aria-label={`Open ${binding.name} ${label.toLowerCase()} workspace`}
          to={path}
        >
          {content}
        </Link>
      ) : (
        <div className="binding-resource">{content}</div>
      )}
    </li>
  )
}

/** Bindings by what they are for. Each one links to the page that opens it. */
export function BindingGroups({
  fleet,
  app,
  bindings,
}: {
  fleet: string
  app: string
  bindings: Binding[]
}) {
  if (bindings.length === 0) return null
  return (
    <div className="binding-resource-groups">
      {resourceGroups.map((group) => {
        const members = bindings.filter(
          (binding) => bindingType(binding.kind).group === group
        )
        return members.length ? (
          <section key={group} className="binding-group" aria-label={group}>
            <h4>{group}</h4>
            <ul className="binding-list">
              {members.map((binding) => (
                <BindingRow
                  key={binding.name}
                  fleet={fleet}
                  app={app}
                  binding={binding}
                />
              ))}
            </ul>
          </section>
        ) : null
      })}
    </div>
  )
}

function ApplicationBindings({
  fleet,
  app,
  cell,
}: {
  fleet: string
  app: Application
  cell: Cell
}) {
  const matching = app.bindings.filter((binding) => cellRelation(binding, cell))
  const remaining = app.bindings.filter(
    (binding) => !cellRelation(binding, cell)
  )
  const namespaces = remaining.filter(
    (binding) => binding.kind === "durable_object_namespace"
  )
  const resources = remaining.filter(
    (binding) => binding.kind !== "durable_object_namespace"
  )
  return (
    <section
      className="binding-application"
      aria-label={`${app.name} bindings`}
    >
      <header className="binding-application-header">
        <h3>
          <Link
            className="entity-link"
            to={`/fleets/${encodeURIComponent(fleet)}/applications/${encodeURIComponent(app.name)}`}
          >
            <span className="entity-icon" aria-hidden>
              <Boxes />
            </span>
            <span className="binding-app-name">{app.name}</span>
            <ArrowUpRight className="binding-arrow" aria-hidden />
          </Link>
        </h3>
        <span className="binding-count">
          {app.bindings.length}{" "}
          {app.bindings.length === 1 ? "binding" : "bindings"}
        </span>
      </header>
      {matching.length ? (
        <section className="binding-group" aria-label="Bindings for this cell">
          <h4>Bindings for this cell</h4>
          <ul className="binding-list binding-matching">
            {matching.map((binding) => (
              <BindingRow
                key={binding.name}
                fleet={fleet}
                app={app.name}
                binding={binding}
                relation={cellRelation(binding, cell)}
              />
            ))}
          </ul>
        </section>
      ) : null}
      <BindingGroups fleet={fleet} app={app.name} bindings={resources} />
      {namespaces.length ? (
        <Collapsible className="binding-namespaces">
          <CollapsibleTrigger asChild>
            <Button variant="ghost" className="binding-disclosure">
              <ChevronRight data-icon="inline-start" aria-hidden />
              {matching.length ? "Other cell namespaces" : "Cell namespaces"}
              <Badge variant="secondary">{namespaces.length}</Badge>
            </Button>
          </CollapsibleTrigger>
          <CollapsibleContent>
            <ul
              className="binding-list binding-namespace-list"
              aria-label="Cell namespaces"
            >
              {namespaces.map((binding) => (
                <BindingRow
                  key={binding.name}
                  fleet={fleet}
                  app={app.name}
                  binding={binding}
                />
              ))}
            </ul>
          </CollapsibleContent>
        </Collapsible>
      ) : null}
      {!app.bindings.length ? (
        <p className="text-sm text-muted-foreground">
          This application declares the cell class but has no resource bindings.
        </p>
      ) : null}
    </section>
  )
}

export function CellBindings({ fleet, cell }: { fleet: string; cell: Cell }) {
  const [cursor, setCursor] = useState<string | null>(null)
  const apps = useApi<Page<Application>>(
    fleetPath(
      fleet,
      `/applications?limit=50${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`
    )
  )
  const matches =
    apps.data?.items.filter(
      (app) =>
        app.classes.includes(cell.class ?? "") ||
        app.bindings.some((binding) => binding.scope === cell.scope)
    ) ?? []
  return (
    <Card>
      <CardHeader>
        <CardTitle>Application bindings</CardTitle>
        <CardDescription>
          Declared resources in applications associated with this cell. These
          declarations do not indicate resource usage.
        </CardDescription>
      </CardHeader>
      <CardContent className="flex flex-col gap-5">
        <Feedback query={apps}>
          {matches.map((app) => (
            <ApplicationBindings
              key={app.name}
              fleet={fleet}
              app={app}
              cell={cell}
            />
          ))}
          {!apps.isPending && matches.length === 0 ? (
            <Nothing
              title="No matching applications on this page"
              description="No application on this page declares this cell class or references its backing cell."
            />
          ) : null}
          <Coverage page={apps.data} />
          {apps.data?.next_cursor ? (
            <Button
              variant="outline"
              size="sm"
              className="self-start"
              onClick={() => setCursor(apps.data!.next_cursor)}
            >
              Next application page
            </Button>
          ) : null}
        </Feedback>
      </CardContent>
    </Card>
  )
}
