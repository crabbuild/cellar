// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useEffect, useId, useMemo, useRef, useState } from "react"
import { useNavigate } from "react-router-dom"
import {
  Blocks,
  Box,
  Building2,
  Clock3,
  LogOut,
  Moon,
  Server,
  Sun,
  type LucideIcon,
} from "lucide-react"
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog"
import type { NavigationGroup } from "@/components/navigation"
import { useTheme } from "@/components/theme-provider"
import {
  fleetPath,
  useApi,
  type Application,
  type Node,
  type Page,
} from "@/lib/api"
import { bindingPath, bindingType } from "@/lib/bindings"
import { timeZone, useTimeZone } from "@/lib/preferences"
import { useSession } from "@/lib/session"

type Command = {
  id: string
  group: string
  label: string
  detail?: string
  icon: LucideIcon
  run: () => void
}

const LIMIT = 40

/** Every word has to appear; a label that starts with the query comes first. */
function search(commands: Command[], query: string) {
  const words = query.toLowerCase().split(/\s+/).filter(Boolean)
  if (words.length === 0) return commands
  return commands
    .flatMap((command) => {
      const label = command.label.toLowerCase()
      const text =
        `${label} ${command.detail ?? ""} ${command.group}`.toLowerCase()
      if (!words.every((word) => text.includes(word))) return []
      const rank = label.startsWith(words[0])
        ? 0
        : label.includes(words[0])
          ? 1
          : 2
      return [{ command, rank }]
    })
    .sort((a, b) => a.rank - b.rank)
    .map(({ command }) => command)
}

/** What the search cannot find now, so that no match is not taken for no such node. */
function searched(
  sources: {
    name: string
    query: { data?: Page<unknown>; error: Error | null }
  }[]
) {
  const those = (some: (query: (typeof sources)[number]["query"]) => boolean) =>
    sources
      .filter(({ query }) => some(query))
      .map(({ name }) => name)
      .join(" and ")
  const failed = those(({ data, error }) => !data && error !== null)
  const loading = those(({ data, error }) => !data && !error)
  const cut = those(({ data }) => Boolean(data?.next_cursor))
  const unread = those(({ data }) => Boolean(data?.warnings.length))
  return [
    failed && `The ${failed} could not be read, so they are missing here.`,
    loading && `Still loading the ${loading}…`,
    cut && `This searches only the first 100 ${cut}.`,
    unread && `Some ${unread} could not be read.`,
  ]
    .filter(Boolean)
    .join(" ")
}

/**
 * Jumps to a page, node, application, resource or cell from the keyboard. It reads
 * only fleet metadata, so opening it never starts a cell.
 */
export function CommandPalette({
  fleet,
  navigation,
  raft,
  open,
  onOpenChange,
}: {
  fleet: string
  navigation: NavigationGroup[]
  raft: boolean
  open: boolean
  onOpenChange: (open: boolean) => void
}) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="palette" showCloseButton={false}>
        <DialogHeader className="sr-only">
          <DialogTitle>Search the console</DialogTitle>
          <DialogDescription>
            Type to find a page, node, application, resource or cell.
          </DialogDescription>
        </DialogHeader>
        <Palette
          fleet={fleet}
          navigation={navigation}
          raft={raft}
          close={() => onOpenChange(false)}
        />
      </DialogContent>
    </Dialog>
  )
}

function Palette({
  fleet,
  navigation,
  raft,
  close,
}: {
  fleet: string
  navigation: NavigationGroup[]
  raft: boolean
  close: () => void
}) {
  const navigate = useNavigate()
  const { session, logout } = useSession()
  const { theme, setTheme } = useTheme()
  const zone = useTimeZone()
  const list = useId()
  const active = useRef<HTMLLIElement>(null)
  const [query, setQuery] = useState("")
  const [selected, setSelected] = useState(0)
  const apps = useApi<Page<Application>>(
    fleetPath(fleet, "/applications?limit=100")
  )
  const nodes = useApi<Page<Node>>(fleetPath(fleet, "/nodes?limit=100"), {
    enabled: !raft,
  })
  const note = searched([
    { name: "applications", query: apps },
    ...(raft ? [] : [{ name: "nodes", query: nodes }]),
  ])
  const base = `/fleets/${encodeURIComponent(fleet)}`

  const commands = useMemo<Command[]>(() => {
    const go = (path: string) => () => void navigate(path)
    return [
      ...navigation.flatMap((group) =>
        group.links.map(({ path, label, icon }) => ({
          id: `page:${path}`,
          group: "Pages",
          label,
          detail: group.label,
          icon,
          run: go(`${base}/${path}`),
        }))
      ),
      ...(apps.data?.items ?? []).flatMap((app) => [
        {
          id: `app:${app.name}`,
          group: "Applications",
          label: app.name,
          detail: "Application",
          icon: Blocks,
          run: go(`${base}/applications/${encodeURIComponent(app.name)}`),
        },
        ...app.bindings.flatMap((binding) => {
          const path = bindingPath(fleet, app.name, binding)
          if (!path) return []
          const { label, icon } = bindingType(binding.kind)
          return [
            {
              id: `binding:${app.name}/${binding.name}`,
              group: "Resources",
              label: binding.name,
              detail: `${label} · ${app.name}`,
              icon,
              run: go(path),
            },
          ]
        }),
        // Cell groups list their cells by namespace instead.
        ...(raft
          ? []
          : app.classes.map((name) => ({
              id: `class:${app.name}/${name}`,
              group: "Cell classes",
              label: name,
              detail: `Cell class · ${app.name}`,
              icon: Box,
              run: go(`${base}/cells?prefix=${encodeURIComponent(`${name}:`)}`),
            }))),
      ]),
      ...(nodes.data?.items ?? []).map((node) => ({
        id: `node:${node.id}`,
        group: "Nodes",
        label: node.id,
        detail: node.lease_current ? "Node" : "Node · lease expired",
        icon: Server,
        run: go(`${base}/nodes/${encodeURIComponent(node.id)}`),
      })),
      ...session.fleets
        .filter((other) => other.id !== fleet)
        .map((other) => ({
          id: `fleet:${other.id}`,
          group: "Switch fleet",
          label: other.name,
          detail: other.environment,
          icon: Building2,
          run: go(`/fleets/${encodeURIComponent(other.id)}/overview`),
        })),
      {
        id: "theme",
        group: "Settings",
        label: theme === "dark" ? "Use the light theme" : "Use the dark theme",
        icon: theme === "dark" ? Sun : Moon,
        run: () => setTheme(theme === "dark" ? "light" : "dark"),
      },
      {
        id: "zone",
        group: "Settings",
        label: zone === "utc" ? "Show local times" : "Show times in UTC",
        icon: Clock3,
        run: () => timeZone.set(zone === "utc" ? "local" : "utc"),
      },
      {
        id: "logout",
        group: "Settings",
        label: "Sign out",
        icon: LogOut,
        run: logout,
      },
    ]
  }, [
    apps.data,
    nodes.data,
    navigation,
    navigate,
    session,
    fleet,
    raft,
    base,
    theme,
    setTheme,
    zone,
    logout,
  ])

  const text = query.trim()
  const results = search(commands, text).slice(0, LIMIT)
  // A cell is addressed by its class and ID, so it needs no search.
  if (/^[^:\s]+:\S/.test(text))
    results.unshift({
      id: "cell",
      group: "Cells",
      label: text,
      detail: "Open this cell",
      icon: Box,
      run: () => void navigate(`${base}/cells/${encodeURIComponent(text)}`),
    })
  const index = Math.min(selected, results.length - 1)
  useEffect(() => {
    active.current?.scrollIntoView({ block: "nearest" })
  }, [index])

  const choose = (command: Command | undefined) => {
    if (!command) return
    close()
    command.run()
  }
  return (
    <>
      <input
        className="palette-input"
        role="combobox"
        aria-label="Search the console"
        aria-expanded
        aria-controls={list}
        aria-activedescendant={index >= 0 ? `${list}-${index}` : undefined}
        aria-autocomplete="list"
        autoComplete="off"
        spellCheck={false}
        placeholder="Page, node, application, resource or Class:id"
        value={query}
        onChange={(event) => {
          setQuery(event.target.value)
          setSelected(0)
        }}
        onKeyDown={(event) => {
          const last = results.length - 1
          const next = {
            ArrowDown: index >= last ? 0 : index + 1,
            ArrowUp: index <= 0 ? last : index - 1,
          }[event.key]
          if (next !== undefined) {
            event.preventDefault()
            setSelected(next)
          } else if (event.key === "Enter") {
            event.preventDefault()
            choose(results[index])
          }
        }}
      />
      <ul
        id={list}
        role="listbox"
        aria-label="Results"
        className="palette-list"
        hidden={results.length === 0}
      >
        {results.map((command, position) => {
          const Icon = command.icon
          return (
            <li
              key={command.id}
              id={`${list}-${position}`}
              ref={position === index ? active : undefined}
              role="option"
              aria-selected={position === index}
              onMouseMove={() => setSelected(position)}
              onClick={() => choose(command)}
            >
              <Icon aria-hidden />
              <span>{command.label}</span>
              {command.detail ? <small>{command.detail}</small> : null}
            </li>
          )
        })}
      </ul>
      {results.length === 0 ? (
        <p className="palette-empty" role="status">
          {note ? "Nothing matches so far." : "Nothing matches."} To open a
          cell, type its class and ID, such as Customer:alpha.
        </p>
      ) : null}
      {note ? (
        <p className="palette-note" role="status">
          {note}
        </p>
      ) : null}
      <p className="palette-help" aria-hidden>
        <kbd>↑</kbd> <kbd>↓</kbd> to move · <kbd>Enter</kbd> to open ·{" "}
        <kbd>Esc</kbd> to close
      </p>
    </>
  )
}
