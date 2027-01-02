// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import {
  Activity,
  Blocks,
  Box,
  Braces,
  Clock3,
  Database,
  FolderTree,
  HardDrive,
  Layers3,
  LayoutDashboard,
  Network,
  RadioTower,
  Radio,
  Send,
  Server,
  Settings2,
  Users,
  Waypoints,
  Workflow,
  type LucideIcon,
} from "lucide-react"

export type NavigationGroup = {
  label: string
  links: { path: string; label: string; icon: LucideIcon }[]
}

const raftGroup: NavigationGroup = {
  label: "Cell groups",
  links: [
    { path: "raft/topology", label: "Groups & replicas", icon: Network },
    { path: "raft/nodes", label: "Raft nodes", icon: Server },
    { path: "raft/operations", label: "Raft operations", icon: Waypoints },
  ],
}

const groups: NavigationGroup[] = [
  {
    label: "Fleet",
    links: [
      { path: "overview", label: "Overview", icon: LayoutDashboard },
      { path: "applications", label: "Applications", icon: Blocks },
      { path: "services", label: "Services", icon: RadioTower },
      { path: "nodes", label: "Nodes", icon: Server },
      { path: "cells", label: "Cells", icon: Box },
    ],
  },
  {
    label: "Data & storage",
    links: [
      { path: "sql", label: "SQL databases", icon: Database },
      { path: "kv", label: "KV", icon: Braces },
      { path: "blobs", label: "Blob buckets", icon: HardDrive },
      { path: "filesystem", label: "Filesystem", icon: FolderTree },
    ],
  },
  {
    label: "Asynchronous work",
    links: [
      { path: "queues", label: "Queues", icon: Layers3 },
      { path: "workflows", label: "Workflows", icon: Workflow },
      { path: "cron", label: "Cron schedules", icon: Clock3 },
    ],
  },
  {
    label: "Events & delivery",
    links: [
      { path: "outboxes", label: "Outboxes", icon: Send },
      { path: "streams", label: "Event streams", icon: Radio },
      { path: "subscriptions", label: "Subscriptions", icon: Users },
    ],
  },
  {
    label: "Manage",
    links: [
      { path: "operations", label: "Operations", icon: Activity },
      { path: "settings", label: "Fleet settings", icon: Settings2 },
    ],
  },
]

/** The pages of a fleet. Cell groups exist only where the server runs them. */
export function navigationFor(raft: boolean) {
  return raft ? [...groups.slice(0, 1), raftGroup, ...groups.slice(1)] : groups
}

/** The menu entry that an address belongs to. */
export function sectionOf(navigation: NavigationGroup[], pathname: string) {
  const parts = pathname.split("/").slice(3)
  return navigation
    .flatMap((group) => group.links)
    .find(
      ({ path }) => path === parts.slice(0, path.split("/").length).join("/")
    )
}
