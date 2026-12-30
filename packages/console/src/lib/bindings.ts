// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import {
  Box,
  Braces,
  Database,
  HardDrive,
  Layers3,
  Network,
  Workflow,
  type LucideIcon,
} from "lucide-react"
import { words } from "@/lib/status"

export type ResourceGroup = "Storage" | "Background work" | "Other resources"
type BindingType = {
  label: string
  icon: LucideIcon
  group: ResourceGroup
  /** The page that opens the resource, if it has one. */
  route?: string
}

const bindingTypes: Record<string, BindingType> = {
  event_stream: {
    label: "Event stream",
    icon: Network,
    group: "Background work",
    route: "streams",
  },
  sql: {
    label: "SQL database",
    icon: Database,
    group: "Storage",
    route: "sql",
  },
  kv: {
    label: "Key-value namespace",
    icon: Braces,
    group: "Storage",
    route: "kv",
  },
  blob_bucket: {
    label: "Blob bucket",
    icon: HardDrive,
    group: "Storage",
    route: "blobs",
  },
  queue: {
    label: "Queue",
    icon: Layers3,
    group: "Background work",
    route: "queues",
  },
  workflow: {
    label: "Workflow",
    icon: Workflow,
    group: "Background work",
    route: "workflows",
  },
  durable_object_namespace: {
    label: "Cell namespace",
    icon: Box,
    group: "Other resources",
  },
  service: { label: "Service", icon: Network, group: "Other resources" },
}

export const resourceGroups: ResourceGroup[] = [
  "Storage",
  "Background work",
  "Other resources",
]

export function bindingType(kind: string): BindingType {
  return (
    bindingTypes[kind] ?? {
      label: words(kind),
      icon: Box,
      group: "Other resources",
    }
  )
}

export function bindingPath(
  fleet: string,
  application: string,
  binding: { name: string; kind: string }
) {
  const { route } = bindingType(binding.kind)
  return route
    ? `/fleets/${encodeURIComponent(fleet)}/${route}/${encodeURIComponent(application)}/${encodeURIComponent(binding.name)}`
    : null
}
