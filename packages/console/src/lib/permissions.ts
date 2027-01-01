// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import type { Permission } from "@/lib/api"

/** What each grant allows. No permission implies another. */
export const permissions: {
  name: Permission
  allows: string
  /** Used only by fleets that run cell groups. */
  raft?: boolean
}[] = [
  {
    name: "metadata_read",
    allows: "See nodes, cells, applications and recorded operations",
  },
  {
    name: "data_read",
    allows:
      "Read business data: rows, values, objects, messages, files and history",
  },
  { name: "data_write", allows: "Change business data" },
  {
    name: "operate",
    allows: "Control nodes, and retry, pause or resume event delivery",
  },
  { name: "configure", allows: "Change cron schedules" },
  {
    name: "fleet_retire",
    allows: "Retire a disk in a protected fleet",
  },
  { name: "fleet_topology", allows: "Move voters between nodes", raft: true },
  {
    name: "fleet_discovery",
    allows: "Change the local Foca discovery mode",
    raft: true,
  },
  { name: "fleet_cancel", allows: "Cancel a move of voters", raft: true },
  { name: "fleet_register", allows: "Add a Raft node", raft: true },
  {
    name: "fleet_capacity",
    allows: "Approve the capacity of a Raft node",
    raft: true,
  },
  {
    name: "fleet_maintenance",
    allows: "Pause a Raft node and bring it back",
    raft: true,
  },
  {
    name: "fleet_evacuate",
    allows: "Move everything off a Raft node",
    raft: true,
  },
  {
    name: "fleet_stop",
    allows: "Stop a Raft node that is evacuated or under maintenance",
    raft: true,
  },
  { name: "fleet_remove", allows: "Remove a stopped Raft node", raft: true },
]
