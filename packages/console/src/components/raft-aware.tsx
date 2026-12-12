// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import type { ReactNode } from "react"
import { useParams } from "react-router-dom"
import { Feedback } from "@/components/console-ui"
import { useRaftAvailable } from "@/lib/raft"

/** Raft fleets publish no node leases, so lease-backed pages render their
 * catalog equivalent instead. */
export function RaftAware({
  raft,
  fallback,
}: {
  raft: ReactNode
  fallback: ReactNode
}) {
  const { fleet = "" } = useParams()
  const { available, pending } = useRaftAvailable(fleet)
  if (pending) return <Feedback loading>{null}</Feedback>
  return available ? raft : fallback
}
