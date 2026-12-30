// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import type { ReactNode } from "react"
import { useParams } from "react-router-dom"
import { Feedback, Loading } from "@/components/console-ui"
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
  const { available, pending, unknown, status } = useRaftAvailable(fleet)
  if (pending) return <Loading />
  // Guessing here would show a Raft fleet as one without any nodes.
  if (unknown) return <Feedback query={status} />
  return available ? raft : fallback
}
