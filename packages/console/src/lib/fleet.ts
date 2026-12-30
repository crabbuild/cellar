// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useParams } from "react-router-dom"
import type { Fleet } from "@/lib/api"
import { useSession } from "@/lib/session"

/** The fleet in the address. Outside a fleet, its name falls back to the ID. */
export function useFleet(): Fleet {
  const { fleet: id = "" } = useParams()
  const { session } = useSession()
  return (
    session.fleets.find((fleet) => fleet.id === id) ?? {
      id,
      name: id || "Console",
      environment: "",
    }
  )
}
