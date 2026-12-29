// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useEffect } from "react"
import { Link, useParams } from "react-router-dom"
import { Nothing } from "@/components/console-ui"
import { Button } from "@/components/ui/button"

export default function NotFound() {
  const { fleet } = useParams()
  useEffect(() => {
    document.title = "Page not found · Cellule"
  }, [])
  return (
    <div className="standalone-page">
      <Nothing
        title="Page not found"
        description="Nothing in the console has this address. The link may be old or incomplete."
      >
        <Button asChild>
          <Link
            to={fleet ? `/fleets/${encodeURIComponent(fleet)}/overview` : "/"}
          >
            Go to the fleet overview
          </Link>
        </Button>
      </Nothing>
    </div>
  )
}
