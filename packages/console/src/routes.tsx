// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { lazy } from "react"
import { createBrowserRouter, Navigate } from "react-router-dom"
import { ConsoleLayout, NoFleetAccess } from "@/components/console-layout"
import { RouteError } from "@/components/error-page"
import { RaftAware } from "@/components/raft-aware"
import { useSession } from "@/lib/session"
import NotFound from "@/pages/not-found"

// One chunk per page, fetched when someone first opens it.
const Overview = lazy(() => import("@/pages/overview"))
const Nodes = lazy(() => import("@/pages/nodes"))
const Node = lazy(() => import("@/pages/node"))
const Cells = lazy(() => import("@/pages/cells"))
const Cell = lazy(() => import("@/pages/cell"))
const Applications = lazy(() => import("@/pages/applications"))
const Application = lazy(() => import("@/pages/application"))
const Resources = lazy(() => import("@/pages/resources"))
const Outboxes = lazy(() => import("@/pages/outboxes"))
const EventStreamWorkspace = lazy(() => import("@/pages/event-stream"))
const Workspace = lazy(() => import("@/pages/workspace"))
const Filesystem = lazy(() => import("@/pages/filesystem"))
const Services = lazy(() => import("@/pages/services"))
const RaftTopology = lazy(() => import("@/pages/raft-topology"))
const RaftNodes = lazy(() => import("@/pages/raft-nodes"))
const RaftOperations = lazy(() => import("@/pages/raft-operations"))
const RaftCells = lazy(() => import("@/pages/raft-cells"))
const Operations = lazy(() => import("@/pages/operations"))
const Settings = lazy(() => import("@/pages/settings"))

function FirstFleet() {
  const { session } = useSession()
  const first = session.fleets[0]
  return first ? (
    <Navigate replace to={`/fleets/${encodeURIComponent(first.id)}/overview`} />
  ) : (
    <NoFleetAccess />
  )
}

/** Created once, so an address opened before signing in is still there after it. */
export const router = createBrowserRouter([
  { path: "/", element: <FirstFleet />, errorElement: <RouteError /> },
  {
    path: "/fleets/:fleet",
    element: <ConsoleLayout />,
    errorElement: <RouteError />,
    children: [
      {
        // Inside the layout, so the navigation survives a broken page.
        errorElement: <RouteError />,
        children: [
          { index: true, element: <Navigate replace to="overview" /> },
          { path: "services", element: <Services /> },
          { path: "overview", element: <Overview /> },
          {
            path: "nodes",
            element: <RaftAware raft={<RaftNodes />} fallback={<Nodes />} />,
          },
          { path: "nodes/:id", element: <Node /> },
          {
            path: "cells",
            element: <RaftAware raft={<RaftCells />} fallback={<Cells />} />,
          },
          { path: "cells/:id", element: <Cell /> },
          { path: "applications", element: <Applications /> },
          { path: "applications/:id", element: <Application /> },
          ...(
            ["sql", "kv", "blobs", "queues", "workflows", "cron"] as const
          ).map((kind) => ({
            path: kind,
            children: [
              { index: true, element: <Resources kind={kind} /> },
              {
                path: ":application/:binding",
                element: <Workspace kind={kind} />,
              },
            ],
          })),
          { path: "filesystem", element: <Filesystem /> },
          { path: "outboxes", element: <Outboxes /> },
          { path: "streams", element: <Resources kind="streams" /> },
          {
            path: "streams/:application/:binding",
            element: <EventStreamWorkspace />,
          },
          {
            path: "subscriptions",
            element: <Resources kind="subscriptions" />,
          },
          {
            path: "raft",
            children: [
              { index: true, element: <Navigate replace to="topology" /> },
              { path: "topology", element: <RaftTopology /> },
              { path: "nodes", element: <RaftNodes /> },
              { path: "operations", element: <RaftOperations /> },
            ],
          },
          { path: "operations", element: <Operations /> },
          { path: "settings", element: <Settings /> },
          { path: "*", element: <NotFound /> },
        ],
      },
    ],
  },
  { path: "*", element: <NotFound />, errorElement: <RouteError /> },
])
