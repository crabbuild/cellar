// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useParams } from "react-router-dom"
import { CircleCheck, CircleDashed } from "lucide-react"
import {
  CopyValue,
  EnvironmentBadge,
  PageHeading,
} from "@/components/console-ui"
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card"
import { Field, FieldDescription, FieldLabel } from "@/components/ui/field"
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select"
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import { useFleet } from "@/lib/fleet"
import { permissions } from "@/lib/permissions"
import { timeZone, useTimeZone, type TimeZone } from "@/lib/preferences"
import { useRaftAvailable } from "@/lib/raft"
import { useSession } from "@/lib/session"

export default function Settings() {
  const { fleet = "" } = useParams()
  const { session } = useSession()
  const { name, environment } = useFleet()
  const { available: raft } = useRaftAvailable(fleet)
  const zone = useTimeZone()
  const grants = session.grants[fleet] ?? []
  const shown = permissions.filter(
    (permission) => !permission.raft || raft || grants.includes(permission.name)
  )
  return (
    <div className="page-stack">
      <PageHeading
        title="Fleet settings"
        description="The connection to this fleet, what you may do in it, and how this browser shows it."
      />
      <Card>
        <CardHeader>
          <CardTitle>Connection</CardTitle>
          <CardDescription>
            The console host configures fleets and users. Fleet credentials stay
            on the server.
          </CardDescription>
        </CardHeader>
        <CardContent>
          <dl className="detail-grid">
            <dt>Fleet name</dt>
            <dd>{name}</dd>
            <dt>Fleet ID</dt>
            <dd className="flex items-center gap-1">
              <code>{fleet}</code>
              <CopyValue value={fleet} />
            </dd>
            <dt>Environment</dt>
            <dd>
              <EnvironmentBadge environment={environment} />
            </dd>
            <dt>Signed in as</dt>
            <dd>{session.user}</dd>
          </dl>
        </CardContent>
      </Card>
      <Card>
        <CardHeader>
          <CardTitle>Your permissions</CardTitle>
          <CardDescription>
            Each one is granted by itself, for this fleet only. Ask your console
            administrator for a change; it applies after the console restarts.
          </CardDescription>
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Permission</TableHead>
                <TableHead>Allows you to</TableHead>
                <TableHead>Granted</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {shown.map((permission) => {
                const granted = grants.includes(permission.name)
                return (
                  <TableRow key={permission.name}>
                    <TableCell>
                      <code>{permission.name}</code>
                    </TableCell>
                    <TableCell className="whitespace-normal">
                      {permission.allows}
                    </TableCell>
                    <TableCell>
                      <span className="granted" data-granted={granted}>
                        {granted ? (
                          <CircleCheck aria-hidden />
                        ) : (
                          <CircleDashed aria-hidden />
                        )}
                        {granted ? "Yes" : "No"}
                      </span>
                    </TableCell>
                  </TableRow>
                )
              })}
            </TableBody>
          </Table>
        </CardContent>
      </Card>
      <Card>
        <CardHeader>
          <CardTitle>This browser</CardTitle>
          <CardDescription>
            Kept on this device for every fleet. Your access token is never
            stored.
          </CardDescription>
        </CardHeader>
        <CardContent>
          <Field className="max-w-sm">
            <FieldLabel htmlFor="time-zone">Show times in</FieldLabel>
            <Select
              value={zone}
              onValueChange={(value) => timeZone.set(value as TimeZone)}
            >
              <SelectTrigger id="time-zone">
                <SelectValue />
              </SelectTrigger>
              <SelectContent position="popper">
                <SelectGroup>
                  <SelectItem value="local">
                    Local time ({localZone})
                  </SelectItem>
                  <SelectItem value="utc">UTC</SelectItem>
                </SelectGroup>
              </SelectContent>
            </Select>
            <FieldDescription>
              UTC makes times easy to compare with logs and with cron schedules.
            </FieldDescription>
          </Field>
        </CardContent>
      </Card>
    </div>
  )
}

const localZone = Intl.DateTimeFormat().resolvedOptions().timeZone
