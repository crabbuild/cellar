// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { CronConfiguration } from "@/components/cron-configuration"
import { CronExecutions } from "@/components/cron-executions"
import { CronPreview } from "@/components/cron-preview"
import { Nothing } from "@/components/console-ui"
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card"
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import type { Application } from "@/lib/api"

/** The schedules of one application: what runs now, what ran, and what the
 * deployment declares. */
export function CronWorkspace({
  fleet,
  application,
}: {
  fleet: string
  application: Application
}) {
  const declared = [
    ...application.crons.map((expression) => ({
      expression,
      target: "Scheduled handler of the application",
    })),
    ...application.bindings.flatMap((binding) =>
      binding.schedules.map((expression) => ({
        expression,
        target: `Workflow ${binding.name}`,
      }))
    ),
  ]
  return (
    <>
      <CronConfiguration fleet={fleet} application={application.name} />
      <CronExecutions fleet={fleet} application={application.name} />
      <CronPreview fleet={fleet} />
      <Card>
        <CardHeader>
          <CardTitle>Deployment declarations</CardTitle>
          <CardDescription>
            Expressions use Cellule’s cron dialect in UTC.{" "}
            {application.primary
              ? "This is the fleet’s primary application; inspect its scheduling cell to observe the current alarm."
              : "These are deployment declarations. Cellule’s scheduler runs the primary application; schedules on a cohosted application are not activated."}
          </CardDescription>
        </CardHeader>
        <CardContent>
          {declared.length ? (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Expression</TableHead>
                  <TableHead>Target</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {declared.map(({ expression, target }, index) => (
                  <TableRow key={index}>
                    <TableCell>
                      <code>{expression}</code>
                    </TableCell>
                    <TableCell>{target}</TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          ) : (
            <Nothing
              title="No declared schedules"
              description="This deployment declares no cron expressions."
            />
          )}
        </CardContent>
      </Card>
    </>
  )
}
