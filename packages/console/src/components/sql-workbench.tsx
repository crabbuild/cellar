// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { useMemo, useRef, useState } from "react"
import { useQuery } from "@tanstack/react-query"
import { History, ListTree, Play, Plus, X } from "lucide-react"
import { toast } from "sonner"
import type { SQLNamespace } from "@codemirror/lang-sql"
import { Button } from "@/components/ui/button"
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select"
import { Tabs, TabsList, TabsTrigger } from "@/components/ui/tabs"
import {
  ResizableHandle,
  ResizablePanel,
  ResizablePanelGroup,
} from "@/components/ui/resizable"
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert"
import { CodeEditor, type CodeEditorHandle } from "@/components/code-editor"
import { ChangeFailure } from "@/components/change-outcome"
import { ConfirmDialog } from "@/components/confirm-dialog"
import { SqlBrowser, type SchemaObject } from "@/components/sql-browser"
import { isSqlResult, SqlResults } from "@/components/sql-results"
import { newId } from "@/lib/ids"
import {
  resourceRequest,
  useResourceAction,
  type ResourceTarget,
} from "@/lib/resource"
import { outcomeUnknown } from "@/lib/api"
import { useSession } from "@/lib/session"
import { useKept } from "@/lib/workspaces"

type QueryTab = {
  id: string
  name: string
  sql: string
  result?: unknown
  /** Why the last statement of this tab failed. */
  failure?: { error: Error; readonly: boolean }
  runId?: string
}
type Run = {
  id: string
  tab: string
  sql: string
  readonly: boolean
  at: number
  duration?: number
  status: "running" | "succeeded" | "failed" | "unknown"
}
const initialSql =
  "SELECT name, type FROM sqlite_schema\nWHERE name NOT GLOB '__sys_*' AND name NOT GLOB 'sqlite_*'\nORDER BY name LIMIT 100;"
const initialTabs: QueryTab[] = [
  { id: "query-1", name: "Query 1", sql: initialSql },
]
const noRuns: Run[] = []
const unsentSql = (tabs: QueryTab[]) =>
  tabs.some(({ sql }) => sql.trim() && sql !== initialSql)
    ? "The SQL workbench has statements in its tabs."
    : null
const schemaSql =
  "SELECT name, type, sql FROM sqlite_schema WHERE name NOT GLOB '__sys_*' AND name NOT GLOB 'sqlite_*' ORDER BY name LIMIT 100;\nSELECT m.name, p.name, p.type, p.pk FROM (SELECT name FROM sqlite_schema WHERE type IN ('table','view') AND name NOT GLOB '__sys_*' AND name NOT GLOB 'sqlite_*' ORDER BY name LIMIT 100) AS m JOIN pragma_table_info(m.name) AS p ORDER BY m.name, p.cid LIMIT 1000;"

export default function SqlWorkbench({
  target: currentTarget,
  canRead,
  canWrite,
}: {
  target: ResourceTarget
  canRead: boolean
  canWrite: boolean
}) {
  const [target] = useState(currentTarget)
  const targetChanged = currentTarget.identity !== target.identity
  const { token, workspaces } = useSession()
  const kept = JSON.stringify(["sql", target])
  const [tabs, setTabs] = useKept(`${kept} tabs`, initialTabs, unsentSql)
  const [active, setActive] = useKept(`${kept} active`, initialTabs[0].id)
  const [opened, setOpened] = useKept(`${kept} opened`, 1)
  const [history, setHistory] = useKept(`${kept} history`, noRuns)
  // Coming back always starts without write access.
  const [mode, setMode] = useState("read")
  const [historyOpen, setHistoryOpen] = useState(false)
  const [confirmation, setConfirmation] = useState<{
    tab: string
    sql: string
  } | null>(null)
  const editor = useRef<CodeEditorHandle>(null)
  const running = useRef(false)
  const action = useResourceAction(target)
  const current = tabs.find((tab) => tab.id === active) ?? tabs[0]
  const schemaQuery = useQuery({
    queryKey: [
      "sql-schema",
      target.fleet,
      target.application,
      target.binding,
      target.identity,
    ],
    queryFn: async ({ signal }) => {
      const reply = await resourceRequest(
        token,
        target,
        { action: "sql", sql: schemaSql, readonly: true },
        signal
      )
      if (!isSqlResult(reply.result))
        throw new Error("The database returned an unreadable schema.")
      const objects: SchemaObject[] = (reply.result.results[0]?.rows ?? []).map(
        ([name, kind, ddl]) => ({
          name: String(name),
          kind: String(kind ?? "table"),
          ddl: String(ddl ?? ""),
          columns: [],
        })
      )
      const byName = new Map(objects.map((object) => [object.name, object]))
      for (const [table, name, type, primary] of reply.result.results[1]
        ?.rows ?? [])
        byName.get(String(table))?.columns.push({
          name: String(name),
          type: String(type ?? ""),
          primary: Number(primary) > 0,
        })
      return objects
    },
    enabled: canRead && !targetChanged,
    staleTime: 60_000,
    refetchOnWindowFocus: false,
    retry: false,
  })
  const schema = useMemo<SQLNamespace>(
    () =>
      Object.fromEntries(
        (schemaQuery.data ?? []).map((object) => [
          object.name,
          object.columns.map((column) => column.name),
        ])
      ),
    [schemaQuery.data]
  )
  const busy = history.some(({ status }) => status === "running")
  /** The keyboard and the browser beside the editor can ask while a statement runs. */
  const occupied = () => {
    if (!running.current && !busy) return false
    toast.info("Another statement is still running. Run this one when it ends.")
    return true
  }
  const run = async (tab: string, sql: string, readonly: boolean) => {
    if (
      targetChanged ||
      !sql.trim() ||
      !(readonly ? canRead : canRead && canWrite) ||
      occupied()
    )
      return
    running.current = true
    const id = newId()
    const at = Date.now()
    const settle = (outcome: Partial<Run>) =>
      setHistory((items) =>
        items.map((item) => (item.id === id ? { ...item, ...outcome } : item))
      )
    setTabs((tabs) =>
      tabs.map((item) =>
        item.id === tab ? { ...item, failure: undefined } : item
      )
    )
    setHistory((items) =>
      [
        { id, tab, sql, readonly, at, status: "running" } satisfies Run,
        ...items,
      ].slice(0, 40)
    )
    try {
      const reply = await action.mutateAsync({ action: "sql", sql, readonly })
      if (reply.replayed)
        throw new Error(
          "This write was already recorded. Inspect its outcome in Operations."
        )
      setTabs((tabs) =>
        tabs.map((item) =>
          item.id === tab ? { ...item, result: reply.result, runId: id } : item
        )
      )
      settle({
        status: "succeeded",
        duration: isSqlResult(reply.result) ? reply.result.duration : undefined,
      })
      // The operator can be on another database's page by now.
      if (!readonly && workspaces.open) {
        toast.success(
          `SQL changes applied to ${target.application} / ${target.binding} in fleet ${target.fleet}`
        )
        void schemaQuery.refetch()
      }
    } catch (thrown) {
      const error = thrown as Error
      setTabs((tabs) =>
        tabs.map((item) =>
          item.id === tab ? { ...item, failure: { error, readonly } } : item
        )
      )
      settle({
        status: !readonly && outcomeUnknown(error) ? "unknown" : "failed",
      })
    } finally {
      running.current = false
    }
  }
  const requestRun = (query: string) => {
    if (mode === "read") void run(current.id, query, true)
    else if (!occupied()) setConfirmation({ tab: current.id, sql: query })
  }
  const createTab = (name?: string, sql = "", execute = false) => {
    if (tabs.length >= 10) {
      toast.info(
        "Close a query tab before opening another. Up to 10 tabs are supported."
      )
      return
    }
    const number = opened + 1
    setOpened(number)
    const id = `query-${number}`
    setTabs((tabs) => [...tabs, { id, name: name ?? `Query ${number}`, sql }])
    setActive(id)
    if (execute) void run(id, sql, true)
  }
  return (
    <section
      className="data-workbench sql-workbench"
      aria-label="SQL workbench"
    >
      <SqlBrowser
        target={target}
        objects={schemaQuery.data ?? []}
        pending={schemaQuery.isFetching}
        error={schemaQuery.error}
        refresh={() => void schemaQuery.refetch()}
        canRead={canRead && !targetChanged}
        inspect={(name, sql) => createTab(name, sql, true)}
        insert={(identifier) => editor.current?.insert(identifier)}
      />
      <div className="workbench-main">
        {targetChanged ? (
          <Alert>
            <AlertTitle>Database binding changed</AlertTitle>
            <AlertDescription>
              Copy your queries before reopening this workspace. They remain
              tied to {target.identity}.
            </AlertDescription>
          </Alert>
        ) : null}
        <div className="query-tabbar">
          <Tabs value={active} onValueChange={setActive}>
            <TabsList variant="line" aria-label="SQL query tabs">
              {tabs.map((tab) => (
                <TabsTrigger
                  key={tab.id}
                  value={tab.id}
                  id={`sql-tab-${tab.id}`}
                  aria-controls={`sql-panel-${tab.id}`}
                >
                  {tab.name}
                </TabsTrigger>
              ))}
            </TabsList>
          </Tabs>
          <Button
            variant="ghost"
            size="icon-sm"
            aria-label="New query tab"
            onClick={() => createTab()}
          >
            <Plus />
          </Button>
          <Button
            variant="ghost"
            size="icon-sm"
            aria-label={`Close ${current.name}`}
            disabled={tabs.length === 1 || busy}
            onClick={() => {
              const remaining = tabs.filter((tab) => tab.id !== active)
              setTabs(remaining)
              setActive(remaining[0].id)
            }}
          >
            <X />
          </Button>
        </div>
        <div className="query-toolbar">
          <Select value={mode} onValueChange={setMode}>
            <SelectTrigger aria-label="Query mode">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectGroup>
                <SelectItem value="read" disabled={!canRead}>
                  Read only
                </SelectItem>
                <SelectItem value="write" disabled={!canRead || !canWrite}>
                  Read and write
                </SelectItem>
              </SelectGroup>
            </SelectContent>
          </Select>
          <Button
            size="sm"
            disabled={
              busy ||
              targetChanged ||
              !current.sql.trim() ||
              !(mode === "read" ? canRead : canRead && canWrite)
            }
            onClick={() => requestRun(editor.current?.query() ?? current.sql)}
          >
            <Play data-icon="inline-start" />
            {busy ? "Running…" : "Run statement"}
          </Button>
          <Button
            size="sm"
            variant="outline"
            disabled={!canRead || targetChanged || busy || !current.sql.trim()}
            onClick={() => {
              const query = editor.current?.query() ?? current.sql
              void run(current.id, `EXPLAIN QUERY PLAN ${query}`, true)
            }}
          >
            <ListTree data-icon="inline-start" />
            Explain query
          </Button>
          <Button
            size="sm"
            variant="ghost"
            aria-expanded={historyOpen}
            onClick={() => setHistoryOpen((open) => !open)}
          >
            <History data-icon="inline-start" />
            History {history.length ? `(${history.length})` : ""}
          </Button>
        </div>
        <div
          className="sql-pane-stack"
          role="tabpanel"
          id={`sql-panel-${current.id}`}
          aria-labelledby={`sql-tab-${current.id}`}
        >
          <ResizablePanelGroup orientation="vertical">
            <ResizablePanel defaultSize="48%" minSize={150}>
              <div className="query-editor-pane">
                <CodeEditor
                  key={current.id}
                  ref={editor}
                  label="SQL statement"
                  value={current.sql}
                  schema={schema}
                  onChange={(sql) =>
                    setTabs((tabs) =>
                      tabs.map((tab) =>
                        tab.id === current.id ? { ...tab, sql } : tab
                      )
                    )
                  }
                  onRun={requestRun}
                  readOnly={!canRead}
                />
              </div>
            </ResizablePanel>
            <ResizableHandle
              withHandle
              aria-label="Resize SQL editor and results"
            />
            <ResizablePanel minSize={160}>
              <div className="query-results-pane" aria-label="Query results">
                {!current.failure ? null : current.failure.readonly ? (
                  <Alert variant="destructive">
                    <AlertTitle>The query failed</AlertTitle>
                    <AlertDescription>
                      {current.failure.error.message}
                    </AlertDescription>
                  </Alert>
                ) : (
                  <ChangeFailure error={current.failure.error} />
                )}
                {current.result ? (
                  <SqlResults key={current.runId} value={current.result} />
                ) : (
                  <div className="workbench-empty">
                    <ListTree />
                    <p>Run a query to explore its results.</p>
                    <small>
                      Run selected SQL with ⌘/Ctrl + Enter. Add Shift to run the
                      whole editor.
                    </small>
                  </div>
                )}
              </div>
            </ResizablePanel>
          </ResizablePanelGroup>
        </div>
        <div className="workbench-status">
          <span>
            {target.application} / {target.binding}
          </span>
          <span>1,000 rows / result · 1 MiB · bounded execution</span>
          <span>⌘/Ctrl + Enter runs selection</span>
        </div>
        {historyOpen ? (
          <section className="query-history" aria-label="Session query history">
            <div className="flex items-center justify-between gap-3">
              <h3>Session query history</h3>
              <Button
                size="sm"
                variant="ghost"
                onClick={() =>
                  setHistory((runs) =>
                    runs.filter(({ status }) => status === "running")
                  )
                }
                disabled={!history.length}
              >
                Clear history
              </Button>
            </div>
            <p className="workspace-caption">
              Last 40 runs in this workspace. Your tabs and this history stay
              while you move between pages. A reload or signing out clears them.
            </p>
            {history.length ? (
              <ol>
                {history.map((item) => (
                  <li key={item.id}>
                    <button
                      type="button"
                      onClick={() => createTab("History query", item.sql)}
                    >
                      <span>
                        <code>{item.sql}</code>
                        <small>
                          {new Date(item.at).toLocaleTimeString()} ·{" "}
                          {item.readonly ? "Read only" : "Read and write"} ·{" "}
                          {item.status}
                          {item.duration == null
                            ? ""
                            : ` · ${item.duration.toFixed(1)} ms`}
                        </small>
                      </span>
                      <span>Open query</span>
                    </button>
                  </li>
                ))}
              </ol>
            ) : (
              <p className="workbench-empty">
                Run a query to add it to this session’s history.
              </p>
            )}
          </section>
        ) : null}
      </div>
      <ConfirmDialog
        open={confirmation !== null}
        onClose={() => setConfirmation(null)}
        title="Execute SQL"
        description="The database applies this at once, and a change to its data cannot be undone from here."
        facts={[
          ["Database", `${target.application} / ${target.binding}`],
          ["Identity", target.identity],
        ]}
        confirm="Confirm operation"
        onConfirm={() => {
          if (confirmation) void run(confirmation.tab, confirmation.sql, false)
          setConfirmation(null)
        }}
      >
        <pre
          className="query-confirmation"
          tabIndex={0}
          aria-label="SQL to run"
        >
          {confirmation?.sql}
        </pre>
      </ConfirmDialog>
    </section>
  )
}
