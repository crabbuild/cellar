<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Fleet console

The browser app for inspecting and managing Cellule fleets. It talks only to the
[`cellule-admin`](../../crates/cellule-admin/README.md) API, never to a node or a bucket.

[API and setup](../../crates/cellule-admin/README.md) · [Design](../../docs/design/management-console.md) · [Operate a fleet](../../docs/17-operations.md)

## Run it

Start the API first, as its README describes. Add `http://127.0.0.1:5173` to `origins`
in its configuration. Then, with Node.js 24:

```sh
cd packages/console
npm ci
npm run dev
```

Open `http://127.0.0.1:5173` and enter your dashboard token. Vite reloads your edits and
passes `/api` requests to `127.0.0.1:4174`.

## Check a change

```sh
npm run build                     # type check, then build dist/
npm run lint
npx playwright install chromium   # once
npm run test:ui
```

The browser tests start Vite by themselves and answer API calls with fixtures from the
test files. They need no fleet, and they say nothing about a real one. Screenshots go to
`test-results/`. Put a test beside those of its subject:

| File | Covers |
| --- | --- |
| `operate.spec.ts` | Health, lost replies, the operation log, sign-in, navigation, unsaved work, cell groups |
| `console.spec.ts` | Nodes, cells and the resource workspaces |
| `events.spec.ts`, `workflow-inspection.spec.ts` | Event delivery, and workflow histories |

`npm run format` rewrites the source with Prettier.

## Find your way around

```text
 src/
 ├─ App.tsx          sign-in and the session
 ├─ routes.tsx       one lazy page per route
 ├─ pages/           one file per page
 ├─ components/      workspaces, dialogs and shared pieces
 │  ├─ navigation.ts the menu
 │  └─ ui/           shadcn/ui building blocks
 ├─ lib/api.ts       request(), useApi(), API types
 ├─ lib/session.tsx  the signed-in user and grants
 ├─ lib/status.ts    what each state means, and its tone
 └─ index.css        every color, size and spacing token
 tests/              Playwright tests with their fixtures
 public/             the logo
```

| Built with | For |
| --- | --- |
| React, TypeScript, Vite | The app and its build |
| Tailwind CSS, shadcn/ui, Radix | Styling and accessible controls |
| TanStack Query | Loading and caching API data |
| CodeMirror | The SQL and JSON editors |

## Add a page

Read data with `useApi`, and give the query to `Feedback`. It shows loading and errors,
and shows its children only when there is data:

```tsx
import { useParams } from "react-router-dom"
import { Coverage, Feedback, PageHeading, Refresh } from "@/components/console-ui"
import { fleetPath, useApi, type Node, type Page } from "@/lib/api"

export default function NodeNames() {
  const { fleet = "" } = useParams()
  const nodes = useApi<Page<Node>>(fleetPath(fleet, "/nodes"), { live: true })
  return (
    <div className="page-stack">
      <PageHeading title="Node names" description="Nodes with a lease">
        <Refresh live busy={nodes.isFetching} onClick={() => void nodes.refetch()} />
      </PageHeading>
      <Feedback query={nodes}>
        <ul>{nodes.data?.items.map((node) => <li key={node.id}>{node.id}</li>)}</ul>
        <Coverage page={nodes.data} />
      </Feedback>
    </div>
  )
}
```

1. Add the file under `src/pages/`, and a lazy route in `src/routes.tsx`.
2. Add its link in `src/components/navigation.ts`. The search box finds it there too.
3. Add a test in `tests/` with a fixture for each API call. Import `test` from
   `tests/fixtures.ts`: it also fails when the page logs an error.

## Follow these rules

| Rule | Reason |
| --- | --- |
| Keep the token in memory. Never write it to storage or a URL | Another page or a log could read it |
| Never retry a change automatically | A lost reply does not say whether the change happened |
| Call a change refused only if `refused(operation)` is true, or `outcomeUnknown(error)` is false | Then it never went out, or there is proof that nothing changed. The error text proves nothing |
| Create the operation ID once, and resend it unchanged | A new ID can apply the change twice |
| Ask with `ConfirmDialog`, then show the receipt | It names the fleet and the target. Accepted is not the same as finished |
| Show a change with `ChangeOutcome`, or with `ChangePending` and `ChangeFailure` | It says what is under way, and tells a refusal from a change that may have happened |
| Send a change with `useResourceAction`, or give it `useMissedFailure` (for events, `useMissedReply`) | An operator who left the page would take a failed change for done |
| Name the target in a message that can appear on another page, and show none when `workspaces.open` is false | The operator can be on another fleet by then, and the next person must not read it |
| Set `live` only on fleet metadata | A read that looks inside a cell starts it, so nothing may repeat it |
| Keep keys, file paths and SQL out of the URL and the history state | They can hold customer data, and the browser remembers both after sign-out. Use `usePlace` |
| Guard a draft with `UnsavedChanges`, or with `useKept` if it outlives the page | One wrong click must not lose it |
| Show counters and offsets as strings | They can exceed what a JavaScript number holds |
| Say what a list covers, with `Coverage` or `Pager`, and give its warnings to `Nothing` | A page of results is not the whole fleet, and an unreadable record is not a missing one |
| Treat a hidden button as a convenience | The server checks every permission |

Pages for Raft cell groups appear only when the server has a Raft connection. Wrap a
page in `RaftAware` when it needs a different view for those fleets. Put `RaftRequests`
around a page with a `RaftAction`, and `RaftUnsettled` below its heading: a request can
take its own button away, and its outcome must stay in reach.

## Style it

Use the variants in `components/ui`, and take every value from the tokens in
[`src/index.css`](src/index.css). Do not add hex colors, or separate rules for dark mode.

- Show a status with a label or an icon, not with color alone.
- Keep mobile controls large enough to tap: use the 44 px size.
- Use the `cellule-mark` symbol from [`public/cellule.svg`](public/cellule.svg) for the
  logo, through `CelluleMark`.
