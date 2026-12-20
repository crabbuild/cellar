<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Fleet console

The browser app for inspecting and managing Cellar fleets. It talks only to the
[`cellar-admin`](../../crates/cellar-admin/README.md) API, never to a node or a bucket.

[API and setup](../../crates/cellar-admin/README.md) · [Design](../../docs/design/management-console.md) · [Operate a fleet](../../docs/17-operations.md)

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
`test-results/`.

`npm run format` rewrites the source with Prettier.

## Find your way around

```text
 src/
 ├─ App.tsx          sign-in, routes, one lazy page per route
 ├─ pages/           one file per page
 ├─ components/      workspaces, dialogs and shared pieces
 │  └─ ui/           shadcn/ui building blocks
 ├─ lib/api.ts       request(), useApi(), API types
 ├─ lib/session.tsx  the signed-in user and grants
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

Read data with `useApi`, and let `Feedback` handle loading and errors:

```tsx
import { useParams } from "react-router-dom"
import { Coverage, Feedback, PageHeading } from "@/components/console-ui"
import { fleetPath, useApi, type Node, type Page } from "@/lib/api"

export default function NodeNames() {
  const { fleet = "" } = useParams()
  const nodes = useApi<Page<Node>>(fleetPath(fleet, "/nodes"))
  return (
    <>
      <PageHeading title="Nodes" description="Nodes with a lease" />
      <Feedback loading={nodes.isPending} error={nodes.error}>
        <ul>{nodes.data?.items.map((node) => <li key={node.id}>{node.id}</li>)}</ul>
        <Coverage page={nodes.data} />
      </Feedback>
    </>
  )
}
```

1. Add the file under `src/pages/`, and a lazy route in `src/App.tsx`.
2. Add its link in `src/components/console-layout.tsx`.
3. Add a test in `tests/` with a fixture for each API call.

## Follow these rules

| Rule | Reason |
| --- | --- |
| Keep the token in memory. Never write it to storage or a URL | Another page or a log could read it |
| Never retry a change automatically | A lost reply does not say whether the change happened |
| Create the operation ID once, and resend it unchanged | A new ID can apply the change twice |
| Confirm a destructive change, then show its receipt | Accepted is not the same as finished |
| Show counters and offsets as strings | They can exceed what a JavaScript number holds |
| Say what a list covers, with `Coverage` | A page of results is not the whole fleet |
| Treat a hidden button as a convenience | The server checks every permission |

Pages for Raft cell groups appear only when the server has a Raft connection. Wrap a
page in `RaftAware` when it needs a different view for those fleets.

## Style it

Use the variants in `components/ui`, and take every value from the tokens in
[`src/index.css`](src/index.css). Do not add hex colors, or separate rules for dark mode.

- Show a status with a label or an icon, not with color alone.
- Keep mobile controls large enough to tap: use the 44 px size.
- Use the `cellar-mark` symbol from [`public/cellar.svg`](public/cellar.svg) for the
  logo, through `CellarMark`.
