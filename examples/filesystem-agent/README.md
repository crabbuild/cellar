<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Agent with files

Give each agent session its own durable files, and continue a turn after a crash
without repeating a file change that was saved.

[Filesystem design](../../docs/design/filesystem.md) · [File tools](../../packages/cellule-sdk/filesystem-tools.d.ts) · [Node.js host](../node/README.md)

Each session is one cell. It owns the files, the turns, the model's decisions and a
receipt for every tool call. The included model is a script, so you need no account.

```mermaid
sequenceDiagram
    participant C as Client
    participant A as AgentSession cell
    participant M as Model
    participant F as Files and receipts in the cell
    C->>A: POST a turn ID and a prompt
    A->>A: Save the turn and an alarm
    A-->>C: 202, the turn is durable
    loop Each step
        A->>M: The prompt and earlier results
        M-->>A: Use a file tool, or finish
        A->>A: Save the decision and wait until it is durable
        A->>F: Change the file, save a receipt and the progress together
    end
    C->>A: GET the turn
    A-->>C: completed, with the answer
```

## Run it

You need Node 24 or later, on macOS or Linux:

```sh
npm ci --prefix examples/filesystem-agent --ignore-scripts
node tools/javascript/node-package.mjs --runtime \
  examples/filesystem-agent/runtime.json .cellule/filesystem-agent-runtime
cargo run -p cellule --bin cellule --locked -- \
  dev examples/filesystem-agent/project.json --no-watch
```

The second command copies Node, the application and its packages into one directory. It
never overwrites one, so delete `.cellule/filesystem-agent-runtime` to package a change.

## Try it

When it prints `ready`, open a second terminal:

```sh
URL=http://127.0.0.1:9876/sessions/alice/turns

# The scripted model writes the prompt to /notes.txt and reads it back.
# Replies are shortened here.
curl -sS "$URL/one" -d '{"prompt":"rows=42"}'
# {"status":"pending", ...}

# Ask again while the status is "pending".
curl -sS "$URL/one"
# {"status":"completed","text":"Saved notes.txt and verified its recorded read result.", ...}

# A later turn in the session sees the same files.
curl -sS "$URL/two" -d '{"prompt":"read:/notes.txt"}'
curl -sS "$URL/two"
# {"status":"completed","text":"rows=42", ...}

# A turn ID belongs to one prompt. Another prompt returns status 409.
curl -sS "$URL/one" -d '{"prompt":"rows=43"}'
# {"error":"turn ID has different input"}
```

A session runs one turn at a time. While one is open, another also returns 409.

## The key code

A model returns one decision at a time, trimmed from [model.js](model.js):

```js
export const scriptedFilesystemModel = {
  configuration: "filesystem-agent-scripted-model-v1",
  async decide({ prompt, observations, step }) {
    if (step === 0) return { type: "tool", id: "write", request: { operation: "write", path: "/notes.txt", content: prompt } };
    if (step === 1) return { type: "tool", id: "read", request: { operation: "read", path: "/notes.txt" } };
    return { type: "complete", text: "Saved notes.txt and verified its recorded read result." };
  },
};
```

The session then runs the saved decision, from [session.js](session.js):

```js
const completed = { ...run.value, phase: "tool-receipt" };
result = (await tools.execute(operationId, decision.request, {
  checks: { [sessionHeadKey]: head, [key]: run },
  puts: { [key]: completed },
})).result;
```

`execute` commits the file change, the receipt and `puts` in one transaction. Call it
again with the same ID and request, and it returns the saved result and changes nothing.

## What survives a crash

| The host stops | After recovery |
| --- | --- |
| After it replied 202 | The alarm starts the turn |
| During a model call | The call is sent again, and can cost again |
| After a decision was saved | The saved decision is used. The model is not asked again |
| After a file change was saved | The receipt is returned. The file does not change again |
| After the turn completed | The client reads the same answer |

A saved read returns the bytes that the model saw, even if the file has changed since.

## When a turn gives up

After several failed attempts at one step, a turn becomes `interrupted`. It still holds
the session. Fix the cause, then send the same prompt with one more field:

| Field | Effect |
| --- | --- |
| `"resume":true` | Continues from the saved step with new attempts |
| `"abandon":true` | Frees the session for another turn. Files and receipts stay as they are, and the turn reports `"outcome":"unknown"`. Refused while a step is running. |

## Adapt it

| Concern | Change |
| --- | --- |
| A real model | Replace `model.js`. `decide` also receives `ctx`: call the provider with `ctx.fetchStream`, and pass on `requestId` if it accepts an idempotency key. |
| A new model or prompt | Change the `configuration` string. An open turn refuses to continue under another configuration or policy, so finish open turns first. |
| Other file tools | `read`, `write`, `replace`, `edit`, `stat`, `list`, `rename`, `unlink` and `search` are ready to use. `edit` names the version that the agent read, and is refused if the file has changed. |
| Tools that call a service | The single commit covers this cell only. Send the operation ID, and let the service ignore repeats. |
| Longer sessions | Pass `maxTurns`, `maxSteps` and the other policy options to `createFilesystemAgentSession`. |
| Identity | The example has no authentication. Authorize the session name before you route to its cell. |

## Test it

The test kills the host at each point in the table, deletes its disk, and checks that a
new node finishes the turn. It also checks `resume` and `abandon`:

```sh
cargo build --locked -p cellule-javascript --no-default-features --features node \
  --bin cellule-filesystem-agent-example
CELLULE_FS_HOST="$PWD/target/debug/cellule-filesystem-agent-example" \
  npm run --prefix examples/filesystem-agent test:e2e
```

To deploy the agent, follow the [Node example](../node/README.md#deploy-it) with this
directory's `runtime.json` and `project.json`.

See also the [Pi](../pi-agent/README.md) and [Vercel AI SDK](../vercel-agent/README.md)
agents, and the [durable agent](../durable-agent/README.md) in Rust.
