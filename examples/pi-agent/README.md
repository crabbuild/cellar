<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Durable Pi agent

Run an LLM agent that resumes after a crash without repeating the work it saved.

[Streaming guide](../../docs/27-streaming-and-websockets.md) · [Node.js host](../node/README.md) · [Agent with several turns](../filesystem-agent/README.md)

Each task is one cell. The [Pi](https://github.com/earendil-works/pi) agent loop runs in
Node.js, and the cell saves every model response and tool result before Pi uses it.

```mermaid
sequenceDiagram
    participant U as Client
    participant C as DurableAgent cell
    participant P as Pi in Node.js
    participant M as Model
    U->>C: POST task ID and prompt
    C->>C: Save the task and an alarm
    C-->>U: 202
    C->>P: The alarm starts the agent
    P->>M: What next?
    M-->>P: Call the increment tool
    P->>C: Save the response
    P->>C: Save the new count and a receipt together
    P->>M: What next?
    M-->>P: Final answer
    P->>C: Save the result and clear the alarm
```

## Run it

This demo uses a built-in fake model, so it needs no account. You need Node 24 or later,
on macOS or Linux:

```sh
npm ci --prefix tools/javascript --ignore-scripts
npm ci --prefix examples/pi-agent --ignore-scripts
npm run --prefix examples/pi-agent build
cargo build --locked -p cellule-javascript --features node --bin cellule-pi-agent-example
CELLULE_PI_PROVIDER=fixture CELLULE_PI_HOST="$PWD/target/debug/cellule-pi-agent-example" \
  node examples/pi-agent/demo/launch.mjs
```

## Try it

Open `http://127.0.0.1:4317` and start a task. Then select **Restart worker**, which kills
the Rust host and starts a new node with empty local storage. The task keeps its count.

You can do the same from a second terminal. The fake model always adds three:

```sh
curl -X POST -H 'Origin: http://127.0.0.1:4317' -d '{"prompt":"Add three"}' \
  http://127.0.0.1:4317/api/tasks/task-1
# {"status":"pending"}

curl http://127.0.0.1:4317/api/tasks/task-1
# {"status":"completed","prompt":"Add three","attempts":1,"modelSteps":2,"toolReceipts":1,"count":3, ...}

# The same ID and prompt return the finished task. Another prompt returns 409.
curl -X POST -H 'Origin: http://127.0.0.1:4317' -d '{"prompt":"Add three"}' \
  http://127.0.0.1:4317/api/tasks/task-1
# {"status":"completed"}
```

State is in `.cellule/pi-streaming-demo`. Stop the demo with Ctrl-C.

## The key code

A tool returns its effect instead of applying it, from [tools.ts](tools.ts):

```ts
const before = await ctx.storage.read('count');
const count = (before.present ? Number(before.value) : 0) + args.amount;
return {result: {count}, checks: {count: before}, puts: {count}};
```

The runner adds the result to the task's journal and saves both with one
`ctx.storage.apply`. After a crash, either both exist or neither does.

## What survives a crash

| The host stops | After recovery |
| --- | --- |
| After it replied 202 | The alarm starts the task |
| During a model call | The call is sent again, and can cost again |
| After a model response was saved | The agent reuses the response |
| After a tool's effect was saved | The agent reuses the receipt, and the effect is not repeated |
| After the task finished | The client reads the same result |

## How it works

- [application.ts](application.ts) accepts a task and returns its state. The task ID is
  the cell name, so it is also the key that makes a repeated request safe.
- [durable.ts](durable.ts) sets the next alarm before each attempt, then replays saved
  responses and receipts until it reaches new work.
- An unfinished task resumes only with the same model, system prompt and tools. Finish
  old tasks before you deploy a change to any of them.
- File tools, such as `writeFile`, work on the cell's own files and use the same receipts.
- [demo/](demo/server.mjs) streams text to the browser over SSE. That preview can be lost.
  The cell holds the real result.

## Use a real model

The demo uses OpenAI unless you select the fixture. Put `OPENAI_API_KEY` in a file outside
the repository. These calls cost money:

```sh
CELLULE_PI_HOST="$PWD/target/debug/cellule-pi-agent-example" \
  node --env-file=/path/to/openai.env examples/pi-agent/demo/launch.mjs
```

`CELLULE_PI_MODEL` selects the model, and `CELLULE_PI_DEMO_PORT` another port.

## Test it

The second command kills the host at each point in the table and checks the result:

```sh
npm test --prefix examples/pi-agent
CELLULE_PI_HOST="$PWD/target/debug/cellule-pi-agent-example" \
  npm run --prefix examples/pi-agent test:e2e
```

To deploy the agent, follow the [Node example](../node/README.md#deploy-it) with this
directory's `runtime.json` and `project.json`.

## Limits

- The single effect covers the cell's own state and files. A tool that calls another
  service must send an operation ID that the service recognizes.
- A task has a limit on steps, tool calls, attempts and saved bytes, which
  [durable.ts](durable.ts) sets. A task that uses all its attempts ends as `failed`.
- The example has no authentication. The demo listens on `127.0.0.1` only. Add
  authentication before you expose the agent.
