<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Durable AI chat with the Vercel AI SDK

A browser chat whose agent survives a crash. The AI SDK's `ToolLoopAgent` runs in
Node.js, and a Cellule cell saves every turn, model decision and tool result.

It shows how to run an agent loop from an alarm, how to make tool calls safe to repeat,
and how to call an outside service without doing the work twice.

## Run it

You need Node.js 24 or newer on macOS or Linux, and the pinned Rust toolchain. This run
uses a stand-in model, so it needs no credentials.

```sh
npm ci --prefix tools/javascript --ignore-scripts
npm ci --prefix examples/vercel-agent --ignore-scripts
npm ci --prefix examples/vercel-agent/ui --ignore-scripts
npm run --prefix examples/vercel-agent build
npm run --prefix examples/vercel-agent/ui build
cargo build --locked -p cellule-javascript --no-default-features --features node \
  --bin cellule-vercel-agent-example

CELLULE_AI_HOST="$PWD/target/debug/cellule-vercel-agent-example" \
CELLULE_AI_PROVIDER=fixture \
  node examples/vercel-agent/script/launch.mjs
# Cellule AI chat: http://127.0.0.1:4318 (fixture / increment-three-v1)
```

Open that address and send a message. The stand-in model adds three to a counter,
whatever you ask.

## Try it

You choose the ID of each turn, so a repeated request cannot start a second one:

```sh
chat=http://127.0.0.1:4318

curl -sS -X POST "$chat/api/tasks/first" -H "Origin: $chat" -d '{"prompt":"Add three"}'
# {"status":"pending"}

# Ask again if it is still pending.
curl -sS "$chat/api/tasks/first"
# {"status":"completed","prompt":"Add three","attempts":1, … "count":3, … }

curl -sS -X POST "$chat/api/tasks/first" -H "Origin: $chat" -d '{"prompt":"Add four"}'
# {"error":"task ID already has a different prompt"}
```

Now kill the host. The page has a **Restart worker** button that does the same:

```sh
curl -sS -X POST "$chat/api/restart" -H "Origin: $chat"
# {"restarted":true}
curl -sS "$chat/api/tasks/first"
# The same turn, with "count":3
```

The replacement starts with an empty disk and reads the turn back from the object
store. If the first answer is an error, ask again: the new host can take over only
after the old one's lease ends.

## Use a live model

Put `OPENAI_API_KEY` in a private environment file outside the repository, and leave
out `CELLULE_AI_PROVIDER=fixture`. This sends your prompts, files and tool results to
the provider, and it costs money.

```sh
CELLULE_AI_HOST="$PWD/target/debug/cellule-vercel-agent-example" \
  node --env-file=/path/to/openai.env examples/vercel-agent/script/launch.mjs
```

Ask for something that uses several tools:

> Calculate 24 times 7, add 13 to the counter, save a note titled Recovery, and create a
> ticket titled Verify recovery. Then read the state.

The key stays in the server processes. It never reaches the browser or the saved turns.

## How it works

```mermaid
sequenceDiagram
    participant B as Browser
    participant G as Local gateway
    participant C as Turn cell
    participant M as Model
    B->>G: POST a turn ID and a prompt
    G->>C: Accept the turn
    C->>C: Save the turn and an alarm
    C-->>B: 202, the turn is durable
    C->>M: The alarm starts the agent
    M-->>C: Decision
    C->>C: Save it, then run the tool
    C->>C: Save the result with a receipt
    C-->>B: Completed conversation
```

If the host stops at any point, the alarm runs the agent again. Saved decisions and
receipts are reused, so the agent continues where it stopped. This is the rule for
every tool, trimmed from [tools.ts](tools.ts):

```ts
const cached = state.tools[key];
if (cached) {
  if (cached.request !== request) throw new Error("tool replay diverged");
  return structuredClone(cached.result);
}

const { result, ...batch } = await effect(key, request);
state.tools[key] = { name, request, input, result };
await save(batch); // The change and its receipt commit together
```

| Tool | Why repeating it is safe |
| --- | --- |
| `calculate`, `lookup`, `readState` | They change nothing, and the first answer is saved |
| `increment`, `saveNote` | The change commits together with its receipt |
| `readFile`, `listFiles`, `searchFiles` | The saved answer is returned, even after a later edit |
| `writeFile`, `editFile`, `renameFile`, `deleteFile` | The change commits with its receipt. An edit of an old version is refused |
| `createTicket` | It saves its intent, then sends a stable key. The ticket service ignores duplicates |

| File | Purpose |
| --- | --- |
| [application.ts](application.ts) | HTTP routes and the turn cell |
| [durable.ts](durable.ts) | The agent loop, its saved state and its limits |
| [conversations.ts](conversations.ts) | The cell behind the list of recent chats |
| [script/](script/) | Local gateway, launcher and the sample ticket service |
| [main.rs](main.rs) | The Rust host |

## Settings

| Variable | Use it to |
| --- | --- |
| `CELLULE_AI_HOST` | Point at the built host. Required |
| `CELLULE_AI_PROVIDER`, `CELLULE_AI_MODEL` | Choose `openai` or `fixture`, and a model that can call tools |
| `OPENAI_API_KEY`, `OPENAI_BASE_URL` | Authenticate with the provider, or use another endpoint |
| `CELLULE_AI_DEMO_PORT`, `CELLULE_AI_DEMO_DATA` | Change the port, or the directory that keeps your chats |
| `CELLULE_AI_STORE` | Select `s3` to keep state in a bucket instead of a local file |

S3 mode also needs `S3_ENDPOINT`, `CELLULE_BUCKET`, `AWS_REGION`, `AWS_ACCESS_KEY_ID`
and `AWS_SECRET_ACCESS_KEY`. Create the bucket first. If a setting is missing, the
launcher stops instead of using the local file.

## Test a change

These use stand-in models and cost nothing. The last two kill the host around each
saved step and check that nothing repeats.

```sh
npm test --prefix examples/vercel-agent
export CELLULE_AI_HOST="$PWD/target/debug/cellule-vercel-agent-example"
npm run --prefix examples/vercel-agent test:e2e
npm run --prefix examples/vercel-agent test:tools
```

`CELLULE_AI_TEST_LIVE=1` repeats them with a live model. That run is paid and needs
`CELLULE_AI_PROVIDER=openai`, `CELLULE_AI_MODEL` and `OPENAI_API_KEY`.

## Limits

- The gateway is a local demo. It has no sign-in and listens only on your machine.
  Public hosting needs authentication, TLS and rate limits.
- A model request whose answer was not saved is sent again, and can be charged again.
- Streamed text is a preview until its decision is saved.
- A turn resumes only with the model, instructions and tools that it started with. Let
  pending turns finish before you change them.
- Each turn has its own files. You cannot cancel a turn or approve a tool call.

## Learn more

- [Node.js applications](../node/README.md) shows how to package and deliver a host.
- [Filesystem agent](../filesystem-agent/README.md) shares one workspace across turns.
- [Asynchronous work](../../docs/08-asynchronous-work.md) explains alarms and retries.
- [Vercel AI SDK](https://ai-sdk.dev/docs/introduction) documents `ToolLoopAgent`.
