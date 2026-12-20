<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# TypeScript counter on embedded V8

Bundle TypeScript cells and an npm package into one Rust executable.

[TypeScript SDK](../../packages/cellar-sdk/README.md) · [Host setup](../../crates/cellar-javascript/README.md) · [Node.js version](../node/README.md)

```mermaid
flowchart LR
    ts["app.ts and zod"] -->|"npm run build"| bundle["app.bundle.js"]
    bundle -->|"cargo build"| host["Rust executable with V8"]
    client["curl /alice"] --> host
    host --> cell["Counter cell: alice"]
```

## Run it

You need Node 24 or later to build the bundle. Serving does not use Node.

```sh
npm ci --prefix tools/javascript --ignore-scripts
npm ci --prefix examples/javascript --ignore-scripts
npm run --prefix examples/javascript build
cargo run --locked -p cellar-main --bin cellar -- dev examples/javascript/project.json --no-watch
```

## Try it

When it prints `ready`, open a second terminal. The path names the cell, and the body
is the amount to add:

```sh
curl -X POST -d 3 http://127.0.0.1:9876/alice
# {"count":3}

curl http://127.0.0.1:9876/alice
# {"count":3}

# Another name is another cell, with its own database.
curl http://127.0.0.1:9876/bob
# {"count":0}
```

Stop the server with Ctrl-C and start it again: `alice` keeps its count. Add `--clean`
to start from zero.

## The key code

The cell changes its count only if nobody else changed it first, from
[app.ts](app.ts):

```ts
const snapshot = await ctx.storage.read("count");
const count = snapshot.present ? z.number().parse(snapshot.value) : 0;
if (req.method === "POST") {
  const amount = Amount.parse(req.json());
  await ctx.storage.apply({ checks: { count: snapshot }, puts: { count: count + amount } });
}
```

## How it works

- `npm run build` checks the types, then writes one file that contains your code, the
  SDK helpers and Zod. After a change to `app.ts`, build it and restart the server.
- [main.rs](main.rs) embeds that file and registers `fetch` and `Counter`.
  [project.json](project.json) maps the `COUNTERS` binding to the class, and sets
  `"javascript": true` to allow the engine.
- Zod throws for an amount outside 1 to 100. The handler does not catch it, so the
  client gets status 500 and the count stays the same.

To deploy the executable, follow [packaging](../../docs/12-packaging-deployment.md).
For an npm package that needs Node, use the [Node.js version](../node/README.md).
