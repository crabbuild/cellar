<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Hello

The smallest Cellule application: one Rust function that answers an HTTP request.

## Run it

```sh
cargo run -p cellule --bin cellule --locked -- \
  dev examples/hello/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
curl -sS http://127.0.0.1:9876/hello
# {"hello":"Cellule","language":"Rust"}

# Any other method returns status 405.
curl -sS -X POST http://127.0.0.1:9876/hello
# {"error":"use GET"}
```

## The key code

The whole handler, from [main.rs](main.rs):

```rust
pub fn fetch(context: &Context, request: Request) -> Result<Output> {
    support::method(&request, &["GET"])?;
    support::json(
        context,
        serde_json::json!({
            "hello": "Cellule",
            "language": "Rust",
        }),
    )
}
```

## How it works

- The [project file](project.json) names the Cargo binary to build and the script
  to run in it, `native-hello`.
- The [shared host](../main.rs) registers an application for that script name and
  version, and sends `/hello` to this function.
- The handler is stateless. Its `Context` opens bindings, but it has no storage.
- [`support`](../support/mod.rs) holds the small HTTP helpers that the examples
  share. Your application can build a `Response` itself.

## Adapt it

| To | Continue with |
| --- | --- |
| Keep data between requests | [Counter](../counter/README.md) |
| Read URLs, headers and bodies | [Web primitives](../webapi/README.md), [bodies](../body/README.md) |
| Start your own package | [Native counter](../native-counter/README.md), which has its own `main` |

The [SDK guide](../../docs/05-sdk-and-lifetimes.md) explains contexts, invocations
and outputs.
