<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Web primitives

Parse a URL, build headers and hash a value with the SDK's web types and an
ordinary Rust crate.

## Run it

```sh
cargo run -p cellule --bin cellule --locked -- \
  dev examples/webapi/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
# The path in the reply leaves out the query string.
curl -sS 'http://127.0.0.1:9876/webapi?name=cellule'
# {"header":"rust","pathname":"/webapi","sha256":"c9c8eb8fa9d1b03bcf0b61ac478a66ed91a224bde86ade4297065c0d3cc5b3ca"}

# The same digest from your shell.
printf cellule | shasum -a 256
# c9c8eb8fa9d1b03bcf0b61ac478a66ed91a224bde86ade4297065c0d3cc5b3ca  -
```

## The key code

The whole handler, from [main.rs](main.rs):

```rust
pub fn fetch(context: &Context, request: Request) -> Result<Output> {
    support::method(&request, &["GET"])?;
    let url = request.parsed_url()?;
    let headers = Headers::from_pairs([("x-example", "rust")])?;
    support::json(
        context,
        serde_json::json!({
            "pathname": url.pathname(),
            "header": headers.get("x-example")?,
            "sha256": format!("{:x}", Sha256::digest(b"cellule")),
        }),
    )
}
```

## How it works

- `request.parsed_url()` returns a `Url` that follows the WHATWG rules browsers use.
- `Headers` ignores the case of a name and refuses invalid names and values.
- `Sha256` comes from the `sha2` crate. Handlers compile into your executable, so
  they call ordinary Rust libraries. No JavaScript engine is involved.

## Adapt it

| Concern | Change |
| --- | --- |
| Client headers | Read them with `request.header_list()`, and treat every value as untrusted. |
| Large bodies | Stream them instead of collecting them. See [bodies](../body/README.md). |
| Slow work | Move it out of the request. A handler holds its request slot until it finishes. See [background work](../async/README.md). |

The [SDK guide](../../docs/05-sdk-and-lifetimes.md) covers handlers, and
[`cellule-native`](../../crates/cellule-native/README.md) owns the web types.
