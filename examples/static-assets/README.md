<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Static assets

Package files with your application, and choose which requests your code sees first.

## Run it

```sh
cargo run -p cellule --bin cellule --locked -- \
  dev examples/static-assets/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
# Cellule answers with the file. Your code does not run.
curl -sS http://127.0.0.1:9876/ | grep '<h1>'
# <h1>Assets served by Cellule</h1>

# Your handler runs, and reads the same file through its binding.
curl -sS http://127.0.0.1:9876/assets-binding/index.html | grep '<h1>'
# <h1>Assets served by Cellule</h1>
```

## The key code

The [project file](project.json) names the directory, the binding and the routes
that run your code first:

```json
{
  "primary": {
    "assets": {
      "directory": "assets",
      "binding": "ASSETS",
      "run_worker_first": ["/assets-binding/*"]
    }
  }
}
```

The handler changes the path, then fetches the file, from
[examples/main.rs](../main.rs):

```rust
let mut request = request;
let mut url = url;
url.set_path("/");
request.url = url.into();
Ok(Output::Http(
    context.assets("ASSETS")?.fetch(&context, request).await?,
))
```

## How it works

| Request | Answered by |
| --- | --- |
| `GET` or `HEAD` for a path that has a file | The file |
| Any path under `/assets-binding/` | Your handler, because `run_worker_first` lists it |
| Everything else | Your handler |

## Adapt it

| Concern | Change |
| --- | --- |
| Private files | Cellule serves assets to anyone. List the path in `run_worker_first`, check the caller, then fetch the file. |
| Single-page apps | Set `not_found_handling` to `single-page-application`, so unknown paths return `index.html`. |
| Headers and redirects | Add a `_headers` or a `_redirects` file to the directory. |
| Releases | `cellule build` copies the files into the package and records their digests. |

Next: [packaging and deployment](../../docs/12-packaging-deployment.md).
