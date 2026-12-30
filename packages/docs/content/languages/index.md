# Languages and runtimes

Write handlers in Rust, Python, TypeScript or JavaScript. Compare the same counter in all four languages.

Cellule handles routing, activation and durability in the native host. TypeScript compiles to JavaScript before it runs.

| Path | Packaging boundary | Best starting point |
| --- | --- | --- |
| [Rust](rust.md) | Compiled application and registered factories | [Native counter](../../../../examples/native-counter/README.md) |
| [Python](python.md) | Embedded CPython and verified dependency environment | [FastAPI orders](../../../../examples/python-fastapi/README.md) |
| [TypeScript](../../../cellule-sdk/README.md) | Compile to JavaScript for embedded V8 or Node.js | [TypeScript counter](../../../../examples/javascript/README.md) |
| [JavaScript](javascript.md) | Embedded V8 bundle or Node.js process | [JavaScript counter](../../../../examples/bindings/README.md#javascript-on-nodejs) |
| [Workers compatibility](../../../cellule-cloudflare/README.md) | Experimental subset over a native Cellule host | [Compatibility profiles](../../../../crates/cellule-container/compatibility.md) |

## Compare the same task

The [bindings walkthrough](../../../../examples/bindings/README.md) compares aliases, identities and persistent state in four languages. The [streaming lab](../../../../examples/streaming/README.md) demonstrates SSE and WebSockets. Run either to see where a common behavior has different syntax.

Check the adapter reference for each feature. Similar method names do not prove identical callback support or shared-group qualification. The [guest operation layer](../../../../crates/cellule-guest/README.md) explains how Python and JavaScript calls cross the host boundary.

## Read the same write in four languages

Each [counter example](https://cellule.dev/docs/languages/#example-code) accepts a POST that increments by one. The implementations share an upper bound of 9,007,199,254,740,991 so the value can make a round trip through JavaScript. Trace the interval between reading a value and deciding to persist its replacement.

| Handler | Where the check happens | What the caller can conclude |
| --- | --- | --- |
| Rust | The read, upper bound and put run inside `transaction_sync` | Returning `None` at the limit leaves the previous count intact |
| Python | The saved snapshot is supplied to `storage.apply` | A definite conflict means this checked increment failed |
| TypeScript | The native batch compares `checks.count` and applies `puts.count` atomically | A stale snapshot cannot overwrite the newer count |
| JavaScript | The same batch runs through the JavaScript SDK | The handler returns 409 only for a known conflict or a counter at its limit |

Suppose two POSTs read 12 and both compute 13. With a checked write, the second writer cannot silently replace the first writer’s 13 with its own 13 using the original snapshot. The caller still needs to decide what to do with a definite conflict.

If the connection closes after a commit, the result is ambiguous. Compare the [Python receipt example](python.md#run-the-python-counter) before adding automatic retries.

## Test one adapter at a time

Start a host from the [bindings instructions](../../../../examples/bindings/README.md). Keep the host on its default port. Run this probe against each adapter from a second terminal. It creates a distinct name, mutates one class and checks the result through two more bindings.

```python
import json
import uuid
from urllib.request import Request, urlopen

name = uuid.uuid4().hex

def call(binding, method="GET"):
    url = f"http://127.0.0.1:9876/bindings/{binding}/{name}"
    with urlopen(Request(url, method=method), timeout=10) as response:
        return json.load(response)

written = call("COUNTERS", "POST")
alias = call("COUNTER_ALIAS")
other = call("OTHER_COUNTERS")
assert written["count"] == alias["count"] == 1
assert written["class"] == alias["class"] == "Counter"
assert other["class"] == "OtherCounter" and other["count"] == 0
print(name, "passed")
```

If the alias returns 0, compare the configured class and name before investigating persistence. If the second class returns 1, inspect the mapping for an accidental alias. This test checks observable behavior within each project. Each example owns its own development data directory.
