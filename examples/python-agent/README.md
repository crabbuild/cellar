<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Durable Python agent

Run a [PydanticAI](https://ai.pydantic.dev/) agent that continues after a crash. A cell
saves each model decision, tool result and file, and an alarm starts the next step.

[Python guide](../../crates/cellule-python/README.md) · [Agent with sessions](../filesystem-agent/README.md) · [Vercel AI SDK agent](../vercel-agent/README.md) · [app.py](app.py)

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Agent cell
    participant M as Model
    C->>A: POST /agents/coffee
    A->>A: Save the request and an alarm
    A-->>C: 202, the task is durable
    A->>M: Alarm, send the conversation
    M-->>A: Call save_note
    A->>A: Save the decision and an alarm
    Note over A: Crash, then the next host continues here
    A->>A: Alarm, save the note with its receipt
    A->>M: Send the tool result
    M-->>A: Final answer
    A->>A: Save the answer, clear the alarm
```

## Run it

You need the [CPython 3.14 setup](../python/README.md#run-it). The `demo` model is a
stand-in that needs no credentials. From the repository root:

```sh
export PYO3_PYTHON="$(command -v python3.14)"
"$PYO3_PYTHON" -m venv examples/python-agent/.venv
examples/python-agent/.venv/bin/python -m pip install --require-hashes \
  --only-binary :all: -r examples/python-agent/requirements.lock
export CELLULE_PYTHON_SITE_PACKAGES="$(examples/python-agent/.venv/bin/python -c \
  'import sysconfig; print(sysconfig.get_path("purelib"))')"
export CELLULE_AGENT_MODEL=demo
cargo run --locked -p cellule --bin cellule -- \
  dev examples/python-agent/project.json --no-watch
```

## Try it

When it prints `ready`, open a second terminal:

```sh
curl -sS -X POST http://127.0.0.1:9876/agents/coffee \
  -d '{"prompt":"Remember that our team prefers coffee without sugar"}'
# {"accepted":true,"agent":"coffee"}

sleep 3
curl -sS http://127.0.0.1:9876/agents/coffee
# {"phase":"complete","steps":3, ...
#  "answer":"Saved note: Remember that our team prefers coffee without sugar", ...}
```

| Then send | You get |
| --- | --- |
| The same `POST` again | The same 202. The work does not start twice. |
| A `POST` with another prompt | 409. One name holds one task. |
| A prompt that starts with `files:`, to a new name | Files written, read, searched, edited, renamed and deleted in the cell |
| `DELETE /agents/NAME` | A running task stops. It ignores a model reply that arrives later. |

Now stop the server in the middle of a task:

```sh
curl -sS -X POST http://127.0.0.1:9876/agents/slow \
  -d '{"prompt":"Remember the launch","step_delay_ms":10000}'
```

Wait until `GET /agents/slow` reports `"phase":"tools"`, press Ctrl-C, and start the
server again. The saved alarm finishes the task. Do not add `--clean`, which deletes it.

## Use a real model

```sh
export CELLULE_AGENT_MODEL=gpt-4.1-mini
read -r -s OPENAI_API_KEY
export OPENAI_API_KEY
```

Then start the server as before. **This sends prompts, notes and file contents to
OpenAI, and it costs money.** The key stays in the process. It is never written to a
cell or a package.

## The key code

A tool does nothing when the model calls it, so the cell can save the decision before it
acts, from [app.py](app.py):

```python
@agent.tool_plain
async def save_note(text: Annotated[str, Field(min_length=1, max_length=1000)]) -> str:
    """Save a note in this agent's durable notebook."""
    # No side effect here. Cellule commits the intent before executing it.
    raise CallDeferred
```

Every step ends in one commit of the conversation, the tool result, its receipt and the
next alarm. `sync` then waits until that commit is durable:

```python
batch = dict(checks={"agent": snapshot}, puts={"agent": state},
             alarm_at_ms=state["next_at"], **effects)
await ctx.storage.apply(**batch)
await ctx.storage.sync()
```

## How it works

- **Nothing lives only in memory.** Each alarm reads the saved phase, does one step, and
  saves the next one. Any host can run it.
- **A tool takes effect once.** Its effect and its receipt commit together, so a repeated
  alarm finds the receipt.
- **A model call can repeat.** A crash during the call loses the answer, and the next
  attempt pays for it again. Attempts, steps and saved history have limits at the top of
  `app.py`. They are not a spending limit.
- **Files belong to the cell.** The tools use `ctx.fs`, so an edit commits with its
  receipt. An edit names the version that it read, and is refused if the file changed.
- **A release can strand a task.** Each task is bound to its model, instructions and tool
  schemas. If you change one, the alarm of a running task fails. Let tasks finish first.

## Test it

Keep the variables from above:

```sh
cargo build --locked -p cellule --bin cellule
PYTHONPATH="$CELLULE_PYTHON_SITE_PACKAGES" "$PYO3_PYTHON" -B examples/python-agent/test_app.py
python3 examples/python-agent/smoke.py --cellule target/debug/cellule
# PASS PydanticAI: deferred tools, durable restart, receipts, ...
```

The first test injects failures and lost replies around each commit. The second replaces
a real process in the middle of a task.

## Package it

This needs [`uv`](https://docs.astral.sh/uv/). It builds the executable with its own
CPython and wheels:

```sh
export PY_ROOT="$HOME/Workspace/cellule-python"
mkdir -p "$PY_ROOT"
python3 examples/python-agent/package.py --profile release \
  --prefix "$PY_ROOT/agent-env-v1" --output "$PY_ROOT/agent-v1"
```

[Package an environment](../../tools/python/README.md#package-an-environment) explains
how to publish and install it. This drill kills the packaged host during file work,
erases its disk, and lets a new node finish the task:

```sh
CELLULE_PYTHON_AGENT_PACKAGE="$PY_ROOT/agent-v1" cargo test --locked -p cellule-python \
  --features embed --test agent_filesystem -- --ignored --nocapture
```

## Adapt it

| Change | Where | Keep this rule |
| --- | --- | --- |
| Task input | `Start` | Validate before you save. One name is one request. |
| Instructions and tools | `make_agent` | A tool only raises `CallDeferred` |
| Provider | `model_step` | Set a timeout, and close the client before you return |
| Tools that change the cell | The `tools` phase in `DurableAgent.alarm` | Commit the effect, its receipt and the next alarm together |
| Email, payments and other services | A phase of your own | Save the intent first, then send a stable idempotency key that the service accepts |
| Access | The module's `fetch` | The example checks nobody. Verify the caller, and put the tenant in the agent name. |
| Supervision | The module's `/health` route | Keep the [instance header](../../tools/python/README.md#process-supervision), or `cellule supervise` restarts a healthy host |
