<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Modal sandbox gateway

The Modal app that lets Cellar start Modal Sandboxes. Deploy it once, then point the
[Modal provider](../../crates/cellar-container/modal.md) at its URL.

```mermaid
flowchart LR
    Host["Cellar host"] -->|"HTTPS and bearer secret"| Gateway["Gateway function"]
    Gateway --> Dict["Modal Dict, one reservation per name"]
    Gateway --> Sandbox["Modal Sandbox"]
```

It shows how to keep the gateway's credential out of the sandbox, and how to make sure
that a lost reply never creates a second sandbox.

## Try it locally

The tests replace Modal with a stand-in, so they need no account:

```sh
cd examples/modal-sandbox-gateway
python3 -m venv .venv
.venv/bin/pip install modal==1.7.0 fastapi==0.165.0 httpx
.venv/bin/python -m unittest discover -p 'test_*.py'
```

## Deploy it

This creates billable resources.

1. Sign in with the Modal CLI. Create a
   [Modal Secret](https://modal.com/docs/guide/secrets) named `cellar-sandbox-gateway`
   that holds a long random `CELLAR_GATEWAY_TOKEN`.
2. Review the constants at the top of [gateway.py](gateway.py): the profile, the
   sandbox image and the internet policy, which blocks access by default.
3. Deploy:

   ```sh
   cd examples/modal-sandbox-gateway
   .venv/bin/modal deploy gateway.py
   ```

4. Give your Cellar host the printed URL with a trailing slash, the same secret and the
   profile `cellar-modal-python-v1`. The
   [provider guide](../../crates/cellar-container/modal.md#configure-it) has the Rust
   code.

## How it works

- The gateway reserves the name in a Modal Dict before it creates the sandbox. A name
  works once.
- Tags on the sandbox record which Cellar binding owns it. If the create reply is lost,
  a later inspection finds the sandbox by name and checks those tags.
- `create_unresolved` means that the reservation exists but Modal knows no such
  sandbox. The gateway does not create another one.
- Every sandbox has a maximum lifetime, so a forgotten one stops by itself.

| Request | Purpose |
| --- | --- |
| `POST`, `GET`, `DELETE` `/v1/sandboxes/<name>` | Start, inspect or destroy |
| `POST` `/v1/sandboxes/<name>/exec` | Run a command and collect its output |

Each request carries the bearer secret, `X-Cellar-Profile` and `X-Cellar-Proof`.
Commands and deletion also name the exact sandbox in `X-Cellar-Resource`.

## Limits

- Commands return bounded output. There are no interactive processes, ports, snapshots
  or other users.
- Keep the app and its Dict deployed while any Cellar binding uses them.
- Deploy image or policy changes as a separate app with a new profile.

Modal documents the
[Sandbox API](https://modal.com/docs/sdk/py/latest/Sandbox).
