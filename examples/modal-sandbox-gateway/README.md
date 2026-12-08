<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Cellar Modal sandbox gateway

This Modal app exposes an authenticated control endpoint for the
[Cellar Modal provider](../../crates/cellar-container/modal.md). Its gateway
runs separately from the Linux sandboxes it creates. Modal holds the gateway
secret on the control function and the sandbox image contains Python 3.

Install `modal==1.7.0` and `fastapi==0.165.0` in a Python environment and
sign into Modal. Create a Modal Secret named `cellar-sandbox-gateway` with a
high-entropy `CELLAR_GATEWAY_TOKEN`, then run `modal deploy gateway.py` from
this directory. Use the deployed HTTPS function URL and its profile
`cellar-modal-python-v1` in the Cellar host configuration.

The example uses a dedicated named Modal Dict for allocation reservations.
Keep that Dict and the deployed app available while Cellar retains active
bindings. Provider expiry limits the time that an orphan can continue running.
Set a distinct app and profile for image or policy changes.

Run `python3 -m unittest discover -p 'test_*.py'` with the example's Python
dependencies and `httpx` installed to exercise the gateway protocol locally.

See the [Modal Python sandbox reference](https://modal.com/docs/sdk/py/latest/Sandbox).
