# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Exercise the real gateway and container against Wrangler or a deployed Worker."""
import argparse
import base64
import json
import os
import time
from pathlib import Path
from secrets import token_hex
from urllib.error import HTTPError
from urllib.request import Request, urlopen


def client(base, token, profile):
    url = f"{base}/v1/sandboxes/cellule-{token_hex(16)}"
    headers = {
        'Authorization': f"Bearer {token}",
        'X-Cellule-Profile': profile,
        'X-Cellule-Proof': token_hex(32),
        'Content-Type': 'application/json',
        # Cloudflare bot filtering refuses urllib's default user agent.
        'User-Agent': 'cellule-gateway-smoke/1',
    }

    def call(method='GET', body=None, command=False, **override):
        if body is not None:
            body = json.dumps(body).encode()
        request = Request(url + ('/exec' if command else ''), data=body, headers={**headers, **override}, method=method)
        try:
            with urlopen(request, timeout=15) as reply:
                return reply.status, json.loads(reply.read() or 'null')
        except HTTPError as error:
            return error.code, json.loads(error.read())

    return call


def until(call, state, timeout=60):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        attempt = call()
        if attempt[0] == 200 and attempt[1]['state'] == state:
            return
        time.sleep(0.2)
    raise AssertionError((state, attempt))



def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--url", help="deployed Worker URL; defaults to local Wrangler")
    parser.add_argument("--profile", default="cellule-python-v1")
    args = parser.parse_args()
    token = os.environ["CELLULE_GATEWAY_TOKEN"]
    base = (args.url or f"http://localhost:{args.port}").rstrip('/')
    options = {'lifetime_ms': 60_000, 'env': {}, 'labels': {}, 'entrypoint': None, 'internet': False}
    call = client(base, token, args.profile)
    try:
        assert call(Authorization='Bearer wrong')[0] == 401
        assert call('POST', {**options, 'internet': True}) == (400, {'error': 'invalid_input'})
        assert call() == (404, {'error': 'unknown_sandbox'})
        started = call('POST', options)
        assert started[0] == 201, started
        until(call, 'running')
        assert call('POST', options)[0] == 409
        output = call('POST', {'cmd': ['/usr/local/bin/python3', '-c',
            "import sys; sys.stdout.buffer.write(sys.stdin.buffer.read()); sys.stderr.write('error'); sys.exit(7)"],
            'stdin': 'AP8q', 'max_bytes': 8, 'timeout_ms': 4000}, True)
        assert output == (200, {'stdout': 'AP8q', 'stderr': 'ZXJyb3I=', 'exit_code': 7}), output
        helper = (Path(__file__).resolve().parents[2] / "crates/cellule-container/vercel/helper.py").read_text()
        data = {'format': 1, 'operation': 'write', 'path': '/tmp/cellule-é.bin', 'data': 'AP8q', 'mode': 384}
        written = call('POST', {'cmd': ['/usr/local/bin/python3', '-I', '-c', helper],
            'stdin': base64.b64encode(json.dumps(data).encode()).decode(),
            'max_bytes': 1024, 'timeout_ms': 4000}, True)
        assert written[0] == 200 and written[1]['exit_code'] == 0, written
        read = call('POST', {'cmd': ['/bin/cat', data['path']], 'max_bytes': 3, 'timeout_ms': 4000}, True)
        assert read == (200, {'stdout': 'AP8q', 'stderr': '', 'exit_code': 0}), read
        assert call('POST', {'cmd': ['/bin/cat', data['path']], 'max_bytes': 2, 'timeout_ms': 4000}, True)[0] == 502
        assert call('POST', {'cmd': ['/bin/sleep', '3'], 'max_bytes': 0, 'timeout_ms': 100}, True)[0] == 502
        assert call('DELETE')[0] == 204
        until(call, 'destroyed')
        assert call('POST', options)[0] == 409
    finally:
        call('DELETE')

    expiry = client(base, token, args.profile)
    try:
        assert expiry('POST', {**options, 'lifetime_ms': 2000})[0] == 201
        until(expiry, 'destroyed', timeout=25)
    finally:
        expiry('DELETE')

    print(f'Cloudflare gateway smoke passed against {base}')


if __name__ == "__main__":
    main()
