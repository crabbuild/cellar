# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Exercise actual S3 conditional object operations against the private RustFS.

The object-store probe is independent of Cellule restore/acknowledgement proofs.
Only the Python standard library is required. Never serialize credentials.
"""

import datetime
import hashlib
import hmac
import time
import urllib.error
import urllib.parse
import urllib.request


def wait_store_ready(endpoint):
    deadline = time.monotonic() + 60
    while True:
        try:
            with urllib.request.urlopen(endpoint + "/health/ready", timeout=2) as response:
                if response.status == 200:
                    return
        except urllib.error.HTTPError as error:
            error.close()
        except OSError:
            pass
        if time.monotonic() >= deadline:
            raise RuntimeError("RustFS readiness failed; retain this run for inspection")
        time.sleep(0.5)


def probe(endpoint, bucket, access, secret, *, versioned=False):
    """Use a fresh private bucket. Optionally require historical reads after CAS."""
    def request(method, path, body=b"", conditions=None, *, query=""):
        timestamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        date = timestamp[:8]
        digest = hashlib.sha256(body).hexdigest()
        headers = {
            "host": urllib.parse.urlsplit(endpoint).netloc,
            "x-amz-content-sha256": digest, "x-amz-date": timestamp,
            **(conditions or {}),
        }
        names = sorted(headers)
        signed = ";".join(names)
        canonical_headers = "".join(name + ":" + headers[name] + "\n" for name in names)
        canonical = f"{method}\n{path}\n{query}\n{canonical_headers}\n{signed}\n{digest}"
        scope = date + "/us-east-1/s3/aws4_request"
        message = f"AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"
        key = ("AWS4" + secret).encode()
        for component in (date, "us-east-1", "s3", "aws4_request"):
            key = hmac.new(key, component.encode(), hashlib.sha256).digest()
        signature = hmac.new(key, message.encode(), hashlib.sha256).hexdigest()
        headers["authorization"] = (
            f"AWS4-HMAC-SHA256 Credential={access}/{scope}, "
            f"SignedHeaders={signed}, Signature={signature}"
        )
        url = endpoint + path + ("?" + query if query else "")
        req = urllib.request.Request(url, data=body, method=method, headers=headers)
        try:
            response = urllib.request.urlopen(req, timeout=10)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            return response.status, response.headers, response.read(4096)

    observations = []

    def expect(name, expected, response, body=None):
        status, headers, actual = response
        observations.append({"operation": name, "status": status})
        if status != expected or (body is not None and actual != body):
            raise RuntimeError(f"S3 probe {name} failed: expected HTTP {expected}, observed {status}")
        return headers

    expect("create-bucket", 200, request("PUT", "/" + bucket))
    if versioned:
        xml = (b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
               b'<Status>Enabled</Status></VersioningConfiguration>')
        expect("enable-versioning", 200, request("PUT", "/" + bucket, xml, query="versioning="))
    path = "/" + bucket + "/conditional-probe"
    created = expect("create-only", 200, request("PUT", path, b"first", {"if-none-match": "*"}))
    first = created.get("ETag")
    if not first:
        raise RuntimeError("S3 did not return the initial ETag")
    expect("get-matching", 200, request("GET", path, conditions={"if-match": first}), b"first")
    expect("refuse-overwrite", 412, request("PUT", path, b"wrong", {"if-none-match": "*"}))
    replaced = expect("compare-and-swap", 200, request("PUT", path, b"second", {"if-match": first}))
    second = replaced.get("ETag")
    if not second or second == first:
        raise RuntimeError("S3 did not return a changed ETag")
    expect("refuse-stale-cas", 412, request("PUT", path, b"wrong", {"if-match": first}))
    current = expect("read-after-cas", 200, request("GET", path, conditions={"if-match": second}), b"second")
    if versioned:
        before, after = (headers.get("x-amz-version-id") for headers in (created, replaced))
        if not before or not after or "null" in (before, after) or before == after:
            raise RuntimeError("S3 probe requires distinct object versions")
        head = expect("head-after-cas", 200, request("HEAD", path), b"")
        if (current.get("x-amz-version-id") != after or current.get("ETag") != second
                or current.get("Content-Length") != "6" or not current.get("Last-Modified")
                or any(head.get(k) != current.get(k) for k in
                       ("x-amz-version-id", "ETag", "Last-Modified", "Content-Length"))):
            raise RuntimeError("S3 probe requires HEAD and GET to identify the same current version")
        query = "versionId=" + urllib.parse.quote(before, safe="")
        historical = expect("read-original", 200, request("GET", path, query=query), b"first")
        if historical.get("x-amz-version-id") != before or historical.get("ETag") != first:
            raise RuntimeError("S3 probe returned the wrong historical version")
    return observations
