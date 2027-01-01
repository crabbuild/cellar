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
import xml.etree.ElementTree as ET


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


def _client(endpoint, access, secret):
    def request(method, path, body=b"", conditions=None, *, query="", limit=4096):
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
            return response.status, response.headers, response.read(limit)
    return request


def probe(endpoint, bucket, access, secret, *, versioned=False):
    """Use a fresh private bucket. Optionally require historical reads after CAS."""
    request = _client(endpoint, access, secret)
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
        if (historical.get("x-amz-version-id") != before or historical.get("ETag") != first
                or historical.get("Content-Length") != "5" or not historical.get("Last-Modified")):
            raise RuntimeError("S3 probe returned the wrong historical version")
        proof = expect("head-original", 200, request("HEAD", path, query=query), b"")
        if any(proof.get(k) != historical.get(k) for k in
               ("x-amz-version-id", "ETag", "Last-Modified", "Content-Length")):
            raise RuntimeError("S3 probe requires HEAD and GET to identify the same historical version")
    return observations


def version_inventory(endpoint, bucket, access, secret, prefix):
    """Count payload bytes after a private trial. Never export keys or version IDs."""
    if not prefix or not prefix.endswith("/"):
        raise ValueError("An isolated object prefix is required")
    request = _client(endpoint, access, secret)
    params = {"versions": "", "prefix": prefix, "max-keys": "1000"}
    markers = set()
    current = historical = total = objects = 0
    previous = None
    minimum = None
    versions = set()
    # Bound response size and inventory work even for a broken provider.
    limit = 2 * 1024 * 1024
    for page in range(1, 2049):
        query = urllib.parse.urlencode(sorted(params.items()), quote_via=urllib.parse.quote)
        status, _, body = request("GET", "/" + bucket, query=query, limit=limit + 1)
        if status != 200 or len(body) > limit:
            raise RuntimeError(f"Invalid version inventory response (HTTP {status})")
        try:
            root = ET.fromstring(body)
        except ET.ParseError:
            raise RuntimeError("Malformed version inventory") from None
        truncated = root.findtext("{*}IsTruncated")
        rows = root.findall("{*}Version")
        if (root.tag.split("}")[-1] != "ListVersionsResult"
                or root.findtext("{*}Name") != bucket or root.findtext("{*}Prefix") != prefix
                or truncated not in ("true", "false") or not 1 <= len(rows) <= 1000
                or root.find("{*}DeleteMarker") is not None or root.find("{*}CommonPrefixes") is not None):
            raise RuntimeError("Missing, deleted or out-of-scope version history")
        for row in rows:
            key = row.findtext("{*}Key", "")
            version = row.findtext("{*}VersionId", "")
            latest = row.findtext("{*}IsLatest")
            size = row.findtext("{*}Size", "")
            # S3 groups each key's versions newest first. Carry that state
            # through page boundaries, including a page split within one key.
            if key != previous:
                if previous is not None and key < previous:
                    raise RuntimeError("Version inventory moved backwards")
                if versions:
                    minimum = len(versions) if minimum is None else min(minimum, len(versions))
                versions.clear()
                previous = key
            if (not key.startswith(prefix) or key == prefix or not version or version == "null"
                    or version in versions or latest != ("false" if versions else "true")
                    or not size.isascii() or not size.isdecimal() or len(size) > 10 or int(size) == 0):
                raise RuntimeError("Invalid or duplicate object version")
            versions.add(version)
            total += 1
            if latest == "true":
                objects += 1
                current += int(size)
            else:
                historical += int(size)
        if truncated == "false":
            return dict(list_pages=page, versions=total, current_bytes=current,
                        historical_bytes=historical, historical_versions=total - objects,
                        objects=objects, min_versions=min(minimum or len(versions), len(versions)))
        marker = (root.findtext("{*}NextKeyMarker", ""), root.findtext("{*}NextVersionIdMarker", ""))
        if not marker[0].startswith(prefix) or not marker[1] or marker in markers:
            raise RuntimeError("Incomplete or repeated version inventory cursor")
        markers.add(marker)
        params.update({"key-marker": marker[0], "version-id-marker": marker[1]})
    raise RuntimeError("Version inventory page limit reached")
