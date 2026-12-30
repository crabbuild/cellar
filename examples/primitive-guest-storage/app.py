# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import asyncio
import re
from json import dumps
from urllib.parse import urlsplit

from cellule import Request, Response, SDKError, StreamingResponse


MAX_SAFE_INTEGER = 2**53 - 1
MARKER = "storage-marker"
CHECKPOINT = "lifecycle-checkpoint"
NEIGHBOR = "lifecycle-neighbor"
FORBIDDEN = "lifecycle-forbidden"
PROFILE = "lifecycle-profile"
ALARM_PROBE = "alarm-probe"
SQL_NEIGHBOR_PREFIX = "/sql-retry/neighbor/"
QUEUE_PREFIX = "/queue-retry/"
QUEUE_NEIGHBOR_PREFIX = "/queue-retry/neighbor/"
QUEUE_PUBLISHED = "queue-retry/published"
QUEUE_DELIVERIES = "queue-retry/deliveries"
QUEUE_SETTLEMENTS = ("ack", "retry", "batch")
# Each guest queue's publishing and recording cell owns the queue's binding.
QUEUE_BINDINGS = {"one": "QUEUE", "two": "QUEUE_NEIGHBOR"}
QUEUE_OWNERS = {"primitive-guest-q0": "one", "primitive-guest-q1": "two"}

# The fixture arms one held callback on the process serving this cell.
_held = None
_profile_release = None


async def sql_binding(request, ctx, *, neighbor=False):
    database = ctx.sql("DB_NEIGHBOR" if neighbor else "DB")
    prefix = SQL_NEIGHBOR_PREFIX if neighbor else "/sql-retry/"
    route = request.method, request.path
    if route == ("POST", prefix + "setup"):
        await database.query("CREATE TABLE guest_operations (id TEXT PRIMARY KEY, delta INTEGER, result INTEGER)")
        return Response.json({"ready": True})
    if route == ("GET", prefix + "state"):
        selected = await database.query("SELECT id, delta, result FROM guest_operations ORDER BY id")
        return Response.json(selected["results"])
    if route != ("POST", prefix + "write"):
        return Response.json({"error": "unknown SQL operation"}, status=404)
    try:
        operation = await request.json()
    except ValueError:
        return Response.json({"error": "invalid SQL operation"}, status=400)
    if not isinstance(operation, dict):
        return Response.json({"error": "invalid SQL operation"}, status=400)
    identity, delta = operation.get("id"), operation.get("delta")
    if (not isinstance(identity, str) or not re.fullmatch(r"[a-z0-9-]{1,64}", identity)
            or type(delta) is not int or not 1 <= delta <= 100):
        return Response.json({"error": "invalid SQL operation"}, status=400)
    inserted = await database.query(
        "INSERT OR IGNORE INTO guest_operations SELECT ?, ?, COALESCE(SUM(delta), 0) + ? FROM guest_operations "
        "RETURNING id, delta, result", [identity, delta, delta],
    )
    if inserted["results"]:
        return Response.json(inserted["results"][0])
    selected = await database.query("SELECT id, delta, result FROM guest_operations WHERE id=?", [identity])
    if not selected["results"] or selected["results"][0]["delta"] != delta:
        return Response.json({"error": "operation identity conflict"}, status=409)
    return Response.json(selected["results"][0])


def queue_records(snapshot):
    if not snapshot.present:
        return []
    if not isinstance(snapshot.value, list):
        raise ValueError("invalid stored Queue retry records")
    return snapshot.value


def delivery_keys(batch):
    if not isinstance(batch, list) or not all(isinstance(delivery, dict) for delivery in batch):
        raise ValueError("invalid Queue delivery batch")
    fields = ("message", "id", "attempts", "timestamp_ms", "decision")
    return [tuple(delivery.get(field) for field in fields) for delivery in batch]


async def queue_cell(request, ctx):
    """The publishing and recording cell of one guest queue.

    A replayed publish returns its record and never sends again. Publishes and
    delivery records use separate keys, so a delivery can record while a
    publish is in flight.
    """
    binding = QUEUE_BINDINGS.get(ctx.identity.name if ctx.identity is not None else None)
    if binding is None:
        return Response.json({"error": "unknown Queue retry cell"}, status=404)
    storage = ctx.storage
    route = request.method, request.path.removeprefix(QUEUE_PREFIX)
    if route == ("GET", "state"):
        values = await storage.read_json_many([QUEUE_PUBLISHED, QUEUE_DELIVERIES])
        return Response.json({
            "published": queue_records(values[QUEUE_PUBLISHED]),
            "deliveries": queue_records(values[QUEUE_DELIVERIES]),
        })
    key = {("POST", "publish"): QUEUE_PUBLISHED, ("POST", "deliveries"): QUEUE_DELIVERIES}.get(route)
    if key is None:
        return Response.json({"error": "unknown Queue operation"}, status=404)
    try:
        operation = await request.json()
    except ValueError:
        return Response.json({"error": "invalid Queue operation"}, status=400)
    snapshot = await storage.read_json(key)
    recorded = queue_records(snapshot)
    if key == QUEUE_PUBLISHED:
        if (not isinstance(operation, dict) or not isinstance(operation.get("id"), str)
                or not re.fullmatch(r"[a-z0-9-]{1,64}", operation["id"])
                or operation.get("settle") not in QUEUE_SETTLEMENTS):
            return Response.json({"error": "invalid Queue operation"}, status=400)
        identity, settle = operation["id"], operation["settle"]
        original = next((published for published in recorded if published.get("id") == identity), None)
        if original is not None:
            if original.get("settle") != settle:
                return Response.json({"error": "operation identity conflict"}, status=409)
            return Response.json(original)
        # The receipt observer rebuilds this exact body.
        await ctx.queue(binding).send({"id": identity, "settle": settle})
        record = {"id": identity, "settle": settle}
    else:
        # A redelivered callback records its batch once, keyed by the first member.
        keys = delivery_keys(operation)
        if not keys:
            return Response.json({"error": "invalid Queue delivery"}, status=400)
        original = next((batch for batch in recorded if delivery_keys(batch)[0] == keys[0]), None)
        if original is not None:
            if delivery_keys(original) != keys:
                return Response.json({"error": "delivery identity conflict"}, status=409)
            return Response.json(original)
        record = operation
    await storage.apply(checks={key: snapshot}, puts={key: [*recorded, record]})
    await storage.sync()
    return Response.json(record)


async def lifecycle_cell(request, ctx):
    global _held, _profile_release
    route = request.method, request.path
    storage = ctx.storage
    if route == ("POST", "/lifecycle/hold"):
        previous = await storage.read_json(CHECKPOINT)
        if previous.present or _held is not None:
            return Response.json({"error": "lifecycle checkpoint already used"}, status=409)
        await storage.apply(checks={CHECKPOINT: previous}, puts={CHECKPOINT: "held"})
        await storage.sync()
        _held = (asyncio.current_task(), ctx)
        await asyncio.Event().wait()
        raise AssertionError("held callback completed without cancellation")
    if route == ("POST", "/lifecycle/neighbor"):
        values = await storage.read_json_many([CHECKPOINT, NEIGHBOR])
        marker, neighbor = values[CHECKPOINT], values[NEIGHBOR]
        if marker.value != "held" or neighbor.present:
            return Response.json({"error": "expected a parked writer and no neighbor"}, status=409)
        await storage.apply(checks={CHECKPOINT: marker, NEIGHBOR: neighbor},
                            puts={NEIGHBOR: "published"})
        await storage.sync()
        return Response.json(marker.value)
    if route == ("POST", "/lifecycle/profile"):
        original = await storage.read_json(PROFILE)
        if original.present:
            return Response.json({"error": "profile already used"}, status=409)
        await storage.apply(checks={PROFILE: original}, puts={PROFILE: "parked"})
        await storage.sync()
        release = asyncio.Event()
        _profile_release = release
        try:
            await release.wait()
        finally:
            _profile_release = None
        await storage.put_json(PROFILE, "resumed")
        return Response.json("resumed")
    if route == ("GET", "/lifecycle/profile"):
        return Response.json((await storage.read_json(PROFILE)).value)
    if route == ("GET", "/lifecycle/state"):
        values = await storage.read_json_many([CHECKPOINT, NEIGHBOR, FORBIDDEN])
        return Response.json({
            "checkpoint": values[CHECKPOINT].value,
            "neighbor": values[NEIGHBOR].value,
            "forbidden_present": values[FORBIDDEN].present,
        })
    return Response.json({"error": "unknown lifecycle operation"}, status=404)


async def minority_probe(request, ctx):
    if request.method not in ("GET", "POST"):
        return Response.json({"error": "method not allowed"}, status=405)
    mutation = request.method == "POST"
    child = Request(
        "http://storage-probe/", method=request.method,
        headers=[("content-type", "application/json")] if mutation else [],
        body=dumps({"id": "minority-cut", "delta": 17}) if mutation else b"",
    )
    cell = ctx.namespace("PROBES").get_by_name("one")
    try:
        return await cell.fetch(child)
    except SDKError as error:
        # The bridge preserves uncertainty. The driver verifies the physical cut.
        if error.code == "Ambiguous" and error.outcome == "unknown":
            return Response.json({"code": error.code, "outcome": error.outcome}, status=503)
        raise


async def lifecycle(request, ctx):
    global _held
    route = request.method, request.path
    if route == ("GET", "/lifecycle/ready"):
        return Response.json(_held is not None and not _held[0].done())
    if route == ("GET", "/lifecycle/profile-ready"):
        return Response.json(_profile_release is not None)
    if route == ("POST", "/lifecycle/profile-release"):
        release = _profile_release
        if release is not None:
            release.set()
        return Response.json(release is not None)
    if route == ("POST", "/lifecycle/cancel"):
        return Response.json(_held is not None and _held[0].cancel())
    if route == ("POST", "/lifecycle/try-retired-write"):
        if _held is None or not _held[0].cancelled():
            return Response.json({"error": "no cancelled callback"}, status=409)
        _, retired = _held
        _held = None
        try:
            await retired.storage.put_json(FORBIDDEN, True)
        except SDKError as error:
            return Response.json({"code": error.code, "outcome": error.outcome})
        raise AssertionError("retired callback accepted a storage mutation")
    return await ctx.namespace("PROBES").get_by_name("one").fetch(
        Request("http://storage-probe" + request.path, method=request.method)
    )


def alarm_identity(ctx):
    identity = ctx.identity
    if identity is None or identity.name not in ("one", "two"):
        raise ValueError("invalid alarm probe owner")
    return {"name": identity.name, "scope": identity.scope}


def valid_attempt(value):
    return isinstance(value, str) and re.fullmatch(r"[a-f0-9]{32}", value) is not None


def valid_alarm_deadline(value):
    return type(value) is int and 0 < value <= MAX_SAFE_INTEGER


def alarm_record(snapshot):
    if not snapshot.present:
        return None
    value = snapshot.value
    if not isinstance(value, dict) or not valid_attempt(value.get("attempt")):
        raise ValueError("invalid stored alarm probe")
    due_ms, fired, completed = value.get("due_ms"), value.get("fired"), value["completed"]
    deleted = value.get("deleted")
    if (
        not valid_alarm_deadline(due_ms)
        or type(deleted) is not bool
        or fired not in ([], [due_ms])
        or (deleted and fired)
        or (completed is not None and (fired != [due_ms] or completed != due_ms))
    ):
        raise ValueError("invalid stored alarm probe")
    return {"attempt": value["attempt"], "due_ms": due_ms, "deleted": deleted,
            "fired": fired, "completed": completed}


async def alarm_command(request, ctx, action):
    if request.method != ("GET" if action == "state" else "POST"):
        return Response.json({"error": "method not allowed"}, status=405)
    storage = ctx.storage
    snapshot = await storage.read_json(ALARM_PROBE)
    original = alarm_record(snapshot)
    if action != "state":
        try:
            operation = await request.json()
        except ValueError:
            return Response.json({"error": "invalid alarm operation"}, status=400)
        if not isinstance(operation, dict) or not valid_attempt(operation.get("attempt")):
            return Response.json({"error": "invalid alarm operation"}, status=400)
        attempt = operation["attempt"]
        conflict = {"error": "alarm occurrence conflict"}
        if action == "arm":
            due_ms = operation.get("due_ms")
            if not valid_alarm_deadline(due_ms):
                return Response.json({"error": "invalid alarm deadline"}, status=400)
            if original is not None:
                if (original["attempt"], original["due_ms"]) != (attempt, due_ms):
                    return Response.json(conflict, status=409)
            else:
                if due_ms <= await ctx.now_ms():
                    return Response.json({"error": "alarm deadline is not in the future"}, status=400)
                original = {"attempt": attempt, "due_ms": due_ms, "deleted": False,
                            "fired": [], "completed": None}
                await storage.apply(checks={ALARM_PROBE: snapshot}, puts={ALARM_PROBE: original},
                                    alarm_at_ms=due_ms)
                await storage.sync()
        else:
            if original is None or original["attempt"] != attempt or original["fired"]:
                return Response.json(conflict, status=409)
            if not original["deleted"]:
                if await storage.get_alarm() != original["due_ms"]:
                    return Response.json(conflict, status=409)
                original = {**original, "deleted": True}
                await storage.apply(checks={ALARM_PROBE: snapshot}, puts={ALARM_PROBE: original},
                                    delete_alarm=True)
                await storage.sync()
    if original is None:
        original = {"attempt": None, "due_ms": None, "fired": [], "completed": None}
    public = {field: original[field] for field in ("attempt", "due_ms", "fired", "completed")}
    return Response.json({**alarm_identity(ctx), **public, "alarm_at_ms": await storage.get_alarm()})


async def complete_alarm(scheduled_ms, ctx):
    identity = alarm_identity(ctx)
    storage = ctx.storage
    snapshot = await storage.read_json(ALARM_PROBE)
    original = alarm_record(snapshot)
    if (original is None or original["deleted"] or original["due_ms"] != scheduled_ms
            or await storage.get_alarm() is not None):
        raise ValueError("alarm probe received an unexpected occurrence")
    if original["completed"] == scheduled_ms:
        return

    target = await ctx.var("ALARM_OBSERVER")
    token = await ctx.var("ALARM_OBSERVER_TOKEN")
    address = urlsplit(target or "")
    if (not target or any(character.isspace() for character in target) or address.scheme != "http"
            or not address.netloc or not address.path or address.fragment
            or not isinstance(token, str) or re.fullmatch(r"\S+", token) is None):
        raise ValueError("invalid alarm probe observer configuration")

    if not original["fired"]:
        original = {**original, "fired": [scheduled_ms]}
        await storage.apply(checks={ALARM_PROBE: snapshot}, puts={ALARM_PROBE: original})
        snapshot = await storage.read_json(ALARM_PROBE)
    await storage.sync()
    payload = {**identity, "attempt": original["attempt"], "scheduled_ms": scheduled_ms}
    reply = await ctx.fetch_stream(Request(
        target, "POST", dumps(payload, separators=(",", ":")),
        [("content-type", "application/json"), ("authorization", f"Bearer {token}")],
    ))
    try:
        if reply.status != 204:
            raise RuntimeError("alarm probe observer refused the occurrence")
    finally:
        await reply.cancel()
    await storage.apply(checks={ALARM_PROBE: snapshot},
                        puts={ALARM_PROBE: {**original, "completed": scheduled_ms}})


def counter_value(snapshot):
    if not snapshot.present:
        return 0
    if type(snapshot.value) is not int or abs(snapshot.value) > MAX_SAFE_INTEGER:
        raise ValueError("invalid stored counter")
    return snapshot.value


async def write_count(storage):
    result = await storage.sql("SELECT COUNT(*) FROM updates")
    return result["rows"][0][0]


def snapshot_value(snapshot):
    return {"present": snapshot.present, "value": snapshot.value}


async def readback(ctx):
    initial = ctx.initial_storage
    snapshots = await ctx.storage.read_json_many(["count", MARKER, MARKER])
    return Response.json({
        "initial": {key: snapshot_value(initial[key]) for key in ("count", MARKER)},
        "batch": {key: snapshot_value(snapshot) for key, snapshot in snapshots.items()},
        "marker": await ctx.storage.get_json(MARKER, "absent"),
    })


async def counter_operation(request):
    try:
        value = await request.json()
    except ValueError:
        return None
    if not isinstance(value, dict):
        return None
    operation, delta = value.get("id"), value.get("delta")
    if (
        not isinstance(operation, str)
        or not re.fullmatch(r"[a-z0-9-]{1,64}", operation)
        or type(delta) not in (int, float)
        or not 1 <= delta <= 100
        or int(delta) != delta
    ):
        return None
    return {"id": operation, "delta": int(delta)}


async def call_peer(request, ctx, streamed):
    operation = await counter_operation(request)
    if operation is None:
        return Response.json({"error": "invalid operation"}, status=400)
    peer = ctx.namespace("PEERS").get_by_name("one")
    mode = "stream" if streamed else "buffered"
    child = Request(
        "http://storage-peer/named-child/" + mode,
        method="POST",
        body=dumps(operation, separators=(",", ":")),
        headers=[("content-type", "application/json")],
    )
    if not streamed:
        return await peer.fetch(child)
    result = await peer.fetch_stream(child)
    body = bytearray()
    async for chunk in result.chunks():
        body.extend(chunk)
    return Response(body, status=result.status, headers=result.headers)


def counter_reply(value, streamed):
    if not streamed:
        return Response.json(value)
    body = dumps(value, separators=(",", ":"))

    async def chunks():
        yield body[:1]
        yield body[1:]

    return StreamingResponse(chunks(), headers=[("content-type", "application/json")])


class StorageProbe:
    async def fetch(self, request, ctx):
        alarm = re.fullmatch(r"/alarm-probe/(arm|delete|state)", request.path)
        if alarm is not None:
            return await alarm_command(request, ctx, alarm[1])
        if request.path.startswith("/sql-retry/"):
            return await sql_binding(request, ctx)
        if request.path.startswith(QUEUE_PREFIX):
            return await queue_cell(request, ctx)
        if request.path.startswith("/lifecycle/"):
            return await lifecycle_cell(request, ctx)
        if request.path == "/named-shutdown/hold":
            if request.method != "POST":
                return Response.json({"error": "method not allowed"}, status=405)
            return await ctx.namespace("PEERS").get_by_name("one").fetch(
                Request("http://storage-peer/lifecycle/hold", method="POST")
            )
        if request.path in ("/named-retry/buffered", "/named-retry/stream"):
            return await call_peer(request, ctx, request.path == "/named-retry/stream")
        if request.path == "/storage":
            if request.method == "GET":
                return await readback(ctx)
            return Response.json({"error": "method not allowed"}, status=405)
        storage = ctx.storage
        if request.method == "GET":
            snapshot = await storage.read_json("count")
            return Response.json({
                "count": counter_value(snapshot),
                "writes": await write_count(storage),
            })
        if request.method != "POST":
            return Response.json({"error": "method not allowed"}, status=405)

        value = await counter_operation(request)
        if value is None:
            return Response.json({"error": "invalid operation"}, status=400)
        operation, delta = value["id"], value["delta"]
        streamed = request.path == "/named-child/stream"

        key = f"operation/{operation}"
        recorded = await storage.read_json(key)
        if recorded.present:
            original = recorded.value
            if not isinstance(original, dict):
                raise ValueError("invalid stored operation")
            if original.get("delta") != delta:
                return Response.json({"error": "operation identity conflict"}, status=409)
            return counter_reply(original["result"], streamed)

        snapshot = await storage.read_json("count")
        count = counter_value(snapshot) + delta
        if count > MAX_SAFE_INTEGER:
            return Response.json({"error": "counter is full"}, status=409)
        result = {"count": count, "writes": (await write_count(storage)) + 1}
        marker = ctx.initial_storage[MARKER]
        # The original response and SQL write share the invocation's committed root.
        await storage.apply(
            checks={"count": snapshot, key: recorded, MARKER: marker},
            puts={"count": count, key: {"delta": delta, "result": result}},
        )
        await storage.sql(
            "INSERT INTO updates (id, delta) VALUES (?, ?)", [operation, delta]
        )
        # The next original write retires the marker. Receipt replay returns
        # above, so it cannot recreate a marker a later operation deleted.
        if marker.present:
            await storage.delete(MARKER)
        else:
            await storage.put_json(MARKER, {"id": operation, "count": count})
        await storage.sync()
        return counter_reply(result, streamed)

    async def alarm(self, scheduled_ms, ctx):
        await complete_alarm(scheduled_ms, ctx)


StoragePeer = StorageProbe


async def queue(batch, ctx):
    """Record each delivered batch in its queue's cell, then settle it.

    Settlement follows the publisher: per message, or the whole batch on its
    first and second attempts. A failed record raises before any settlement.
    """
    owner = QUEUE_OWNERS.get(batch.queue)
    if owner is None:
        raise ValueError("unexpected guest Queue")
    first = all(message.attempts == 1 for message in batch.messages)
    deliveries = []
    for message in batch.messages:
        body = message.body
        if (not isinstance(body, dict) or not isinstance(body.get("id"), str)
                or body.get("settle") not in QUEUE_SETTLEMENTS):
            raise ValueError("invalid guest Queue message")
        decision = body["settle"]
        if decision == "batch":
            decision = "retry-all" if first else "ack-all"
        deliveries.append({"message": message.id, "id": body["id"], "attempts": message.attempts,
                           "timestamp_ms": message.timestamp_ms, "decision": decision})
    batch_wide = sum(delivery["decision"].endswith("-all") for delivery in deliveries)
    if batch_wide not in (0, len(deliveries)):
        raise ValueError("mixed guest Queue settlement")
    recorded = await ctx.namespace("PROBES").get_by_name(owner).fetch(Request(
        "http://storage-probe/queue-retry/deliveries", method="POST",
        body=dumps(deliveries, separators=(",", ":")), headers=[("content-type", "application/json")],
    ))
    if recorded.status != 200:
        raise RuntimeError("guest Queue delivery was not recorded")
    if batch_wide:
        if first:
            await batch.retry_all(delay_seconds=0)
        else:
            await batch.ack_all()
        return
    for message, delivery in zip(batch.messages, deliveries):
        if delivery["decision"] == "ack":
            await message.ack()
        else:
            await message.retry(delay_seconds=0)


async def fetch(request, ctx):
    if request.path == "/lifecycle/minority":
        return await minority_probe(request, ctx)
    if request.path in ("/lifecycle/admission-hold", "/lifecycle/admission-ready"):
        if request.method != "GET":
            return Response.json({"error": "method not allowed"}, status=405)
        if request.path == "/lifecycle/admission-ready":
            return Response.json(True)
        await asyncio.Event().wait()
        raise RuntimeError("admission hold completed without cancellation")
    alarm = re.fullmatch(r"/alarm-probe/(one|two)/(arm|delete|state)", request.path)
    if alarm is not None:
        return await ctx.namespace("PROBES").get_by_name(alarm[1]).fetch(Request(
            "http://storage-probe/alarm-probe/" + alarm[2], method=request.method,
            body=request.body, headers=request.headers,
        ))
    if request.path in ("/sql-retry/setup", "/sql-retry/state"):
        return await sql_binding(request, ctx)
    if request.path.startswith(SQL_NEIGHBOR_PREFIX):
        return await sql_binding(request, ctx, neighbor=True)
    if request.path.startswith(QUEUE_PREFIX):
        neighbor = request.path.startswith(QUEUE_NEIGHBOR_PREFIX)
        path = QUEUE_PREFIX + request.path.removeprefix(QUEUE_NEIGHBOR_PREFIX) if neighbor else request.path
        return await ctx.namespace("PROBES").get_by_name("two" if neighbor else "one").fetch(
            Request("http://storage-probe" + path, method=request.method,
                    body=request.body, headers=request.headers)
        )
    if request.path.startswith("/sql-retry/"):
        return await ctx.namespace("PROBES").get_by_name("one").fetch(
            Request("http://storage-probe" + request.path, method=request.method,
                    body=request.body, headers=request.headers)
        )
    if request.path.startswith("/lifecycle/"):
        return await lifecycle(request, ctx)
    if request.path == "/named-shutdown/hold":
        if request.method != "POST":
            return Response.json({"error": "method not allowed"}, status=405)
        return await ctx.namespace("PROBES").get_by_name("one").fetch(
            Request("http://storage-probe/named-shutdown/hold", method="POST")
        )
    if request.path in ("/named-shutdown/state", "/named-shutdown/neighbor"):
        method = "GET" if request.path == "/named-shutdown/state" else "POST"
        if request.method != method:
            return Response.json({"error": "method not allowed"}, status=405)
        operation = request.path.removeprefix("/named-shutdown")
        return await ctx.namespace("PEERS").get_by_name("one").fetch(
            Request("http://storage-peer/lifecycle" + operation, method=method)
        )
    if request.path in ("/named-retry/buffered", "/named-retry/stream"):
        if request.method != "POST":
            return Response.json({"error": "method not allowed"}, status=405)
        return await ctx.namespace("PROBES").get_by_name("one").fetch(
            Request("http://storage-probe" + request.path, method=request.method,
                    body=request.body, headers=request.headers)
        )
    route = re.fullmatch(r"https?://[^/]+/(cells|peer-cells)/([a-z0-9-]{1,32})(/storage)?", request.url)
    if route is None:
        return Response.json({"error": "unknown cell route"}, status=404)
    group, name, path = route.groups()
    cell = ctx.namespace("PROBES" if group == "cells" else "PEERS").get_by_name(name)
    forwarded = Request(
        "http://storage-probe" + (path or "/"),
        method=request.method,
        body=request.body,
        headers=request.headers,
    )
    return await cell.fetch(forwarded)
