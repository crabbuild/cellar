# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Populate a running FleetCare lab with realistic operating data through its
public HTTP API, exercising every primitive the cell-group port declares.

Devices report telemetry histories from a named asset catalog; stock locations
receive deliveries and short holds; work-order books open orders, half of which
run the Dispatch workflow saga (reserve, notify the technician, consume, close)
while the rest stay open or are cancelled. Completed visits upload inspection
reports, site photos and sign-offs to Blob and reference them from the order.
Each tenant's KV namespace holds its service policy, malformed vendor-feed
messages travel the queue's retry and dead-letter path into SQL quarantine, and
every business change reaches the SQL reporting projections through the outbox.

Command IDs derive from the run label, so rerunning a label replays its
receipts instead of duplicating work; a new label adds another day of data.
"""

import hashlib
import json
import random
import struct
import threading
import time
import urllib.error
import urllib.request
import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

SITES = [
    ("Denver Union Station", "Denver, CO"), ("Boulder Research Park", "Boulder, CO"),
    ("Aurora Medical Campus", "Aurora, CO"), ("Lakewood Distribution Hub", "Lakewood, CO"),
    ("Fort Collins Data Center", "Fort Collins, CO"), ("Pueblo Cold Storage", "Pueblo, CO"),
    ("Salt Lake Logistics Park", "Salt Lake City, UT"), ("Phoenix Sky Harbor Annex", "Phoenix, AZ"),
    ("Albuquerque Tech Plaza", "Albuquerque, NM"), ("Cheyenne Freight Terminal", "Cheyenne, WY"),
]
MODELS = [
    # (asset prefix, model, normal operating temperature °C, spread)
    ("RTU", "Carrier 48HC rooftop unit", 18.0, 4.0),
    ("HP", "Trane XR14 heat pump", 22.0, 5.0),
    ("CHL", "Daikin Magnitude WME chiller", 7.0, 2.0),
    ("FRZ", "Kolpak walk-in freezer", -20.0, 3.0),
    ("GEN", "Generac Protector 48kW generator", 65.0, 9.0),
    ("CRAC", "Liebert DS precision cooling", 21.0, 2.5),
    ("BLR", "Lochinvar Crest condensing boiler", 70.0, 6.0),
]
DEPOTS = ["Denver central warehouse", "Salt Lake parts depot", "Phoenix service van pool",
          "Albuquerque regional stock", "Colorado Springs crib"]
TECHNICIANS = ["Maya Ortiz", "Jamal Carter", "Priya Raman", "Luis Navarro", "Hannah Kim",
               "Tomas Weber", "Aisha Bello", "Connor Walsh", "Mei Chen", "Diego Alvarez"]
FINDINGS = ["Replaced clogged air filter", "Recharged refrigerant to spec",
            "Tightened compressor terminal lugs", "Cleaned condenser coil",
            "Replaced failed contactor", "Recalibrated thermostat sensor",
            "Cleared condensate drain blockage", "Updated controller firmware",
            "Lubricated blower motor bearings", "Replaced worn fan belt"]
TERMINAL = {"completed", "cancelled", "needs_review"}


class Api:
    """Round-robin ingress over every voter at a bounded request rate. Each
    committed write also schedules outbox callbacks on its cell, so pacing
    keeps groups out of overload refusals. Overload and transport faults are
    retried with the same command ID, which the cell replays idempotently."""

    def __init__(self, urls, token, rate):
        self.urls, self.token = urls, token
        self.turn = 0
        self.lock = threading.Lock()
        self.retries = 0
        self.interval, self.next_at = 1 / rate, time.monotonic()

    def pace(self):
        with self.lock:
            now = time.monotonic()
            at = max(now, self.next_at)
            self.next_at = at + self.interval
            url = self.urls[self.turn % len(self.urls)]
            self.turn += 1
        time.sleep(max(0.0, at - now))
        return url

    def request(self, method, path, body=None, raw=None, headers=None, attempts=8):
        data = raw if raw is not None else (None if body is None else json.dumps(body).encode())
        delay = 0.5
        for attempt in range(attempts):
            url = self.pace() + path
            request = urllib.request.Request(url, data=data, method=method, headers={
                "authorization": f"Bearer {self.token}", "content-type": "application/json",
                **(headers or {})})
            try:
                with urllib.request.urlopen(request, timeout=60) as response:
                    return json.loads(response.read() or b"null")
            except urllib.error.HTTPError as error:
                with error:
                    detail = error.read().decode(errors="replace")
                if error.code < 500 or attempt + 1 == attempts:
                    raise RuntimeError(f"{method} {path}: HTTP {error.code}: {detail[:600]}") from None
            except OSError as error:
                if attempt + 1 == attempts:
                    raise RuntimeError(f"{method} {path}: {error}") from None
            with self.lock:
                self.retries += 1
            time.sleep(delay)
            delay = min(delay * 2, 5.0)
        raise AssertionError("unreachable")

    def command(self, path, command_id, action, payload):
        value = self.request("POST", path, {"command_id": command_id, "action": action,
                                             "payload": payload, "expected_version": None})
        return value["receipt"]


def png(width, height, seed):
    """A small, valid RGB PNG: a deterministic gradient standing in for a site photo."""
    r, g = seed % 97, (seed // 97) % 89
    rows = b"".join(b"\x00" + bytes(
        channel for x in range(width)
        for channel in ((x * 4 + r) % 256, (y * 5 + g) % 256, (x * y + seed) % 256))
        for y in range(height))

    def chunk(tag, data):
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data))
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(rows, 9)) + chunk(b"IEND", b""))


class Population:
    def __init__(self, api, metadata, run, base_ms, samples, orders):
        counts = metadata["counts"]
        self.api, self.run, self.base_ms = api, run, base_ms
        self.samples, self.orders = samples, orders
        self.tenants = counts["tenants"]
        self.per = {kind: [counts[kind] // self.tenants + (t < counts[kind] % self.tenants)
                           for t in range(self.tenants)] for kind in ("devices", "books", "inventory")}
        self.queue_pairs = counts["queues"] // 2
        self.stats = {}
        self.lock = threading.Lock()
        self.sagas = []

    def count(self, key, n=1):
        with self.lock:
            self.stats[key] = self.stats.get(key, 0) + n

    def accepted(self, receipt, key):
        self.count(key if receipt["accepted"] else f"{key}_rejected")
        return receipt["accepted"]

    def rng(self, *parts):
        return random.Random("/".join(map(str, (self.run, *parts))))

    def iso(self, ms):
        return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(timespec="seconds")

    def device(self, tenant, device):
        rng = self.rng("device", tenant, device)
        prefix, model, normal, spread = MODELS[rng.randrange(len(MODELS))]
        site, city = SITES[(tenant * 7 + device) % len(SITES)]
        asset = {"asset_tag": f"{prefix}-{tenant + 1}{device:03d}", "model": model, "site": site,
                 "city": city, "serial": f"{prefix[:2]}{rng.randrange(10**7, 10**8)}",
                 "installed": f"20{rng.randrange(15, 25)}-{rng.randrange(1, 13):02d}-{rng.randrange(1, 29):02d}"}
        failing = rng.random() < 0.08
        firmware = f"{rng.randrange(2, 5)}.{rng.randrange(0, 10)}.{rng.randrange(0, 20)}"
        runtime = rng.randrange(800, 42_000)
        battery = rng.uniform(70, 100)
        path = f"/api/{tenant}/devices/{device}"
        for n in range(self.samples):
            drift = (n / max(1, self.samples - 1)) * (95 - normal) if failing else 0
            temperature = round(normal + rng.gauss(0, spread / 2) + drift, 1)
            battery = max(5.0, battery - rng.uniform(0, 0.8))
            runtime += 1
            alarms = (["HIGH_DISCHARGE_TEMP"] if temperature > 80 else []) + \
                (["LOW_BATTERY"] if battery < 20 else [])
            payload = {**asset, "firmware": firmware, "temperature": temperature,
                       "humidity_pct": round(rng.uniform(25, 65), 1),
                       "pressure_kpa": round(rng.uniform(320, 410), 1),
                       "vibration_mm_s": round(abs(rng.gauss(2.2, 0.9)) + (4 if failing else 0), 2),
                       "battery_pct": round(battery, 1), "runtime_hours": runtime,
                       "state": rng.choice(["running", "running", "running", "idle", "defrost"]),
                       "alarms": alarms,
                       "sampled_at": self.iso(self.base_ms - (self.samples - n) * 300_000),
                       "offline_after_ms": 300_000}
            self.accepted(self.api.command(path, f"{self.run}-tel-{tenant}-{device}-{n}",
                                           "telemetry", payload), "telemetry")
            # Let the sample's outbox callback settle before the next one.
            time.sleep(0.5)
        if rng.random() < 0.06:
            self.accepted(self.api.command(path, f"{self.run}-mnt-{tenant}-{device}", "maintenance",
                                           {"enabled": True, "reason": "Scheduled quarterly PM",
                                            "technician": rng.choice(TECHNICIANS)}), "maintenance")

    def stock(self, tenant, location):
        rng = self.rng("stock", tenant, location)
        path = f"/api/{tenant}/inventory/{location}"
        for n in range(3):
            self.accepted(self.api.command(path, f"{self.run}-dlv-{tenant}-{location}-{n}", "replenish",
                                           {"qty": rng.randrange(40, 400), "depot": DEPOTS[location % len(DEPOTS)],
                                            "po": f"PO-{tenant + 1}{location:02d}{n:02d}-{rng.randrange(1000, 9999)}"}),
                          "deliveries")
        hold = f"{self.run}-hold-{tenant}-{location}"
        if self.accepted(self.api.command(path, f"{hold}-reserve", "reserve",
                                          {"reservation_id": hold, "qty": rng.randrange(2, 12),
                                           "ttl_ms": 60_000}), "holds"):
            self.accepted(self.api.command(path, f"{hold}-release", "release",
                                           {"reservation_id": hold}), "releases")
        # Cycle-count reports land in the location's filesystem with its stock state.
        for n, name in enumerate(("cycle-count-am", "cycle-count-pm")):
            self.accepted(self.api.command(path, f"{self.run}-report-{tenant}-{location}-{n}",
                                           "write_report",
                                           {"name": name, "notes": rng.sample(FINDINGS, 2)}),
                          "inventory_reports")

    def book(self, tenant, book):
        rng = self.rng("book", tenant, book)
        path = f"/api/{tenant}/books/{book}"
        for n in range(self.orders):
            order = f"WO-{self.run}-{tenant + 1}{book:02d}-{n + 1:03d}"
            roll = rng.random()
            saga = roll < 0.6
            receipt = self.api.command(path, f"{self.run}-wo-{tenant}-{book}-{n}", "create",
                                       {"order_id": order, "saga": saga,
                                        "inventory_id": rng.randrange(self.per["inventory"][tenant])})
            if not self.accepted(receipt, "work_orders"):
                continue
            if saga:
                with self.lock:
                    self.sagas.append((tenant, book, order))
            elif roll < 0.75:
                for status in ("compensating", "cancelled"):
                    self.accepted(self.api.command(path, f"{self.run}-wo-{tenant}-{book}-{n}-{status}",
                                                   "transition", {"order_id": order, "status": status}),
                                  "cancellations" if status == "cancelled" else "transitions")

    def attachments(self, tenant, book, order):
        rng = self.rng("visit", tenant, book, order)
        technician = rng.choice(TECHNICIANS)
        report = json.dumps({"order_id": order, "technician": technician,
                             "visited_at": self.iso(self.base_ms - rng.randrange(1, 8) * 3_600_000),
                             "findings": rng.sample(FINDINGS, 2),
                             "parts_used": rng.randrange(0, 4), "labor_minutes": rng.randrange(30, 240),
                             "customer_rating": rng.choice([4, 5, 5, 5, 3])}, indent=2).encode()
        signoff = (f"Work order {order}\nTechnician: {technician}\nCustomer contact signed on site.\n"
                   f"Follow-up required: {'yes' if rng.random() < 0.2 else 'no'}\n").encode()
        files = [("inspection-report.json", report), ("signoff.txt", signoff)]
        if rng.random() < 0.7:
            files.append(("site-photo.png", png(96, 64, rng.randrange(10**6))))
        for key, data in files:
            checksum = hashlib.sha256(data).hexdigest()
            value = self.api.request("PUT", f"/attachments/{tenant}/{book}/{order}/{key}", raw=data,
                                     headers={"x-content-sha256": checksum,
                                              "content-type": "application/octet-stream"})
            self.accepted(value["reference"]["receipt"], "attachments")
            self.count("attachment_bytes", len(data))

    def policies(self):
        for tenant in range(self.tenants):
            self.api.request("POST", f"/system/kv/{tenant}/0", {
                "version": 2, "tenant": f"tenant-{tenant}", "region": "Mountain West",
                "sla": {"p1_response_minutes": 60, "p2_response_minutes": 240, "p3_response_hours": 48},
                "thresholds": {"temperature_alert_c": 80, "battery_low_pct": 20, "offline_after_minutes": 5},
                "escalation": [{"after_minutes": 30, "notify": "dispatch-lead"},
                               {"after_minutes": 120, "notify": "regional-manager"}],
                "business_hours": {"timezone": "America/Denver", "weekdays": "07:00-18:00"},
                "updated_by": "ops-admin", "updated_at": self.iso(self.base_ms)})
            self.count("kv_policies")

    def vendor_feed(self):
        # Malformed partner messages are retried, dead-lettered, then quarantined in SQL.
        for pair in range(self.queue_pairs):
            for n in range(3):
                self.api.request("POST", f"/system/queue/{pair}/0", {
                    "effect_id": f"{self.run}-vendor-{pair}-{n}", "kind": "vendor_feed", "version": 7,
                    "state": {"version": 3, "vendor": "Acme Parts EDI", "sku": f"FLT-20x25x{n + 1}",
                              "error": "schema v7 is not supported"}})
                self.count("vendor_feed_messages")

    def wait_for_sagas(self, timeout_s):
        deadline = time.monotonic() + timeout_s
        pending = list(self.sagas)
        statuses = {}
        while pending and time.monotonic() < deadline:
            still = []
            for tenant, book, order in pending:
                status = self.api.request("GET", f"/api/{tenant}/books/{book}/orders/{order}")["order"]["status"]
                (statuses.__setitem__(order, status) if status in TERMINAL else still.append((tenant, book, order)))
            pending = still
            if pending:
                time.sleep(2)
        summary = {}
        for status in statuses.values():
            summary[status] = summary.get(status, 0) + 1
        summary["unfinished"] = len(pending)
        return [s for s in self.sagas if statuses.get(s[2]) == "completed"], summary

    def projections(self):
        rows = quarantined = 0
        for tenant in range(self.tenants):
            for partition in range(3):
                after = ""
                while True:
                    page = self.api.request("GET", f"/system/sql/{tenant}/{partition}?after={after}")["rows"]
                    rows += len(page)
                    if len(page) < 100:
                        break
                    after = page[-1][0] if isinstance(page[-1], list) else page[-1]["source_scope"]
                quarantined += len(self.api.request(
                    "GET", f"/system/sql/{tenant}/{partition}?quarantine=1")["rows"])
        return rows, quarantined


def populate(urls, token, run, base_ms, samples=12, orders=6, concurrency=2, rate=8,
             saga_timeout_s=900):
    api = Api(urls, token, rate)
    metadata = api.request("GET", "/metadata")
    data = Population(api, metadata, run, base_ms, samples, orders)
    started = time.monotonic()

    def each(function, targets):
        with ThreadPoolExecutor(concurrency) as pool:
            for result in [pool.submit(function, *target) for target in targets]:
                result.result()

    print("Writing tenant service policies to KV", flush=True)
    data.policies()
    print("Recording stock deliveries and holds", flush=True)
    each(data.stock, [(t, i) for t in range(data.tenants) for i in range(data.per["inventory"][t])])
    print(f"Streaming {samples} telemetry samples per device", flush=True)
    each(data.device, [(t, d) for t in range(data.tenants) for d in range(data.per["devices"][t])])
    print(f"Opening {orders} work orders per book; sagas run the Dispatch workflow", flush=True)
    each(data.book, [(t, b) for t in range(data.tenants) for b in range(data.per["books"][t])])
    print("Sending malformed vendor-feed messages through the queue", flush=True)
    data.vendor_feed()
    print(f"Waiting for {len(data.sagas)} dispatch sagas", flush=True)
    completed, sagas = data.wait_for_sagas(saga_timeout_s)
    print(f"Uploading visit attachments for {len(completed)} completed orders", flush=True)
    each(data.attachments, completed)
    api.request("POST", "/system/cron/0/0", {})
    data.count("cron_reconciles")
    time.sleep(5)
    rows, quarantined = data.projections()
    return {"run": run, "base": data.iso(base_ms), "elapsed_s": round(time.monotonic() - started, 1),
            "writes": dict(sorted(data.stats.items())), "sagas": sagas, "sql_projection_rows": rows,
            "sql_quarantined": quarantined, "retried_requests": api.retries}
