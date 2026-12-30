<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Observability

See whether a node can serve, what it is doing, where a request spent its time, and
when to step in.

| Question | Where to look | How to turn it on |
| --- | --- | --- |
| Can this node take traffic? | `GET /.well-known/cellule/health` | Always on |
| What happened? | Log lines | Always on. `RUST_LOG` sets the detail |
| What does this node hold, and what limits it? | `GET /state` | Always on, on the internal listener |
| Are events late or blocked? | `cellule event metrics` | Run it on a schedule |
| Where did one request spend its time? | Traces | `CELLULE_OTEL` |
| How did the node stop? | [Shutdown report](17-operations.md#read-the-shutdown-report) | `CELLULE_SHUTDOWN_REPORT_JSON=1` |

[Operations](17-operations.md#check-readiness) explains when a node reports ready.

## Alert on these signals

**Act when one of these appears:**

| Signal | What it means | Start here |
| --- | --- | --- |
| Health is not 200 for longer than a normal start | The node cannot serve | [Check readiness](17-operations.md#check-readiness) |
| Log event `node_lease_*_fence` | The node lost its authority and stopped | [Handle a fenced node](17-operations.md#handle-a-fenced-node) |
| Log event `core_actor_exit` | The node's decision core stopped | [Triage a failure](17-operations.md#triage-a-failure) |
| Log event `deployment_adoption_failed` | The node still runs the old version | [What a running node does](12-packaging-deployment.md#know-what-a-running-node-does) |
| A `cellule_event_fleet_blocked_*_lanes` gauge above zero | Events wait until you repair the cause | [Handle errors](26-event-delivery.md#handle-errors) |

**Look into these when they last:**

| Signal | What it means | Start here |
| --- | --- | --- |
| `durability.owner.reason` is not `at_target` | Fewer copies, or slower writes | [Fleet durability](design/fleet-durability.md#use-it) |
| Log event `log_head_stall`, `log_stream_expired` or `log_evict_verdict` | A follower answers slowly, not in time, or was removed | [When a follower fails](design/fleet-durability.md#when-a-follower-fails) |
| `activation_waiting` or `capacity_waiting` above zero, or `shedding` set | The node is at a limit | [See what limits you](16-capacity-scaling.md#see-what-limits-you) |
| Log event `cell_overload_refused` | One cell is too busy | [Relieve a hot cell](16-capacity-scaling.md#relieve-a-hot-cell) |
| Log event `ready_gate_expired` | Another node's drain holds up the rollout | [Roll a new version](17-operations.md#roll-a-new-version) |
| Log event `shutdown_handoff_stalled` | Cells did not leave a stopping node | [Unstick a drain](17-operations.md#unstick-a-drain) |
| `cellule_event_fleet_outbox_oldest_age_ms` keeps growing | Delivery falls behind | [Event delivery](26-event-delivery.md#operate-the-path) |

Take disk space, memory, open files, CPU and clock offset from your platform. Count
business results yourself, as **succeeded**, **refused** and **unknown**. An unknown
result may have committed, so do not count it as a failure.

## Read the logs

A node writes text lines to standard output. Most lines that matter to an operator carry
an `event` field, so filter on that field and not on the sentence:

```sh
RUST_LOG=info ./my-app 2>&1 | grep -E 'event="(node_lease|deployment|ready_gate)'
```

Cellule never waits for the log reader. If the reader is slow, lines are dropped.

## Read the state of a node

```sh
curl -s http://10.0.1.11:8081/state \
  | jq '{deployment, durability: .durability.owner, owned_cells, drainPins}'
```

| Field | What it tells you |
| --- | --- |
| `deployment` | Which version serves, and which older ones still finish requests |
| `durability.owner` | How many followers confirm each write, and why |
| `owned_cells`, `occupied` | Cells that this node owns, and those in memory |
| `drainPins` | Requests that keep a cell from leaving |

The [capacity guide](16-capacity-scaling.md#see-what-limits-you) explains the load
fields. `/state` names your cells and has no authentication, so
[keep the listener private](14-security-tenancy.md#keep-the-internal-listener-private).

## Watch event delivery

`cellule event metrics` asks every cell for its backlog, and prints Prometheus text:

```sh
cellule event metrics --bucket "s3://$BUCKET" > cellule.prom
```

| Gauge, after `cellule_event_fleet_` | What it measures |
| --- | --- |
| `collection_complete` | 1 when every cell answered. At 0, the command fails and omits the totals |
| `outbox_rows`, `outbox_oldest_age_ms` | Events that wait to leave their source, and the oldest one |
| `blocked_*_lanes` | Sources that stopped, by reason |
| `subscription_lag_records`, `subscription_oldest_age_ms` | Events that consumers have not confirmed |
| `retention_blocked_bytes` | History that a slow consumer keeps alive |

- It can wake idle cells, so run it every few minutes rather than every few seconds.
- It checks up to 10,000 cells. Raise `--max-roots` for a larger fleet, or the collection
  stays incomplete.

Each node also counts its own deliveries. Read those counters through the
[management console](design/management-console.md), or in your own process, as shown
below.

## Turn on traces

Send spans to a collector, or write them to the bucket as Parquet files:

```sh
# An OTLP collector, over HTTP with protobuf
CELLULE_OTEL=http://collector.internal:4318 ./my-app

# Files in the fleet's bucket, under telemetry/traces
CELLULE_OTEL=1 CELLULE_OTEL_RETENTION=7d ./my-app
```

| Setting | Use it to |
| --- | --- |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | Record a share of requests, such as `parentbased_traceidratio` with `0.1` |
| `CELLULE_OTEL_FLUSH_MS` | Send batches sooner. The default is five minutes |
| `OTEL_EXPORTER_OTLP_HEADERS` | Authenticate to the collector |
| `OTEL_SERVICE_NAME` | Name the service |
| `CELLULE_OTEL_BUCKET` | Use another bucket for the files |
| `CELLULE_OTEL_RETENTION` | Delete files after a number of days, or keep them with `none` |

## Follow one request

```mermaid
sequenceDiagram
    participant C as Client
    participant H as Your handler
    participant K as Cell
    participant X as Other service
    C->>H: Request with traceparent
    Note over H: Span cellule.fetch
    H->>K: Call
    Note over K: Span cellule.cell_fetch or cellule.rpc
    K->>X: Request with traceparent
    Note over K: Span fetch
    X-->>K: Response
    K-->>H: Result
    H-->>C: Response
```

1. Send a W3C `traceparent` header, and note its trace ID. Without one, Cellule starts a
   trace.
2. Search for the trace ID in your tracing tool, or in the Parquet files:

   ```sql
   SELECT name, node, cell, queue_wait_us, duration_us, ok, error
   FROM read_parquet('s3://cells/production/telemetry/traces/**/*.parquet')
   WHERE trace_id = '4bf92f3577b34da6a3ce929d0e0e4736'
   ORDER BY start_unix_us;
   ```

3. Compare the spans. `queue_wait_us` is the time before your handler ran.
4. If a cell was cold, look for a `cellule.cell_startup` span with the same cell name. It
   has its own trace ID.
5. If you need more detail, set `RUST_LOG=info,timing=debug` on one node:

| Timing event | What it breaks down |
| --- | --- |
| `cell_route_timing` | Finding the owner, waiting for a slot, restoring and starting the cell |
| `worker_fetch_timing` | Queue time and handler time |
| `cell_request_lifecycle` | How far a request got, and the result of its durability proof |

Alarms, WebSocket events and queue batches have spans too: `cellule.alarm`,
`cellule.ws_message` and `cellule.queue`.

## Observe an embedded node

A `Node` installs no log subscriber and no trace exporter. Your process owns both. Read
the rest through the API:

```rust
let ready = node.is_ready().await?;
let durability = node.durability_sample().await?;
let events = node.services().event_metrics().prometheus();
let work = node.services().application_work();
```

## Limits

- **No plain metrics endpoint.** `GET /event-metrics` on a node needs a request that the
  fleet signed, so a Prometheus server cannot scrape it.
- **A trace ends at the node.** When another node owns the cell, its spans start a new
  trace. Search by cell name and time.
- **Traces carry spans, not logs.** Collect the logs from standard output.
- **Telemetry never slows requests.** A full queue drops spans and logs `telemetry shed`.
  A collector that stays down loses batches.
- **A crash loses the last batch.** A node that stops waits two seconds for the sink to
  take it. A missing span does not prove that the work did not happen. Check a receipt or
  the cell's data.

## Code map

| Concern | Source |
| --- | --- |
| Traces, sampling and export | [telemetry.rs](../crates/cellule/observability/telemetry.rs) |
| Node event counters | [event_metrics.rs](../crates/cellule/observability/event_metrics.rs) |
| Fleet event gauges | [event_state.rs](../crates/cellule/observability/event_state.rs) |
| State and request timing | [actor/mod.rs](../crates/cellule/actor/mod.rs) |
