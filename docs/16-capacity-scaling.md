<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Capacity and scaling

Find what limits your fleet, measure it with your own workload, and change the
setting that matters.

Every request passes these steps. Any one of them can be the limit:

```mermaid
flowchart LR
    A["Application slot"] --> C["Cell slot"]
    C --> R{"Cell in memory?"}
    R -->|No| V["Activation slot, then restore"]
    R -->|Yes| S["Handler and SQLite"]
    V --> S
    S --> P["Durability proof"]
    P --> O["Reply"]
```

More nodes hold more cells. They do not make one cell faster, because a cell has
one owner at a time.

## Know the limits of a node

| Limit | Option | What happens at the limit |
| --- | --- | --- |
| Application requests | `CELLULE_MAX_REQUESTS`, unlimited when unset | 503, `Worker refused: node is at its stateless request limit` |
| Requests in one cell | `CELLULE_MAX_CELL_REQUESTS` | 503 with `Retry-After` and `x-cellule-overload: cell` |
| Calls to cells, SQL and KV | `CELLULE_MAX_OUTBOUND_RPC_REQUESTS`, `CELLULE_MAX_INBOUND_RPC_REQUESTS` and their byte budgets | The call fails with `ResourceExhausted` |
| Cold starts at once | `CELLULE_ACTIVATIONS` | Cold cells queue |
| Cells in memory | `CELLULE_MAX_RESIDENT_CELLS`, unlimited when unset | A new cell starts on a node with room, or waits until an idle cell leaves |
| Memory | `CELLULE_MAX_RSS_MB`, 80% of memory when unset | The node takes no new cells and gives up idle ones |
| Local copies of idle cells | `CELLULE_LOCAL_CACHE_MAX_BYTES` | Old copies are deleted. The next start restores from the bucket |
| Open files | Your operating system | The log shows `file_limit_bounds_residency` |

- **Set `CELLULE_MAX_REQUESTS` in production.** An unlimited node accepts work that
  it cannot finish.
- A slot stays taken until background work ends, not only until the reply leaves.
- An embedded host sets the same limits with `RuntimePolicy` and `ActorPolicy`. See
  [configuration](11-configuration.md).
- An embedded host must also raise its open file limit itself. Allow eight files for
  each cell in memory, and one for each client and each call to or from another node.
  Without them, new cells fail to start and new connections wait.

Plan disk space for three things: the databases of cells in memory, the local
copies of idle cells, and the follower logs that this node keeps for its peers.

Each cell that writes also holds about 2 MiB of write-ahead log, and one small file for
each recent change until 256 of them are merged. Check that the file system has enough
inodes for them.

## See what limits you

Ask the node, on its internal listener:

```sh
curl -s http://10.0.1.11:8081/state | jq '{
  owned_cells, occupied, activation_waiting, capacity_waiting,
  shedding, in_use_bytes, output_proofs, rpc
}'
```

| Signal | The limit is | Change this first |
| --- | --- | --- |
| `activation_waiting` stays above zero | Cold starts | Keep cells in memory longer, then raise `CELLULE_ACTIVATIONS` |
| `capacity_waiting` stays above zero | Cells in memory, or memory itself | Add a node, or raise `CELLULE_MAX_RESIDENT_CELLS` if memory allows |
| `shedding` is `"memory"` or `"rss-hard"` | Memory | Add memory or a node, and count what your containers reserve |
| `output_proofs.elapsed_us` grows faster than `started` | Durability proofs | Check followers and the object store. See [fleet durability](design/fleet-durability.md) |
| Clients get 503 with `Worker refused` | Application requests | Shorten handlers, then raise `CELLULE_MAX_REQUESTS` |
| Clients get `x-cellule-overload: cell` | One busy cell | [Split the cell](#relieve-a-hot-cell) |
| Calls fail with `ResourceExhausted` | [Calls in flight](11-configuration.md#runtime), or their bytes. `rpc` shows both | Add a node, or raise the count and the byte budget together |
| Clients get `x-cellule-overload: application` | The [Python or JavaScript runtime](design/language-runtimes.md) | Raise that runtime's own limits |

`output_proofs` counts waits since the node started. Read it twice and compare the
two samples to get the average wait between them.

## Relieve a hot cell

In the [console](../crates/cellule-admin/README.md), open a node and choose **Inspect
owned cells**. The **Active requests** column shows which cells are busy.

No setting makes one cell use two nodes. Change the model instead:

| The busy cell holds | Change |
| --- | --- |
| Independent items under one key | Use a narrower key, such as `tenant/order` in place of `tenant` |
| A counter or an aggregate | Write to several shard cells, and combine them on read |
| Slow outbound calls | Move them to a [queue or workflow](08-asynchronous-work.md) |
| Many readers of the same value | Cache it outside the cell, with a lifetime that your business accepts |

See [cell modeling](04-cell-modeling.md) for how to choose a key.

## Measure your own workload

Numbers from another machine or another application do not transfer. Build your own
baseline:

1. **Write down the target**: arrival rate, read and write mix, payload sizes, cell
   count, and how requests spread over cells.
2. **Send requests at that rate**, whether or not earlier ones have finished. A
   client that waits for each reply slows down with the server and hides overload.
3. **Count replies by kind**: success, refusal, error and unknown outcome. A fast
   refusal is not throughput.
4. **Add the awkward cases**: one hot cell, cold cells, large bodies, slow clients,
   background work.
5. **Run until data has grown** and alarms, compaction and evictions have happened.
6. **Remove a node under load.** The rest must still meet the target.

For a first estimate, requests in flight equal the arrival rate multiplied by the
average time per request. At 400 requests each second and 50 ms each, plan for 20 at
once on average, then leave room for bursts.

The [fleet load tool](../tools/perf/README.md#measure-a-fleet) runs one and three
nodes on your machine and checks every write that it was promised. Use it to compare
two builds, not to size production.

## Scale the fleet

Keep enough headroom to lose one node. Scale out before the remaining nodes would
reach a limit in the first table.

| Change | What happens | Watch |
| --- | --- | --- |
| Add a node | Balanced nodes hand idle cells to it, a few at a time | `owned_cells` on each node, and `rebalanced` |
| Remove a node | Its cells move to the others. Follow the [drain steps](17-operations.md#stop-a-node) | `activation_waiting` on the survivors |
| Use nodes of different sizes | Each node gets a share set by `CELLULE_PLACEMENT_WEIGHT`, its CPU count when unset | Memory on the smallest node |
| Pause movement | `POST /rebalance/pause` on the internal listener of each node | Resume with `POST /rebalance/resume` |

- Balancing moves idle cells only. A busy cell stays where it is.
- Every cold start and every move costs object-store requests, so a fleet that keeps
  evicting cells can slow the store for everyone.
- `CELLULE_PRESSURE_OWNERSHIP=sticky` keeps ownership on a node under memory pressure.
  Its cells restart faster there, but the load does not move away.

## Limits

- Cellule does not add or remove machines. Your platform does.
- Cells in a [Raft cell group](design/multi-raft/README.md) are placed by the
  [fleet catalog](design/multi-raft/fleet-operations.md), not by this balancer.
