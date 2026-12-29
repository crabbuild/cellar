# Multi-Raft architecture

Explore the experimental design that splits a fleet into independent Raft groups. Take a node offline to test quorum.

Cells in one group share a log. A group root points to the current SQLite image for each cell. Write to one cart and watch its version advance while the other cart keeps its image.

## Follow a named command

A follower can receive the request. The ready leader runs the command on a private image.

```mermaid
sequenceDiagram
  Client->>Leader: Cell name and command ID
  Leader->>Leader: Prepare change and receipt
  Leader->>Voters: Append pages and receipt
  Voters-->>Leader: Acknowledge after disk sync
  Leader->>Leader: Commit on a majority
  Leader->>Leader: Apply and publish group root
  Leader-->>Client: Reply after proof and authority check
```

Followers apply the committed changes without rerunning the handler.

The [Raft counter](../../../../examples/raft-counter/README.md) runs one three-voter group on a single machine. The simulator adds a second group to compare leaders.

## What is shared?

| Boundary | Owns | Consequence |
| --- | --- | --- |
| Logical cell | SQLite state, command identity, per-cell history | Two names in one group remain independent |
| Physical group | Ordered log, membership, leader and commit progress | Replicas agree on one history. A busy cell can contend for group resources |
| Node | Execution, transport and storage capacity for many groups | A single outage can affect several elections |
| Fleet catalog | Placement and lifecycle coordination | Moving a physical group preserves the logical business identity |

## Choose the output condition

[Quorum](../durability/quorum.md) waits for commit and durable publication. [S3](../durability/s3.md) also requires verified coverage of the exact command. Keep the original ID when a reply disappears. A stronger retry can wait on archive progress without applying the command twice.

## Read the right version

Choose the weakest read that meets your consistency requirement.

| Read mode | What the reader needs |
| --- | --- |
| `Stale` | A local committed image |
| `RecentSource` | A source observation within the age limit |
| `AtLeast` | A valid version token and a matching or newer image |
| `Linearizable` | A leader barrier and an image that covers it |
| `LinearizableAfter` | A newer cell version, then a strong read |

A replica status sample cannot establish the leader barrier. [Compare the five read paths](../../../../crates/cellar/durability/raft/cell_groups/read_authority.rs).

## Change membership carefully

The simulation assumes fixed voters and a successful election when a majority remains. Real replacements must establish authority, catch up and satisfy membership and recovery requirements. A learner joining a group does not count as a voter. A snapshot alone cannot authorize a new leader.

[Application contract](../../../../docs/design/multi-raft/README.md) · [Shared groups](../../../../docs/design/multi-raft/cell-groups.md) · [Qualification](../../../../docs/19-testing-qualification.md) · [Fleet maintenance](../../../../docs/design/multi-raft/fleet-operations.md)

## Build a three-member lab

The real example runs one group with two logical counters. It requires the repository Rust toolchain, OpenSSL, curl, Python 3 and jq for the client commands below. Reserve ports 9901–9903 for native HTTP and 9911–9913 for Axum. Keep the entire data directory between runs. The fixed identity values and the public TLS fixtures are for loopback development only.

Run from the repository root in terminal one. The command creates a private token on first use. Keep the token file out of source control.

```sh
set -e
dir=examples/.cellar/raft-counter
mkdir -p "$dir"
if [ ! -e "$dir/http-token" ]; then
  (umask 077 && openssl rand -hex 32 > "$dir/http-token")
fi
fixtures=crates/cellar/transport/tcp/fixtures
cargo run --locked -p cellar-main --bin cellar-raft-counter -- \
  "$dir" "$fixtures/ca.der" "$fixtures/server.der" \
  "$fixtures/key.der" "$dir/http-token"
```

Wait for the three nodes to finish startup. A fresh cluster provisions one all-range group and enrolls the counters. A retained cluster must reopen its existing history. An incomplete restore can fail startup even when local SQLite files exist.

### Observe two histories in one log

In terminal two, run the following once against a fresh lab. Generate one client identity and send sequence 1 separately to each counter. The namespace and the client are the same. The target histories differ.

```sh
base=http://127.0.0.1:9901
token=$(cat examples/.cellar/raft-counter/http-token)
client=$(openssl rand -hex 16)
until_ms=$(python3 -c 'import time; print(int(time.time()*1000)+300000)')
write_cell() {
  curl -fsS -X POST "$base/counters/$1?delta=$2" \
    -H "Authorization: Bearer $token" \
    -H "x-command-id: $client:1" \
    -H "x-retry-until-ms: $until_ms" \
    -H 'x-write-durability: quorum'
}
one=$(write_cell one 7)
two=$(write_cell two 31)
printf '%s\n' "$one" "$two" |
  jq '{cell, value, sequence, group, index, term, durability}'
```

On clean state, one has value 7 and two has value 31. Their group IDs match, their cell identities differ, and the second write has a later group index. A shared log can contain enrollment and maintenance entries, so avoid assuming consecutive indices.

If a request fails during the experiment, keep the shell variables and retry just the affected call. Regenerating the client ID starts a different operation.

### Carry a minimum version across hosts

Keep terminal two open. Read the first counter through the second node’s Axum listener, using the token returned by the native listener. The minimum belongs to the cell’s logical history. A later group position by itself cannot satisfy it.

```sh
minimum=$(printf '%s' "$one" | jq -er '.version_token')
read_at_least() {
  curl -sS -i "http://127.0.0.1:9912/counters/$1" \
    -H "Authorization: Bearer $token" \
    -H 'x-read-consistency: at-least' \
    -H "x-min-version: $minimum"
}
read_at_least one
read_at_least two
```

The first read should return 200 and value 7 in this isolated run. The second deliberately presents the wrong history and should return 409. That refusal protects the client from accidentally substituting another object’s progress.

| Observation | How to interpret it | Next action |
| --- | --- | --- |
| Same group, different cell | Two logical databases share a placement | Track read tokens by cell |
| A gap in group indices | The log includes work beyond this counter | Compare the cell sequence and command receipt |
| A follower receives a POST | It can route to an observed leader | The serving leader must still check authority |
| An AtLeast query cannot reach its minimum | The selected image may lag, or the history is wrong | Inspect the typed refusal before selecting a new target |
| No majority | A new command cannot commit | Recover the members and verify readiness before retrying |

## Test a preserving restart

Stop the manual example with Ctrl-C and wait for all six listeners to close. Run the independent [restart drill](../../../../examples/raft-counter/smoke.py) with its own empty directory. It first exercises failed startup, then checks command retries, reads and archive coverage across a restart. Its output directory contains sensitive local test state.

```sh
cargo build --locked -p cellar-main --bin cellar-raft-counter
run=$(mktemp -d)
python3 examples/raft-counter/smoke.py \
  target/debug/cellar-raft-counter "$run/nodes"
```

For a deployment review, record which nodes share a disk, power supply or availability zone. A local three-node drill can prove process behavior while all three copies still share a single machine failure domain.
