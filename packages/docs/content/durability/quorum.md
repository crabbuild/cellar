# Quorum durability

Use Quorum when a Raft command may return after commit and durable image publication, while archive coverage catches up separately.

## What two of three means

In a stable three-voter group, the leader and one other voter can form a majority. Two learners cannot. A healthy node in a different group has no vote in this log. The diagram assumes a ready leader, current membership and durable replication of the same current-term entry.

1. The leader checks the command identity and executes the registered operation on a private image.
2. The leader replicates the resulting changes and receipt. Followers apply the committed changes without running the business callback.
3. Raft establishes commit. The serving path still needs durable image publication and the applicable output checks.
4. A Quorum response can now return if the namespace minimum permits it. The archive can lag this command.

## Request contract

The [three-voter counter](../../../../examples/raft-counter/README.md) defines these headers for its own HTTP clients. The Request tab shows a client command and a retry with the same ID.

| Header | What to send | On a retry |
| --- | --- | --- |
| `x-command-id` | A nonzero 16-byte client ID in hex and a sequence number separated by a colon | Reuse the exact pair |
| `x-retry-until-ms` | An absolute Unix deadline in milliseconds | Preserve it even when switching listeners |
| `x-write-durability` | The requested proof, subject to the namespace minimum | The same command can request stronger proof |

Keep the cell and input stable too. Each of the two example cells owns its own receipts. Changing the delta for a recorded ID produces a conflict.

## Lose a voter or a reply

Losing a follower can leave a majority. Losing the leader requires election and readiness before another leader can admit work. Without a majority, a new command cannot commit. A timeout after submission does not tell the caller which stage completed. Reconcile with the original identity and input.

If the namespace minimum is S3, the caller still waits for [archive proof](s3.md). With a Quorum minimum, losing every replica before archive coverage may lose an acknowledged update. Qualify the intended failure domains.

[Read the command contract](../../../../docs/design/multi-raft/README.md) · [Inspect the host](../../../../crates/cellar/durability/raft/README.md)

## Verify a lost reply without counting twice

Start the [local group](../architecture/multi-raft.md#build-a-three-member-lab) in another terminal. Use this sequence on an otherwise idle counter. The working directory is private to the current client. It retains the retry fields on disk before the first POST. The bearer stays in the lab’s original token file.

```sh
work=$(mktemp -d)
openssl rand -hex 16 > "$work/client"
python3 -c 'import time; print(int(time.time()*1000)+300000)' > "$work/until"
printf '%s\n' 7 > "$work/delta"
printf 'Retain this retry directory: %s\n' "$work"
```

Run the next block using the same `work`. Keep the first receipt for comparison. The second call uses the other HTTP implementation and the same immutable command. To simulate a lost reply, imagine that only the second result was visible to the caller.

```sh
submit_counter() {
  curl -fsS -X POST \
    "http://127.0.0.1:$1/counters/one?delta=$(cat "$work/delta")" \
    -H "Authorization: Bearer $(cat examples/.cellar/raft-counter/http-token)" \
    -H "x-command-id: $(cat "$work/client"):1" \
    -H "x-retry-until-ms: $(cat "$work/until")" \
    -H "x-write-durability: $2"
}
submit_counter 9901 quorum > "$work/first.json"
submit_counter 9912 quorum > "$work/retry.json"
jq -es '.[0].value == .[1].value and
        .[0].cell == .[1].cell and
        .[0].incarnation == .[1].incarnation' \
    "$work/first.json" "$work/retry.json"
```

The comparison should print `true`. A fresh counter returns 7 twice. A reused counter returns its previous value plus 7 for both receipts. Compare a current read as well if other clients are writing. The receipt describes this command’s result, which may already be older than the live total.

### Diagnose an unexpected result

| Condition | Meaning in this example | Safe response |
| --- | --- | --- |
| HTTP 400 | Invalid request shape or unavailable target | Validate the name, ID, deadline and header combination |
| HTTP 409 with changed delta | The same operation identity already names another input | Find the saved request. Allocate a new identity only for new business work |
| HTTP 422 | Supplied operation digest differs from the registered contract | Check the deployed command version and client contract |
| An ambiguous result | Dispatch may have reached the leader | Preserve the ID, input and original deadline, then reconcile |
| The deadline has expired | The original retry guarantee is bounded | Inspect business evidence before deciding on another mutation |

The output gate advances through committed, applied and queryable states. The Release tab shows the threshold in the decision core. When independent archive recovery is a requirement, continue with [the stronger retry](s3.md#upgrade-the-same-command) before the original deadline expires.
