# Quorum durability

A Raft write can return after commit and durable image publication while the archive catches up.

## What two of three means

The ready leader needs one other voter to persist the same current-term entry. Learners and voters in other groups don’t count.

1. Check the command ID and run the handler on a private image.
2. Replicate the change and receipt. Commit with a majority.
3. Apply the entry and publish the durable image.
4. Verify the receipt, authority and required proof before replying.

Followers apply committed changes without rerunning the handler. A Quorum reply can precede the archive if the namespace permits it.

## Request contract

The [three-voter counter](../../../../examples/raft-counter/README.md) defines these headers for its own HTTP clients. The [request example](https://cellule.dev/docs/durability/quorum/#example-code-0) shows a client command and a retry with the same ID.

| Header | What to send | On a retry |
| --- | --- | --- |
| `x-command-id` | A nonzero 16-byte client ID in hex and a sequence number separated by a colon | Reuse the exact pair |
| `x-retry-until-ms` | An absolute Unix deadline in milliseconds | Preserve it even when switching listeners |
| `x-write-durability` | The requested proof, subject to the namespace minimum | The same command can request stronger proof |

Keep the cell and input stable too. Each of the two example cells owns its own receipts. Changing the delta for a recorded ID produces a conflict.

## Lose a voter or a reply

| Failure | What to do |
| --- | --- |
| One follower lost | Check that the remaining voters form a majority |
| Leader lost | Wait for an elected leader to become ready |
| Majority lost | Restore quorum before attempting new writes |
| Reply lost | Reconcile the same command ID and input |

An S3 minimum requires [archive proof](s3.md). With Quorum, losing every replica before archival can lose an acknowledged update.

[Command contract](../../../../docs/design/multi-raft/README.md) · [Host implementation](../../../../crates/cellule/durability/raft/README.md)

## Verify a lost reply without counting twice

Start the [local group](../architecture/multi-raft.md#build-a-three-member-lab) in another terminal. Leave the counter idle during this test.

Save the retry fields before the first POST. Keep the bearer token in its original file.

```sh
work=$(mktemp -d)
openssl rand -hex 16 > "$work/client"
python3 -c 'import time; print(int(time.time()*1000)+300000)' > "$work/until"
printf '%s\n' 7 > "$work/delta"
printf 'Retain this retry directory: %s\n' "$work"
```

Reuse `work` and keep both receipts. The second call sends the same command through the other HTTP implementation.

Compare the results as if the first reply had been lost.

```sh
submit_counter() {
  curl -fsS -X POST \
    "http://127.0.0.1:$1/counters/one?delta=$(cat "$work/delta")" \
    -H "Authorization: Bearer $(cat examples/.cellule/raft-counter/http-token)" \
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

The output gate advances through committed, applied and queryable states. The [release check](https://cellule.dev/docs/durability/quorum/#example-code-2) shows the threshold in the decision core. When independent archive recovery is a requirement, continue with [the stronger retry](s3.md#upgrade-the-same-command) before the original deadline expires.
