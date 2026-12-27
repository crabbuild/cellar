# Choose a durability model

Choose the evidence a host must collect before telling a caller its write succeeded.

For Raft, choose how much proof the caller needs for each command.

| Path | Before a successful write response | A failure to plan for |
| --- | --- | --- |
| [Local development](local.md) | The development store persists locally | Deleting the directory removes the test state |
| [Bucket](bucket.md) | The required write reaches the object store | Upload stalls delay success |
| [Fleet](fleet.md) | Configured durable peer proof or bucket fallback covers the position | A follower may have acknowledged history missing from a bucket restore |
| [Quorum](quorum.md) | Raft commits the entry and publishes the durable image | A majority is unavailable or the archive still lags |
| [S3](s3.md) | The committed command also has verified archive coverage | A committed command may still wait on archive storage |

## Two separate decisions

Bucket and Fleet describe the ordinary ownership and replication paths. Local development uses a private storage backend for testing. Quorum and S3 are the two values of the Raft command durability contract. The namespace minimum can raise the effective requirement. A Raft command cannot use an ordinary Fleet follower acknowledgement in place of a quorum.

## Match the loss model

If the latest acknowledged update must already be recoverable from an independently retained archive, check what the proof covers, which objects the image references and how that archive will be restored. A valid archive does not give a replacement node authority to serve.

Choose a failure drill before production. Compare a process restart with loss of a physical disk, loss of a majority and loss of storage access. Each destroys different evidence. Keep a client-side record of acknowledged and unresolved operations to verify the result.

[Explore the Multi-Raft architecture](../architecture/multi-raft.md) or [plan a recovery drill](../../../../docs/18-recovery-backup.md).
