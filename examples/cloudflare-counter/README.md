<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Cloudflare counter

A durable counter on one Cloudflare Container. SQLite runs on the container's disk, R2
makes each change durable, and a web page shows where every request spends its time.

It shows how to run a Cellule host behind a Worker, how to make a write safe to retry,
and how to wait until a change is durable before you answer.

## Run it

You can run the counter on your own machine without a Cloudflare account:

```sh
cargo run --locked -p cellule --bin cellule-cloudflare-counter
```

It listens on `127.0.0.1:8080` and keeps its state until you stop it.

## Try it

Every change carries a client ID and a sequence number that starts at 1:

```sh
url=http://127.0.0.1:8080/api/counters/demo
id=00000000-0000-4000-8000-000000000001

curl -sS "$url"
# {"count":"0","duplicate":false,"version":"0"}

curl -sS -X POST "$url?client=$id&sequence=1&action=add&delta=5"
# {"count":"5","duplicate":false,"version":"1"}

# The same request again returns the saved answer. It does not add 5 twice.
curl -sS -X POST "$url?client=$id&sequence=1&action=add&delta=5"
# {"count":"5","duplicate":true,"version":"1"}

# A different change cannot reuse a sequence number.
curl -sS -X POST "$url?client=$id&sequence=1&action=add&delta=9"
# {"error":"Sequence conflict; mutation was not repeated","lastSequence":1}
```

## How it works

```mermaid
sequenceDiagram
    participant P as Browser
    participant W as Worker and Durable Object
    participant C as Counter cell
    participant R as R2
    P->>W: POST with client and sequence
    W->>C: Forward once
    C->>C: Save value and receipt in one transaction
    C->>R: Publish the change
    R-->>C: Stored
    C-->>P: Count, with the time of each stage
```

- [main.rs](main.rs) is the Cellule application. The `demo` and `check` counters are
  separate cells, each with its own database.
- The value and the client's receipt change together, so a retry can always tell
  whether the first attempt counted.
- `storage.sync().await` holds the answer until the change is durable. Reads do not
  call it.
- [worker.js](worker.js) serves the page, starts the container, and forwards each
  change once. If the answer is lost, the page offers a retry with the same identity.
- [entrypoint.sh](entrypoint.sh) selects bucket durability and points the host at R2.

## Deploy it

This creates a Worker, a Durable Object, a Container and an R2 bucket in your
Cloudflare account, which can cost money. You need Docker, Python 3 and Node.js.

1. Put your credentials in a private file outside the repository, such as
   `~/.cf.env`:

   ```sh
   CF_ACCOUNT_ID=YOUR_ACCOUNT_ID
   CF_API_TOKEN=YOUR_CLOUDFLARE_API_TOKEN
   CF_ACCESS_KEY_ID=YOUR_R2_ACCESS_KEY_ID
   CF_SECRET_ACCESS_KEY=YOUR_R2_SECRET_ACCESS_KEY
   CF_S3_API_ENDPOINT=https://YOUR_ACCOUNT_ID.r2.cloudflarestorage.com
   ```

   The token must be allowed to deploy Workers and Containers and to list and create
   R2 buckets. The R2 keys need read and write access to the bucket.

2. Choose your own names in [wrangler.jsonc](wrangler.jsonc): `name`, and one bucket
   name in both `bucket_name` and `R2_BUCKET`.

3. Deploy. The script also writes the source revision into `wrangler.jsonc`.

   ```sh
   npm ci --prefix examples/cloudflare-counter
   python3 examples/cloudflare-counter/deploy.py \
     --credentials ~/.cf.env --docker-context YOUR_DOCKER_CONTEXT
   ```

4. Check the URL that it prints. The check changes the separate `check` counter and
   puts its value back. Run one at a time.

   ```sh
   python3 examples/cloudflare-counter/verify.py \
     https://YOUR_WORKER.YOUR_SUBDOMAIN.workers.dev
   ```

The script stores the R2 keys as Worker secrets and never prints them.

## Read the timings

Open the URL, change the count, and select a request. The stages overlap, so do not
add them up.

| Stage | What it covers |
| --- | --- |
| Cloudflare edge | The whole request inside the Worker |
| Container readiness | Waiting for the container to start |
| Container request | The request to the container and its full answer |
| SQLite work | The queries inside the cell |
| R2 durability gate | Waiting until the change is durable, including the upload |
| R2 PUT, GET, DELETE probe | A separate test from the Worker, not Cellule's own traffic |

The `server-timing` header carries the same numbers, and `verify.py` can fail on a slow
read: see `--max-read-cell-ms` and `--max-read-dispatch-ms`.

## Limits

- The page is public. It has no sign-in and no separation between users.
- It runs one node in one container, so it has no failover.
- Each counter remembers at most 256 clients, then answers 429. Resetting the count
  keeps the receipts.
- The page keeps the last 500 measurements of one tab. They do not predict production
  latency.

## Clean up

Delete the Worker and its Container application with Wrangler or in the Cloudflare
dashboard. Deleting the R2 bucket destroys the counters for good.

## Learn more

- [Storage and transactions](../../docs/06-storage-transactions.md) explains when an
  answer waits for durability.
- [Packaging and deployment](../../docs/12-packaging-deployment.md) covers other ways to
  run a host.
- [Cloudflare Containers](https://developers.cloudflare.com/containers/) documents
  instance types and container lifecycle.
