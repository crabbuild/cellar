<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Cloud-neutral Cellar deployment for Crab Actions

Purpose: Deploy the same application and native sandbox workload independently on AWS, GCP and Azure, with Crab Actions as the first consumer.

[Design library](../README.md) · [Compute and autoscaling contract](autoscaling.md) · [Phased implementation plan](implementation.md)

**Proposed design.** No cloud deployment, production isolation profile or
autoscaling result is claimed. All new names, configuration fragments and
interfaces below are design proposals. The [delivery gates](implementation.md#release-decision)
apply separately to each cloud, region, machine image and release.

## Decision and scope

Ship one versioned Linux application package and one approved job image per
target architecture. Bind their logical requirements to resources in the
operator's account. Start with a single regional fleet in one trust domain,
stable application nodes and a separate pool of elastic execution nodes.
Repeat the same workload in three independent environments.

Crab should be able to run a private repository's shell job, stream its output,
cancel it and publish a check for the captured commit with the same workflow
definition in all three environments. Adding a runner must require no application
release. Losing a runner must never turn a missing exit record into a passing check.

| Decision | Reason and limit |
| --- | --- |
| Use native Cellar execution on Linux VMs | Reuse named child ownership, placement, process control and cleanup. Each cloud supplies machines. An external sandbox account is unnecessary. |
| Keep application nodes outside elastic runner groups | A queue spike or scale-in must preserve repository authority, durability witnesses and controller availability. |
| Bind resources at deployment | Keep cloud SDKs, resource identifiers and credentials out of job code and the portable application manifest. |
| Support existing dedicated machines first | Operators can test enrollment and control without granting cloud mutation privileges. Fixed pools report saturation to the application. |
| Qualify one homogeneous job shape per pool | This gives admission and the autoscaler a common unit. Separate profiles cover other sizes and isolation requirements. |

Cross-cloud state movement, simultaneous writers in different clouds, automatic
regional failover, Kubernetes, managed task backends, GPU scheduling, public
forks and arbitrary privileged images are separate projects. Changing a bucket
binding does not migrate a fleet. A migration requires a complete recovery set,
fencing of the source and an independently rehearsed cutover.

## Source baseline and gaps

The following sources have different release boundaries. Record exact source,
lockfile, features and image digests for the candidate used in each test.

| Inspected source | Existing behavior | Work for this design |
| --- | --- | --- |
| Cellar checkout `877557ede`, [provider contract](../../../crates/cellar-container/providers.md) and [named children](../../../crates/cellar-container/child_executor.rs) | Host-selected providers and authenticated children. The 0.2.0 workspace includes [opt-in managed native commands](../../../crates/cellar-container/allocations.md#host-managed-native-commands). | Select a released, matching host and adapter pair before implementing the runner. |
| [Placement](../../../crates/cellar-container/allocations.md#place-new-children-by-capacity) and [local admission](../../../crates/cellar/containers/capacity.rs) | Advisory class samples, final local instance and memory bounds, retained uncertain reservations. | Prove role-specific routing, enforce all resource limits and publish reliable demand and drain observations. |
| [Object storage](../../../crates/cellar/storage/object/bucket.rs) and [replication](../../../crates/cellar/durability/replication/backend.rs) | S3 and Azure use ETags for conditional writes. GCS uses generation preconditions. Replica clients handle backend differences. | Exercise real credentials, pagination, conflicts, ambiguous writes, restoration and ownership under each selected profile. |
| [Crab manifest](https://github.com/crabbuild/crab/blob/6b6fca8d1a17753841b2cdd9e61b4bf5c7350d5b/Cargo.toml) and [runtime](https://github.com/crabbuild/crab/blob/6b6fca8d1a17753841b2cdd9e61b4bf5c7350d5b/crates/crab-server/src/cells/runtime.rs) | Crab pins `cellar-main = 0.2.2`, maps all three storage families and leaves the container engine and declarations empty. | Wire a private runner mode, dedicated execution class and deployment bindings. |
| [Crab Actions proposal](https://github.com/crabbuild/crab/blob/6b6fca8d1a17753841b2cdd9e61b4bf5c7350d5b/crab/docs/architecture/crab-actions-runner.md) and [Cellar v0.2.2 managed commands](https://github.com/crabbuild/cellar/blob/v0.2.2/crates/cellar-container/allocations.md#host-managed-native-commands) | The proposal assessed 0.1.2. Version 0.2.2 documents one managed execution per dedicated native child generation, with submit, observe, read, acknowledge and cancel. | Verify the published artifacts together. Ordinary child executors, remote providers and shared consensus classes cannot inherit this qualification. |

## Deployment topology

The diagram shows one deployment. A solid arrow identifies the caller or the
source of a state change. Only the trusted controller can change a pool.

```mermaid
flowchart TB
    Operator["Operator and infrastructure modules"] --> Resources["Network, identity, storage and VM groups"]
    Operator --> Release["Verified release and binding plan"]
    Release --> Serving["Stable application nodes"]
    Release --> Controller["Pool controller"]
    Serving --> Run["Crab Repository and ActionRun cells"]
    Run -->|eligible demand| Controller
    Controller -->|inspect, grow, retire| Group["One regional VM group per profile"]
    Resources --> Group
    Group -->|boot and enroll| Workers["Private Cellar execution nodes"]
    Run -->|named child via authenticated Cellar RPC| Workers
    Workers -->|local admission| Job["Isolated job container"]
    Job -->|scoped checkout| Git["Crab Git service"]
    Workers -->|bounded output| Run
    Run -->|immutable logs and receipts| Store["Application object storage"]
    Serving --> Fleet["Fleet leases, logs and replicas"]
    Workers --> Fleet
```

### Owners and interfaces

| Owner | Durable responsibility | Authority boundary |
| --- | --- | --- |
| Crab Repository and ActionRun cells | Source retention, workflow graph, fair admission, attempt identity, logs and result publication | Submit ordinary sandbox operations and report eligible demand. No cloud API client or second placement database. |
| Cellar runtime and native executor | Parent catalog, child generation, routing, engine identity, execution evidence, cleanup and recovery | Only the current owner can admit work. Existing durability and output gates precede effects. |
| Infrastructure operator | Account scope, network, stable nodes, encrypted disks, registry, pool templates, maximum capacity, policies and release promotion | Provision or reference resources with reviewed infrastructure changes. Keep destructive permissions separate from runtime identities. |
| Pool controller | Observed capacity, durable decisions, provider operation receipts and drain coordination | One authorized writer per managed pool. Cannot invoke jobs, change templates, delete storage or publish checks. |
| Cloud adapter | Map a verified pool identity to cloud calls and normalized observations | Never choose an application, acquire a cell lease or infer job success from VM state. |

Use OpenTofu-compatible modules as the first provisioning interface. Accept
existing network, registry, storage and dedicated pool identifiers after the
same preflight. Keep state encrypted, access-controlled and locked per
environment. An imported resource defaults to reference-only. Explicitly
transfer pool capacity ownership before enabling writes.

The module owns initial size, hard limits, placement zones and launch template.
After handoff it ignores the live desired count. Reject a competing native
autoscaler or a deployment plan that would reset capacity. Keep provider health
replacement and maintenance visible as independent, potentially abrupt events.
Use a new pool for template changes that cannot preserve an active generation.

### Deployment inputs

The proposed portable fragment declares required behavior. The release
manifest resolves the image alias to a reviewed platform digest and a verified
Cellar image archive. The same artifact is promoted between providers.

```toml
[execution.build]
class = "CrabBuild"
namespace = "SANDBOXES"
platform = "linux/amd64"
image = "crab-shell"
runtime = "runsc"
managed_execution = true
cpu_millis = 2000
memory_mib = 8192
scratch_mib = 20480
max_pids = 256
max_seconds = 1800
services = ["checkout"]
public_internet = false

[host.logs]
capabilities = ["immutable-create", "read", "checksum"]
```

An operator supplies a separate environment fragment. The values are examples
for a qualification fixture. A trusted inventory resolves each reference to a
scoped resource, region, identity and network. Other clouds supply the same
keys with their own inventory.

```toml
[deployment]
provider = "aws"
region = "us-west-2"
fleet = "crab-test"
fleet_storage_ref = "fleet-data"
logs_ref = "action-logs"
registry_ref = "release-images"
checkout_ref = "git-read"

[pools.build]
mode = "managed"
group_ref = "build-linux-a"
template_ref = "runner-release-7"
min_nodes = 2
max_nodes = 20
warm_slots = 2
max_growth_per_decision = 3
idle_seconds = 600
```

Planning joins requirements to inventory. Reject duplicate assignments, unknown
fields, invalid bounds, unsupported isolation, incompatible CPU architecture,
unavailable quotas, missing service grants and mutable image references.
Show the effective limits, pool ownership, expected permissions, retained
resources and replacements before applying. Resolve CPU and memory to a supported
native class shape (here `standard-3` in the inspected checkout). Refuse
silent rounding and default sizes. A read-only plan cannot enroll nodes,
allocate compute or submit jobs.

Hash the canonical resolved profile, including account scope, image, class,
isolation, execution permission and service policy. Exclude credentials and
ephemeral capacity observations. Bind the executor configuration digest to
that version on every host. Rotate secret material independently. Retain old
executors and service routes until their exact generations have retired.

## Provider mappings

Each deployment selects one column. These are integration targets. The
[adapter contract](autoscaling.md#cloud-operations) defines the evidence
required before an adapter may mutate a pool.

| Binding | AWS | Google Cloud | Azure |
| --- | --- | --- | --- |
| Runner group | EC2 Auto Scaling group | Regional Compute Engine managed instance group | Virtual Machine Scale Set with pinned orchestration mode |
| Resource scope | Account, region, group ARN | Project, region, group resource and numeric identity | Tenant, subscription, resource group, scale set and unique incarnation |
| Fleet and artifact objects | S3 `s3://` | Cloud Storage `gs://` | Blob Storage `az://` plus storage account |
| Persistent node data | EBS | Persistent Disk | Managed Disks |
| Release image source | [ECR](https://docs.aws.amazon.com/AmazonECR/latest/userguide/what-is-ecr.html) | [Artifact Registry](https://docs.cloud.google.com/artifact-registry/docs/overview) | [Container Registry](https://learn.microsoft.com/en-us/azure/container-registry/container-registry-intro) |
| Host authentication | [EC2 IAM role](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/iam-roles-for-amazon-ec2.html) | [Attached service account](https://docs.cloud.google.com/compute/docs/access/service-accounts) | [Managed identity](https://learn.microsoft.com/en-us/entra/identity/managed-identities-azure-resources/overview) |
| Network and secret source | VPC, Secrets Manager | VPC, Secret Manager | Virtual Network, Key Vault |
| Operations export | CloudWatch | Cloud Monitoring | Azure Monitor |

### Start and protect a fleet

1. **Provision.** Separate public application ingress from private peer and
   management listeners. Establish DNS, authenticated peer transport, storage
   endpoints, identity grants and encrypted local volumes across the chosen
   failure domains. Keep fleet data, controller records, logs and disposable
   caches under separate access policies.
2. **Install.** Build the native host for the selected platform. Verify the
   executable, application schema, dependency lock and image archive digests.
   Stage registry content through the deployment pipeline into Cellar's
   [image loading path](../../../crates/cellar/containers/mod.rs). Do not
   assume an engine can directly use a registry alias as a Cellar image.
3. **Recover.** Start stable nodes with unique identities and exclusive data
   roots. Check fleet storage and lease paths, readiness, peer authentication,
   durable writes and readback. Exercise the [recovery contract](../../18-recovery-backup.md)
   before directing traffic. Preserve independent capacity for controller
   recovery and runner handoff.
4. **Enroll.** Verify each machine's identity against live pool membership,
   deployment, template revision and a one-use enrollment challenge. Issue
   short-lived peer credentials bound to the node incarnation. Refuse duplicate
   identities and reused roots. Require engine, image, network and limit probes
   before advertising any slots. A runner is a trusted fleet member.
5. **Admit.** Register the same execution class and configuration on routing
   hosts and runners. Serving hosts have no engine socket. Enforce role-aware
   placement in both directions, including after an ownership change. Keep
   ordinary repository cells and their required durability witnesses off
   disposable workers. Block activation if the chosen release cannot enforce
   those restrictions.
6. **Promote.** Canary one compatible runner and a private test repository.
   Verify the complete job, cleanup and a durable application read after
   takeover. Increase traffic by profile. Follow the [rollout contract](../../12-packaging-deployment.md)
   for executable changes.

## Crab Actions as the first workload

Start with manually dispatched, same-repository Linux shell jobs. Crab owns
workflow validation, dependency ordering, source retention, authorization
and required-check policy. A proposed private `crab-server runner` mode starts
the execution node without public repository routes. Keep the public server
and the runner on the same compatible application release.

| Step | Required transition | Failure behavior |
| --- | --- | --- |
| Capture | Pin the exact source and workflow commits through Crab's Git owner. Bind repository UUID, run, run attempt, job and job attempt to an immutable manifest. | Reject or retain a visible blocking run if capture fails. Never silently check out a newer branch head. |
| Admit | Apply repository and fleet budgets, dependency readiness and fair queueing. Persist an attempt-keyed permit and an outbox entry before allocation. | A proven pre-submission refusal can return the permit once and requeue. An uncertain start retains its charge. |
| Allocate | Open `SandboxCatalog` in the owning root invocation. Start one named child per attempt with a stable name derived from that identity. Persist its complete checkpoint. | Reopen and inspect the original name and generation on response loss. Never issue a new name to escape uncertainty. |
| Execute | Register `ChildExecutor::native_with_executions` on the selected release. Check capabilities. Submit a single in-sandbox step driver with an execution ID and manifest digest. | Reject a changed command under the same identity. Observe the original execution after interruption. Never reconstruct process handles in a later event. |
| Collect | Read bounded frames by acknowledged cursor. Redact, conditionally store each immutable chunk and commit its manifest entry before acknowledging the frame. | Compare digests on duplicate sequence. Cancel on sink failure. Missing output, collection failure or an unknown exit cannot pass. |
| Publish | Verify termination, successful exit, complete output, matching attempt and commit, and no cancellation or expired authority. Deduplicate the provider-bound result at the Repository owner. | Stale, partial and cancelled attempts cannot replace the selected result. A rerun has a fresh identity. |
| Retire | Persist deletion intent, confirm exact child retirement and release the permit once. Track child data erasure through the ordinary catalog barrier. | Continue reconciliation without client traffic. Job completion or VM disappearance alone cannot release uncertain cleanup. |

The output path must keep pace with the runner. The v0.2.2 contract bounds
each frame at 64 KiB and each in-memory encrypted spool at 8 MiB and 4,096
frames. Test a slow sink and a lost acknowledgement. The controller never
buffers logs. Persist business decisions in short transactions and perform
external effects only after the required durability proof.

### Isolation and dependency access

Use an approved nonprivileged image, explicit `runsc`, hard CPU, memory,
process and scratch limits, and a fresh workspace per attempt. Deny host
mounts, engine sockets, peer endpoints, metadata, inherited credentials and
general internet access. Keep signing, result publication and storage
credentials on trusted hosts.

**Network compatibility is a blocking gate.** The [current network helper](../../../crates/cellar/containers/network/mod.rs)
requires explicit `runc`. Qualify a separate restricted network path compatible
with `runsc` before enabling checkout. Start with an offline fixture. Refuse
networked jobs until the combined profile passes. Never downgrade the runtime
to make a service reachable.

Grant checkout through a short-lived, read-only capability for the retained
commit and attempt. Revoke it on cancellation or expiry. Later profiles may
add a package mirror and content-addressed caches scoped to repository, trust
level, platform and dependency lock. Only trusted publishers can promote cache
entries. Cache misses must obey the same egress policy.

## Operational boundaries

On rollback, stop new allocations for the affected revision, pause pool
mutations, keep observation and retirement running and restore the previous
compatible release for new work. Preserve journals, local roots, old bindings
and storage policies until recovery and erasure obligations finish. Refuse
a destructive infrastructure plan while those references exist.

Use the [autoscaling state machine](autoscaling.md) to remove runners.
Stable node replacement follows [fleet operations](../../17-operations.md)
and [topology requirements](../../13-fleet-topology.md). A container scratch
disk, a fleet recovery root and a cache have different retention contracts.
An abrupt loss can block recovery. Keep the affected scope closed until
the required evidence is available.
