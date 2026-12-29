# From checkout to a running node

Take a native build through staging, start a node and check that it can serve requests.

Start with the counter and a test store. Keep the current executable and its configuration until the new version has passed acceptance.

## Prepare the candidate

Follow the [quickstart](../../../../docs/02-quickstart.md) to verify the application locally. Build on the target architecture or select a supported target explicitly. Verify the project's build profile before a release. The counter selects a development profile.

```sh
cargo run -p cellar-main --bin cellar --locked -- build examples/native-counter/project.json --output counter-package
```

Inspect the manifest, target and executable digest. Record the source revision and dependencies. For language runtimes, capture the verified environment too.

## Publish and install

Use a staging bucket with a dedicated credential provider. With the CLI installed and the staging values supplied, publish, then install to a fresh executable path.

```sh
cellar deploy counter-package --bucket "$STAGING_BUCKET" --region "$STAGING_REGION"
cellar install counter-package --bucket "$STAGING_BUCKET" --region "$STAGING_REGION" --output ./counter-v1
./counter-v1 --help
```

Publishing stores the package. Installation verifies and writes the executable. Neither operation starts the new process.

## Start and observe

Choose the [storage posture](../durability/index.md), listeners, data directory and supervisor using the [compiled host options](../../../../docs/23-cli-reference.md). Keep management traffic private. Admit traffic only after recovery and health checks pass. Increment a new staging counter once, read it again and compare it with a second name. Drain and restart, then repeat the reads.

## Decide whether to proceed

Stop the rollout if ownership, readiness or durability cannot be established. Preserve logs and reconcile unknown writes. Roll back only when the prior binary is compatible with the resulting data and manifests. Record the decision in the [release checklist](../../../../docs/templates/release-checklist.md).

[Deployment contract](../../../../docs/12-packaging-deployment.md) · [Recovery drill](../../../../examples/distributed-fleet/README.md) · [Production gates](../../../../docs/21-production-readiness.md)

## Prove a staging restart

Use the installed counter’s application URL in `STAGING_ORIGIN`, without a trailing slash. Pick an unused name and keep a read-only control. Run this in an isolated staging namespace where you can stop the host. The probe leaves one small test record.

```sh
: "${STAGING_ORIGIN:?Set STAGING_ORIGIN to the staging counter}"
probe="acceptance-$(openssl rand -hex 8)"
printf 'Record the probe name before posting: %s\n' "$probe"
curl -fsS "$STAGING_ORIGIN/counters/$probe" | jq -e '.count == 0'
curl -fsS -X POST "$STAGING_ORIGIN/counters/$probe" | jq -e '.count == 1'
```

Wait for each check to print `true` before proceeding. If the POST times out, record the result as unknown and look up the same name. Rerunning a POST can turn a successful but unobserved first increment into a double write.

Drain the process through the chosen supervisor. Save the shutdown report, restart with the same data and wait for recovery admission. In the **same terminal**, run only the reads.

```sh
curl -fsS "$STAGING_ORIGIN/counters/$probe" | jq -e '.count == 1'
curl -fsS "$STAGING_ORIGIN/counters/$probe-control" | jq -e '.count == 0'
curl -fsSi "$STAGING_ORIGIN/counters/$probe" | grep -i '^x-native-version:'
```

Verify the selected application version against the release manifest. A changed instance identifier is expected after replacement. A missing count calls for investigation of namespace selection, storage and recovery before traffic is increased.

## Qualify the fleet separately

For an environment with Docker and Colima, follow the [distributed fleet lab](../../../../examples/distributed-fleet/README.md) to run the owner-loss scenario on disposable resources. The bucket-restore scenario is optional. That harness has its own application and storage. Its results complement your staging checks. Run this from the repository root after the default walkthrough finishes.

```sh
python3 - <<'PY'
import json
from pathlib import Path

path = Path(".cellar/fleet-example/results.json")
run = json.loads(path.read_text())
assert run["completed"], "harness did not finish"
assert not run["failures"], run["failures"]
assert run["recovery"], "missing recovery checks"
assert run["shutdown_outcomes"], "missing shutdown reports"
print(len(run["recovery"]), "checks and", len(run["shutdown_outcomes"]), "reports")
PY
```

Inspect the reports for drained ingress and active cells, a quiesced log, closed durability and zero pending work. A preserving restart also needs the clean reload preparation result. Retain the scenario configuration, revision, timings and last acknowledged command with the release record. The harness cannot establish independence of production machines or storage failure domains.
