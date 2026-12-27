# Deploy

Choose a host and a topology, then roll out a verified executable against the intended storage history.

## Inspect a candidate locally

From the repository root, check the counter project before building. This command reads the configured binary and version without starting Cellar or contacting a bucket.

```sh
python3 - <<'PY'
import json
from pathlib import Path

project = Path("examples/native-counter/project.json")
config = json.loads(project.read_text())
assert (project.parent / config["cargo_manifest"]).is_file()
print(config["binary"], config["profile"])
print(config["primary"]["script_name"], config["primary"]["application_version"])
PY
```

Expect `cellar-native-counter`, `dev`, `native-counter` and `v1`. Record the profile and target explicitly when preparing a release. Check that the executable registers the selected version and can read the data written by the previous deployment.

## Choose a rollout path

```mermaid
flowchart TD
    A[Build package] --> B[Publish artifact]
    B --> C[Install and verify]
    C --> D[Start and recover]
    D --> E{Ready?}
    E -->|Yes| F[Admit traffic]
    E -->|No| G[Hold rollout]
```

- For your first node, [build, publish and install](first-deployment.md) in staging and prove a restart with the same data.
- If the application owns the listener and executors, follow [embedding](../../../../docs/10-embedding.md). Keep executors alive through the final shutdown report.
- For a fleet, define [failure domains](../../../../docs/13-fleet-topology.md) and the required [output proof](../durability/index.md) before moving an owner.

A binary rollback and a storage restore have different consequences. If the previous executable cannot interpret current records, stop the rollout and preserve both the candidate and its storage evidence.
