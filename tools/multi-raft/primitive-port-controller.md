<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Test container ports across a leader change

Check that a cell can still reach its container after the voter that started it is
killed. The test uses three voters, real Docker containers and a separate controller
that owns the Docker socket.

[Multi-Raft tools](README.md) · [Containers](../../docs/design/containers.md) · [The tested application](../../examples/primitive-coverage/README.md) · [Code](primitive_port_probe.py)

```mermaid
sequenceDiagram
    participant P as Probe
    participant A as First leader
    participant B as Next leader
    participant C as Port controller
    participant X as Container
    P->>A: start
    A->>C: Create the container
    C->>X: Start, through the Docker socket
    P->>A: fetch
    A->>X: HTTP request on the cell's port
    P->>A: SIGKILL
    Note over B: The other voters elect it
    P->>B: fetch
    B->>C: Take over in the new term
    B->>X: The same container answers
```

## Build the images

You need the [Colima VM](README.md) of the other tools, and committed source. Both
images must come from the same revision as the probe:

```sh
revision=$(git rev-parse HEAD)
context=colima-cellule-multi-raft
for target in primitive-port-voter primitive-port-controller primitive-port-curl; do
  git archive "$revision" | docker --context "$context" build \
    --target "$target" --build-arg SOURCE_REVISION="$revision" \
    -f tools/multi-raft/primitive.Dockerfile -t "cellule-$target:$revision" -
done
image_id() { docker --context "$context" image inspect "$1" --format '{{.Id}}'; }
```

## Run a case

```sh
docker --context "$context" pull busybox
python3 tools/multi-raft/primitive_port_probe.py \
  --colima-profile cellule-multi-raft --colima-home "$HOME/.colima" \
  --voter-image "$(image_id "cellule-primitive-port-voter:$revision")" \
  --controller-image "$(image_id "cellule-primitive-port-controller:$revision")" \
  --scaffold-image "$(image_id busybox)" \
  --report "$HOME/cellule-campaigns/port-1" \
  --private "$HOME/cellule-campaigns/port-1-private"
```

The probe starts an object store, the controller and three voters, runs one case, and
stops them. Both directories must be new. Without a case option it kills the leader
between two requests. Choose another case with one option:

| Option | What happens |
| --- | --- |
| `--leased-websocket` | The leader changes while the cell keeps a WebSocket to its container. Then the node that holds the socket dies |
| `--leased-generation` | The container is replaced and destroyed while its WebSocket is open |
| `--leased-close` | The container and the cell each close the socket with their own code and reason |
| `--provider-restart` | The controller stops, and starts again with its journals |
| `--invocation-relays` | Leadership moves while a call holds a TCP and a WebSocket connection |
| `--outbound-interception` | The node that filters the container's own requests dies |
| `--destroy-recovery` | The leader dies after it has stored the decision to delete a container. The next leader deletes it |

Add `--image-storage extents` or `--minimum s3` to repeat a case with the other
settings. For `--outbound-interception`, also build the target `primitive-port-egress`,
pass it as `--egress-helper-image`, and use the `primitive-port-curl` image as the
scaffold.

## Read the result

`port-probe.json` in the report directory says `"status": "passed"` only if the public
replies, the Raft state of all voters and the Docker events agree:

| The probe compares | To prove |
| --- | --- |
| Container ID, process ID and process start time | The same container answered before and after |
| The count of requests that the container served | No request ran twice |
| Docker's own event journal | Exactly the chosen process died, with exit status 137 |
| The term on the surviving voters | A new leader served the second request |

If a case fails, run it again with a log filter, such as
`--voter-log 'warn,cellule::websocket::shared=debug'`. Each result covers one case, one
image mode and one durability minimum. It is a diagnostic, not release evidence.

## How the controller is kept apart

| Who | Holds | Never gets |
| --- | --- | --- |
| Controller | The Docker socket, its journals and the server key | Cell data |
| Each voter | One client certificate and the controller's address | The socket, or another voter's key |
| Probe | The report | Keys. It removes secrets from error text |

The controller reads one small JSON file and writes one client file for each voter to
`state/clients/`. [`port_controller.rs`](../../examples/primitive-coverage/port_controller.rs)
has every field and limit. Its image also builds alone, from
[`primitive-port-controller.Dockerfile`](primitive-port-controller.Dockerfile).

```json
{
  "format": 1,
  "listen": "10.231.1.3:7801",
  "socket": "/var/run/docker.sock",
  "image": "sha256:<scaffold image>",
  "owner": "<32 hex digits, new for each run>",
  "state_dir": "/data/state"
}
```

## Test the probe itself

```sh
(cd tools/multi-raft && python3 -B -m unittest test_primitive_port_probe)
```
