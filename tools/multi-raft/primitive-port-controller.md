<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Independent Docker port controller

The external port diagnostic keeps the controller, Docker Engine socket and
both journals outside the RF3 voters. Build the controller and voters from the
same committed source. Keep their immutable image IDs and the controller image's
embedded `/usr/local/bin/port-controller-source.sha256` with the run evidence.

```sh
revision=$(git rev-parse HEAD)
git archive "$revision" | docker --context "$lab_context" build \
  --target primitive-port-voter --build-arg "SOURCE_REVISION=$revision" \
  -f tools/multi-raft/primitive.Dockerfile -t "cellar-port-voter:$revision" -
voter_image=$(docker --context "$lab_context" image inspect \
  --format '{{.Id}}' "cellar-port-voter:$revision")

git archive "$revision" | docker --context "$lab_context" build \
  --target primitive-port-controller --build-arg "SOURCE_REVISION=$revision" \
  -f tools/multi-raft/primitive.Dockerfile \
  -t "cellar-port-controller:$revision" -
controller_image=$(docker --context "$lab_context" image inspect \
  --format '{{.Id}}' "cellar-port-controller:$revision")
```

Run the controller from the owned Linux guest on an address reserved for it
on the execution bridge. Give it an owner-only directory containing
`controller.json`. The example address is a placeholder for that reserved
address. Supply the immutable local BusyBox scaffold image ID and a unique
128-bit hex owner ID for the run.

```json
{
  "format": 1,
  "listen": "10.231.1.3:7801",
  "socket": "/var/run/docker.sock",
  "image": "sha256:<pinned-scaffold-image-id>",
  "owner": "<32-hex-digit-run-owner>",
  "state_dir": "/data/state"
}
```

```sh
controller=$(docker run --detach \
  --network "name=$execution_bridge,ip=$controller_address" \
  --user "$(id -u):$(id -g)" \
  --group-add "$(stat -c '%g' /var/run/docker.sock)" \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  --mount type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock \
  --mount "type=bind,src=$controller_directory,dst=/data" \
  "$controller_image" /data/controller.json)
```

The controller creates a fresh state directory and binds its mutually
authenticated listener. It then publishes `state/clients/slot-{0,1,2}.json`
as one directory. Each manifest has a distinct client key and the same
controller identity. Copy the matching manifest into each voter's private
slot directory with mode 0600. Point that slot's `container_controller` field
at the manifest before provisioning and starting the voter. The voter needs
access to the execution bridge and its client manifest. Keep the Engine socket,
controller state and other clients' keys with the controller owner.

The usual SDK ingress accepts JSON strings `"start"`, `"fetch"`, and
`"destroy"` at `POST /sdk/p0/container-port`. The fetch reports the current
generation, Engine resource ID and cumulative server hits. The physical run
must record the original leader and term, kill that exact voter process,
observe the successor term on both survivors, and compare the generation,
Engine resource, listener PID and fetch count. Destroy the fixture through the
SDK, then send SIGTERM to the owned controller and wait for it to close the
listener and join its provider. Retain the controller and backend journals
outside the voter disks. Exclude client manifests from exported evidence.

## One physical port diagnostic

On a dedicated available lab, the standalone driver stages both images and
starts the owned RustFS instance, controller and three unmanaged voters. The
voter and controller images must come from the committed revision containing
the driver. Both targets share a build for the two port executables. Each image
contains its own executable and the source manifest. The driver verifies
both revisions, source manifests and executable digests before launch.

```sh
python3 tools/multi-raft/primitive_port_probe.py \
  --colima-profile "$lab_profile" --colima-home "$lab_home" \
  --voter-image "$voter_image" --controller-image "$controller_image" \
  --scaffold-image "$scaffold_image" --report "$new_report" --private "$new_private"
```

The driver defaults to `--image-storage materialized --minimum quorum`.
Repeat each diagnostic with separate report and private roots for the four
combinations of `materialized` or `extents` and `quorum` or `s3`. The driver
checks all three voters' authenticated deployment observations and requires
successful public command receipts at the selected minimum.

The report records the public receipts and Raft observations around exactly
one SIGKILL for the fetch diagnostic. The listener PID and Linux process start time come from the
Engine and guest process table. The Docker event journal must contain one
SIGKILL and exit status 137 for the observed leader. The other voters and
controller keep their original processes. A passing report is scoped to the selected image,
durability minimum and diagnostic. Keep it in the diagnostic evidence directory.

Add `--leased-websocket` to exercise the leased SDK upgrade. The first leader
owns the socket. The driver transfers leadership, sends an ordered frame,
and kills the new leader so the socket owner survives. The next leader must
deliver a frame through the same Engine listener and relay. The driver
restarts the first killed voter and establishes RF3 before killing the
socket owner. Both remaining voters must still agree on a ready leader.
Each turn verifies the session's durable tag and attachment through the SDK.
After leadership transfer the container sends an automatic-response request
and checks the exact reply before echoing the next application message.
The public state read must show one abnormal close with code 1006 and the
original ordered frames. The original relay must disappear within 90 seconds
while the listener and the single upgrade count remain stable.

Add `--leased-generation` to exercise replacing start and destroy while a
leased WebSocket is open. It requires the previous Engine resource, listener
and relay to be gone when each public command returns. Each retired socket
must report one abnormal close with code 1006. The replacement must expose a
new generation, Engine identity and socket. The voters and controller retain
their original processes and the group keeps its term. Run both image forms
at each durability minimum.

Add `--leased-close` for clean peer- and cell-initiated closes on the same
provider generation. The driver checks the committed 1000 callbacks and
their distinct reasons. The container verifies the masked close frames it
received from Cellar before it records each witness.

Add `--provider-restart` to stop and reopen the exact controller container
while a leased WebSocket is open. The fixture reuses the original journals,
listener address, server certificate and voter permissions. The driver
requires the old application and relay processes to stop, one durable
abnormal close with code 1006, and a public destroy through the reopened
controller. The voters and their group's term remain the same. The Docker
journal must show two clean controller lifetimes. The retained server
credential file stays in the controller's private directory.

Add `--invocation-relays` to exercise `Port::connect` and
`Port::connect_websocket`. The first leader exchanges bytes over both SDK
transports, then holds both open in a second invocation. The driver records
the two Engine relay processes and the server's handshake count before
transferring leadership with all voters running. A new-term SDK call must
reconcile the controller, both old relays must disappear within the original
invocation's deadline, and that invocation must return a refusal. The
successor exchanges bytes through fresh relays on the same container
generation and listener. The server records one WebSocket handshake per
invocation.

Use `--voter-log 'warn,cellar::raft::sql_ingress=debug,cellar::websocket::shared=debug'`
to trace the command stages when a public upgrade succeeds and its Open
callback misses the deadline. An invocation relay that finishes before
transfer records its HTTP status and public failure in the report.

For outbound interception, build the helper and curl scaffold from the same
revision in the dedicated lab.

```sh
for target in primitive-port-egress primitive-port-curl; do
  git archive "$revision" | docker --context "$lab_context" build \
    --target "$target" --build-arg "SOURCE_REVISION=$revision" \
    -f tools/multi-raft/primitive.Dockerfile -t "cellar-$target:$revision" -
done
egress_helper_image=$(docker --context "$lab_context" image inspect \
  --format '{{.Id}}' "cellar-primitive-port-egress:$revision")
scaffold_image=$(docker --context "$lab_context" image inspect \
  --format '{{.Id}}' "cellar-primitive-port-curl:$revision")
```

Add `--outbound-interception --egress-helper-image "$egress_helper_image"`
to the physical diagnostic and pass that curl image as `--scaffold-image`.
The helper supplies `cellar-egress` and `nft`. The scaffold supplies
`/bin/sleep`, `/bin/sh` and `/usr/bin/curl`. Voters receive the exact
outbound policy in their private controller manifests. The first leader
installs both rules and sends requests to the cohosted service, then the
driver kills that leader. The successor must fail closed with no rule
installed, then intercept again under its new claim and a fresh CA. The
same Engine application and controller processes must stay alive throughout
the cut. The probe records only the public CA digest.
