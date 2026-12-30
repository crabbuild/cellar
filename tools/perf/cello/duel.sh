#!/bin/bash
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
# Run one server of one fleet inside a lab guest. Several fleets share a guest,
# so each one has its own ports, bucket and data directory.
#
#   duel.sh deploy  BINARY BUCKET
#   duel.sh start   BINARY BUCKET PORT NODE IP TRANSPORT
#   duel.sh inspect BINARY BUCKET PORT
#   duel.sh stop    BINARY BUCKET...
set -euo pipefail
# shellcheck source=/dev/null
source keys
: "${endpoint:?missing guest endpoint}"
# Another port of the same host, such as a relay that adds delay to the store.
endpoint=${endpoint%:*}:${DUEL_STORE_PORT:-${endpoint##*:}}
action=$1 binary=$2 bucket=$3
case "$action" in
  deploy)
    export CELLO_ESBUILD="$HOME/esbuild"
    exec "./$binary" deploy primitives --bucket "s3://$bucket" --endpoint "$endpoint" ;;
  inspect)
    echo "header = \"Authorization: Bearer $CELLO_OPERATOR_TOKEN\"" |
      curl --config - -fsS --max-time 5 "http://127.0.0.1:$(($4 + 1))/state"
    exit ;;
  stop)
    shift 2
    for bucket in "$@"; do
      if [[ -s "$bucket.pid" ]]; then
        pid=$(cat "$bucket.pid")
        # The bucket argument names the process that this lab started.
        if tr '\0' '\n' <"/proc/$pid/cmdline" 2>/dev/null | grep -Eqx "(s3://)?$bucket"; then
          kill -KILL "$pid"
        fi
      fi
    done
    sleep 0.3
    for bucket in "$@"; do rm -rf {"$HOME",/dev/shm}/"$bucket" "$bucket.pid" "$bucket.log"; done
    sync
    sudo fstrim / || true
    exit ;;
  start) ;;
  *) exit 2 ;;
esac

port=$4 node=$5 ip=$6 transport=$7
# Each open cell holds several files.
ulimit -n 65536
# DUEL_RAM=1 leaves the disk out, to compare CPU costs alone.
data=$HOME/$bucket
if [[ -n "${DUEL_RAM:-}" ]]; then data=/dev/shm/$bucket; fi
mkdir "$data"
export RUST_LOG="${RUST_LOG:-warn}"
export CELLULE_PERF_PRIMITIVES=true CELLULE_PERF_NODE="$node"
export CELLULE_PERF_DATA_DIR="$data" CELLULE_PERF_DURABILITY=fleet
export CELLULE_PERF_THREADS="${CELLULE_PERF_THREADS:-2}" CELLULE_PERF_REBALANCE=false
# Like Cello and Cellule's own daemon, run the ownership core on one thread.
export CELLULE_PERF_CORE_THREADS="${CELLULE_PERF_CORE_THREADS:-1}"
export CELLULE_PERF_MAX_RESIDENT="${CELLULE_PERF_MAX_RESIDENT:-4096}"
export CELLO_NODE="$node" CELLO_WATCH="$data" CELLO_DURABILITY=fleet
export CELLO_TOKIO_THREADS=2 CELLO_REBALANCE_INTERVAL_MS=0
export CELLO_MAX_RESIDENT_CELLS="${CELLO_MAX_RESIDENT_CELLS:-4096}"
case "$transport" in
  http | stream)
    export CELLULE_PERF_LOG_TRANSPORT="$transport" CELLO_LOG_TRANSPORT="$transport"
    export CELLO_LOG_PIPELINE=4 CELLO_LOG_WINDOW=0 ;;
  default) ;;
  *) echo "invalid comparison transport" >&2; exit 2 ;;
esac
target=$bucket
if [[ "$binary" == cello* ]]; then target="s3://$bucket"; fi
echo $$ >"$bucket.pid"
exec "./$binary" --bucket "$target" --endpoint "$endpoint" --region us-east-1 \
  --listen "0.0.0.0:$port" --internal-listen "0.0.0.0:$((port + 1))" \
  --advertise "$ip:$((port + 1))"
