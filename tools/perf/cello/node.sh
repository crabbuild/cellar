#!/bin/bash
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
# Runs only in a new, isolated guest. Both engines use the same per-trial bucket.
set -euo pipefail
# shellcheck source=/dev/null
source keys
: "${endpoint:?missing guest endpoint}"
action=$1
bucket=$2
case "$action" in
  deploy)
    export CELLO_ESBUILD="$HOME/esbuild"
    exec ./cello deploy app --bucket "s3://$bucket" --endpoint "$endpoint" ;;
  inspect)
    echo "header = \"Authorization: Bearer $CELLO_OPERATOR_TOKEN\"" |
      curl --config - -fsS --max-time 5 http://127.0.0.1:8081/state
    exit ;;
  stop)
    if [[ -s "$bucket.pid" ]]; then
      p=$(cat "$bucket.pid")
      if [[ -r "/proc/$p/comm" ]] && grep -Eq '^(cello|cellule)$' "/proc/$p/comm"; then
        kill -KILL "$p"
      fi
    fi
    exit ;;
esac

node=$3
ip=$4
transport=$5
mkdir "$bucket"
export RUST_LOG=warn
export CELLULE_PERF_NODE="$node" CELLULE_PERF_DATA_DIR="$HOME/$bucket"
export CELLULE_PERF_DURABILITY=fleet CELLULE_PERF_THREADS=2 CELLULE_PERF_REBALANCE=false
export CELLO_NODE="$node" CELLO_WATCH="$HOME/$bucket" CELLO_DURABILITY=fleet
export CELLO_TOKIO_THREADS=2 CELLO_REBALANCE_INTERVAL_MS=0 CELLO_MAX_RESIDENT_CELLS=256
case "$transport" in
  http|stream)
    export CELLULE_PERF_LOG_TRANSPORT="$transport" CELLO_LOG_TRANSPORT="$transport"
    export CELLO_LOG_PIPELINE=4 CELLO_LOG_WINDOW=0 ;;
  default) ;;
  *) echo "invalid comparison transport" >&2; exit 2 ;;
esac
if [[ $# -eq 6 ]]; then
  case "$transport:$6" in
    stream:1|stream:2|stream:4|stream:8) ;;
    *) echo "invalid paired stream depth" >&2; exit 2 ;;
  esac
  export CELLULE_PERF_LOG_PIPELINE="$6" CELLO_LOG_PIPELINE="$6"
  # Record only the launch settings. Cello has no native startup report.
  printf '%s %s\n' "$transport" "$6" > "$bucket.pipeline"
fi
echo $$ > "$bucket.pid"
case "$action" in
  baseline|candidate) cp "$action" cellule; engine=cellule ;;
  cello) engine=cello; bucket="s3://$bucket" ;;
  *) exit 1 ;;
esac
exec "./$engine" --bucket "$bucket" --endpoint "$endpoint" --region us-east-1 \
  --listen 0.0.0.0:8080 --internal-listen 0.0.0.0:8081 --advertise "$ip:8081"
