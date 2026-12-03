#!/bin/sh
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

set -eu

if [ "$#" -ne 4 ]; then
    echo "Select an exact guest storage probe and provide its three public voter endpoints" >&2
    exit 2
fi
case_name=$1
case "$case_name" in
    primitive_node_storage_probe) runtime=Node; peer=peer-cells/one ;;
    primitive_v8_storage_probe) runtime=V8; peer=peer-cells/one ;;
    primitive_python_storage_probe) runtime=CPython; peer=cells/two ;;
    *) echo "Unknown guest storage probe" >&2; exit 2 ;;
esac
shift

expect() {
    url=$1
    status=$2
    body=$3
    shift 3
    actual=$(curl --noproxy '*' --max-time 40 -sS -w '\n%{http_code}' "$@" "$url")
    expected=$(printf '%s\n%s' "$body" "$status")
    if [ "$actual" != "$expected" ]; then
        printf 'Unexpected HTTP response from %s\n%s\n' "$url" "$actual" >&2
        return 1
    fi
}

write() {
    url=$1
    status=$2
    body=$3
    input=$4
    expect "$url" "$status" "$body" -H 'content-type: application/json' --data-binary "$input"
}

write "$1/cells/one" 200 '{"count":2,"writes":1}' '{"id":"original","delta":2}'
write "$2/$peer" 200 '{"count":5,"writes":1}' '{"id":"original","delta":5}'
write "$3/cells/one" 200 '{"count":6,"writes":2}' '{"id":"next","delta":4}'
write "$2/cells/one" 200 '{"count":2,"writes":1}' '{"id":"original","delta":2}'
write "$3/cells/one" 409 '{"error":"operation identity conflict"}' '{"id":"original","delta":3}'
expect "$1/cells/one" 200 '{"count":6,"writes":2}'
expect "$3/$peer" 200 '{"count":5,"writes":1}'
echo "$runtime storage checked writes, independent cells and original results across voters" >&2
printf '%s\n' "$case_name"
