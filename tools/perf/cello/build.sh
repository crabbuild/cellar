#!/bin/bash
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
# Build exactly two committed revisions without changing the caller's checkout.
set -euo pipefail
if [[ $# != 3 ]]; then
    echo "usage: bash build.sh NEW_OUTPUT_DIRECTORY BASELINE_REF CANDIDATE_REF" >&2
    exit 2
fi
for dir in "$HOME/.cargo/targets/" "$HOME/Workspace/CrabBuild/"; do
    if [[ $(df -P "$dir" | awk 'END {print $NF}') != /Volumes/Workspace ]]; then
        echo "Mount /Volumes/Workspace before building ($dir)" >&2
        exit 1
    fi
done
baseline=$(git rev-parse --verify --end-of-options "$2^{commit}")
candidate=$(git rev-parse --verify --end-of-options "$3^{commit}")
mkdir "$1"
out=$(cd "$1" && pwd -P)
scratch=$(mktemp -d "$HOME/Workspace/CrabBuild/cello-build.XXXXXXXX")
cleanup() {
    if [[ -e "$scratch/src/.git" ]]; then
        git worktree remove --force "$scratch/src"
    fi
    rmdir "$scratch"
}
trap cleanup EXIT
export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-unknown-linux-gnu-gcc
export CC_aarch64_unknown_linux_gnu=aarch64-unknown-linux-gnu-gcc
export CXX_aarch64_unknown_linux_gnu=aarch64-unknown-linux-gnu-g++
export AR_aarch64_unknown_linux_gnu=aarch64-unknown-linux-gnu-ar
build() {
    local name=$1
    git worktree add --detach "$scratch/src" "$2"
    (
        cd "$scratch/src"
        nice cargo build --release --locked --target aarch64-unknown-linux-gnu \
            -p cellar-main --bin cellar-perf-cells
        cp target/aarch64-unknown-linux-gnu/release/cellar-perf-cells "$out/$name"
        {
            git rev-parse HEAD
            shasum -a 256 "$out/$name" | awk '{print $1}'
            cargo -V
            rustc -V
            aarch64-unknown-linux-gnu-gcc -dumpfullversion
        } > "$out/$name.build"
    )
    git worktree remove --force "$scratch/src"
}
build baseline "$baseline"
build candidate "$candidate"
