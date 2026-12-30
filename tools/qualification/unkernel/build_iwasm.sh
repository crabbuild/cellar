#!/usr/bin/env bash
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
# Cross-build a static guest interpreter. No JIT, AOT or host code loading.
set -euo pipefail
dest=${1:?usage: build_iwasm.sh NEW_DIRECTORY}
mkdir -m 700 "$dest"
cd "$dest"
# WAMR-2.4.6, verified before extraction.
revision=0fa421193212b3fb45c7f59ec53662cc2851fcc7
sha=b88e781ec4b27fc568de0f758a87dd1be13e8b275efaa32bcf9d5046493dc9e7
curl -fsSL --retry 2 "https://codeload.github.com/wasm-micro-runtime/wasm-micro-runtime/tar.gz/$revision" -o src.tgz
printf '%s  src.tgz\n' "$sha" | shasum -a 256 -c -
tar xzf src.tgz --strip-components=1
cmake -S product-mini/platforms/linux -B build \
    -DCMAKE_SYSTEM_NAME=Linux -DCMAKE_SYSTEM_PROCESSOR=aarch64 \
    -DCMAKE_C_COMPILER=aarch64-linux-gnu-gcc -DCMAKE_CXX_COMPILER=aarch64-linux-gnu-g++ \
    -DCMAKE_ASM_COMPILER=aarch64-linux-gnu-gcc -DCMAKE_EXE_LINKER_FLAGS=-static \
    -DCMAKE_BUILD_TYPE=MinSizeRel -DWAMR_BUILD_TARGET=AARCH64 \
    -DWAMR_DISABLE_HW_BOUND_CHECK=1 -DWAMR_DISABLE_STACK_HW_BOUND_CHECK=1 \
    -DWAMR_BUILD_FAST_INTERP=0 -DWAMR_BUILD_SIMD=0 -DWAMR_BUILD_AOT=0 \
    -DWAMR_BUILD_LIBC_BUILTIN=0 -DWAMR_BUILD_LIBC_WASI=1 \
    -DWAMR_BUILD_LIB_PTHREAD=0 -DWAMR_BUILD_INVOKE_NATIVE_GENERAL=0
cmake --build build --target iwasm -j1
aarch64-linux-gnu-strip build/iwasm
shasum -a 256 build/iwasm
