// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
// A statically linked ARM64 Linux process. Return sum(1..=65536) on stdout.
.text
.global _start
_start:
    mov x1, #0
    mov x2, #65536
1:  add x1, x1, x2
    subs x2, x2, #1
    b.ne 1b
    str x1, [sp, #-16]!
    mov x0, #1
    mov x1, sp
    mov x2, #8
    mov x8, #64
    svc #0
    mov x0, #0
    mov x8, #93
    svc #0
