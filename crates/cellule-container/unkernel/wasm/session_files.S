// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
// Linux AArch64, one private kwtty pipe per managed session. Assemble with
// aarch64-linux-gnu-as session_files.S -o agent.o
// aarch64-linux-gnu-objcopy -O binary -j .text agent.o session_files.elf
// A single read-only executable segment. No loader, relocations or libc.
.text
image:
    .byte 0x7f, 'E', 'L', 'F', 2, 1, 1, 0
    .quad 0
    .short 2, 183
    .word 1
    .quad 0x400000 + start - image, 64, 0
    .word 0
    .short 64, 56, 1, 0, 0, 0
    .word 1, 5
    .quad 0, 0x400000, 0x400000, end - image, end - image, 65536

// x19 header, x20 stat, x21 path, x22 buffer. Each request is three
// little-endian u32s (operation, byte limit, path length), then the path.
// Any error ends the process. No partially completed operation is retried.
start:
    sub sp, sp, #10, lsl #12
    mov x19, sp
    add x20, sp, #16
    add x21, sp, #256
    add x22, sp, #2, lsl #12
request:
    mov x1, x19
    mov x2, #12
    bl input
    ldp w23, w24, [x19]
    ldr w25, [x19, #8]
    cbz w23, done
    cmp w23, #2
    b.hi fail
    cmp w24, #256, lsl #12
    b.hi fail
    cmp w25, #4096
    b.hi fail
    cbz w25, fail
    mov x1, x21
    mov x2, x25
    bl input
    strb wzr, [x21, x25]

    // Reject non-regular paths before open. Recheck the opened descriptor
    // before truncating. Never follow a final symlink or block on a FIFO.
    mov x0, #-100
    mov x1, x21
    mov x2, x20
    mov x3, #256                // AT_SYMLINK_NOFOLLOW
    mov x8, #79                 // newfstatat
    svc #0
    cmn x0, #2                  // ENOENT
    b.eq open_file
    bl regular
open_file:
    mov x0, #-100
    mov x1, x21
    mov x2, #0x8900             // O_NOFOLLOW | O_NONBLOCK | O_NOCTTY
    cmp w23, #2
    b.ne 1f
    add x2, x2, #65             // O_WRONLY | O_CREAT
1:  mov x3, #384                // 0600
    mov x8, #56                 // openat
    svc #0
    tbnz x0, #63, fail
    mov x26, x0
    mov x1, x20
    mov x8, #80                 // fstat
    svc #0
    bl regular
    cmp w23, #1
    b.eq download

    mov x0, x26
    mov x1, #384
    mov x8, #52                 // fchmod
    svc #0
    cbnz x0, fail
    mov x0, x26
    mov x1, #0
    mov x8, #46                 // ftruncate
    svc #0
    cbnz x0, fail
upload:
    cbz w24, complete
    mov w25, #32768
    cmp w24, w25
    csel w25, w24, w25, lo
    mov x1, x22
    mov x2, x25
    bl input
    mov x0, x26
    mov x1, x22
    mov x2, x25
    bl output
    sub w24, w24, w25
    b upload

// Return length-prefixed blocks, including for files whose stat size is
// zero. Probe one extra byte at the limit to distinguish overflow from EOF.
download:
    mov x0, x26
    add x1, x22, #4
    add w2, w24, #1
    mov w3, #32768
    cmp w2, w3
    csel w2, w2, w3, lo
    mov x8, #63                 // read
    svc #0
    cbz x0, complete
    cmp x0, x24
    b.hi fail
    sub x24, x24, x0
    str w0, [x22]
    add x2, x0, #4
    mov x0, #1
    mov x1, x22
    bl output
    b download
complete:
    mov x0, x26
    mov x8, #57                 // close
    svc #0
    cbnz x0, fail
    str wzr, [x19]              // zero length acknowledges close
    mov x0, #1
    mov x1, x19
    mov x2, #4
    bl output
    b request

regular:
    cbnz x0, fail
    ldr w9, [x20, #16]          // struct stat.st_mode
    and w9, w9, #0xf000
    cmp w9, #0x8000
    b.ne fail
    ret

// Complete a bounded transfer despite short reads or writes.
input:
    mov x0, #0
    mov x8, #63
    b transfer
output:
    mov x8, #64
transfer:
    mov x9, x0
1:  mov x0, x9
    svc #0
    cmp x0, #0
    b.le fail
    add x1, x1, x0
    subs x2, x2, x0
    b.ne 1b
    ret
fail:
    mov x0, #1
    b quit
done:
    mov x0, #0
quit:
    mov x8, #93
    svc #0
end:
