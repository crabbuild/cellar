// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

// The static PostgreSQL 17.5 backend owns every buffer, lock, and write.
// Only the single backend thread enters this shim between commands. No
// pin, callback, setjmp target or pointer crosses the Rust boundary.
// Define CELLAR_VERIFY_PG_ABI in qualification to check the exact headers.
#ifdef CELLAR_VERIFY_PG_ABI
#include "postgres.h"
#include "access/xact.h"
#include "miscadmin.h"
#include "storage/bufmgr.h"
#include "storage/buf_internals.h"
#else
#include <stdbool.h>
#include <stdint.h>
#include <setjmp.h>
typedef struct { uint32_t spcOid, dbOid, relNumber; } RelFileLocator;
extern unsigned char *BufferDescriptors;
extern int NBuffers, MyProcPid, PostmasterPid;
extern sigjmp_buf *PG_exception_stack;
extern bool IsTransactionOrTransactionBlock(void);
extern bool IsAbortedTransactionBlockState(void);
extern void StartTransactionCommand(void);
extern void CommitTransactionCommand(void);
extern bool ReadRecentBuffer(RelFileLocator, int, uint32_t, int);
extern void LockBuffer(int, int);
extern void FlushOneBuffer(int);
extern void UnlockReleaseBuffer(int);
#endif
#include <stddef.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

typedef struct {
    RelFileLocator locator;
    int fork;
    uint32_t block;
    int index;
    uint32_t state;
} DescriptorPrefix;

enum { STRIDE = 64, COUNT = 2048, SHARED_LOCK = 1 };
#define DIRTY (1u << 23)
#define REQUIRED (DIRTY | (1u << 24) | (1u << 25) | (1u << 31))
#define BUSY (((1u << 18) - 1) | (1u << 22) | (1u << 26) | (1u << 27))

#ifdef CELLAR_VERIFY_PG_ABI
_Static_assert(PG_VERSION_NUM == 170005 && BLCKSZ == 8192, "wrong PostgreSQL");
_Static_assert(sizeof(BufferDescPadded) == STRIDE && sizeof(RelFileLocator) == 12, "stride");
_Static_assert(offsetof(BufferDesc, tag.forkNum) == offsetof(DescriptorPrefix, fork), "fork");
_Static_assert(offsetof(BufferDesc, tag.blockNum) == offsetof(DescriptorPrefix, block), "block");
_Static_assert(offsetof(BufferDesc, buf_id) == offsetof(DescriptorPrefix, index), "index");
_Static_assert(offsetof(BufferDesc, state) == offsetof(DescriptorPrefix, state), "state");
_Static_assert(BUFFER_LOCK_SHARE == SHARED_LOCK && BM_DIRTY == DIRTY, "buffer lock");
_Static_assert((BM_DIRTY | BM_TAG_VALID | BM_PERMANENT | BM_VALID) == REQUIRED, "valid flags");
_Static_assert((BM_IO_IN_PROGRESS | BM_IO_ERROR | BM_LOCKED | BUF_REFCOUNT_MASK) == BUSY, "busy flags");
#endif

static DescriptorPrefix descriptor(int index) {
    DescriptorPrefix value;
    memcpy(&value, (const unsigned char *)BufferDescriptors + index * STRIDE, sizeof(value));
    return value;
}

static uint64_t micros(void) {
    struct timespec instant;
    if (clock_gettime(CLOCK_MONOTONIC, &instant) != 0)
        _exit(74);
    return (uint64_t)instant.tv_sec * 1000000 + instant.tv_nsec / 1000;
}

int cellar_flush_buffers(int limit, int budget_us, int *remaining) {
    static int cursor;
    static int checked;
    if (PostmasterPid || MyProcPid != getpid() || NBuffers != COUNT || !BufferDescriptors ||
        IsTransactionOrTransactionBlock() || IsAbortedTransactionBlockState() ||
        limit < 1 || limit > 32 || budget_us < 1 || budget_us > 2000)
        return -1;
    if (!checked) {
        for (int i = 0; i < COUNT; ++i)
            if (descriptor(i).index != i)
                return -1;
        checked = 1;
    }
    // A PostgreSQL ERROR must never longjmp across Rust. The supervisor
    // will reconstruct the last proven prefix in a new isolated backend.
    sigjmp_buf trap;
    sigjmp_buf *saved = PG_exception_stack;
    if (sigsetjmp(trap, 0))
        _exit(74);
    PG_exception_stack = &trap;
    int flushed = 0;
    const uint64_t start = micros();
    StartTransactionCommand();
    for (int i = 0; i < COUNT && flushed < limit; ++i) {
        DescriptorPrefix b = descriptor(cursor);
        cursor = (cursor + 1) % COUNT;
        if ((b.state & REQUIRED) != REQUIRED || (b.state & BUSY))
            continue;
        int id = b.index + 1;
        if (!ReadRecentBuffer(b.locator, b.fork, b.block, id))
            continue;
        LockBuffer(id, SHARED_LOCK);
        if ((descriptor(b.index).state & REQUIRED) == REQUIRED) {
            FlushOneBuffer(id);
            if (descriptor(b.index).state & DIRTY)
                _exit(74);
            ++flushed;
        }
        UnlockReleaseBuffer(id);
        if (micros() - start >= (uint64_t)budget_us)
            break;
    }
    CommitTransactionCommand();
    PG_exception_stack = saved;
    *remaining = 0;
    for (int i = 0; i < COUNT; ++i)
        *remaining += (descriptor(i).state & DIRTY) != 0;
    return flushed;
}
