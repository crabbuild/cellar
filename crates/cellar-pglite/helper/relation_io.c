// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

// PG 17.5 md.c performs positional relation I/O via FileReadV/FileWriteV
// and shrinks via FileTruncate. Resolve the libc functions once in this
// private executable. Track an upper bound on extensions after bootstrap.
// There is one PostgreSQL thread and no async I/O in the pinned build.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

extern int cellar_fault(uint64_t device, uint64_t inode, uint64_t start, uint64_t end);
static ssize_t (*read_at)(int, void *, size_t, off_t);
static ssize_t (*write_at)(int, const void *, size_t, off_t);
static ssize_t (*read_vec)(int, const struct iovec *, int, off_t);
static ssize_t (*write_vec)(int, const struct iovec *, int, off_t);
static int (*shrink)(int, off_t);
static pthread_once_t resolved = PTHREAD_ONCE_INIT;
static int enabled;
#ifdef __linux__
static int (*allocate_at)(int, off_t, off_t);
#endif

// PostgreSQL 17.5 mdextend and mdzeroextend grow permanent relations via
// positioned writes or FileFallocate. Charge positive growth before the
// syscall, even for a failed write, and ignore all shrinkage. Unsupported
// file metadata or arithmetic forces a full recount in the Rust helper.
// Only the private PostgreSQL thread accesses this state.
static int tracking;
static uint64_t growth;

uint64_t cellar_take_growth(void) {
    uint64_t previous = growth;
    growth = 0;
    tracking = 1;
    return previous;
}

static void charge(int fd, off_t off, uint64_t len) {
    if (!tracking || growth == UINT64_MAX)
        return;
    int saved = errno;
    struct stat st;
    if (off < 0 || len > UINT64_MAX - (uint64_t)off || fstat(fd, &st) ||
        !S_ISREG(st.st_mode) || st.st_size < 0) {
        growth = UINT64_MAX;
    } else {
        uint64_t end = (uint64_t)off + len;
        uint64_t size = (uint64_t)st.st_size;
        if (end > size)
            growth = end - size > UINT64_MAX - growth ? UINT64_MAX : growth + (end - size);
    }
    errno = saved;
}

static void resolve(void) {
    read_at = dlsym(RTLD_NEXT, "pread");
    write_at = dlsym(RTLD_NEXT, "pwrite");
    read_vec = dlsym(RTLD_NEXT, "preadv");
    write_vec = dlsym(RTLD_NEXT, "pwritev");
    shrink = dlsym(RTLD_NEXT, "ftruncate");
#ifdef __linux__
    allocate_at = dlsym(RTLD_NEXT, "posix_fallocate");
    if (!allocate_at) _exit(74);
#endif
    if (!read_at || !write_at || !read_vec || !write_vec || !shrink)
        _exit(74);
}

void cellar_paging(int active) {
    pthread_once(&resolved, resolve);
    enabled = active;
}

// Hydration uses the original descriptor held open by the pager. It
// cannot re-enter a fault or overwrite an already materialized range.
ssize_t cellar_fill(int fd, const void *buf, size_t len, off_t off) {
    return write_at(fd, buf, len, off);
}

static void prepare(int fd, uint64_t start, uint64_t length) {
    int saved = errno;
    struct stat st;
    if (length > UINT64_MAX - start || fstat(fd, &st) != 0 ||
        (S_ISREG(st.st_mode) && cellar_fault(st.st_dev, st.st_ino, start, start + length)))
        _exit(74);
    errno = saved;
}

static uint64_t vectors(int fd, const struct iovec *vec, int count, off_t off) {
    uint64_t total = 0;
    for (int i = 0; i < count; ++i) {
        if (vec[i].iov_len > UINT64_MAX - total)
            _exit(74);
        total += vec[i].iov_len;
    }
    if (enabled) prepare(fd, off, total);
    return total;
}

ssize_t pread(int fd, void *buf, size_t len, off_t off) {
    pthread_once(&resolved, resolve);
    if (enabled) prepare(fd, off, len);
    return read_at(fd, buf, len, off);
}

ssize_t pwrite(int fd, const void *buf, size_t len, off_t off) {
    pthread_once(&resolved, resolve);
    if (enabled) prepare(fd, off, len);
    charge(fd, off, len);
    return write_at(fd, buf, len, off);
}

ssize_t preadv(int fd, const struct iovec *vec, int count, off_t off) {
    pthread_once(&resolved, resolve);
    if (enabled) vectors(fd, vec, count, off);
    return read_vec(fd, vec, count, off);
}

ssize_t pwritev(int fd, const struct iovec *vec, int count, off_t off) {
    pthread_once(&resolved, resolve);
    if (enabled || tracking) charge(fd, off, vectors(fd, vec, count, off));
    return write_vec(fd, vec, count, off);
}

int ftruncate(int fd, off_t len) {
    pthread_once(&resolved, resolve);
    // Resolve the file before a size change. No outstanding range can
    // subsequently resurrect bytes removed by a truncate and re-extension.
    if (enabled) prepare(fd, 0, UINT64_MAX);
    charge(fd, 0, len);
    return shrink(fd, len);
}

#ifdef __linux__
// On Darwin FileFallocate uses FileZero, covered by pwritev above.
int posix_fallocate(int fd, off_t off, off_t len) {
    pthread_once(&resolved, resolve);
    charge(fd, off, len);
    return allocate_at(fd, off, len);
}
#endif
