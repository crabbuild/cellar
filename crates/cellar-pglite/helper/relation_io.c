// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

// PG 17.5 md.c performs positional relation I/O via FileReadV/FileWriteV
// and shrinks via FileTruncate. Resolve the libc functions once in this
// private executable. With paging disabled all calls pass straight through.
// There is one PostgreSQL thread and no async I/O in the pinned build.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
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

static void resolve(void) {
    read_at = dlsym(RTLD_NEXT, "pread");
    write_at = dlsym(RTLD_NEXT, "pwrite");
    read_vec = dlsym(RTLD_NEXT, "preadv");
    write_vec = dlsym(RTLD_NEXT, "pwritev");
    shrink = dlsym(RTLD_NEXT, "ftruncate");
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

static void vectors(int fd, const struct iovec *vec, int count, off_t off) {
    uint64_t total = 0;
    for (int i = 0; i < count; ++i) {
        if (vec[i].iov_len > UINT64_MAX - total)
            _exit(74);
        total += vec[i].iov_len;
    }
    prepare(fd, off, total);
}

ssize_t pread(int fd, void *buf, size_t len, off_t off) {
    pthread_once(&resolved, resolve);
    if (enabled) prepare(fd, off, len);
    return read_at(fd, buf, len, off);
}

ssize_t pwrite(int fd, const void *buf, size_t len, off_t off) {
    pthread_once(&resolved, resolve);
    if (enabled) prepare(fd, off, len);
    return write_at(fd, buf, len, off);
}

ssize_t preadv(int fd, const struct iovec *vec, int count, off_t off) {
    pthread_once(&resolved, resolve);
    if (enabled) vectors(fd, vec, count, off);
    return read_vec(fd, vec, count, off);
}

ssize_t pwritev(int fd, const struct iovec *vec, int count, off_t off) {
    pthread_once(&resolved, resolve);
    if (enabled) vectors(fd, vec, count, off);
    return write_vec(fd, vec, count, off);
}

int ftruncate(int fd, off_t len) {
    pthread_once(&resolved, resolve);
    // Resolve the file before a size change. No outstanding range can
    // subsequently resurrect bytes removed by a truncate and re-extension.
    if (enabled) prepare(fd, 0, UINT64_MAX);
    return shrink(fd, len);
}
