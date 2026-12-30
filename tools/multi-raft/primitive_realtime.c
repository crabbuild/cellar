// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Linux qualification only. The runner atomically replaces a voter-local
// offset file. Monotonic clocks continue through libc without reading it.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

static pthread_once_t resolve_once = PTHREAD_ONCE_INIT;
static int (*libc_clock_gettime)(clockid_t, struct timespec *);

static void resolve_clock(void) {
    libc_clock_gettime = dlsym(RTLD_NEXT, "clock_gettime");
}

static int read_offset(const char *path, long *milliseconds) {
    int fd = open(path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0) {
        return -1;
    }
    struct stat metadata;
    if (fstat(fd, &metadata) < 0 || !S_ISREG(metadata.st_mode)) {
        close(fd);
        errno = EINVAL;
        return -1;
    }
    char text[32];
    ssize_t length = read(fd, text, sizeof(text) - 1);
    int read_error = errno;
    close(fd);
    if (length < 0) {
        errno = read_error;
        return -1;
    }
    if (length < 2 || length >= (ssize_t)sizeof(text) - 1) {
        errno = EINVAL;
        return -1;
    }
    text[length] = '\0';
    char *end;
    errno = 0;
    long offset = strtol(text, &end, 10);
    if (errno != 0 || end == text || end != text + length - 1 || *end != '\n'
        || offset < -86400000L || offset > 86400000L) {
        errno = EINVAL;
        return -1;
    }
    *milliseconds = offset;
    return 0;
}

int clock_gettime(clockid_t clock, struct timespec *value) {
    pthread_once(&resolve_once, resolve_clock);
    if (libc_clock_gettime == NULL) {
        errno = ENOSYS;
        return -1;
    }
    int result = libc_clock_gettime(clock, value);
    if (result != 0 || clock != CLOCK_REALTIME) {
        return result;
    }
    const char *path = getenv("CELLULE_PRIMITIVE_CLOCK_FILE");
    if (path == NULL) {
        return 0;
    }
    long milliseconds;
    if (read_offset(path, &milliseconds) != 0) {
        return -1;
    }
    value->tv_sec += milliseconds / 1000;
    value->tv_nsec += (milliseconds % 1000) * 1000000L;
    if (value->tv_nsec < 0) {
        value->tv_sec--;
        value->tv_nsec += 1000000000L;
    } else if (value->tv_nsec >= 1000000000L) {
        value->tv_sec++;
        value->tv_nsec -= 1000000000L;
    }
    return 0;
}
