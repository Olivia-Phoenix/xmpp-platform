#if !defined(_WIN32)
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif
#include <errno.h>
#include <fcntl.h>
#include <sys/random.h>
#include <time.h>
#include <unistd.h>
#else
#ifndef _WIN32_WINNT
#define _WIN32_WINNT 0x0602
#endif
#include <limits.h>
#endif

#include "xmpp_platform.h"

#ifdef _WIN32
#include <bcrypt.h>

void xp_mutex_init(xp_mutex *m)
{
    InitializeSRWLock(m);
}

void xp_mutex_destroy(xp_mutex *m)
{
    (void)m;
}

void xp_mutex_lock(xp_mutex *m)
{
    AcquireSRWLockExclusive(m);
}

void xp_mutex_unlock(xp_mutex *m)
{
    ReleaseSRWLockExclusive(m);
}

int xp_random_bytes(void *buf, size_t len)
{
    unsigned char *out = (unsigned char *)buf;
    size_t done = 0;

    if (len == 0) {
        return 0;
    }
    if (buf == NULL) {
        return -1;
    }
    while (done < len) {
        size_t remaining = len - done;
        ULONG chunk = remaining > (size_t)ULONG_MAX ? ULONG_MAX : (ULONG)remaining;
        NTSTATUS status = BCryptGenRandom(NULL, out + done, chunk,
                                          BCRYPT_USE_SYSTEM_PREFERRED_RNG);
        if (status != 0) {
            return -1;
        }
        done += (size_t)chunk;
    }
    return 0;
}

uint64_t xp_wall_ms(void)
{
    FILETIME ft;
    uint64_t ticks;

    GetSystemTimeAsFileTime(&ft);
    ticks = ((uint64_t)ft.dwHighDateTime << 32) | (uint64_t)ft.dwLowDateTime;
    /* FILETIME is 100 ns intervals since 1601-01-01 UTC. */
    return (ticks - 116444736000000000ULL) / 10000ULL;
}
#else
void xp_mutex_init(xp_mutex *m)
{
    (void)pthread_mutex_init(m, NULL);
}

void xp_mutex_destroy(xp_mutex *m)
{
    (void)pthread_mutex_destroy(m);
}

void xp_mutex_lock(xp_mutex *m)
{
    (void)pthread_mutex_lock(m);
}

void xp_mutex_unlock(xp_mutex *m)
{
    (void)pthread_mutex_unlock(m);
}

int xp_random_bytes(void *buf, size_t len)
{
    unsigned char *out = (unsigned char *)buf;
    size_t done = 0;

    if (len == 0) {
        return 0;
    }
    if (buf == NULL) {
        return -1;
    }
    while (done < len) {
        ssize_t n = getrandom(out + done, len - done, 0);
        if (n > 0) {
            done += (size_t)n;
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        break;
    }
    if (done == len) {
        return 0;
    }

    {
        int fd = open("/dev/urandom", O_RDONLY | O_CLOEXEC);
        if (fd < 0) {
            return -1;
        }
        while (done < len) {
            ssize_t n = read(fd, out + done, len - done);
            if (n > 0) {
                done += (size_t)n;
                continue;
            }
            if (n < 0 && errno == EINTR) {
                continue;
            }
            (void)close(fd);
            return -1;
        }
        (void)close(fd);
    }
    return 0;
}

uint64_t xp_wall_ms(void)
{
    struct timespec ts;

    if (clock_gettime(CLOCK_REALTIME, &ts) != 0) {
        return 0;
    }
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)(ts.tv_nsec / 1000000L);
}
#endif
