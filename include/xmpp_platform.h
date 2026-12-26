#ifndef XMPP_PLATFORM_H
#define XMPP_PLATFORM_H

#include <stddef.h>
#include <stdint.h>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
typedef SRWLOCK xp_mutex;
#define XP_MUTEX_INITIALIZER SRWLOCK_INIT
#else
#include <pthread.h>
typedef pthread_mutex_t xp_mutex;
#define XP_MUTEX_INITIALIZER PTHREAD_MUTEX_INITIALIZER
#endif

#ifdef __cplusplus
extern "C" {
#endif

void xp_mutex_init(xp_mutex *m);
void xp_mutex_destroy(xp_mutex *m);
void xp_mutex_lock(xp_mutex *m);
void xp_mutex_unlock(xp_mutex *m);

/* Fill buf with len bytes from the operating system CSPRNG.
 * Returns 0 on success, -1 on failure. len == 0 succeeds even if buf is NULL. */
int xp_random_bytes(void *buf, size_t len);

/* Current wall-clock time as Unix epoch milliseconds UTC. */
uint64_t xp_wall_ms(void);

#ifdef __cplusplus
}
#endif

#endif
