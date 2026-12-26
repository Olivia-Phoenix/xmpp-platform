#ifndef XMPP_PLATFORM_H
#define XMPP_PLATFORM_H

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

#ifdef __cplusplus
}
#endif

#endif
