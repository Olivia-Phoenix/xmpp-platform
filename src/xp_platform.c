#if !defined(_WIN32) && !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif

#include "xmpp_platform.h"

#ifdef _WIN32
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
#endif
