#include "xmpp_platform.h"

static xp_mutex g_static_mutex = XP_MUTEX_INITIALIZER;

int main(void)
{
    xp_mutex m;

    xp_mutex_init(&m);
    xp_mutex_lock(&m);
    xp_mutex_unlock(&m);
    xp_mutex_destroy(&m);

    xp_mutex_lock(&g_static_mutex);
    xp_mutex_unlock(&g_static_mutex);
    return 0;
}
