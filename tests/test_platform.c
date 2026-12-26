#include <assert.h>
#include <string.h>

#include "xmpp_platform.h"

static xp_mutex g_static_mutex = XP_MUTEX_INITIALIZER;

int main(void)
{
    xp_mutex m;
    unsigned char random_bytes[32];
    size_t i;
    unsigned int nonzero = 0;
    uint64_t wall;

    xp_mutex_init(&m);
    xp_mutex_lock(&m);
    xp_mutex_unlock(&m);
    xp_mutex_destroy(&m);

    xp_mutex_lock(&g_static_mutex);
    xp_mutex_unlock(&g_static_mutex);

    memset(random_bytes, 0, sizeof random_bytes);
    assert(xp_random_bytes(random_bytes, sizeof random_bytes) == 0);
    for (i = 0; i < sizeof random_bytes; i++) {
        nonzero |= random_bytes[i];
    }
    assert(nonzero != 0);
    assert(xp_random_bytes(NULL, 0) == 0);
    assert(xp_random_bytes(NULL, 1) == -1);

    wall = xp_wall_ms();
    /* 2020-01-01T00:00:00Z in Unix epoch milliseconds. */
    assert(wall > 1577836800000ULL);

    return 0;
}
