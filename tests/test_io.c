#ifdef _WIN32
#ifndef _WIN32_WINNT
#define _WIN32_WINNT 0x0602
#endif
#else
#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif
#endif

#include "xmpp_io.h"

#include <assert.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <windows.h>
#else
#include <pthread.h>
#include <sys/socket.h>
#include <time.h>
#endif

static const char G_HELLO[] = "hello";
static const char G_WORLD[] = "world";

static void pump_until(xp_io *loop, const int *done, xp_io_completion_fn cb, void *user)
{
    uint64_t start = xp_io_now_ms(loop);

    while (!*done) {
        assert(xp_io_now_ms(loop) - start < 5000U);
        assert(xp_io_run(loop, 10, cb, user) == 0);
    }
}

/* ------------------------------------------------------------------------- */
/* IPv4 loopback: accept, connect, send, recv, half-close EOF                */
/* ------------------------------------------------------------------------- */

typedef struct {
    xp_io *loop;
    xp_listener *listener;
    xp_stream *client;
    xp_stream *server;
    int accepted;
    int connected;
    int hello_sent;
    int world_sent;
    size_t cli_send_off;
    size_t srv_send_off;
    char srv_buf[16];
    size_t srv_len;
    int srv_expect_eof;
    char srv_tail[8];
    char cli_buf[16];
    size_t cli_len;
    int cli_got_world;
    int srv_eof;
    int done;
} echo_ctx;

static void echo_submit_srv_recv(echo_ctx *c)
{
    xp_io_error e;

    if (c->srv_expect_eof) {
        e = xp_io_recv(c->loop, c->server, c->srv_tail, sizeof c->srv_tail, c);
    } else {
        e = xp_io_recv(c->loop, c->server, c->srv_buf + c->srv_len,
                       sizeof c->srv_buf - c->srv_len, c);
    }
    assert(e == XP_IO_ERR_NONE);
}

static void echo_cb(void *user, const xp_io_completion *cpl)
{
    echo_ctx *c = (echo_ctx *)user;
    xp_io *loop = c->loop;

    assert(cpl->user == c);
    switch (cpl->op) {
    case XP_IO_OP_ACCEPT:
        assert(cpl->result == XP_IO_OK);
        assert(cpl->error == XP_IO_ERR_NONE);
        assert(cpl->listener == c->listener);
        assert(cpl->stream != NULL);
        assert(!c->accepted);
        c->accepted = 1;
        c->server = cpl->stream;
        echo_submit_srv_recv(c);
        break;
    case XP_IO_OP_CONNECT:
        assert(cpl->result == XP_IO_OK);
        assert(cpl->error == XP_IO_ERR_NONE);
        assert(cpl->stream != NULL);
        assert(!c->connected);
        c->connected = 1;
        c->client = cpl->stream;
        assert(xp_io_send(loop, c->client, G_HELLO, 5, c) == XP_IO_ERR_NONE);
        assert(xp_io_recv(loop, c->client, c->cli_buf, sizeof c->cli_buf, c) ==
               XP_IO_ERR_NONE);
        break;
    case XP_IO_OP_SEND:
        assert(cpl->result == XP_IO_OK);
        assert(cpl->error == XP_IO_ERR_NONE);
        assert(cpl->bytes > 0);
        if (cpl->stream == c->client) {
            assert(!c->hello_sent);
            c->cli_send_off += cpl->bytes;
            assert(c->cli_send_off <= 5);
            if (c->cli_send_off < 5) {
                assert(xp_io_send(loop, c->client, G_HELLO + c->cli_send_off,
                                  5 - c->cli_send_off, c) == XP_IO_ERR_NONE);
            } else {
                c->hello_sent = 1;
            }
        } else {
            assert(cpl->stream == c->server);
            assert(!c->world_sent);
            c->srv_send_off += cpl->bytes;
            assert(c->srv_send_off <= 5);
            if (c->srv_send_off < 5) {
                assert(xp_io_send(loop, c->server, G_WORLD + c->srv_send_off,
                                  5 - c->srv_send_off, c) == XP_IO_ERR_NONE);
            } else {
                c->world_sent = 1;
            }
        }
        break;
    case XP_IO_OP_RECV:
        if (cpl->stream == c->server) {
            if (c->srv_expect_eof) {
                assert(cpl->result == XP_IO_EOF);
                assert(cpl->error == XP_IO_ERR_NONE);
                assert(cpl->bytes == 0);
                assert(c->srv_len == 5);
                assert(memcmp(c->srv_buf, G_HELLO, 5) == 0);
                c->srv_eof = 1;
                if (c->cli_got_world) {
                    c->done = 1;
                }
            } else {
                assert(cpl->result == XP_IO_OK);
                assert(cpl->error == XP_IO_ERR_NONE);
                assert(cpl->bytes > 0);
                c->srv_len += cpl->bytes;
                assert(c->srv_len <= sizeof c->srv_buf);
                if (c->srv_len < 5) {
                    echo_submit_srv_recv(c);
                } else {
                    assert(c->srv_len == 5);
                    assert(memcmp(c->srv_buf, G_HELLO, 5) == 0);
                    c->srv_expect_eof = 1;
                    c->srv_send_off = 0;
                    assert(xp_io_send(loop, c->server, G_WORLD, 5, c) ==
                           XP_IO_ERR_NONE);
                    echo_submit_srv_recv(c);
                }
            }
        } else {
            assert(cpl->stream == c->client);
            assert(cpl->result == XP_IO_OK);
            assert(cpl->error == XP_IO_ERR_NONE);
            assert(cpl->bytes > 0);
            c->cli_len += cpl->bytes;
            assert(c->cli_len <= sizeof c->cli_buf);
            if (c->cli_len < 5) {
                assert(xp_io_recv(loop, c->client, c->cli_buf + c->cli_len,
                                  sizeof c->cli_buf - c->cli_len, c) ==
                       XP_IO_ERR_NONE);
            } else {
                assert(c->cli_len == 5);
                assert(memcmp(c->cli_buf, G_WORLD, 5) == 0);
                c->cli_got_world = 1;
                assert(xp_io_shutdown_write(loop, c->client) == XP_IO_ERR_NONE);
                if (c->srv_eof) {
                    c->done = 1;
                }
            }
        }
        break;
    default:
        assert(0);
        break;
    }
}

static void test_ipv4_echo(void)
{
    xp_io *loop = xp_io_create();
    echo_ctx ctx;
    xp_io_error err = XP_IO_ERR_SYSTEM;
    xp_io_address addr;

    assert(loop != NULL);
    memset(&ctx, 0, sizeof ctx);
    ctx.loop = loop;

    ctx.listener = xp_io_listen(loop, "127.0.0.1", 0, 0, &err);
    assert(ctx.listener != NULL);
    assert(err == XP_IO_ERR_NONE);
    assert(xp_listener_address_count(ctx.listener) == 1);
    memset(&addr, 0, sizeof addr);
    assert(xp_listener_address(ctx.listener, 0, &addr) == 0);
    assert(addr.family == AF_INET);
    assert(strcmp(addr.host, "127.0.0.1") == 0);
    assert(addr.port > 0);
    assert(xp_listener_address(ctx.listener, 1, &addr) == -1);

    assert(xp_io_accept(loop, ctx.listener, &ctx) == XP_IO_ERR_NONE);
    assert(xp_io_accept(loop, ctx.listener, &ctx) == XP_IO_ERR_BUSY);
    assert(xp_io_connect(loop, "127.0.0.1", addr.port, &ctx) == XP_IO_ERR_NONE);

    pump_until(loop, &ctx.done, echo_cb, &ctx);
    assert(ctx.accepted && ctx.connected);
    assert(ctx.hello_sent && ctx.world_sent);
    assert(ctx.srv_eof && ctx.cli_got_world);
    assert(ctx.srv_len == 5 && ctx.cli_len == 5);

    xp_io_destroy(loop);
}

/* ------------------------------------------------------------------------- */
/* Partial send completion followed by the remainder                         */
/* ------------------------------------------------------------------------- */

#define PARTIAL_PAYLOAD_LEN ((size_t)(16U * 1024U * 1024U))
#define PARTIAL_SEND_CHUNK ((size_t)(8U * 1024U * 1024U))

typedef struct {
    xp_io *loop;
    xp_listener *listener;
    xp_stream *client;
    xp_stream *server;
    char *payload;
    size_t sent;
    size_t received;
    char chunk[262144];
    int accepted;
    int connected;
    int started;
    int drain_started;
    int saw_partial;
    int send_calls;
    int done;
} partial_ctx;

static size_t partial_next_send_len(const partial_ctx *c)
{
    size_t remaining = PARTIAL_PAYLOAD_LEN - c->sent;
    return remaining > PARTIAL_SEND_CHUNK ? PARTIAL_SEND_CHUNK : remaining;
}

static void partial_submit_send(partial_ctx *c)
{
    size_t len = partial_next_send_len(c);

    assert(len > 0);
    assert(xp_io_send(c->loop, c->client, c->payload + c->sent, len, c) ==
           XP_IO_ERR_NONE);
}

static void partial_maybe_start(partial_ctx *c)
{
    if (c->accepted && c->connected && !c->started) {
        c->started = 1;
        partial_submit_send(c);
    }
}

static void partial_cb(void *user, const xp_io_completion *cpl)
{
    partial_ctx *c = (partial_ctx *)user;
    xp_io *loop = c->loop;

    assert(cpl->user == c);
    switch (cpl->op) {
    case XP_IO_OP_ACCEPT:
        assert(cpl->result == XP_IO_OK);
        assert(cpl->listener == c->listener);
        assert(cpl->stream != NULL);
        assert(!c->accepted);
        c->accepted = 1;
        c->server = cpl->stream;
        partial_maybe_start(c);
        break;
    case XP_IO_OP_CONNECT:
        assert(cpl->result == XP_IO_OK);
        assert(cpl->error == XP_IO_ERR_NONE);
        assert(cpl->stream != NULL);
        assert(!c->connected);
        c->connected = 1;
        c->client = cpl->stream;
        partial_maybe_start(c);
        break;
    case XP_IO_OP_SEND: {
        size_t submitted = partial_next_send_len(c);
        assert(cpl->result == XP_IO_OK);
        assert(cpl->error == XP_IO_ERR_NONE);
        assert(cpl->stream == c->client);
        assert(cpl->bytes > 0);
        assert(cpl->bytes <= submitted);
        if (cpl->bytes < submitted) {
            c->saw_partial = 1;
        }
        c->sent += cpl->bytes;
        c->send_calls++;
        if (!c->drain_started) {
            c->drain_started = 1;
            assert(xp_io_recv(loop, c->server, c->chunk, sizeof c->chunk, c) ==
                   XP_IO_ERR_NONE);
        }
        if (c->sent < PARTIAL_PAYLOAD_LEN) {
            partial_submit_send(c);
        }
        if (c->sent == PARTIAL_PAYLOAD_LEN && c->received == PARTIAL_PAYLOAD_LEN) {
            c->done = 1;
        }
        break;
    }
    case XP_IO_OP_RECV:
        assert(cpl->result == XP_IO_OK);
        assert(cpl->error == XP_IO_ERR_NONE);
        assert(cpl->stream == c->server);
        assert(cpl->bytes > 0);
        assert(c->received + cpl->bytes <= PARTIAL_PAYLOAD_LEN);
        assert(memcmp(c->chunk, c->payload + c->received, cpl->bytes) == 0);
        c->received += cpl->bytes;
        if (c->received < PARTIAL_PAYLOAD_LEN) {
            assert(xp_io_recv(loop, c->server, c->chunk, sizeof c->chunk, c) ==
                   XP_IO_ERR_NONE);
        }
        if (c->sent == PARTIAL_PAYLOAD_LEN && c->received == PARTIAL_PAYLOAD_LEN) {
            c->done = 1;
        }
        break;
    default:
        assert(0);
        break;
    }
}

static void test_partial_send(void)
{
    xp_io *loop = xp_io_create();
    partial_ctx *ctx;
    xp_io_error err = XP_IO_ERR_SYSTEM;
    xp_io_address addr;
    size_t i;

    assert(loop != NULL);
    ctx = (partial_ctx *)calloc(1, sizeof *ctx);
    assert(ctx != NULL);
    ctx->loop = loop;
    ctx->payload = (char *)malloc(PARTIAL_PAYLOAD_LEN);
    assert(ctx->payload != NULL);
    for (i = 0; i < PARTIAL_PAYLOAD_LEN; i++) {
        ctx->payload[i] = (char)(unsigned char)(i & (size_t)0xffU);
    }
    ctx->listener = xp_io_listen(loop, "127.0.0.1", 0, 0, &err);
    assert(ctx->listener != NULL);
    memset(&addr, 0, sizeof addr);
    assert(xp_listener_address(ctx->listener, 0, &addr) == 0);
    assert(xp_io_accept(loop, ctx->listener, ctx) == XP_IO_ERR_NONE);
    assert(xp_io_connect(loop, "127.0.0.1", addr.port, ctx) == XP_IO_ERR_NONE);

    pump_until(loop, &ctx->done, partial_cb, ctx);
#ifndef _WIN32
    /* Winsock loopback completes large non-blocking sends in full or reports
     * would-block; POSIX stream sockets return partial writes under pressure. */
    assert(ctx->saw_partial);
#else
    (void)ctx->saw_partial;
#endif
    assert(ctx->send_calls >= 2);
    assert(ctx->sent == PARTIAL_PAYLOAD_LEN);
    assert(ctx->received == PARTIAL_PAYLOAD_LEN);

    xp_io_destroy(loop);
    free(ctx->payload);
    free(ctx);
}

/* ------------------------------------------------------------------------- */
/* IPv6 loopback, dual-stack wildcard, address-in-use, refused connect       */
/* ------------------------------------------------------------------------- */

typedef struct {
    xp_io *loop;
    xp_listener *listener;
    xp_stream *last_accepted;
    xp_stream *last_connected;
    int accepted;
    int connected;
    int target;
    int done;
} ac_ctx;

static void ac_cb(void *user, const xp_io_completion *c)
{
    ac_ctx *x = (ac_ctx *)user;

    if (c->op == XP_IO_OP_ACCEPT) {
        assert(c->result == XP_IO_OK);
        assert(c->error == XP_IO_ERR_NONE);
        assert(c->listener == x->listener);
        assert(c->stream != NULL);
        assert(c->user == x);
        assert(c->bytes == 0);
        x->last_accepted = c->stream;
        x->accepted++;
    } else if (c->op == XP_IO_OP_CONNECT) {
        assert(c->result == XP_IO_OK);
        assert(c->error == XP_IO_ERR_NONE);
        assert(c->stream != NULL);
        assert(c->listener == NULL);
        assert(c->user == x);
        assert(c->bytes == 0);
        x->last_connected = c->stream;
        x->connected++;
    } else {
        assert(0);
    }
    if (x->accepted == x->target && x->connected == x->target) {
        x->done = 1;
    }
}

typedef struct {
    xp_io *loop;
    int done;
} refused_ctx;

static void refused_cb(void *user, const xp_io_completion *c)
{
    refused_ctx *rc = (refused_ctx *)user;

    assert(c->op == XP_IO_OP_CONNECT);
    assert(c->result == XP_IO_ERROR);
    assert(c->error == XP_IO_ERR_REFUSED);
    assert(c->stream == NULL);
    assert(c->listener == NULL);
    assert(c->user == rc);
    assert(c->bytes == 0);
    rc->done = 1;
}

static void test_bindings(void)
{
    xp_io *loop = xp_io_create();
    xp_io_error err = XP_IO_ERR_NONE;
    xp_io_address a;
    xp_listener *l6;
    xp_listener *l4;
    xp_listener *lw;
    xp_listener *dup;
    xp_listener *ll;
    xp_listener *tmp;
    ac_ctx ac;
    refused_ctx rc;
    size_t n;
    size_t i;
    int seen4 = 0;
    int seen6 = 0;
    unsigned wport = 0;
    unsigned lport = 0;

    assert(loop != NULL);

    /* IPv6 numeric loopback. */
    l6 = xp_io_listen(loop, "::1", 0, 0, &err);
    assert(l6 != NULL);
    assert(err == XP_IO_ERR_NONE);
    assert(xp_listener_address_count(l6) == 1);
    memset(&a, 0, sizeof a);
    assert(xp_listener_address(l6, 0, &a) == 0);
    assert(a.family == AF_INET6);
    assert(strcmp(a.host, "::1") == 0);
    assert(a.port > 0);
    memset(&ac, 0, sizeof ac);
    ac.loop = loop;
    ac.listener = l6;
    ac.target = 1;
    assert(xp_io_accept(loop, l6, &ac) == XP_IO_ERR_NONE);
    assert(xp_io_connect(loop, "::1", a.port, &ac) == XP_IO_ERR_NONE);
    pump_until(loop, &ac.done, ac_cb, &ac);
    assert(ac.accepted == 1 && ac.connected == 1);

    /* Wildcard binds IPv4 and IPv6 on one learned port. */
    lw = xp_io_listen(loop, "*", 0, 0, &err);
    assert(lw != NULL);
    assert(err == XP_IO_ERR_NONE);
    n = xp_listener_address_count(lw);
    assert(n == 2);
    for (i = 0; i < n; i++) {
        assert(xp_listener_address(lw, i, &a) == 0);
        assert(a.port > 0);
        if (i == 0) {
            wport = a.port;
        } else {
            assert(a.port == wport);
        }
        if (a.family == AF_INET) {
            seen4 = 1;
            assert(strcmp(a.host, "0.0.0.0") == 0);
        } else if (a.family == AF_INET6) {
            seen6 = 1;
            assert(strcmp(a.host, "::") == 0);
        } else {
            assert(0);
        }
    }
    assert(seen4 && seen6);

    memset(&ac, 0, sizeof ac);
    ac.loop = loop;
    ac.listener = lw;
    ac.target = 1;
    assert(xp_io_accept(loop, lw, &ac) == XP_IO_ERR_NONE);
    assert(xp_io_connect(loop, "127.0.0.1", wport, &ac) == XP_IO_ERR_NONE);
    pump_until(loop, &ac.done, ac_cb, &ac);
    assert(ac.accepted == 1 && ac.connected == 1);

    ac.done = 0;
    ac.target = 2;
    assert(xp_io_accept(loop, lw, &ac) == XP_IO_ERR_NONE);
    assert(xp_io_connect(loop, "::1", wport, &ac) == XP_IO_ERR_NONE);
    pump_until(loop, &ac.done, ac_cb, &ac);
    assert(ac.accepted == 2 && ac.connected == 2);

    /* A second wildcard listener on the same port fails with address-in-use. */
    dup = xp_io_listen(loop, "*", wport, 0, &err);
    assert(dup == NULL);
    assert(err == XP_IO_ERR_ADDRESS_IN_USE);

    /* A second listener on an exact address/port fails with address-in-use. */
    l4 = xp_io_listen(loop, "127.0.0.1", 0, 0, &err);
    assert(l4 != NULL);
    assert(xp_listener_address(l4, 0, &a) == 0);
    dup = xp_io_listen(loop, "127.0.0.1", a.port, 0, &err);
    assert(dup == NULL);
    assert(err == XP_IO_ERR_ADDRESS_IN_USE);
    xp_listener_free(l4);

    assert(xp_listener_address(l6, 0, &a) == 0);
    dup = xp_io_listen(loop, "::1", a.port, 0, &err);
    assert(dup == NULL);
    assert(err == XP_IO_ERR_ADDRESS_IN_USE);

    /* Hostname resolution via getaddrinfo. */
    ll = xp_io_listen(loop, "localhost", 0, 0, &err);
    assert(ll != NULL);
    n = xp_listener_address_count(ll);
    assert(n >= 1);
    for (i = 0; i < n; i++) {
        assert(xp_listener_address(ll, i, &a) == 0);
        assert(a.family == AF_INET || a.family == AF_INET6);
        if (i == 0) {
            lport = a.port;
        } else {
            assert(a.port == lport);
        }
    }
    assert(lport > 0);
    xp_listener_free(ll);

    /* Connection to a released ephemeral port is refused. */
    tmp = xp_io_listen(loop, "127.0.0.1", 0, 0, &err);
    assert(tmp != NULL);
    assert(xp_listener_address(tmp, 0, &a) == 0);
    {
        unsigned dead_port = a.port;
        xp_listener_free(tmp);
        memset(&rc, 0, sizeof rc);
        rc.loop = loop;
        assert(xp_io_connect(loop, "127.0.0.1", dead_port, &rc) == XP_IO_ERR_NONE);
        pump_until(loop, &rc.done, refused_cb, &rc);
    }

    xp_io_destroy(loop);
}

/* ------------------------------------------------------------------------- */
/* Timers: ordering, cancellation while pending and while queued             */
/* ------------------------------------------------------------------------- */

typedef struct {
    xp_io *loop;
    int tags[7];
    xp_timer *timers[7];
    int order[8];
    int n;
    int fired[12];
    int done;
} timer_ctx;

static void timer_cb(void *user, const xp_io_completion *c)
{
    timer_ctx *ctx = (timer_ctx *)user;
    int tag;

    assert(c->op == XP_IO_OP_TIMER);
    assert(c->result == XP_IO_OK);
    assert(c->error == XP_IO_ERR_NONE);
    assert(c->timer != NULL);
    assert(c->stream == NULL);
    assert(c->listener == NULL);
    assert(c->bytes == 0);

    tag = *(const int *)c->user;
    assert(tag >= 0 && tag < 12);
    assert(ctx->n < 8);
    ctx->order[ctx->n++] = tag;
    ctx->fired[tag]++;

    if (tag == 10) {
        /* Cancel a timer that was collected into the queue after this one. */
        xp_io_timer_cancel(ctx->loop, ctx->timers[1]);
        ctx->timers[1] = NULL;
    } else if (tag == 2) {
        /* Cancel a still-pending timer. */
        xp_io_timer_cancel(ctx->loop, ctx->timers[6]);
        ctx->timers[6] = NULL;
    }
    if (ctx->n >= 5) {
        ctx->done = 1;
    }
}

static void test_timers(void)
{
    xp_io *loop = xp_io_create();
    timer_ctx ctx;
    static const int tags[7] = {10, 11, 0, 2, 1, 3, 4};
    uint64_t base;
    uint64_t deadlines[7];
    size_t i;

    assert(loop != NULL);
    memset(&ctx, 0, sizeof ctx);
    ctx.loop = loop;
    for (i = 0; i < 7; i++) {
        ctx.tags[i] = tags[i];
    }
    base = xp_io_now_ms(loop);
    deadlines[0] = base;        /* tag 10: cancels tag 11 (queued) */
    deadlines[1] = base;        /* tag 11: cancelled */
    deadlines[2] = base;        /* tag 0 */
    deadlines[3] = base + 60;   /* tag 2: cancels tag 4 */
    deadlines[4] = base + 120;  /* tag 1 */
    deadlines[5] = base + 120;  /* tag 3: same deadline after tag 1 */
    deadlines[6] = base + 80;   /* tag 4: cancelled */
    for (i = 0; i < 7; i++) {
        ctx.timers[i] = xp_io_timer_add(loop, deadlines[i], &ctx.tags[i]);
        assert(ctx.timers[i] != NULL);
    }

    pump_until(loop, &ctx.done, timer_cb, &ctx);
    assert(ctx.n == 5);
    assert(ctx.order[0] == 10);
    assert(ctx.order[1] == 0);
    assert(ctx.order[2] == 2);
    assert(ctx.order[3] == 1);
    assert(ctx.order[4] == 3);
    assert(ctx.fired[10] == 1 && ctx.fired[0] == 1 && ctx.fired[2] == 1 &&
           ctx.fired[1] == 1 && ctx.fired[3] == 1);
    assert(ctx.fired[11] == 0 && ctx.fired[4] == 0);

    assert(xp_io_run(loop, 20, timer_cb, &ctx) == 0);
    assert(ctx.n == 5);

    xp_io_destroy(loop);
}

/* ------------------------------------------------------------------------- */
/* Wakeup from a second thread while blocked in xp_io_run(-1)                */
/* ------------------------------------------------------------------------- */

typedef struct {
    xp_io *loop;
    int timer_fired;
} wake_ctx;

typedef struct {
    xp_io *loop;
} wake_thread_arg;

static void wake_cb(void *user, const xp_io_completion *c)
{
    wake_ctx *ctx = (wake_ctx *)user;

    if (c->op == XP_IO_OP_TIMER) {
        ctx->timer_fired = 1;
    } else {
        assert(0);
    }
}

#ifdef _WIN32
static DWORD WINAPI wake_thread_proc(LPVOID arg)
{
    wake_thread_arg *a = (wake_thread_arg *)arg;
    Sleep(50);
    xp_io_wake(a->loop);
    return 0;
}
#else
static void *wake_thread_proc(void *arg)
{
    wake_thread_arg *a = (wake_thread_arg *)arg;
    struct timespec ts;

    ts.tv_sec = 0;
    ts.tv_nsec = 50L * 1000000L;
    (void)nanosleep(&ts, NULL);
    xp_io_wake(a->loop);
    return NULL;
}
#endif

static void test_wake_thread(void)
{
    xp_io *loop = xp_io_create();
    wake_ctx ctx;
    wake_thread_arg arg;
    xp_timer *guard;
    uint64_t start;
    uint64_t elapsed;

    assert(loop != NULL);
    memset(&ctx, 0, sizeof ctx);
    ctx.loop = loop;
    guard = xp_io_timer_add(loop, xp_io_now_ms(loop) + 5000, &ctx);
    assert(guard != NULL);
    arg.loop = loop;
#ifdef _WIN32
    {
        HANDLE th = CreateThread(NULL, 0, wake_thread_proc, &arg, 0, NULL);
        assert(th != NULL);
        start = xp_io_now_ms(loop);
        assert(xp_io_run(loop, -1, wake_cb, &ctx) == 0);
        elapsed = xp_io_now_ms(loop) - start;
        assert(elapsed < 3000U);
        assert(ctx.timer_fired == 0);
        xp_io_timer_cancel(loop, guard);
        assert(WaitForSingleObject(th, 5000) == WAIT_OBJECT_0);
        assert(CloseHandle(th) != 0);
    }
#else
    {
        pthread_t th;
        assert(pthread_create(&th, NULL, wake_thread_proc, &arg) == 0);
        start = xp_io_now_ms(loop);
        assert(xp_io_run(loop, -1, wake_cb, &ctx) == 0);
        elapsed = xp_io_now_ms(loop) - start;
        assert(elapsed < 3000U);
        assert(ctx.timer_fired == 0);
        xp_io_timer_cancel(loop, guard);
        assert(pthread_join(th, NULL) == 0);
    }
#endif
    xp_io_destroy(loop);
}

/* ------------------------------------------------------------------------- */
/* Stop handler installation, stop flag and draining completions while stopped */
/* ------------------------------------------------------------------------- */

typedef struct {
    xp_io *loop;
    int close_done;
    int timer_done;
    int total;
} drain_ctx;

static void drain_cb(void *user, const xp_io_completion *c)
{
    drain_ctx *ctx = (drain_ctx *)user;

    if (c->op == XP_IO_OP_CLOSE) {
        assert(c->result == XP_IO_OK);
        assert(c->error == XP_IO_ERR_NONE);
        assert(c->bytes == 0);
        assert(c->user == ctx);
        ctx->close_done = 1;
    } else if (c->op == XP_IO_OP_TIMER) {
        assert(c->result == XP_IO_OK);
        assert(c->error == XP_IO_ERR_NONE);
        assert(c->user == ctx);
        ctx->timer_done = 1;
    } else {
        assert(0);
    }
    ctx->total++;
}

static void test_stop_and_drain(void)
{
    xp_io *loop = xp_io_create();
    xp_io_error err = XP_IO_ERR_NONE;
    xp_listener *listener;
    xp_io_address addr;
    ac_ctx ac;
    drain_ctx dc;
    xp_timer *t;

    assert(loop != NULL);
    assert(xp_io_install_stop_handler(loop) == 0);
    assert(xp_io_stopped(loop) == 0);

    listener = xp_io_listen(loop, "127.0.0.1", 0, 0, &err);
    assert(listener != NULL);
    memset(&addr, 0, sizeof addr);
    assert(xp_listener_address(listener, 0, &addr) == 0);
    memset(&ac, 0, sizeof ac);
    ac.loop = loop;
    ac.listener = listener;
    ac.target = 1;
    assert(xp_io_accept(loop, listener, &ac) == XP_IO_ERR_NONE);
    assert(xp_io_connect(loop, "127.0.0.1", addr.port, &ac) == XP_IO_ERR_NONE);
    pump_until(loop, &ac.done, ac_cb, &ac);
    assert(ac.accepted == 1 && ac.connected == 1);

    xp_io_stop(loop);
    assert(xp_io_stopped(loop) == 1);

    memset(&dc, 0, sizeof dc);
    dc.loop = loop;
    assert(xp_io_close(loop, ac.last_connected, &dc) == XP_IO_ERR_NONE);
    t = xp_io_timer_add(loop, xp_io_now_ms(loop), &dc);
    assert(t != NULL);
    assert(xp_io_run(loop, 100, drain_cb, &dc) == 0);
    assert(dc.close_done == 1);
    assert(dc.timer_done == 1);
    assert(dc.total == 2);
    assert(xp_io_run(loop, 10, drain_cb, &dc) == 0);
    assert(dc.total == 2);

    xp_io_destroy(loop);
}

/* ------------------------------------------------------------------------- */
/* Close ordering: pending recv/send cancel before close, nothing afterwards */
/* ------------------------------------------------------------------------- */

typedef struct {
    xp_io *loop;
    xp_stream *stream;
    int n;
    xp_io_op ops[8];
    xp_io_result results[8];
    xp_io_error errors[8];
    size_t bytes[8];
    int done;
} close_ctx;

static void close_cb(void *user, const xp_io_completion *c)
{
    close_ctx *ctx = (close_ctx *)user;

    assert(ctx->n < 8);
    assert(c->user == ctx);
    assert(c->stream == ctx->stream);
    assert(c->listener == NULL);
    assert(c->timer == NULL);
    ctx->ops[ctx->n] = c->op;
    ctx->results[ctx->n] = c->result;
    ctx->errors[ctx->n] = c->error;
    ctx->bytes[ctx->n] = c->bytes;
    ctx->n++;
    if (c->op == XP_IO_OP_CLOSE) {
        ctx->done = 1;
    }
}

static void test_close_ordering(void)
{
    xp_io *loop = xp_io_create();
    xp_io_error err = XP_IO_ERR_NONE;
    xp_listener *listener;
    xp_io_address addr;
    ac_ctx ac;
    close_ctx cc;
    char rbuf[32];
    char sbuf[2048];

    assert(loop != NULL);
    listener = xp_io_listen(loop, "127.0.0.1", 0, 0, &err);
    assert(listener != NULL);
    memset(&addr, 0, sizeof addr);
    assert(xp_listener_address(listener, 0, &addr) == 0);
    memset(&ac, 0, sizeof ac);
    ac.loop = loop;
    ac.listener = listener;
    ac.target = 1;
    assert(xp_io_accept(loop, listener, &ac) == XP_IO_ERR_NONE);
    assert(xp_io_connect(loop, "127.0.0.1", addr.port, &ac) == XP_IO_ERR_NONE);
    pump_until(loop, &ac.done, ac_cb, &ac);
    assert(ac.accepted == 1 && ac.connected == 1);

    memset(rbuf, 0, sizeof rbuf);
    memset(sbuf, 'x', sizeof sbuf);
    memset(&cc, 0, sizeof cc);
    cc.loop = loop;
    cc.stream = ac.last_connected;

    assert(xp_io_recv(loop, cc.stream, rbuf, sizeof rbuf, &cc) == XP_IO_ERR_NONE);
    assert(xp_io_recv(loop, cc.stream, rbuf, sizeof rbuf, &cc) == XP_IO_ERR_BUSY);
    assert(xp_io_send(loop, cc.stream, sbuf, sizeof sbuf, &cc) == XP_IO_ERR_NONE);
    assert(xp_io_send(loop, cc.stream, sbuf, sizeof sbuf, &cc) == XP_IO_ERR_BUSY);
    assert(xp_io_close(loop, cc.stream, &cc) == XP_IO_ERR_NONE);
    assert(xp_io_close(loop, cc.stream, &cc) == XP_IO_ERR_BUSY);
    assert(xp_io_recv(loop, cc.stream, rbuf, sizeof rbuf, &cc) == XP_IO_ERR_INVALID);
    assert(xp_io_send(loop, cc.stream, sbuf, sizeof sbuf, &cc) == XP_IO_ERR_INVALID);

    assert(xp_io_run(loop, 100, close_cb, &cc) == 0);
    assert(cc.n == 3);
    assert(cc.ops[0] == XP_IO_OP_RECV);
    assert(cc.results[0] == XP_IO_CANCELLED);
    assert(cc.errors[0] == XP_IO_ERR_NONE);
    assert(cc.bytes[0] == 0);
    assert(cc.ops[1] == XP_IO_OP_SEND);
    assert(cc.results[1] == XP_IO_CANCELLED);
    assert(cc.errors[1] == XP_IO_ERR_NONE);
    assert(cc.bytes[1] == 0);
    assert(cc.ops[2] == XP_IO_OP_CLOSE);
    assert(cc.results[2] == XP_IO_OK);
    assert(cc.errors[2] == XP_IO_ERR_NONE);
    assert(cc.bytes[2] == 0);

    assert(xp_io_run(loop, 30, close_cb, &cc) == 0);
    assert(cc.n == 3);

    xp_io_destroy(loop);
}

int main(void)
{
    assert(xp_io_global_init() == 0);
    assert(xp_io_global_init() == 0);

    test_ipv4_echo();
    test_partial_send();
    test_bindings();
    test_timers();
    test_wake_thread();
    test_stop_and_drain();
    test_close_ordering();

    xp_io_global_cleanup();
    xp_io_global_cleanup();
    return 0;
}
