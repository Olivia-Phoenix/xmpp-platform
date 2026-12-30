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
typedef SOCKET test_sock_t;
#define TEST_BAD_SOCK INVALID_SOCKET
#define TEST_CLOSE_SOCK closesocket
typedef int test_socklen_t;
typedef DWORD (WINAPI *test_thread_fn)(LPVOID);
typedef HANDLE test_thread_t;
typedef volatile LONG64 test_atomic64;
#else
#include <arpa/inet.h>
#include <netinet/in.h>
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>
typedef int test_sock_t;
#define TEST_BAD_SOCK (-1)
#define TEST_CLOSE_SOCK close
typedef socklen_t test_socklen_t;
typedef void *(*test_thread_fn)(void *);
typedef pthread_t test_thread_t;
typedef _Atomic uint64_t test_atomic64;
#endif

static const char G_HELLO[] = "hello";
static const char G_WORLD[] = "world";

/* ------------------------------------------------------------------------- */
/* Small test helpers: atomics, threads, SPSC ring, sleeps                   */
/* ------------------------------------------------------------------------- */

static uint64_t ta_load(const test_atomic64 *p)
{
#ifdef _WIN32
    return (uint64_t)_InterlockedCompareExchange64((volatile LONG64 *)p, 0, 0);
#else
    return atomic_load_explicit((test_atomic64 *)p, memory_order_acquire);
#endif
}

static void ta_store(test_atomic64 *p, uint64_t v)
{
#ifdef _WIN32
    (void)InterlockedExchange64(p, (LONG64)v);
#else
    atomic_store_explicit(p, v, memory_order_release);
#endif
}

static void test_yield(void)
{
#ifdef _WIN32
    (void)SwitchToThread();
#else
    (void)sched_yield();
#endif
}

static void test_sleep_ms(int ms)
{
#ifdef _WIN32
    Sleep((DWORD)ms);
#else
    struct timespec ts;
    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (long)(ms % 1000) * 1000000L;
    (void)nanosleep(&ts, NULL);
#endif
}

static void test_thread_start(test_thread_t *th, test_thread_fn fn, void *arg)
{
#ifdef _WIN32
    *th = CreateThread(NULL, 0, fn, arg, 0, NULL);
    assert(*th != NULL);
#else
    assert(pthread_create(th, NULL, fn, arg) == 0);
#endif
}

static void test_thread_join(test_thread_t th)
{
#ifdef _WIN32
    assert(WaitForSingleObject(th, 30000) == WAIT_OBJECT_0);
    assert(CloseHandle(th) != 0);
#else
    assert(pthread_join(th, NULL) == 0);
#endif
}

static void test_wait_value(const test_atomic64 *p, uint64_t target, uint64_t limit_ms)
{
    uint64_t start = xp_io_now_ms(NULL);

    while (ta_load(p) < target) {
        assert(xp_io_now_ms(NULL) - start < limit_ms);
        test_sleep_ms(1);
    }
}

#define TEST_RING_CAP 1024U

typedef struct {
    uint64_t items[TEST_RING_CAP];
    test_atomic64 head; /* consumer index */
    test_atomic64 tail; /* producer index */
} test_ring;

static int test_ring_push(test_ring *r, uint64_t v)
{
    uint64_t tail = ta_load(&r->tail);
    uint64_t head = ta_load(&r->head);

    if (tail - head >= (uint64_t)TEST_RING_CAP) {
        return 0;
    }
    r->items[tail % (uint64_t)TEST_RING_CAP] = v;
    ta_store(&r->tail, tail + 1);
    return 1;
}

static int test_ring_pop(test_ring *r, uint64_t *out)
{
    uint64_t head = ta_load(&r->head);
    uint64_t tail = ta_load(&r->tail);

    if (head == tail) {
        return 0;
    }
    *out = r->items[head % (uint64_t)TEST_RING_CAP];
    ta_store(&r->head, head + 1);
    return 1;
}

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

/* ------------------------------------------------------------------------- */
/* Wake doorbell: pipe-full burst, 100k SPSC ring items + 100 sync rounds    */
/* ------------------------------------------------------------------------- */

typedef struct {
    int unexpected;
} noop_ctx;

static void noop_cb(void *user, const xp_io_completion *c)
{
    noop_ctx *ctx = (noop_ctx *)user;

    (void)c;
    ctx->unexpected++;
}

static void test_wake_burst(void)
{
    xp_io *loop = xp_io_create();
    noop_ctx ctx;
    int i;

    assert(loop != NULL);
    memset(&ctx, 0, sizeof ctx);
    /* Fill the wakeup pipe/socket far past its capacity; extra wakes coalesce
     * while the loop stays readable, so the next run drains and returns. */
    for (i = 0; i < 100000; i++) {
        xp_io_wake(loop);
    }
    assert(xp_io_run(loop, 100, noop_cb, &ctx) == 0);
    assert(ctx.unexpected == 0);
    assert(xp_io_run(loop, 1, noop_cb, &ctx) == 0);
    assert(ctx.unexpected == 0);
    xp_io_destroy(loop);
}

#define WAKE_MSG_TOTAL 100000U
#define WAKE_SYNC_ROUNDS 100U
#define WAKE_GUARD_MS 20000U

typedef struct {
    xp_io *loop;
    test_ring ring;
    test_atomic64 consumed;
    test_atomic64 stop_producer;
    uint64_t received;
    uint64_t drain_runs;
    int timed_out;
} doorbell_ctx;

typedef struct {
    xp_io *loop;
    test_ring *ring;
    test_atomic64 *consumed;
    test_atomic64 *stop;
} doorbell_prod;

static void doorbell_cb(void *user, const xp_io_completion *c)
{
    doorbell_ctx *ctx = (doorbell_ctx *)user;

    assert(c->op == XP_IO_OP_TIMER);
    assert(c->user == ctx);
    ctx->timed_out = 1;
    ta_store(&ctx->stop_producer, 1);
    xp_io_stop(ctx->loop);
}

static int doorbell_push_wait(doorbell_prod *p, uint64_t v)
{
    while (!test_ring_push(p->ring, v)) {
        if (ta_load(p->stop) != 0) {
            return 0;
        }
        test_yield();
    }
    return 1;
}

static void doorbell_producer_main(doorbell_prod *p)
{
    uint64_t i;

    /* 100 synchronized wake->drain rounds: each push must cause one wake and
     * one drain of exactly that item before the producer continues. */
    for (i = 0; i < (uint64_t)WAKE_SYNC_ROUNDS; i++) {
        if (!doorbell_push_wait(p, i)) {
            return;
        }
        xp_io_wake(p->loop);
        while (ta_load(p->consumed) < i + 1) {
            if (ta_load(p->stop) != 0) {
                return;
            }
            test_yield();
        }
    }
    /* Bulk stress: 100k ordered items total, one push + wake per item. */
    for (; i < (uint64_t)WAKE_MSG_TOTAL; i++) {
        if (!doorbell_push_wait(p, i)) {
            return;
        }
        xp_io_wake(p->loop);
    }
}

#ifdef _WIN32
static DWORD WINAPI doorbell_producer_proc(LPVOID arg)
{
    doorbell_producer_main((doorbell_prod *)arg);
    return 0;
}
#else
static void *doorbell_producer_proc(void *arg)
{
    doorbell_producer_main((doorbell_prod *)arg);
    return NULL;
}
#endif

static uint64_t doorbell_drain(doorbell_ctx *ctx)
{
    uint64_t v;
    uint64_t n = 0;

    while (test_ring_pop(&ctx->ring, &v)) {
        assert(v == ctx->received);
        ctx->received++;
        n++;
    }
    if (n > 0) {
        ctx->drain_runs++;
        ta_store(&ctx->consumed, ctx->received);
    }
    return n;
}

static void test_wake_doorbell(void)
{
    xp_io *loop = xp_io_create();
    doorbell_ctx ctx;
    doorbell_prod prod;
    xp_timer *guard;
    test_thread_t th;
    uint64_t drained;

    assert(loop != NULL);
    memset(&ctx, 0, sizeof ctx);
    ctx.loop = loop;
    prod.loop = loop;
    prod.ring = &ctx.ring;
    prod.consumed = &ctx.consumed;
    prod.stop = &ctx.stop_producer;
    guard = xp_io_timer_add(loop, xp_io_now_ms(loop) + WAKE_GUARD_MS, &ctx);
    assert(guard != NULL);
    test_thread_start(&th, doorbell_producer_proc, &prod);

    while (ctx.received < (uint64_t)WAKE_MSG_TOTAL && !ctx.timed_out) {
        assert(xp_io_run(loop, -1, doorbell_cb, &ctx) == 0);
        drained = doorbell_drain(&ctx);
        if (ctx.received <= (uint64_t)WAKE_SYNC_ROUNDS) {
            assert(drained == 1);
        }
    }
    ta_store(&ctx.stop_producer, 1);
    test_thread_join(th);
    assert(!ctx.timed_out);
    assert(ctx.received == (uint64_t)WAKE_MSG_TOTAL);
    assert(ctx.drain_runs >= (uint64_t)WAKE_SYNC_ROUNDS);
    xp_io_timer_cancel(loop, guard);
    xp_io_destroy(loop);
}

/* ------------------------------------------------------------------------- */
/* Close/wake race: wakes keep arriving while a stream closes and loop stops */
/* ------------------------------------------------------------------------- */

#define RACE_MSG_TOTAL 20000U
#define RACE_GUARD_MS 20000U

typedef struct {
    xp_io *loop;
    test_ring ring;
    test_atomic64 stop_producer;
    xp_stream *server;
    int received;
    int timed_out;
    int close_started;
    int close_seen;
    int close_count;
    int stopped_once;
    int unexpected_after_close;
    int total_completions;
} race_ctx;

typedef struct {
    xp_io *loop;
    test_ring *ring;
    test_atomic64 *stop;
} race_prod;

static void race_cb(void *user, const xp_io_completion *c)
{
    race_ctx *ctx = (race_ctx *)user;

    if (ctx->close_seen) {
        ctx->unexpected_after_close++;
    }
    if (c->op == XP_IO_OP_TIMER) {
        assert(c->user == ctx);
        ctx->timed_out = 1;
        ta_store(&ctx->stop_producer, 1);
        xp_io_stop(ctx->loop);
    } else if (c->op == XP_IO_OP_CLOSE) {
        assert(c->user == ctx);
        assert(c->result == XP_IO_OK);
        assert(c->error == XP_IO_ERR_NONE);
        assert(c->stream == ctx->server);
        assert(!ctx->close_seen);
        ctx->close_seen = 1;
        ctx->close_count++;
    } else {
        assert(0);
    }
    ctx->total_completions++;
}

static void race_producer_main(race_prod *p)
{
    uint64_t i;

    for (i = 0; i < (uint64_t)RACE_MSG_TOTAL; i++) {
        while (!test_ring_push(p->ring, i)) {
            if (ta_load(p->stop) != 0) {
                return;
            }
            test_yield();
        }
        xp_io_wake(p->loop);
    }
}

#ifdef _WIN32
static DWORD WINAPI race_producer_proc(LPVOID arg)
{
    race_producer_main((race_prod *)arg);
    return 0;
}
#else
static void *race_producer_proc(void *arg)
{
    race_producer_main((race_prod *)arg);
    return NULL;
}
#endif

static void test_close_wake_race(void)
{
    xp_io *loop = xp_io_create();
    race_ctx ctx;
    race_prod prod;
    xp_io_error err = XP_IO_ERR_NONE;
    xp_listener *listener;
    xp_io_address addr;
    ac_ctx ac;
    xp_timer *guard;
    test_thread_t th;
    uint64_t v;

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

    memset(&ctx, 0, sizeof ctx);
    ctx.loop = loop;
    ctx.server = ac.last_accepted;
    prod.loop = loop;
    prod.ring = &ctx.ring;
    prod.stop = &ctx.stop_producer;
    guard = xp_io_timer_add(loop, xp_io_now_ms(loop) + RACE_GUARD_MS, &ctx);
    assert(guard != NULL);
    test_thread_start(&th, race_producer_proc, &prod);

    while ((ctx.received < (int)RACE_MSG_TOTAL || !ctx.close_seen) && !ctx.timed_out) {
        if (ctx.received >= 5000 && !ctx.close_started) {
            ctx.close_started = 1;
            assert(xp_io_close(loop, ctx.server, &ctx) == XP_IO_ERR_NONE);
        }
        if (ctx.received >= (int)(RACE_MSG_TOTAL / 2U) && !ctx.stopped_once) {
            ctx.stopped_once = 1;
            xp_io_stop(loop);
            assert(xp_io_stopped(loop) == 1);
        }
        assert(xp_io_run(loop, -1, race_cb, &ctx) == 0);
        while (test_ring_pop(&ctx.ring, &v)) {
            assert(v == (uint64_t)ctx.received);
            ctx.received++;
        }
    }
    ta_store(&ctx.stop_producer, 1);
    test_thread_join(th);
    assert(!ctx.timed_out);
    assert(ctx.received == (int)RACE_MSG_TOTAL);
    assert(ctx.close_started && ctx.close_seen);
    assert(ctx.close_count == 1);
    assert(ctx.unexpected_after_close == 0);
    xp_io_timer_cancel(loop, guard);
    {
        int before = ctx.total_completions;
        assert(xp_io_run(loop, 20, race_cb, &ctx) == 0);
        assert(ctx.total_completions == before);
        assert(ctx.unexpected_after_close == 0);
    }
    xp_io_destroy(loop);
}

/* ------------------------------------------------------------------------- */
/* Per-loop ownership: each thread owns its loop; only wake crosses threads  */
/* ------------------------------------------------------------------------- */

#define OWN_GUARD_MS 8000U

typedef struct {
    test_atomic64 loop_pub;
    test_atomic64 in_run;
    test_atomic64 stop;
    test_atomic64 main_done;
    test_atomic64 run_returns;
    test_atomic64 processed;
    test_ring ring;
    xp_io *loop; /* owned/accessed only by the worker thread */
    uint64_t received;
    int timed_out;
} own_ctx;

static void own_cb(void *user, const xp_io_completion *c)
{
    own_ctx *ctx = (own_ctx *)user;

    assert(c->op == XP_IO_OP_TIMER);
    assert(c->user == ctx);
    ctx->timed_out = 1;
    ta_store(&ctx->stop, 1);
    xp_io_stop(ctx->loop);
}

static void own_worker_main(own_ctx *ctx)
{
    xp_io *loop = xp_io_create();
    xp_timer *guard;
    uint64_t v;

    assert(loop != NULL);
    ctx->loop = loop;
    ta_store(&ctx->loop_pub, (uint64_t)(uintptr_t)loop);
    guard = xp_io_timer_add(loop, xp_io_now_ms(loop) + OWN_GUARD_MS, ctx);
    assert(guard != NULL);

    while (ta_load(&ctx->stop) == 0) {
        ta_store(&ctx->in_run, 1);
        assert(xp_io_run(loop, -1, own_cb, ctx) == 0);
        ta_store(&ctx->in_run, 0);
        ta_store(&ctx->run_returns, ta_load(&ctx->run_returns) + 1);
        while (test_ring_pop(&ctx->ring, &v)) {
            assert(v == ctx->received);
            ctx->received++;
            ta_store(&ctx->processed, ctx->received);
        }
    }
    if (!ctx->timed_out) {
        /* Keep the loop alive until the producer's final wake returns. */
        uint64_t start = xp_io_now_ms(NULL);
        while (ta_load(&ctx->main_done) == 0) {
            assert(xp_io_now_ms(NULL) - start < 3000U);
            test_yield();
        }
        xp_io_timer_cancel(loop, guard);
    }
    xp_io_destroy(loop);
}

#ifdef _WIN32
static DWORD WINAPI own_thread_proc(LPVOID arg)
{
    own_worker_main((own_ctx *)arg);
    return 0;
}
#else
static void *own_thread_proc(void *arg)
{
    own_worker_main((own_ctx *)arg);
    return NULL;
}
#endif

static void test_per_loop_ownership(void)
{
    own_ctx a;
    own_ctx b;
    test_thread_t ta;
    test_thread_t tb;
    xp_io *la;
    xp_io *lb;
    uint64_t i;

    memset(&a, 0, sizeof a);
    memset(&b, 0, sizeof b);
    test_thread_start(&ta, own_thread_proc, &a);
    test_thread_start(&tb, own_thread_proc, &b);
    test_wait_value(&a.loop_pub, 1, 4000);
    test_wait_value(&b.loop_pub, 1, 4000);
    test_wait_value(&a.in_run, 1, 4000);
    test_wait_value(&b.in_run, 1, 4000);
    la = (xp_io *)(uintptr_t)ta_load(&a.loop_pub);
    lb = (xp_io *)(uintptr_t)ta_load(&b.loop_pub);

    assert(test_ring_push(&a.ring, 0));
    xp_io_wake(la);
    test_wait_value(&a.processed, 1, 4000);
    test_sleep_ms(50);
    assert(ta_load(&b.processed) == 0);
    assert(ta_load(&b.run_returns) == 0);
    assert(ta_load(&b.in_run) == 1);

    assert(test_ring_push(&b.ring, 0));
    xp_io_wake(lb);
    test_wait_value(&b.processed, 1, 4000);
    for (i = 1; i < 10; i++) {
        assert(test_ring_push(&a.ring, i));
        assert(test_ring_push(&b.ring, i));
        xp_io_wake(la);
        xp_io_wake(lb);
    }
    test_wait_value(&a.processed, 10, 4000);
    test_wait_value(&b.processed, 10, 4000);

    ta_store(&a.stop, 1);
    xp_io_wake(la);
    ta_store(&a.main_done, 1);
    ta_store(&b.stop, 1);
    xp_io_wake(lb);
    ta_store(&b.main_done, 1);
    test_thread_join(ta);
    test_thread_join(tb);
    assert(!a.timed_out && !b.timed_out);
    assert(a.received == 10 && b.received == 10);
}

/* ------------------------------------------------------------------------- */
/* xp_io_adopt_stream: raw accept thread hands socket to a worker loop       */
/* ------------------------------------------------------------------------- */

static int raw_send_all(test_sock_t s, const void *buf, size_t len)
{
    const char *p = (const char *)buf;
    size_t off = 0;

    while (off < len) {
        int n = (int)send(s, p + off, (int)(len - off), 0);
        if (n <= 0) {
            return -1;
        }
        off += (size_t)n;
    }
    return 0;
}

typedef struct {
    xp_io *loop;
    test_atomic64 port;
    test_atomic64 handoff_fd;
    test_atomic64 handoff_ready;
} acceptor_arg;

static void acceptor_main(acceptor_arg *a)
{
    test_sock_t lfd;
    test_sock_t cfd;
    struct sockaddr_in sin;
    test_socklen_t alen;
    unsigned port;

    lfd = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    assert(lfd != TEST_BAD_SOCK);
    memset(&sin, 0, sizeof sin);
    sin.sin_family = AF_INET;
    sin.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sin.sin_port = 0;
    assert(bind(lfd, (const struct sockaddr *)&sin,
                (test_socklen_t)sizeof sin) == 0);
    assert(listen(lfd, 4) == 0);
    alen = (test_socklen_t)sizeof sin;
    memset(&sin, 0, sizeof sin);
    assert(getsockname(lfd, (struct sockaddr *)&sin, &alen) == 0);
    port = (unsigned)ntohs(sin.sin_port);
    assert(port > 0);
    ta_store(&a->port, (uint64_t)port);
    cfd = accept(lfd, NULL, NULL);
    assert(cfd != TEST_BAD_SOCK);
    TEST_CLOSE_SOCK(lfd);
    ta_store(&a->handoff_fd, (uint64_t)(uintptr_t)cfd);
    ta_store(&a->handoff_ready, 1);
    xp_io_wake(a->loop);
}

typedef struct {
    test_sock_t sock;
} client_arg;

static void client_main(client_arg *c)
{
    static const char ping[4] = {'P', 'I', 'N', 'G'};
    char buf[4];
    size_t off = 0;
    int n;

    assert(raw_send_all(c->sock, ping, 4) == 0);
    memset(buf, 0, sizeof buf);
    while (off < 4) {
        n = (int)recv(c->sock, buf + off, (int)(4 - off), 0);
        assert(n > 0);
        off += (size_t)n;
    }
    assert(memcmp(buf, "PONG", 4) == 0);
#ifdef _WIN32
    assert(shutdown(c->sock, SD_SEND) == 0);
#else
    assert(shutdown(c->sock, SHUT_WR) == 0);
#endif
    n = (int)recv(c->sock, buf, (int)sizeof buf, 0);
    assert(n == 0);
    TEST_CLOSE_SOCK(c->sock);
}

#ifdef _WIN32
static DWORD WINAPI acceptor_proc(LPVOID arg)
{
    acceptor_main((acceptor_arg *)arg);
    return 0;
}

static DWORD WINAPI client_proc(LPVOID arg)
{
    client_main((client_arg *)arg);
    return 0;
}
#else
static void *acceptor_proc(void *arg)
{
    acceptor_main((acceptor_arg *)arg);
    return NULL;
}

static void *client_proc(void *arg)
{
    client_main((client_arg *)arg);
    return NULL;
}
#endif

typedef struct {
    xp_io *loop;
    xp_stream *stream;
    int adopt_seen;
    int adopt_count;
    int recv_len;
    int send_off;
    int send_done;
    int close_seen;
    int close_count;
    int close_done;
    int timed_out;
    int unexpected_after_close;
    int total_completions;
    char inbuf[8];
} adopt_ctx;

static void adopt_cb(void *user, const xp_io_completion *c)
{
    static const char pong[4] = {'P', 'O', 'N', 'G'};
    adopt_ctx *ctx = (adopt_ctx *)user;

    if (ctx->close_seen) {
        ctx->unexpected_after_close++;
    }
    switch (c->op) {
    case XP_IO_OP_ADOPT:
        assert(c->user == ctx);
        assert(c->result == XP_IO_OK);
        assert(c->error == XP_IO_ERR_NONE);
        assert(c->stream != NULL);
        assert(c->listener == NULL);
        assert(c->timer == NULL);
        assert(c->bytes == 0);
        assert(!ctx->adopt_seen);
        ctx->adopt_seen = 1;
        ctx->adopt_count++;
        ctx->stream = c->stream;
        assert(xp_io_recv(ctx->loop, ctx->stream, ctx->inbuf, 4, ctx) ==
               XP_IO_ERR_NONE);
        break;
    case XP_IO_OP_RECV:
        assert(c->user == ctx);
        assert(c->stream == ctx->stream);
        if (c->result == XP_IO_OK) {
            assert(c->error == XP_IO_ERR_NONE);
            assert(c->bytes > 0 && c->bytes <= (size_t)(4 - ctx->recv_len));
            ctx->recv_len += (int)c->bytes;
            if (ctx->recv_len < 4) {
                assert(xp_io_recv(ctx->loop, ctx->stream,
                                  ctx->inbuf + ctx->recv_len,
                                  (size_t)(4 - ctx->recv_len), ctx) ==
                       XP_IO_ERR_NONE);
            } else {
                assert(memcmp(ctx->inbuf, "PING", 4) == 0);
                ctx->send_off = 0;
                assert(xp_io_send(ctx->loop, ctx->stream, pong, 4, ctx) ==
                       XP_IO_ERR_NONE);
            }
        } else if (c->result == XP_IO_EOF) {
            assert(c->error == XP_IO_ERR_NONE);
            assert(c->bytes == 0);
            assert(ctx->recv_len == 4);
            assert(ctx->send_done);
            assert(xp_io_close(ctx->loop, ctx->stream, ctx) == XP_IO_ERR_NONE);
        } else {
            assert(0);
        }
        break;
    case XP_IO_OP_SEND:
        assert(c->user == ctx);
        assert(c->stream == ctx->stream);
        assert(c->result == XP_IO_OK);
        assert(c->error == XP_IO_ERR_NONE);
        assert(c->bytes > 0 && c->bytes <= (size_t)(4 - ctx->send_off));
        ctx->send_off += (int)c->bytes;
        if (ctx->send_off < 4) {
            assert(xp_io_send(ctx->loop, ctx->stream, pong + ctx->send_off,
                              (size_t)(4 - ctx->send_off), ctx) ==
                   XP_IO_ERR_NONE);
        } else {
            ctx->send_done = 1;
            assert(xp_io_recv(ctx->loop, ctx->stream, ctx->inbuf, 1, ctx) ==
                   XP_IO_ERR_NONE);
        }
        break;
    case XP_IO_OP_CLOSE:
        assert(c->user == ctx);
        assert(c->result == XP_IO_OK);
        assert(c->error == XP_IO_ERR_NONE);
        assert(c->stream == ctx->stream);
        assert(c->bytes == 0);
        assert(!ctx->close_seen);
        ctx->close_seen = 1;
        ctx->close_count++;
        ctx->close_done = 1;
        break;
    case XP_IO_OP_TIMER:
        assert(c->user == ctx);
        ctx->timed_out = 1;
        xp_io_stop(ctx->loop);
        break;
    default:
        assert(0);
        break;
    }
    ctx->total_completions++;
}

static void test_adopt_stream(void)
{
    xp_io *loop = xp_io_create();
    acceptor_arg aa;
    client_arg ca;
    adopt_ctx ctx;
    test_thread_t ath;
    test_thread_t cth;
    xp_timer *guard;
    test_sock_t cs;
    struct sockaddr_in sin;
    uint64_t start;
    unsigned port;

    assert(loop != NULL);
    memset(&aa, 0, sizeof aa);
    memset(&ctx, 0, sizeof ctx);
    aa.loop = loop;
    ctx.loop = loop;
    test_thread_start(&ath, acceptor_proc, &aa);

    start = xp_io_now_ms(NULL);
    while ((port = (unsigned)ta_load(&aa.port)) == 0) {
        assert(xp_io_now_ms(NULL) - start < 5000U);
        test_sleep_ms(1);
    }

    cs = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    assert(cs != TEST_BAD_SOCK);
    memset(&sin, 0, sizeof sin);
    sin.sin_family = AF_INET;
    sin.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sin.sin_port = htons((unsigned short)port);
    assert(connect(cs, (const struct sockaddr *)&sin,
                   (test_socklen_t)sizeof sin) == 0);
    ca.sock = cs;
    test_thread_start(&cth, client_proc, &ca);

    guard = xp_io_timer_add(loop, xp_io_now_ms(loop) + 10000U, &ctx);
    assert(guard != NULL);
    while (!ctx.close_done && !ctx.timed_out) {
        if (ta_load(&aa.handoff_ready) != 0) {
            test_sock_t cfd =
                (test_sock_t)(uintptr_t)ta_load(&aa.handoff_fd);
            ta_store(&aa.handoff_ready, 0);
            assert(xp_io_adopt_stream(loop, (intptr_t)cfd, &ctx) ==
                   XP_IO_ERR_NONE);
        }
        assert(xp_io_run(loop, -1, adopt_cb, &ctx) == 0);
    }
    assert(!ctx.timed_out);
    xp_io_timer_cancel(loop, guard);
    test_thread_join(ath);
    test_thread_join(cth);
    assert(ctx.adopt_count == 1);
    assert(ctx.adopt_seen && ctx.stream != NULL);
    assert(ctx.close_count == 1 && ctx.close_seen);
    assert(ctx.unexpected_after_close == 0);
    {
        int before = ctx.total_completions;
        assert(xp_io_run(loop, 20, adopt_cb, &ctx) == 0);
        assert(ctx.total_completions == before);
        assert(ctx.unexpected_after_close == 0);
    }
    xp_io_destroy(loop);
}

typedef struct {
    int count;
    xp_io_op op;
    xp_io_result result;
    xp_io_error error;
    xp_stream *stream;
    int listener_null;
    int timer_null;
} adopt_err_ctx;

static void adopt_err_cb(void *user, const xp_io_completion *c)
{
    adopt_err_ctx *ctx = (adopt_err_ctx *)user;

    assert(c->user == ctx);
    ctx->count++;
    ctx->op = c->op;
    ctx->result = c->result;
    ctx->error = c->error;
    ctx->stream = c->stream;
    ctx->listener_null = c->listener == NULL;
    ctx->timer_null = c->timer == NULL;
}

static void test_adopt_errors(void)
{
    xp_io *loop = xp_io_create();
    adopt_err_ctx ctx;
    test_sock_t raw;

    assert(loop != NULL);
    memset(&ctx, 0, sizeof ctx);
    assert(xp_io_adopt_stream(NULL, (intptr_t)3, &ctx) == XP_IO_ERR_INVALID);
    assert(xp_io_adopt_stream(loop, 0, &ctx) == XP_IO_ERR_INVALID);
    assert(xp_io_adopt_stream(loop, -1, &ctx) == XP_IO_ERR_INVALID);
    assert(xp_io_run(loop, 10, adopt_err_cb, &ctx) == 0);
    assert(ctx.count == 0);

    /* Closed socket handle: valid input transfers ownership, setup fails,
     * the socket is closed once (harmless EBADF/WSAENOTSOCK) and a single
     * ERROR completion with stream == NULL is queued. */
    raw = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    assert(raw != TEST_BAD_SOCK);
    TEST_CLOSE_SOCK(raw);
    if ((intptr_t)raw > 0) {
        assert(xp_io_adopt_stream(loop, (intptr_t)raw, &ctx) == XP_IO_ERR_NONE);
        assert(xp_io_run(loop, 10, adopt_err_cb, &ctx) == 0);
        assert(ctx.count == 1);
        assert(ctx.op == XP_IO_OP_ADOPT);
        assert(ctx.result == XP_IO_ERROR);
        assert(ctx.error == XP_IO_ERR_SYSTEM);
        assert(ctx.stream == NULL);
        assert(ctx.listener_null && ctx.timer_null);
        assert(xp_io_run(loop, 10, adopt_err_cb, &ctx) == 0);
        assert(ctx.count == 1);
    }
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
    test_wake_burst();
    test_wake_doorbell();
    test_close_wake_race();
    test_per_loop_ownership();
    test_adopt_stream();
    test_adopt_errors();

    xp_io_global_cleanup();
    xp_io_global_cleanup();
    return 0;
}
