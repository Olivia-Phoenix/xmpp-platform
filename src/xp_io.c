#ifdef _WIN32
#ifndef _WIN32_WINNT
#define _WIN32_WINNT 0x0602
#endif
#else
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif
#endif

#include "xmpp_io.h"

#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#else
#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif
#endif

#ifdef _WIN32
typedef SOCKET xp_sock_t;
#define XP_BAD_SOCK INVALID_SOCKET
typedef WSAPOLLFD xp_pollfd_t;
#else
typedef int xp_sock_t;
#define XP_BAD_SOCK (-1)
typedef struct pollfd xp_pollfd_t;
#endif

/* ------------------------------------------------------------------------- */
/* Platform error and socket helpers                                          */
/* ------------------------------------------------------------------------- */

static int xp_sock_error(void)
{
#ifdef _WIN32
    return WSAGetLastError();
#else
    return errno;
#endif
}

static int xp_error_would_block(int e)
{
#ifdef _WIN32
    return e == WSAEWOULDBLOCK;
#else
    return e == EAGAIN || e == EWOULDBLOCK;
#endif
}

static int xp_error_in_progress(int e)
{
#ifdef _WIN32
    return e == WSAEWOULDBLOCK || e == WSAEINPROGRESS;
#else
    return e == EINPROGRESS || e == EWOULDBLOCK || e == EAGAIN || e == EALREADY;
#endif
}

static xp_io_error xp_map_error(int e)
{
#ifdef _WIN32
    switch (e) {
    case WSAECONNREFUSED:
        return XP_IO_ERR_REFUSED;
    case WSAECONNRESET:
    case WSAECONNABORTED:
    case WSAESHUTDOWN:
    case WSAENOTCONN:
        return XP_IO_ERR_RESET;
    case WSAEADDRINUSE:
        return XP_IO_ERR_ADDRESS_IN_USE;
    case WSAEACCES:
        return XP_IO_ERR_ACCESS;
    case WSAETIMEDOUT:
        return XP_IO_ERR_TIMEOUT;
    case WSAENOBUFS:
        return XP_IO_ERR_NO_MEMORY;
    default:
        return XP_IO_ERR_SYSTEM;
    }
#else
    switch (e) {
    case ECONNREFUSED:
        return XP_IO_ERR_REFUSED;
    case ECONNRESET:
    case EPIPE:
    case ECONNABORTED:
    case ESHUTDOWN:
    case ENOTCONN:
        return XP_IO_ERR_RESET;
    case EADDRINUSE:
        return XP_IO_ERR_ADDRESS_IN_USE;
    case EACCES:
        return XP_IO_ERR_ACCESS;
    case ETIMEDOUT:
        return XP_IO_ERR_TIMEOUT;
    case ENOMEM:
    case ENOBUFS:
        return XP_IO_ERR_NO_MEMORY;
    default:
        return XP_IO_ERR_SYSTEM;
    }
#endif
}

static xp_io_error xp_map_gai(int gai)
{
    if (gai == EAI_MEMORY) {
        return XP_IO_ERR_NO_MEMORY;
    }
#ifdef EAI_SYSTEM
    if (gai == EAI_SYSTEM) {
        return xp_map_error(xp_sock_error());
    }
#endif
    return XP_IO_ERR_INVALID;
}

static void xp_sock_close(xp_sock_t s)
{
#ifdef _WIN32
    if (s != INVALID_SOCKET) {
        (void)closesocket(s);
    }
#else
    if (s >= 0) {
        (void)close(s);
    }
#endif
}

static int xp_set_nonblocking(xp_sock_t s)
{
#ifdef _WIN32
    u_long mode = 1;
    return ioctlsocket(s, FIONBIO, &mode) == 0 ? 0 : -1;
#else
    int flags = fcntl(s, F_GETFL, 0);
    if (flags < 0) {
        return -1;
    }
    return fcntl(s, F_SETFL, flags | O_NONBLOCK) < 0 ? -1 : 0;
#endif
}

static void xp_set_nodelay(xp_sock_t s)
{
    int one = 1;
#ifdef _WIN32
    (void)setsockopt(s, IPPROTO_TCP, TCP_NODELAY, (const char *)&one, (int)sizeof one);
#else
    (void)setsockopt(s, IPPROTO_TCP, TCP_NODELAY, &one, (socklen_t)sizeof one);
#endif
}

/* Returns > 0 bytes, 0 EOF, or -1 with *err set. */
static int xp_sock_recv(xp_sock_t s, void *buf, size_t cap, int *err)
{
    size_t want = cap > (size_t)INT_MAX ? (size_t)INT_MAX : cap;
#ifdef _WIN32
    int n = recv(s, (char *)buf, (int)want, 0);
    if (n == SOCKET_ERROR) {
        *err = WSAGetLastError();
        return -1;
    }
#else
    ssize_t n = recv(s, buf, want, 0);
    if (n < 0) {
        *err = errno;
        return -1;
    }
#endif
    *err = 0;
    return n;
}

/* Returns > 0 bytes sent, or -1 with *err set. */
static int xp_sock_send(xp_sock_t s, const void *buf, size_t len, int *err)
{
    size_t want = len > (size_t)INT_MAX ? (size_t)INT_MAX : len;
#ifdef _WIN32
    int n = send(s, (const char *)buf, (int)want, 0);
    if (n == SOCKET_ERROR) {
        *err = WSAGetLastError();
        return -1;
    }
#else
    ssize_t n = send(s, buf, want, MSG_NOSIGNAL);
    if (n < 0) {
        *err = errno;
        return -1;
    }
#endif
    *err = 0;
    return n;
}

/* ------------------------------------------------------------------------- */
/* Internal object types                                                     */
/* ------------------------------------------------------------------------- */

enum {
    XP_FREE_NONE = 0,
    XP_FREE_STREAM,
    XP_FREE_TIMER,
    XP_FREE_CONNECT,
    XP_FREE_CPL_NODE
};

enum {
    XP_OP_IDLE = 0,
    XP_OP_POLLING = 1,
    XP_OP_QUEUED = 2
};

typedef struct xp_cpl_node {
    struct xp_cpl_node *prev;
    struct xp_cpl_node *next;
    int queued;
    int free_type;
    void *free_ptr;
    xp_io_completion completion;
} xp_cpl_node;

enum {
    XP_TIMER_ACTIVE = 0,
    XP_TIMER_QUEUED,
    XP_TIMER_DELIVERING
};

struct xp_timer {
    xp_io *loop;
    struct xp_timer *prev;
    struct xp_timer *next;
    uint64_t deadline_ms;
    void *user;
    int state;
    xp_cpl_node node;
};

struct xp_stream {
    xp_io *loop;
    struct xp_stream *prev;
    struct xp_stream *next;
    xp_sock_t fd;
    int fd_valid;
    int closing;

    int recv_state;
    char *recv_buf;
    size_t recv_cap;
    void *recv_user;
    xp_cpl_node recv_node;

    int send_state;
    const char *send_buf;
    size_t send_len;
    void *send_user;
    xp_cpl_node send_node;

    xp_cpl_node close_node;
    xp_cpl_node adopt_node;
};

typedef struct xp_listener_sock {
    xp_sock_t fd;
    struct sockaddr_storage addr;
    socklen_t addrlen;
    int family;
    unsigned port;
} xp_listener_sock;

struct xp_listener {
    xp_io *loop;
    struct xp_listener *prev;
    struct xp_listener *next;
    xp_listener_sock *socks;
    size_t count;
    int accept_state;
    void *accept_user;
    xp_cpl_node accept_node;
};

typedef struct xp_connect {
    xp_io *loop;
    struct xp_connect *prev;
    struct xp_connect *next;
    struct addrinfo *res;
    struct addrinfo *cur;
    xp_sock_t fd;
    int fd_valid;
    int waiting;
    int completed;
    xp_io_error last_error;
    void *user;
    xp_cpl_node node;
} xp_connect;

enum {
    XP_POLL_WAKE = 0,
    XP_POLL_STREAM,
    XP_POLL_LISTENER,
    XP_POLL_CONNECT
};

typedef struct xp_poll_entry {
    int kind;
    void *obj;
    size_t index;
} xp_poll_entry;

#ifdef _WIN32
typedef volatile LONG xp_stop_flag;
#else
typedef volatile sig_atomic_t xp_stop_flag;
#endif

struct xp_io {
    xp_stop_flag stopped;
#ifdef _WIN32
    SOCKET wake_recv;
    SOCKET wake_send;
#else
    int wake_recv;
    int wake_send;
#endif
    int stop_handlers;
    xp_timer *timers;
    xp_stream *streams;
    xp_listener *listeners;
    xp_connect *connects;
    xp_cpl_node *q_head;
    xp_cpl_node *q_tail;
    xp_pollfd_t *poll_fds;
    xp_poll_entry *poll_entries;
    size_t poll_cap;
};

static int g_init_count = 0;

#ifndef _WIN32
static xp_io *volatile g_signal_loop = NULL;
static struct sigaction g_old_sigint;
static struct sigaction g_old_sigterm;
static int g_sig_installed = 0;
#else
static xp_io *volatile g_ctrl_loop = NULL;
#endif

/* ------------------------------------------------------------------------- */
/* Forward declarations                                                      */
/* ------------------------------------------------------------------------- */

static void xp_stream_free(xp_stream *s);
static void xp_connect_free(xp_connect *c);
static void xp_listener_destroy(xp_listener *l);

/* ------------------------------------------------------------------------- */
/* Completion queue                                                          */
/* ------------------------------------------------------------------------- */

static xp_io_completion xp_make_cpl(xp_io_op op, xp_io_result result, xp_io_error err,
                                    void *user)
{
    xp_io_completion c;

    memset(&c, 0, sizeof c);
    c.op = op;
    c.result = result;
    c.error = err;
    c.user = user;
    return c;
}

static void xp_cpl_enqueue(xp_io *loop, xp_cpl_node *node, const xp_io_completion *c,
                           int free_type, void *free_ptr)
{
    node->completion = *c;
    node->free_type = free_type;
    node->free_ptr = free_ptr;
    node->prev = loop->q_tail;
    node->next = NULL;
    node->queued = 1;
    if (loop->q_tail != NULL) {
        loop->q_tail->next = node;
    } else {
        loop->q_head = node;
    }
    loop->q_tail = node;
}

static void xp_cpl_remove(xp_io *loop, xp_cpl_node *node)
{
    if (!node->queued) {
        return;
    }
    if (node->prev != NULL) {
        node->prev->next = node->next;
    } else {
        loop->q_head = node->next;
    }
    if (node->next != NULL) {
        node->next->prev = node->prev;
    } else {
        loop->q_tail = node->prev;
    }
    node->prev = NULL;
    node->next = NULL;
    node->queued = 0;
}

/* ------------------------------------------------------------------------- */
/* Timers                                                                    */
/* ------------------------------------------------------------------------- */

static void xp_timer_unlink(xp_timer *t)
{
    xp_io *loop = t->loop;

    if (t->prev != NULL) {
        t->prev->next = t->next;
    } else {
        loop->timers = t->next;
    }
    if (t->next != NULL) {
        t->next->prev = t->prev;
    }
    t->prev = NULL;
    t->next = NULL;
}

static void xp_collect_timers(xp_io *loop, uint64_t now)
{
    while (loop->timers != NULL && loop->timers->deadline_ms <= now) {
        xp_timer *t = loop->timers;
        xp_io_completion c;

        xp_timer_unlink(t);
        t->state = XP_TIMER_QUEUED;
        c = xp_make_cpl(XP_IO_OP_TIMER, XP_IO_OK, XP_IO_ERR_NONE, t->user);
        c.timer = t;
        xp_cpl_enqueue(loop, &t->node, &c, XP_FREE_TIMER, t);
    }
}

xp_timer *xp_io_timer_add(xp_io *loop, uint64_t deadline_ms, void *user)
{
    xp_timer *t;
    xp_timer *cur;
    xp_timer *prev;

    if (loop == NULL) {
        return NULL;
    }
    t = (xp_timer *)calloc(1, sizeof *t);
    if (t == NULL) {
        return NULL;
    }
    t->loop = loop;
    t->deadline_ms = deadline_ms;
    t->user = user;
    t->state = XP_TIMER_ACTIVE;

    prev = NULL;
    cur = loop->timers;
    while (cur != NULL && cur->deadline_ms <= deadline_ms) {
        prev = cur;
        cur = cur->next;
    }
    t->prev = prev;
    t->next = cur;
    if (prev != NULL) {
        prev->next = t;
    } else {
        loop->timers = t;
    }
    if (cur != NULL) {
        cur->prev = t;
    }
    return t;
}

void xp_io_timer_cancel(xp_io *loop, xp_timer *timer)
{
    if (loop == NULL || timer == NULL || timer->loop != loop) {
        return;
    }
    if (timer->state == XP_TIMER_ACTIVE) {
        xp_timer_unlink(timer);
        free(timer);
    } else if (timer->state == XP_TIMER_QUEUED) {
        xp_cpl_remove(loop, &timer->node);
        free(timer);
    }
    /* XP_TIMER_DELIVERING: the handle is freed after the callback returns. */
}

/* ------------------------------------------------------------------------- */
/* Streams                                                                   */
/* ------------------------------------------------------------------------- */

static xp_stream *xp_stream_new(xp_io *loop, xp_sock_t fd)
{
    xp_stream *s = (xp_stream *)calloc(1, sizeof *s);

    if (s == NULL) {
        return NULL;
    }
    s->loop = loop;
    s->fd = fd;
    s->fd_valid = 1;
    s->prev = NULL;
    s->next = loop->streams;
    if (loop->streams != NULL) {
        loop->streams->prev = s;
    }
    loop->streams = s;
    return s;
}

static void xp_stream_unlink(xp_stream *s)
{
    xp_io *loop = s->loop;

    if (s->prev != NULL) {
        s->prev->next = s->next;
    } else {
        loop->streams = s->next;
    }
    if (s->next != NULL) {
        s->next->prev = s->prev;
    }
    s->prev = NULL;
    s->next = NULL;
}

static void xp_stream_free(xp_stream *s)
{
    if (s == NULL) {
        return;
    }
    if (s->fd_valid) {
        xp_sock_close(s->fd);
        s->fd_valid = 0;
    }
    xp_stream_unlink(s);
    free(s);
}

static void xp_complete_recv(xp_stream *s, xp_io_result result, xp_io_error err,
                             size_t bytes)
{
    xp_io *loop = s->loop;
    void *user = s->recv_user;
    xp_io_completion c;

    s->recv_state = XP_OP_QUEUED;
    s->recv_user = NULL;
    s->recv_buf = NULL;
    s->recv_cap = 0;
    c = xp_make_cpl(XP_IO_OP_RECV, result, err, user);
    c.stream = s;
    c.bytes = bytes;
    xp_cpl_enqueue(loop, &s->recv_node, &c, XP_FREE_NONE, NULL);
}

static void xp_stream_do_recv(xp_stream *s)
{
    int err = 0;
    int n = xp_sock_recv(s->fd, s->recv_buf, s->recv_cap, &err);

    if (n > 0) {
        xp_complete_recv(s, XP_IO_OK, XP_IO_ERR_NONE, (size_t)n);
    } else if (n == 0) {
        xp_complete_recv(s, XP_IO_EOF, XP_IO_ERR_NONE, 0);
    } else if (err != 0 && xp_error_would_block(err)) {
        /* spurious wakeup; keep waiting */
    } else {
        xp_complete_recv(s, XP_IO_ERROR, xp_map_error(err), 0);
    }
}

static void xp_complete_send(xp_stream *s, xp_io_result result, xp_io_error err,
                             size_t bytes)
{
    xp_io *loop = s->loop;
    void *user = s->send_user;
    xp_io_completion c;

    s->send_state = XP_OP_QUEUED;
    s->send_user = NULL;
    s->send_buf = NULL;
    s->send_len = 0;
    c = xp_make_cpl(XP_IO_OP_SEND, result, err, user);
    c.stream = s;
    c.bytes = bytes;
    xp_cpl_enqueue(loop, &s->send_node, &c, XP_FREE_NONE, NULL);
}

static void xp_stream_do_send(xp_stream *s)
{
    int err = 0;
    int n = xp_sock_send(s->fd, s->send_buf, s->send_len, &err);

    if (n > 0) {
        xp_complete_send(s, XP_IO_OK, XP_IO_ERR_NONE, (size_t)n);
    } else if (n == 0) {
        xp_complete_send(s, XP_IO_ERROR, XP_IO_ERR_SYSTEM, 0);
    } else if (err != 0 && xp_error_would_block(err)) {
        /* spurious wakeup; keep waiting */
    } else {
        xp_complete_send(s, XP_IO_ERROR, xp_map_error(err), 0);
    }
}

xp_io_error xp_io_recv(xp_io *loop, xp_stream *stream, void *buf, size_t cap, void *user)
{
    if (loop == NULL || stream == NULL || stream->loop != loop) {
        return XP_IO_ERR_INVALID;
    }
    if (stream->closing || !stream->fd_valid) {
        return XP_IO_ERR_INVALID;
    }
    if (buf == NULL || cap == 0) {
        return XP_IO_ERR_INVALID;
    }
    if (stream->recv_state != XP_OP_IDLE) {
        return XP_IO_ERR_BUSY;
    }
    stream->recv_state = XP_OP_POLLING;
    stream->recv_buf = (char *)buf;
    stream->recv_cap = cap;
    stream->recv_user = user;
    return XP_IO_ERR_NONE;
}

xp_io_error xp_io_send(xp_io *loop, xp_stream *stream, const void *buf, size_t len,
                       void *user)
{
    if (loop == NULL || stream == NULL || stream->loop != loop) {
        return XP_IO_ERR_INVALID;
    }
    if (stream->closing || !stream->fd_valid) {
        return XP_IO_ERR_INVALID;
    }
    if (buf == NULL || len == 0) {
        return XP_IO_ERR_INVALID;
    }
    if (stream->send_state != XP_OP_IDLE) {
        return XP_IO_ERR_BUSY;
    }
    stream->send_state = XP_OP_POLLING;
    stream->send_buf = (const char *)buf;
    stream->send_len = len;
    stream->send_user = user;
    return XP_IO_ERR_NONE;
}

xp_io_error xp_io_shutdown_write(xp_io *loop, xp_stream *stream)
{
    if (loop == NULL || stream == NULL || stream->loop != loop) {
        return XP_IO_ERR_INVALID;
    }
    if (stream->closing || !stream->fd_valid) {
        return XP_IO_ERR_INVALID;
    }
#ifdef _WIN32
    if (shutdown(stream->fd, SD_SEND) != 0) {
        return xp_map_error(WSAGetLastError());
    }
#else
    if (shutdown(stream->fd, SHUT_WR) != 0) {
        return xp_map_error(errno);
    }
#endif
    return XP_IO_ERR_NONE;
}

xp_io_error xp_io_close(xp_io *loop, xp_stream *stream, void *user)
{
    xp_io_completion c;

    if (loop == NULL || stream == NULL || stream->loop != loop) {
        return XP_IO_ERR_INVALID;
    }
    if (stream->closing) {
        return XP_IO_ERR_BUSY;
    }
    stream->closing = 1;

    if (stream->recv_state == XP_OP_POLLING) {
        xp_complete_recv(stream, XP_IO_CANCELLED, XP_IO_ERR_NONE, 0);
    }
    if (stream->send_state == XP_OP_POLLING) {
        xp_complete_send(stream, XP_IO_CANCELLED, XP_IO_ERR_NONE, 0);
    }
    if (stream->fd_valid) {
        xp_sock_close(stream->fd);
        stream->fd_valid = 0;
    }
    c = xp_make_cpl(XP_IO_OP_CLOSE, XP_IO_OK, XP_IO_ERR_NONE, user);
    c.stream = stream;
    xp_cpl_enqueue(loop, &stream->close_node, &c, XP_FREE_STREAM, stream);
    return XP_IO_ERR_NONE;
}

/* Queue an ADOPT failure completion when there is no xp_stream to carry the
 * completion node (stream allocation failed). */
static xp_io_error xp_adopt_fail_node(xp_io *loop, xp_io_error err, void *user)
{
    xp_cpl_node *node = (xp_cpl_node *)calloc(1, sizeof *node);
    xp_io_completion c;

    if (node == NULL) {
        return XP_IO_ERR_NO_MEMORY;
    }
    c = xp_make_cpl(XP_IO_OP_ADOPT, XP_IO_ERROR, err, user);
    xp_cpl_enqueue(loop, node, &c, XP_FREE_CPL_NODE, node);
    return XP_IO_ERR_NONE;
}

xp_io_error xp_io_adopt_stream(xp_io *loop, intptr_t sock, void *user)
{
    xp_sock_t fd;
    xp_stream *s;
    xp_io_completion c;

    if (loop == NULL) {
        return XP_IO_ERR_INVALID;
    }
#ifdef _WIN32
    if (sock <= 0 || (xp_sock_t)sock == INVALID_SOCKET) {
        return XP_IO_ERR_INVALID;
    }
#else
    if (sock <= 0) {
        return XP_IO_ERR_INVALID;
    }
#endif
    fd = (xp_sock_t)sock;
    s = xp_stream_new(loop, fd);
    if (s == NULL) {
        xp_sock_close(fd);
        if (xp_adopt_fail_node(loop, XP_IO_ERR_NO_MEMORY, user) != XP_IO_ERR_NONE) {
            return XP_IO_ERR_NO_MEMORY;
        }
        return XP_IO_ERR_NONE;
    }
    if (xp_set_nonblocking(fd) != 0) {
        xp_io_error err = xp_map_error(xp_sock_error());
        xp_sock_close(fd);
        s->fd = XP_BAD_SOCK;
        s->fd_valid = 0;
        c = xp_make_cpl(XP_IO_OP_ADOPT, XP_IO_ERROR, err, user);
        xp_cpl_enqueue(loop, &s->adopt_node, &c, XP_FREE_STREAM, s);
        return XP_IO_ERR_NONE;
    }
    xp_set_nodelay(fd);
    c = xp_make_cpl(XP_IO_OP_ADOPT, XP_IO_OK, XP_IO_ERR_NONE, user);
    c.stream = s;
    xp_cpl_enqueue(loop, &s->adopt_node, &c, XP_FREE_NONE, NULL);
    return XP_IO_ERR_NONE;
}

/* ------------------------------------------------------------------------- */
/* Listeners                                                                 */
/* ------------------------------------------------------------------------- */

static void xp_listener_unlink(xp_listener *l)
{
    xp_io *loop = l->loop;

    if (l->prev != NULL) {
        l->prev->next = l->next;
    } else {
        loop->listeners = l->next;
    }
    if (l->next != NULL) {
        l->next->prev = l->prev;
    }
    l->prev = NULL;
    l->next = NULL;
}

static void xp_listener_destroy(xp_listener *l)
{
    size_t i;

    if (l == NULL) {
        return;
    }
    if (l->loop != NULL) {
        if (l->accept_node.queued) {
            xp_cpl_remove(l->loop, &l->accept_node);
        }
        l->accept_state = XP_OP_IDLE;
        l->accept_user = NULL;
        xp_listener_unlink(l);
    }
    for (i = 0; i < l->count; i++) {
        if (l->socks[i].fd != XP_BAD_SOCK) {
            xp_sock_close(l->socks[i].fd);
            l->socks[i].fd = XP_BAD_SOCK;
        }
    }
    free(l->socks);
    free(l);
}

void xp_listener_free(xp_listener *listener)
{
    xp_listener_destroy(listener);
}

size_t xp_listener_address_count(const xp_listener *listener)
{
    return listener != NULL ? listener->count : 0;
}

int xp_listener_address(const xp_listener *listener, size_t index, xp_io_address *out)
{
    const xp_listener_sock *ls;
    char host[64];
    char serv[16];
    int rc;
    size_t host_len;

    if (listener == NULL || out == NULL || index >= listener->count) {
        return -1;
    }
    ls = &listener->socks[index];
#ifdef _WIN32
    rc = getnameinfo((const struct sockaddr *)&ls->addr, ls->addrlen,
                     host, (DWORD)sizeof host, serv, (DWORD)sizeof serv,
                     NI_NUMERICHOST | NI_NUMERICSERV);
#else
    rc = getnameinfo((const struct sockaddr *)&ls->addr, ls->addrlen,
                     host, (socklen_t)sizeof host, serv, (socklen_t)sizeof serv,
                     NI_NUMERICHOST | NI_NUMERICSERV);
#endif
    if (rc != 0) {
        return -1;
    }
    host_len = strlen(host);
    if (host_len >= sizeof out->host) {
        return -1;
    }
    memset(out, 0, sizeof *out);
    memcpy(out->host, host, host_len + 1);
    out->port = ls->port;
    out->family = ls->family;
    return 0;
}

typedef struct xp_addr_candidate {
    struct sockaddr_storage addr;
    socklen_t len;
    int family;
} xp_addr_candidate;

typedef struct xp_addr_list {
    xp_addr_candidate *items;
    size_t count;
    size_t cap;
} xp_addr_list;

static int xp_sockaddr_equal(const struct sockaddr_storage *a,
                             const struct sockaddr_storage *b)
{
    if (a->ss_family != b->ss_family) {
        return 0;
    }
    if (a->ss_family == AF_INET) {
        const struct sockaddr_in *x = (const struct sockaddr_in *)a;
        const struct sockaddr_in *y = (const struct sockaddr_in *)b;
        return x->sin_port == y->sin_port &&
               x->sin_addr.s_addr == y->sin_addr.s_addr;
    }
    if (a->ss_family == AF_INET6) {
        const struct sockaddr_in6 *x = (const struct sockaddr_in6 *)a;
        const struct sockaddr_in6 *y = (const struct sockaddr_in6 *)b;
        return x->sin6_port == y->sin6_port &&
               memcmp(&x->sin6_addr, &y->sin6_addr, sizeof x->sin6_addr) == 0 &&
               x->sin6_scope_id == y->sin6_scope_id;
    }
    return 0;
}

static int xp_addr_list_add(xp_addr_list *list, const struct sockaddr *sa,
                            socklen_t salen)
{
    struct sockaddr_storage ss;
    size_t i;

    if (salen <= 0 || (size_t)salen > sizeof ss) {
        return -1;
    }
    memset(&ss, 0, sizeof ss);
    memcpy(&ss, sa, (size_t)salen);
    if (ss.ss_family != AF_INET && ss.ss_family != AF_INET6) {
        return 0;
    }
    for (i = 0; i < list->count; i++) {
        if (xp_sockaddr_equal(&list->items[i].addr, &ss)) {
            return 0;
        }
    }
    if (list->count == list->cap) {
        size_t new_cap = list->cap == 0 ? 4 : list->cap * 2;
        xp_addr_candidate *grown =
            (xp_addr_candidate *)realloc(list->items, new_cap * sizeof *grown);
        if (grown == NULL) {
            return -1;
        }
        list->items = grown;
        list->cap = new_cap;
    }
    list->items[list->count].addr = ss;
    list->items[list->count].len = salen;
    list->items[list->count].family = ss.ss_family;
    list->count++;
    return 0;
}

static void xp_addr_set_port(struct sockaddr_storage *ss, unsigned port)
{
    if (ss->ss_family == AF_INET) {
        struct sockaddr_in *sin = (struct sockaddr_in *)ss;
        sin->sin_port = htons((unsigned short)port);
    } else if (ss->ss_family == AF_INET6) {
        struct sockaddr_in6 *sin6 = (struct sockaddr_in6 *)ss;
        sin6->sin6_port = htons((unsigned short)port);
    }
}

static unsigned xp_addr_port(const struct sockaddr_storage *ss)
{
    if (ss->ss_family == AF_INET) {
        const struct sockaddr_in *sin = (const struct sockaddr_in *)ss;
        return (unsigned)ntohs(sin->sin_port);
    }
    if (ss->ss_family == AF_INET6) {
        const struct sockaddr_in6 *sin6 = (const struct sockaddr_in6 *)ss;
        return (unsigned)ntohs(sin6->sin6_port);
    }
    return 0;
}

static int xp_listen_resolve(const char *host, unsigned port, xp_addr_list *out,
                             xp_io_error *err)
{
    char portstr[16];
    struct addrinfo hints;
    struct addrinfo *res = NULL;
    struct addrinfo *ai;
    int gai;

    if (host == NULL || strcmp(host, "*") == 0) {
        struct sockaddr_in sin;
        struct sockaddr_in6 sin6;

        memset(&sin, 0, sizeof sin);
        sin.sin_family = AF_INET;
        sin.sin_addr.s_addr = htonl(INADDR_ANY);
        sin.sin_port = htons((unsigned short)port);
        if (xp_addr_list_add(out, (const struct sockaddr *)&sin,
                             (socklen_t)sizeof sin) != 0) {
            *err = XP_IO_ERR_NO_MEMORY;
            return -1;
        }
        memset(&sin6, 0, sizeof sin6);
        sin6.sin6_family = AF_INET6;
        sin6.sin6_addr = in6addr_any;
        sin6.sin6_port = htons((unsigned short)port);
        if (xp_addr_list_add(out, (const struct sockaddr *)&sin6,
                             (socklen_t)sizeof sin6) != 0) {
            *err = XP_IO_ERR_NO_MEMORY;
            return -1;
        }
        return 0;
    }

    (void)snprintf(portstr, sizeof portstr, "%u", port);
    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;
    hints.ai_flags = AI_PASSIVE;
    gai = getaddrinfo(host, portstr, &hints, &res);
    if (gai != 0) {
        *err = xp_map_gai(gai);
        return -1;
    }
    for (ai = res; ai != NULL; ai = ai->ai_next) {
        if (ai->ai_family != AF_INET && ai->ai_family != AF_INET6) {
            continue;
        }
        if (xp_addr_list_add(out, ai->ai_addr, (socklen_t)ai->ai_addrlen) != 0) {
            freeaddrinfo(res);
            *err = XP_IO_ERR_NO_MEMORY;
            return -1;
        }
    }
    freeaddrinfo(res);
    if (out->count == 0) {
        *err = XP_IO_ERR_INVALID;
        return -1;
    }
    return 0;
}

xp_listener *xp_io_listen(xp_io *loop, const char *host, unsigned port, int backlog,
                          xp_io_error *err)
{
    xp_addr_list cands;
    xp_listener *l;
    xp_io_error e = XP_IO_ERR_NONE;
    unsigned bound_port;
    size_t i;

    if (err != NULL) {
        *err = XP_IO_ERR_NONE;
    }
    if (loop == NULL || port > 65535U) {
        if (err != NULL) {
            *err = XP_IO_ERR_INVALID;
        }
        return NULL;
    }
    memset(&cands, 0, sizeof cands);
    if (xp_listen_resolve(host, port, &cands, &e) != 0) {
        free(cands.items);
        if (err != NULL) {
            *err = e;
        }
        return NULL;
    }
    if (backlog <= 0) {
        backlog = 128;
    }
    l = (xp_listener *)calloc(1, sizeof *l);
    if (l == NULL) {
        free(cands.items);
        if (err != NULL) {
            *err = XP_IO_ERR_NO_MEMORY;
        }
        return NULL;
    }
    l->loop = loop;
    l->count = cands.count;
    l->socks = (xp_listener_sock *)calloc(cands.count, sizeof *l->socks);
    if (l->socks == NULL) {
        free(l);
        free(cands.items);
        if (err != NULL) {
            *err = XP_IO_ERR_NO_MEMORY;
        }
        return NULL;
    }
    for (i = 0; i < l->count; i++) {
        l->socks[i].fd = XP_BAD_SOCK;
    }

    bound_port = port;
    for (i = 0; i < cands.count; i++) {
        xp_sock_t fd;
        struct sockaddr_storage actual;
        socklen_t actual_len = (socklen_t)sizeof actual;

        if (bound_port != 0) {
            xp_addr_set_port(&cands.items[i].addr, bound_port);
        }
        fd = socket(cands.items[i].family, SOCK_STREAM, IPPROTO_TCP);
        if (fd == XP_BAD_SOCK) {
            e = xp_map_error(xp_sock_error());
            goto fail;
        }
        if (xp_set_nonblocking(fd) != 0) {
            e = xp_map_error(xp_sock_error());
            xp_sock_close(fd);
            goto fail;
        }
        if (cands.items[i].family == AF_INET6) {
            int one = 1;
#ifdef _WIN32
            if (setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, (const char *)&one,
                           (int)sizeof one) != 0) {
                e = xp_map_error(xp_sock_error());
                xp_sock_close(fd);
                goto fail;
            }
#else
            if (setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &one,
                           (socklen_t)sizeof one) != 0) {
                e = xp_map_error(xp_sock_error());
                xp_sock_close(fd);
                goto fail;
            }
#endif
        }
#ifndef _WIN32
        {
            int reuse = 1;
            if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse,
                           (socklen_t)sizeof reuse) != 0) {
                e = xp_map_error(xp_sock_error());
                xp_sock_close(fd);
                goto fail;
            }
        }
#endif
        if (bind(fd, (const struct sockaddr *)&cands.items[i].addr,
                 cands.items[i].len) != 0) {
            e = xp_map_error(xp_sock_error());
            xp_sock_close(fd);
            goto fail;
        }
        memset(&actual, 0, sizeof actual);
        if (getsockname(fd, (struct sockaddr *)&actual, &actual_len) != 0) {
            e = xp_map_error(xp_sock_error());
            xp_sock_close(fd);
            goto fail;
        }
        if (bound_port == 0) {
            bound_port = xp_addr_port(&actual);
            if (bound_port == 0) {
                e = XP_IO_ERR_SYSTEM;
                xp_sock_close(fd);
                goto fail;
            }
        }
        if (listen(fd, backlog) != 0) {
            e = xp_map_error(xp_sock_error());
            xp_sock_close(fd);
            goto fail;
        }
        l->socks[i].fd = fd;
        l->socks[i].addr = actual;
        l->socks[i].addrlen = actual_len;
        l->socks[i].family = cands.items[i].family;
        l->socks[i].port = bound_port;
    }
    free(cands.items);

    l->prev = NULL;
    l->next = loop->listeners;
    if (loop->listeners != NULL) {
        loop->listeners->prev = l;
    }
    loop->listeners = l;
    return l;

fail:
    for (i = 0; i < l->count; i++) {
        if (l->socks[i].fd != XP_BAD_SOCK) {
            xp_sock_close(l->socks[i].fd);
        }
    }
    free(l->socks);
    free(l);
    free(cands.items);
    if (err != NULL) {
        *err = e;
    }
    return NULL;
}

/* ------------------------------------------------------------------------- */
/* Accept                                                                    */
/* ------------------------------------------------------------------------- */

xp_io_error xp_io_accept(xp_io *loop, xp_listener *listener, void *user)
{
    if (loop == NULL || listener == NULL || listener->loop != loop) {
        return XP_IO_ERR_INVALID;
    }
    if (listener->accept_state != XP_OP_IDLE) {
        return XP_IO_ERR_BUSY;
    }
    listener->accept_state = XP_OP_POLLING;
    listener->accept_user = user;
    return XP_IO_ERR_NONE;
}

static void xp_listener_fail_accept(xp_listener *l, xp_io_error err)
{
    xp_io_completion c;
    void *user = l->accept_user;

    l->accept_state = XP_OP_QUEUED;
    l->accept_user = NULL;
    c = xp_make_cpl(XP_IO_OP_ACCEPT, XP_IO_ERROR, err, user);
    c.listener = l;
    xp_cpl_enqueue(l->loop, &l->accept_node, &c, XP_FREE_NONE, NULL);
}

static void xp_listener_try_accept(xp_listener *l, size_t idx)
{
    xp_listener_sock *ls = &l->socks[idx];
    xp_sock_t cfd;
    int err = 0;
    xp_stream *s;
    xp_io_completion c;
    void *user;

    cfd = accept(ls->fd, NULL, NULL);
    if (cfd == XP_BAD_SOCK) {
        err = xp_sock_error();
        if (err != 0 && xp_error_would_block(err)) {
            return;
        }
        xp_listener_fail_accept(l, xp_map_error(err));
        return;
    }
    if (xp_set_nonblocking(cfd) != 0) {
        err = xp_sock_error();
        xp_sock_close(cfd);
        xp_listener_fail_accept(l, xp_map_error(err));
        return;
    }
    xp_set_nodelay(cfd);
    s = xp_stream_new(l->loop, cfd);
    if (s == NULL) {
        xp_sock_close(cfd);
        xp_listener_fail_accept(l, XP_IO_ERR_NO_MEMORY);
        return;
    }
    user = l->accept_user;
    l->accept_state = XP_OP_QUEUED;
    l->accept_user = NULL;
    c = xp_make_cpl(XP_IO_OP_ACCEPT, XP_IO_OK, XP_IO_ERR_NONE, user);
    c.listener = l;
    c.stream = s;
    xp_cpl_enqueue(l->loop, &l->accept_node, &c, XP_FREE_NONE, NULL);
}

/* ------------------------------------------------------------------------- */
/* Connect                                                                   */
/* ------------------------------------------------------------------------- */

static void xp_connect_unlink(xp_connect *c)
{
    xp_io *loop = c->loop;

    if (c->prev != NULL) {
        c->prev->next = c->next;
    } else {
        loop->connects = c->next;
    }
    if (c->next != NULL) {
        c->next->prev = c->prev;
    }
    c->prev = NULL;
    c->next = NULL;
}

static void xp_connect_free(xp_connect *c)
{
    if (c == NULL) {
        return;
    }
    if (c->fd_valid) {
        xp_sock_close(c->fd);
        c->fd = XP_BAD_SOCK;
        c->fd_valid = 0;
    }
    if (c->res != NULL) {
        freeaddrinfo(c->res);
        c->res = NULL;
        c->cur = NULL;
    }
    if (c->loop != NULL) {
        xp_connect_unlink(c);
        c->loop = NULL;
    }
    free(c);
}

static void xp_connect_finish_error(xp_connect *c)
{
    xp_io_completion comp;
    xp_io_error err = c->last_error != XP_IO_ERR_NONE ? c->last_error : XP_IO_ERR_INVALID;

    if (c->fd_valid) {
        xp_sock_close(c->fd);
        c->fd = XP_BAD_SOCK;
        c->fd_valid = 0;
    }
    c->waiting = 0;
    if (c->res != NULL) {
        freeaddrinfo(c->res);
        c->res = NULL;
        c->cur = NULL;
    }
    c->completed = 1;
    comp = xp_make_cpl(XP_IO_OP_CONNECT, XP_IO_ERROR, err, c->user);
    xp_cpl_enqueue(c->loop, &c->node, &comp, XP_FREE_CONNECT, c);
}

static void xp_connect_finish_ok(xp_connect *c, xp_stream *s)
{
    xp_io_completion comp;

    if (c->res != NULL) {
        freeaddrinfo(c->res);
        c->res = NULL;
        c->cur = NULL;
    }
    c->waiting = 0;
    c->completed = 1;
    comp = xp_make_cpl(XP_IO_OP_CONNECT, XP_IO_OK, XP_IO_ERR_NONE, c->user);
    comp.stream = s;
    xp_cpl_enqueue(c->loop, &c->node, &comp, XP_FREE_CONNECT, c);
}

static void xp_connect_advance(xp_connect *c)
{
    xp_io *loop = c->loop;

    if (c->completed) {
        return;
    }
    while (c->cur != NULL) {
        struct addrinfo *ai = c->cur;
        xp_sock_t fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);

        if (fd == XP_BAD_SOCK) {
            c->last_error = xp_map_error(xp_sock_error());
            c->cur = ai->ai_next;
            continue;
        }
        if (xp_set_nonblocking(fd) != 0) {
            c->last_error = xp_map_error(xp_sock_error());
            xp_sock_close(fd);
            c->cur = ai->ai_next;
            continue;
        }
        if (connect(fd, ai->ai_addr, (socklen_t)ai->ai_addrlen) == 0) {
            xp_stream *s;
            xp_set_nodelay(fd);
            s = xp_stream_new(loop, fd);
            if (s == NULL) {
                xp_sock_close(fd);
                c->last_error = XP_IO_ERR_NO_MEMORY;
                c->cur = NULL;
                break;
            }
            xp_connect_finish_ok(c, s);
            return;
        }
        {
            int e = xp_sock_error();
            if (xp_error_in_progress(e)) {
                c->fd = fd;
                c->fd_valid = 1;
                c->waiting = 1;
                return;
            }
            c->last_error = xp_map_error(e);
        }
        xp_sock_close(fd);
        c->cur = ai->ai_next;
    }
    xp_connect_finish_error(c);
}

static void xp_connect_handle_poll(xp_connect *c)
{
    int soerr = 0;

    if (c->completed || !c->waiting || !c->fd_valid) {
        return;
    }
#ifdef _WIN32
    {
        int optlen = (int)sizeof soerr;
        if (getsockopt(c->fd, SOL_SOCKET, SO_ERROR, (char *)&soerr, &optlen) != 0) {
            soerr = WSAGetLastError();
        }
    }
#else
    {
        socklen_t solen = (socklen_t)sizeof soerr;
        if (getsockopt(c->fd, SOL_SOCKET, SO_ERROR, &soerr, &solen) != 0) {
            soerr = errno;
        }
    }
#endif
    c->waiting = 0;
    if (soerr == 0) {
        xp_sock_t fd = c->fd;
        xp_stream *s;
        c->fd = XP_BAD_SOCK;
        c->fd_valid = 0;
        xp_set_nodelay(fd);
        s = xp_stream_new(c->loop, fd);
        if (s != NULL) {
            xp_connect_finish_ok(c, s);
        } else {
            xp_sock_close(fd);
            c->last_error = XP_IO_ERR_NO_MEMORY;
            if (c->cur != NULL) {
                c->cur = c->cur->ai_next;
            }
            xp_connect_advance(c);
        }
    } else {
        c->last_error = xp_map_error(soerr);
        xp_sock_close(c->fd);
        c->fd = XP_BAD_SOCK;
        c->fd_valid = 0;
        if (c->cur != NULL) {
            c->cur = c->cur->ai_next;
        }
        xp_connect_advance(c);
    }
}

xp_io_error xp_io_connect(xp_io *loop, const char *host, unsigned port, void *user)
{
    xp_connect *c;
    struct addrinfo hints;
    struct addrinfo *res = NULL;
    char portstr[16];
    int gai;

    if (loop == NULL || host == NULL || host[0] == '\0' || port > 65535U) {
        return XP_IO_ERR_INVALID;
    }
    c = (xp_connect *)calloc(1, sizeof *c);
    if (c == NULL) {
        return XP_IO_ERR_NO_MEMORY;
    }
    c->loop = loop;
    c->user = user;
    c->fd = XP_BAD_SOCK;
    c->prev = NULL;
    c->next = loop->connects;
    if (loop->connects != NULL) {
        loop->connects->prev = c;
    }
    loop->connects = c;

    (void)snprintf(portstr, sizeof portstr, "%u", port);
    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;
    gai = getaddrinfo(host, portstr, &hints, &res);
    if (gai != 0) {
        xp_io_completion comp = xp_make_cpl(XP_IO_OP_CONNECT, XP_IO_ERROR,
                                            xp_map_gai(gai), user);
        c->completed = 1;
        xp_cpl_enqueue(loop, &c->node, &comp, XP_FREE_CONNECT, c);
        return XP_IO_ERR_NONE;
    }
    c->res = res;
    c->cur = res;
    c->last_error = XP_IO_ERR_NONE;
    xp_connect_advance(c);
    return XP_IO_ERR_NONE;
}

/* ------------------------------------------------------------------------- */
/* Global init, wakeup, loop lifecycle                                       */
/* ------------------------------------------------------------------------- */

int xp_io_global_init(void)
{
#ifdef _WIN32
    if (g_init_count == 0) {
        WSADATA data;
        if (WSAStartup(MAKEWORD(2, 2), &data) != 0) {
            return -1;
        }
    }
#endif
    g_init_count++;
    return 0;
}

void xp_io_global_cleanup(void)
{
    if (g_init_count <= 0) {
        return;
    }
    g_init_count--;
#ifdef _WIN32
    if (g_init_count == 0) {
        (void)WSACleanup();
    }
#endif
}

#ifndef _WIN32
static void xp_signal_handler(int signo)
{
    xp_io *loop = (xp_io *)g_signal_loop;

    (void)signo;
    if (loop == NULL) {
        return;
    }
    loop->stopped = 1;
    if (loop->wake_send >= 0) {
        char b = 1;
        ssize_t r = write(loop->wake_send, &b, 1);
        (void)r;
    }
}
#else
static BOOL WINAPI xp_ctrl_handler(DWORD ctrl_type)
{
    switch (ctrl_type) {
    case CTRL_C_EVENT:
    case CTRL_BREAK_EVENT:
    case CTRL_CLOSE_EVENT:
    case CTRL_LOGOFF_EVENT:
    case CTRL_SHUTDOWN_EVENT: {
        xp_io *loop = (xp_io *)g_ctrl_loop;
        if (loop != NULL) {
            loop->stopped = 1;
            if (loop->wake_send != INVALID_SOCKET) {
                char b = 1;
                (void)send(loop->wake_send, &b, 1, 0);
            }
        }
        return TRUE;
    }
    default:
        return FALSE;
    }
}
#endif

static void xp_wake_write(xp_io *loop)
{
#ifdef _WIN32
    if (loop->wake_send != INVALID_SOCKET) {
        char b = 1;
        (void)send(loop->wake_send, &b, 1, 0);
    }
#else
    if (loop->wake_send >= 0) {
        char b = 1;
        ssize_t r = write(loop->wake_send, &b, 1);
        (void)r;
    }
#endif
}

static void xp_wake_drain(xp_io *loop)
{
    char buf[256];

    for (;;) {
#ifdef _WIN32
        int n = recv(loop->wake_recv, buf, (int)sizeof buf, 0);
        if (n <= 0) {
            break;
        }
#else
        ssize_t n = read(loop->wake_recv, buf, sizeof buf);
        if (n > 0) {
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        break;
#endif
    }
}

xp_io *xp_io_create(void)
{
    xp_io *loop = (xp_io *)calloc(1, sizeof *loop);

    if (loop == NULL) {
        return NULL;
    }
#ifdef _WIN32
    loop->wake_recv = INVALID_SOCKET;
    loop->wake_send = INVALID_SOCKET;
    {
        SOCKET rx = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
        struct sockaddr_in addr;
        int alen;
        SOCKET tx;
        u_long mode = 1;

        if (rx == INVALID_SOCKET) {
            free(loop);
            return NULL;
        }
        memset(&addr, 0, sizeof addr);
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = 0;
        if (bind(rx, (struct sockaddr *)&addr, (int)sizeof addr) != 0) {
            (void)closesocket(rx);
            free(loop);
            return NULL;
        }
        alen = (int)sizeof addr;
        if (getsockname(rx, (struct sockaddr *)&addr, &alen) != 0) {
            (void)closesocket(rx);
            free(loop);
            return NULL;
        }
        tx = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
        if (tx == INVALID_SOCKET) {
            (void)closesocket(rx);
            free(loop);
            return NULL;
        }
        if (connect(tx, (struct sockaddr *)&addr, (int)sizeof addr) != 0) {
            (void)closesocket(tx);
            (void)closesocket(rx);
            free(loop);
            return NULL;
        }
        if (ioctlsocket(rx, FIONBIO, &mode) != 0) {
            (void)closesocket(tx);
            (void)closesocket(rx);
            free(loop);
            return NULL;
        }
        mode = 1;
        if (ioctlsocket(tx, FIONBIO, &mode) != 0) {
            (void)closesocket(tx);
            (void)closesocket(rx);
            free(loop);
            return NULL;
        }
        loop->wake_recv = rx;
        loop->wake_send = tx;
    }
#else
    loop->wake_recv = -1;
    loop->wake_send = -1;
    {
        int fds[2];
        int i;

        if (pipe(fds) != 0) {
            free(loop);
            return NULL;
        }
        for (i = 0; i < 2; i++) {
            int fl = fcntl(fds[i], F_GETFL, 0);
            int fdfl;
            if (fl < 0 || fcntl(fds[i], F_SETFL, fl | O_NONBLOCK) < 0) {
                (void)close(fds[0]);
                (void)close(fds[1]);
                free(loop);
                return NULL;
            }
            fdfl = fcntl(fds[i], F_GETFD, 0);
            if (fdfl >= 0) {
                (void)fcntl(fds[i], F_SETFD, fdfl | FD_CLOEXEC);
            }
        }
        loop->wake_recv = fds[0];
        loop->wake_send = fds[1];
    }
#endif
    return loop;
}

void xp_io_destroy(xp_io *loop)
{
    xp_cpl_node *node;

    if (loop == NULL) {
        return;
    }
    if (loop->stop_handlers) {
#ifdef _WIN32
        if (g_ctrl_loop == loop) {
            g_ctrl_loop = NULL;
            (void)SetConsoleCtrlHandler(xp_ctrl_handler, FALSE);
        }
#else
        if (g_signal_loop == loop) {
            g_signal_loop = NULL;
            if (g_sig_installed) {
                (void)sigaction(SIGINT, &g_old_sigint, NULL);
                (void)sigaction(SIGTERM, &g_old_sigterm, NULL);
                g_sig_installed = 0;
            }
        }
#endif
        loop->stop_handlers = 0;
    }

    node = loop->q_head;
    while (node != NULL) {
        xp_cpl_node *next = node->next;
        if (node->free_type == XP_FREE_TIMER) {
            free(node->free_ptr);
        } else if (node->free_type == XP_FREE_CONNECT) {
            xp_connect_free((xp_connect *)node->free_ptr);
        } else if (node->free_type == XP_FREE_STREAM) {
            xp_stream_free((xp_stream *)node->free_ptr);
        } else if (node->free_type == XP_FREE_CPL_NODE) {
            free(node->free_ptr);
        }
        node = next;
    }
    loop->q_head = NULL;
    loop->q_tail = NULL;

    while (loop->timers != NULL) {
        xp_timer *t = loop->timers;
        xp_timer_unlink(t);
        free(t);
    }
    while (loop->streams != NULL) {
        xp_stream_free(loop->streams);
    }
    while (loop->connects != NULL) {
        xp_connect_free(loop->connects);
    }
    while (loop->listeners != NULL) {
        xp_listener_destroy(loop->listeners);
    }

#ifdef _WIN32
    if (loop->wake_recv != INVALID_SOCKET) {
        (void)closesocket(loop->wake_recv);
    }
    if (loop->wake_send != INVALID_SOCKET) {
        (void)closesocket(loop->wake_send);
    }
#else
    if (loop->wake_recv >= 0) {
        (void)close(loop->wake_recv);
    }
    if (loop->wake_send >= 0) {
        (void)close(loop->wake_send);
    }
#endif
    free(loop->poll_fds);
    free(loop->poll_entries);
    free(loop);
}

void xp_io_stop(xp_io *loop)
{
    if (loop == NULL) {
        return;
    }
    loop->stopped = 1;
    xp_wake_write(loop);
}

int xp_io_stopped(const xp_io *loop)
{
    if (loop == NULL) {
        return 1;
    }
    return loop->stopped != 0 ? 1 : 0;
}

void xp_io_wake(xp_io *loop)
{
    if (loop == NULL) {
        return;
    }
    xp_wake_write(loop);
}

uint64_t xp_io_now_ms(xp_io *loop)
{
    (void)loop;
#ifdef _WIN32
    return (uint64_t)GetTickCount64();
#else
    {
        struct timespec ts;
        if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
            return 0;
        }
        return (uint64_t)ts.tv_sec * 1000ULL +
               (uint64_t)(ts.tv_nsec / 1000000L);
    }
#endif
}

int xp_io_install_stop_handler(xp_io *loop)
{
    if (loop == NULL) {
        return -1;
    }
#ifdef _WIN32
    if (!loop->stop_handlers) {
        if (!SetConsoleCtrlHandler(xp_ctrl_handler, TRUE)) {
            return -1;
        }
        loop->stop_handlers = 1;
    }
    g_ctrl_loop = loop;
    return 0;
#else
    {
        struct sigaction sa;
        memset(&sa, 0, sizeof sa);
        sa.sa_handler = xp_signal_handler;
        sigemptyset(&sa.sa_mask);
        sa.sa_flags = 0;
        if (!loop->stop_handlers) {
            if (sigaction(SIGINT, &sa, &g_old_sigint) != 0) {
                return -1;
            }
            if (sigaction(SIGTERM, &sa, &g_old_sigterm) != 0) {
                (void)sigaction(SIGINT, &g_old_sigint, NULL);
                return -1;
            }
            loop->stop_handlers = 1;
            g_sig_installed = 1;
        }
        g_signal_loop = loop;
        return 0;
    }
#endif
}

/* ------------------------------------------------------------------------- */
/* Run                                                                       */
/* ------------------------------------------------------------------------- */

static xp_poll_entry *xp_poll_reserve(xp_io *loop, size_t need)
{
    if (need > loop->poll_cap) {
        size_t cap = loop->poll_cap == 0 ? 16 : loop->poll_cap;
        xp_poll_entry *grown_entries;
        xp_pollfd_t *grown_fds;

        while (cap < need) {
            cap *= 2;
        }
        grown_entries = (xp_poll_entry *)realloc(loop->poll_entries,
                                                 cap * sizeof *grown_entries);
        if (grown_entries == NULL) {
            return NULL;
        }
        loop->poll_entries = grown_entries;
        grown_fds = (xp_pollfd_t *)realloc(loop->poll_fds, cap * sizeof *grown_fds);
        if (grown_fds == NULL) {
            return NULL;
        }
        loop->poll_fds = grown_fds;
        loop->poll_cap = cap;
    }
    return loop->poll_entries;
}

int xp_io_run(xp_io *loop, int timeout_ms, xp_io_completion_fn on_completion, void *user)
{
    size_t need = 1;
    size_t n = 0;
    xp_poll_entry *entries;
    xp_pollfd_t *fds;
    xp_stream *s;
    xp_listener *l;
    xp_connect *c;
    int wait;
    int rc;
    uint64_t now;
    size_t i;

    if (loop == NULL || on_completion == NULL) {
        return -1;
    }

    now = xp_io_now_ms(loop);
    xp_collect_timers(loop, now);

    if (loop->q_head != NULL) {
        wait = 0;
    } else {
        wait = timeout_ms;
        if (loop->timers != NULL) {
            uint64_t deadline = loop->timers->deadline_ms;
            uint64_t delta = deadline > now ? deadline - now : 0;
            int tmo = delta > (uint64_t)INT_MAX ? INT_MAX : (int)delta;
            if (wait < 0 || tmo < wait) {
                wait = tmo;
            }
        }
    }

    for (s = loop->streams; s != NULL; s = s->next) {
        if (s->fd_valid && !s->closing &&
            (s->recv_state == XP_OP_POLLING || s->send_state == XP_OP_POLLING)) {
            need++;
        }
    }
    for (l = loop->listeners; l != NULL; l = l->next) {
        if (l->accept_state == XP_OP_POLLING) {
            need += l->count;
        }
    }
    for (c = loop->connects; c != NULL; c = c->next) {
        if (!c->completed && c->waiting && c->fd_valid) {
            need++;
        }
    }
    entries = xp_poll_reserve(loop, need);
    if (entries == NULL) {
        return -1;
    }
    fds = loop->poll_fds;

    memset(&fds[0], 0, sizeof fds[0]);
    fds[0].fd = loop->wake_recv;
    fds[0].events = (short)POLLIN;
    fds[0].revents = 0;
    entries[0].kind = XP_POLL_WAKE;
    entries[0].obj = NULL;
    entries[0].index = 0;
    n = 1;

    for (s = loop->streams; s != NULL; s = s->next) {
        short ev = 0;
        if (!s->fd_valid || s->closing ||
            (s->recv_state != XP_OP_POLLING && s->send_state != XP_OP_POLLING)) {
            continue;
        }
        if (s->recv_state == XP_OP_POLLING) {
            ev = (short)(ev | POLLIN);
        }
        if (s->send_state == XP_OP_POLLING) {
            ev = (short)(ev | POLLOUT);
        }
        memset(&fds[n], 0, sizeof fds[n]);
        fds[n].fd = s->fd;
        fds[n].events = ev;
        fds[n].revents = 0;
        entries[n].kind = XP_POLL_STREAM;
        entries[n].obj = s;
        entries[n].index = 0;
        n++;
    }
    for (l = loop->listeners; l != NULL; l = l->next) {
        if (l->accept_state != XP_OP_POLLING) {
            continue;
        }
        for (i = 0; i < l->count; i++) {
            memset(&fds[n], 0, sizeof fds[n]);
            fds[n].fd = l->socks[i].fd;
            fds[n].events = (short)POLLIN;
            fds[n].revents = 0;
            entries[n].kind = XP_POLL_LISTENER;
            entries[n].obj = l;
            entries[n].index = i;
            n++;
        }
    }
    for (c = loop->connects; c != NULL; c = c->next) {
        if (c->completed || !c->waiting || !c->fd_valid) {
            continue;
        }
        memset(&fds[n], 0, sizeof fds[n]);
        fds[n].fd = c->fd;
        fds[n].events = (short)POLLOUT;
        fds[n].revents = 0;
        entries[n].kind = XP_POLL_CONNECT;
        entries[n].obj = c;
        entries[n].index = 0;
        n++;
    }

#ifdef _WIN32
    rc = WSAPoll(fds, (ULONG)n, wait);
#else
    rc = poll(fds, (nfds_t)n, wait);
#endif
    if (rc < 0) {
#ifdef _WIN32
        {
            int pe = WSAGetLastError();
            if (pe != WSAEINTR) {
                return -1;
            }
        }
#else
        if (errno != EINTR) {
            return -1;
        }
#endif
        rc = 0;
    }

    if (rc > 0) {
        if (fds[0].revents != 0) {
            xp_wake_drain(loop);
        }
        for (i = 1; i < n; i++) {
            short rev = fds[i].revents;
            if (rev == 0) {
                continue;
            }
            if (entries[i].kind == XP_POLL_STREAM) {
                xp_stream *st = (xp_stream *)entries[i].obj;
                if (!st->fd_valid || st->closing) {
                    continue;
                }
                if (st->recv_state == XP_OP_POLLING &&
                    (rev & (POLLIN | POLLERR | POLLHUP | POLLNVAL)) != 0) {
                    xp_stream_do_recv(st);
                }
                if (st->fd_valid && !st->closing && st->send_state == XP_OP_POLLING &&
                    (rev & (POLLOUT | POLLERR | POLLHUP | POLLNVAL)) != 0) {
                    xp_stream_do_send(st);
                }
            } else if (entries[i].kind == XP_POLL_LISTENER) {
                xp_listener *ls = (xp_listener *)entries[i].obj;
                if (ls->accept_state != XP_OP_POLLING) {
                    continue;
                }
                if ((rev & (POLLIN | POLLERR | POLLHUP | POLLNVAL)) != 0 &&
                    entries[i].index < ls->count) {
                    xp_listener_try_accept(ls, entries[i].index);
                }
            } else if (entries[i].kind == XP_POLL_CONNECT) {
                xp_connect *cn = (xp_connect *)entries[i].obj;
                xp_connect_handle_poll(cn);
            }
        }
    }

    xp_collect_timers(loop, xp_io_now_ms(loop));

    while (loop->q_head != NULL) {
        xp_cpl_node *node = loop->q_head;
        xp_io_completion completion;
        int free_type;
        void *free_ptr;

        loop->q_head = node->next;
        if (loop->q_head != NULL) {
            loop->q_head->prev = NULL;
        } else {
            loop->q_tail = NULL;
        }
        node->prev = NULL;
        node->next = NULL;
        node->queued = 0;
        completion = node->completion;
        free_type = node->free_type;
        free_ptr = node->free_ptr;
        node->free_type = XP_FREE_NONE;
        node->free_ptr = NULL;

        if (free_type == XP_FREE_TIMER) {
            ((xp_timer *)free_ptr)->state = XP_TIMER_DELIVERING;
        } else if (completion.op == XP_IO_OP_RECV && completion.stream != NULL) {
            completion.stream->recv_state = XP_OP_IDLE;
        } else if (completion.op == XP_IO_OP_SEND && completion.stream != NULL) {
            completion.stream->send_state = XP_OP_IDLE;
        } else if (completion.op == XP_IO_OP_ACCEPT && completion.listener != NULL) {
            completion.listener->accept_state = XP_OP_IDLE;
        }
        on_completion(user, &completion);
        if (free_type == XP_FREE_TIMER) {
            free(free_ptr);
        } else if (free_type == XP_FREE_STREAM) {
            xp_stream_free((xp_stream *)free_ptr);
        } else if (free_type == XP_FREE_CONNECT) {
            xp_connect_free((xp_connect *)free_ptr);
        } else if (free_type == XP_FREE_CPL_NODE) {
            free(free_ptr);
        }
    }
    return 0;
}
