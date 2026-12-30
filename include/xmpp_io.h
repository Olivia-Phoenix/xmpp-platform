#ifndef XMPP_IO_H
#define XMPP_IO_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct xp_io xp_io;
typedef struct xp_listener xp_listener;
typedef struct xp_stream xp_stream;
typedef struct xp_timer xp_timer;

typedef enum { XP_IO_OK = 0, XP_IO_EOF, XP_IO_CANCELLED, XP_IO_ERROR } xp_io_result;
typedef enum {
    XP_IO_ERR_NONE = 0, XP_IO_ERR_INVALID, XP_IO_ERR_BUSY, XP_IO_ERR_ADDRESS_IN_USE,
    XP_IO_ERR_ACCESS, XP_IO_ERR_REFUSED, XP_IO_ERR_RESET, XP_IO_ERR_TIMEOUT,
    XP_IO_ERR_NO_MEMORY, XP_IO_ERR_SYSTEM
} xp_io_error;
typedef enum {
    XP_IO_OP_ACCEPT, XP_IO_OP_CONNECT, XP_IO_OP_RECV, XP_IO_OP_SEND,
    XP_IO_OP_CLOSE, XP_IO_OP_TIMER, XP_IO_OP_ADOPT
} xp_io_op;

typedef struct {
    xp_io_op op;
    xp_io_result result;
    xp_io_error error;
    void *user;
    xp_listener *listener; /* ACCEPT: which listener completed */
    xp_stream *stream;     /* ACCEPT/CONNECT/ADOPT: new stream on OK (NULL on ERROR);
                            * RECV/SEND/CLOSE: stream */
    xp_timer *timer;       /* TIMER */
    size_t bytes;          /* RECV/SEND transferred */
} xp_io_completion;

typedef void (*xp_io_completion_fn)(void *user, const xp_io_completion *completion);

typedef struct {
    char host[64];
    unsigned port;
    int family;
} xp_io_address;

/* Process-wide Winsock startup (no-op on POSIX). Idempotent on one thread;
 * call once before creating loops/threads (not safe against concurrent calls). */
int xp_io_global_init(void); /* 0 ok, -1 fail */
void xp_io_global_cleanup(void);

xp_io *xp_io_create(void);
void xp_io_destroy(xp_io *loop); /* frees all remaining handles, delivers no more completions */

/* Poll once. timeout_ms < 0 blocks, 0 polls immediately. Works while stopped
 * so callers can drain completions after xp_io_stop(). Callbacks run
 * synchronously on the calling thread and may submit new operations, close
 * streams, stop or wake the loop. Returns 0 on success, -1 on poll failure. */
int xp_io_run(xp_io *loop, int timeout_ms, xp_io_completion_fn on_completion, void *user);

void xp_io_stop(xp_io *loop);   /* set stop flag and wake */
int xp_io_stopped(const xp_io *loop);
/* Doorbell: the only xp_io function (besides global init before threads) that
 * may be called from another thread or a handler. The loop must outlive the
 * call; producers stop and join before xp_io_destroy(). Wakes coalesce (a full
 * self-pipe/socket drops extra bytes, leaving the loop readable); callers
 * drain their mailbox after every xp_io_run return. */
void xp_io_wake(xp_io *loop);
uint64_t xp_io_now_ms(xp_io *loop); /* monotonic milliseconds */

/* Install SIGINT/SIGTERM (POSIX) or console control (Windows) handlers that
 * stop and wake the loop. Returns 0 on success, -1 on failure. */
int xp_io_install_stop_handler(xp_io *loop);

/* Create a listener. host NULL or "*" binds wildcard IPv4 and IPv6 on the
 * same port; port 0 picks an ephemeral port shared by all bound addresses.
 * backlog <= 0 defaults to 128. Returns NULL and sets *err on failure. */
xp_listener *xp_io_listen(xp_io *loop, const char *host, unsigned port, int backlog,
                          xp_io_error *err);
size_t xp_listener_address_count(const xp_listener *listener);
int xp_listener_address(const xp_listener *listener, size_t index, xp_io_address *out);
void xp_listener_free(xp_listener *listener); /* discards pending accept without completion */

/* Submit an accept on the listener. Completion: ACCEPT with new non-blocking
 * stream on OK, or ERROR. One outstanding accept per listener. */
xp_io_error xp_io_accept(xp_io *loop, xp_listener *listener, void *user);
/* Connect to host:port trying all resolved addresses in order. Completion:
 * CONNECT with new stream on OK, or ERROR with normalized error. */
xp_io_error xp_io_connect(xp_io *loop, const char *host, unsigned port, void *user);
/* Receive up to cap bytes into buf. Completion: OK (bytes > 0), EOF (bytes == 0
 * on orderly close), or ERROR. One outstanding recv per stream. */
xp_io_error xp_io_recv(xp_io *loop, xp_stream *stream, void *buf, size_t cap, void *user);
/* Send up to len bytes from buf. Completion: OK (bytes > 0, may be < len) or
 * ERROR. One outstanding send per stream. */
xp_io_error xp_io_send(xp_io *loop, xp_stream *stream, const void *buf, size_t len, void *user);
/* Half-close the sending side. */
xp_io_error xp_io_shutdown_write(xp_io *loop, xp_stream *stream);
/* Close the stream. Outstanding recv/send complete CANCELLED before the CLOSE
 * completion (OK); no completion for the stream follows its CLOSE completion,
 * which is the last callback during which the xp_stream pointer is valid. */
xp_io_error xp_io_close(xp_io *loop, xp_stream *stream, void *user);
/* Adopt an already-accepted stream socket (POSIX fd or Windows SOCKET passed
 * as intptr_t). Valid input transfers ownership of sock to loop: the library
 * sets non-blocking + TCP_NODELAY, creates an xp_stream and queues one ADOPT
 * completion (OK with the new stream; or ERROR with stream == NULL and the
 * socket closed on setup/OOM failure). Returns XP_IO_ERR_INVALID for a NULL
 * loop or a null/negative/invalid socket handle without taking ownership (the
 * caller still closes sock). XP_IO_ERR_NO_MEMORY is only possible if the
 * socket was valid and even the failure completion could not be allocated;
 * the socket is closed and no completion follows. Call from the loop's owning
 * thread. The adopted stream has the same recv/send/close contract as one
 * returned by accept/connect. */
xp_io_error xp_io_adopt_stream(xp_io *loop, intptr_t sock, void *user);

/* Add a timer firing once when xp_io_now_ms(loop) >= deadline_ms.
 * Completion: TIMER with result OK. */
xp_timer *xp_io_timer_add(xp_io *loop, uint64_t deadline_ms, void *user);
/* Cancel a pending timer; no completion is delivered afterwards. */
void xp_io_timer_cancel(xp_io *loop, xp_timer *timer);

#ifdef __cplusplus
}
#endif

#endif
