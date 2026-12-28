# AGENTS.md — xmpp-platform

C11 static platform library (target `xmpp_platform`) consumed PRIVATE by
`XmppConnection`, `xmpp-auth`, `xmpp-persistence` and `madrigal`; local-only repo,
no remote. Two public headers, both installed: `include/xmpp_platform.h` and
`include/xmpp_io.h`.

- **`xmpp_platform.h` / `src/xp_platform.c`:** `xp_mutex` is `SRWLOCK` on Windows
  (non-recursive exclusive lock) and `pthread_mutex_t` on POSIX, with static
  initializer `XP_MUTEX_INITIALIZER` (`SRWLOCK_INIT`/`PTHREAD_MUTEX_INITIALIZER`)
  and `void xp_mutex_init/destroy/lock/unlock(xp_mutex *)`.
  `int xp_random_bytes(void *buf, size_t len)` fills from the OS CSPRNG
  (`BCryptGenRandom` on Windows; `getrandom` with `/dev/urandom` fallback on
  POSIX; returns 0 ok, -1 fail) and `uint64_t xp_wall_ms(void)` returns Unix
  epoch milliseconds UTC. No sleep, thread or refcount helpers.
  `xmpp-sqlite` does not use it (it keeps its private `xs_platform.c`).
- **`xmpp_io.h` / `src/xp_io.c` (completion proactor):** opaque `xp_io` loop,
  `xp_listener`, `xp_stream` and `xp_timer` (no raw socket handles cross the
  API). `xp_io_global_init`/`xp_io_global_cleanup` (WSAStartup/WSACleanup on
  Windows, no-ops on POSIX). Callers submit `xp_io_accept`, `xp_io_connect`,
  `xp_io_recv` (one outstanding recv per stream), `xp_io_send` (partial sends
  complete partial; one outstanding send per stream), `xp_io_close` and
  `xp_io_timer_add` with a `void *user` (`xp_io_shutdown_write(loop, stream)`
  and `xp_io_timer_cancel(loop, timer)` take no user pointer);
  `xp_io_run(loop, timeout_ms, on_completion, user)` polls,
  drives ready operations, fires timers and invokes the callback (result enum
  `OK`/`EOF`/`CANCELLED`/`ERROR` plus normalized `xp_io_error`); callbacks run
  synchronously and may submit new operations, close streams, stop or wake;
  `xp_io_run` still works while stopped so callers can drain. `xp_io_stop`,
  `xp_io_stopped`, `xp_io_wake` (safe from another thread or handler) and
  `xp_io_now_ms` (monotonic ms). `xp_io_listen` resolves wildcard/hostname/
  literal hosts and binds all addresses dual-stack (`IPV6_V6ONLY`; port 0 picks
  one port shared by all families; any bind failure cleans up) and enumerates
  bound addresses via `xp_listener_address_count`/`xp_listener_address`.
  `xp_io_close` cancels outstanding recv/send, each completing `CANCELLED`
  before the `CLOSE` completion; no completion for a stream follows its close
  completion, and the `xp_stream` pointer is valid only through it.
  `xp_io_install_stop_handler` wires SIGINT/SIGTERM (POSIX) or console control
  events (Windows) to set stop + wake without unsafe work in handlers. Backend
  is single-threaded `poll(2)` / `WSAPoll` with a self-pipe/socketpair (POSIX)
  or loopback wakeup socket (Windows); io_uring (Linux) and IOCP (Windows) are
  roadmap backends behind the same contract with poll kept as fallback. On
  Windows the target links `ws2_32` and `bcrypt` PRIVATE.
- **Presets:** `linux-debug`, `linux-release`, `linux-asan`, `linux-tsan` and
  `win-debug`, all with `XP_WARNINGS_AS_ERRORS=ON`. From the repo: `cmake --preset <p>`,
  `cmake --build --preset <p>`, `ctest --preset <p> --output-on-failure`
  (tests `xp_platform` — mutex + `xp_random_bytes` and `xp_wall_ms` smoke —
  and `xp_io` — proactor contract, 2 total; focused adds `-R '^xp_io$'`);
  or run `../xmpp-build/scripts/run-tests.sh` / `run-tests.ps1`.
- **Consumer pattern:** set `XMPP_PLATFORM_DIR` (default `../xmpp-platform`);
  guard with `if(NOT TARGET xmpp_platform)`, `XP_BUILD_TESTS` defaults ON only
  at top level (consumers set it OFF), `add_subdirectory` into the consumer's
  binary dir, then link `xmpp_platform` PRIVATE. Test targets that include
  private headers pulling `xmpp_platform.h`/`xmpp_io.h` (`xm_internal.h`,
  `db_internal.h`, `sqlite/xmp_sqlite_internal.h`, `src/xp_io.c` internals)
  link `xmpp_platform` explicitly.
