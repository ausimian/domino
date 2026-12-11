/*
 * Unix domain stream sockets for Lean, driven by a private POSIX poll(2) reactor thread.
 *
 * All socket operations use non-blocking AF_UNIX SOCK_STREAM file descriptors.
 * A single lazily-started thread runs poll(2) over active sockets plus a
 * self-pipe wake-up channel, resolving Lean IO.Promise values directly when
 * I/O completes. Callers may invoke `domino_shutdown` before program exit to
 * cancel pending operations, drain completions, and join the reactor thread.
 */

/* glibc hides POSIX/GNU socket declarations (poll, accept4, SOCK_NONBLOCK,
 * SOCK_CLOEXEC, MSG_NOSIGNAL, strnlen) under `-std=c11`. */
#if defined(__linux__) && !defined(_GNU_SOURCE)
#define _GNU_SOURCE
#endif

#include <lean/lean.h>

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#if defined(_WIN32)
#error "domino does not support Windows"
#endif

/* Exported by the runtime, but not declared in `lean.h`. */
LEAN_EXPORT lean_obj_res lean_io_promise_new(void);
LEAN_EXPORT lean_obj_res lean_io_promise_resolve(lean_obj_arg value, b_lean_obj_arg promise);

/* Cap iovec stack arrays to a small portable size that is always <= IOV_MAX. */
#define DOMINO_MAX_IOV 64
#if defined(IOV_MAX) && IOV_MAX < DOMINO_MAX_IOV
#undef DOMINO_MAX_IOV
#define DOMINO_MAX_IOV IOV_MAX
#endif

/* Buffer size for getsockname/getpeername large enough for Darwin SOCK_MAXADDRLEN. */
#if defined(SOCK_MAXADDRLEN) && SOCK_MAXADDRLEN > 256
#define DOMINO_SOCKADDR_BUF_SIZE (SOCK_MAXADDRLEN + 1)
#else
#define DOMINO_SOCKADDR_BUF_SIZE 256
#endif

/* Initial pollfd snapshot capacity pre-allocated when the reactor starts. */
#define DOMINO_INITIAL_POLL_CAP 64

/* Bounded poll timeout (ms) used when omitting sockets due to poll limit or OOM. */
#define DOMINO_OOM_POLL_TIMEOUT_MS 10

/* Reusable read scratch buffer size on the reactor thread. */
#define DOMINO_READ_SCRATCH_SIZE (256 * 1024)

/* =========================================================================
 * Lean helpers
 * ========================================================================= */

static lean_obj_res io_errno(int err) {
    return lean_io_result_mk_error(lean_decode_io_error(err, NULL));
}

static lean_obj_res io_invalid_argument(char const * msg) {
    return lean_io_result_mk_error(lean_mk_io_error_invalid_argument(EINVAL, lean_mk_string(msg)));
}

static lean_obj_res io_other_error(int code, char const * msg) {
    return lean_io_result_mk_error(lean_mk_io_error_other_error((uint32_t)code, lean_mk_string(msg)));
}

static lean_obj_res io_reactor_shutdown(void) {
    return io_other_error(ECANCELED, "domino reactor has been shut down");
}

static lean_obj_res mk_except_ok(lean_obj_arg value) {
    lean_object * r = lean_alloc_ctor(1, 1, 0);
    lean_ctor_set(r, 0, value);
    return r;
}

static lean_obj_res mk_except_err(lean_obj_arg error) {
    lean_object * r = lean_alloc_ctor(0, 1, 0);
    lean_ctor_set(r, 0, error);
    return r;
}

static lean_obj_res mk_option_some(lean_obj_arg value) {
    lean_object * r = lean_alloc_ctor(1, 1, 0);
    lean_ctor_set(r, 0, value);
    return r;
}

static lean_obj_res mk_option_none(void) {
    return lean_box(0);
}

/* Promises may be resolved and released by the reactor thread, so mark them MT. */
static lean_obj_res mk_mt_promise(void) {
    lean_object * promise = lean_io_promise_new();
    lean_mark_mt(promise);
    return promise;
}

static void resolve(lean_obj_arg value, b_lean_obj_arg promise) {
    lean_dec(lean_io_promise_resolve(value, promise));
}

static void resolve_errno(int err, b_lean_obj_arg promise) {
    resolve(err == 0 ? mk_except_ok(lean_box(0))
                     : mk_except_err(lean_decode_io_error(err, NULL)),
            promise);
}

static void dec_opt(lean_object * o) {
    if (o != NULL) {
        lean_dec(o);
    }
}

static lean_obj_res recv_size_error(uint64_t size) {
    if (size == 0) {
        return io_invalid_argument("receive buffer size must be positive");
    }
    if (size > UINT_MAX) {
        return io_invalid_argument("receive buffer size must be smaller than 4 GiB");
    }
    return NULL;
}

/* =========================================================================
 * POSIX socket helpers
 * ========================================================================= */

static bool is_wouldblock(int err) {
    return err == EAGAIN || err == EWOULDBLOCK;
}

static int set_cloexec_nonblock(int fd) {
    int flags = fcntl(fd, F_GETFD);
    if (flags < 0 || fcntl(fd, F_SETFD, flags | FD_CLOEXEC) < 0) {
        return errno;
    }
    flags = fcntl(fd, F_GETFL);
    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        return errno;
    }
    return 0;
}

static int configure_socket_fd(int fd, bool need_flags) {
    if (need_flags) {
        int err = set_cloexec_nonblock(fd);
        if (err != 0) {
            return err;
        }
    }
#if defined(SO_NOSIGPIPE)
    int one = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one)) < 0) {
        return errno;
    }
#endif
    return 0;
}

static int create_unix_socket(int * out_err) {
    int fd;
    bool need_flags = true;
#if defined(SOCK_NONBLOCK) && defined(SOCK_CLOEXEC)
    fd = socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd >= 0) {
        need_flags = false;
    } else if (errno != EINVAL && errno != EPROTOTYPE) {
        *out_err = errno;
        return -1;
    } else {
        fd = socket(AF_UNIX, SOCK_STREAM, 0);
    }
#else
    fd = socket(AF_UNIX, SOCK_STREAM, 0);
#endif
    if (fd < 0) {
        *out_err = errno;
        return -1;
    }
    int err = configure_socket_fd(fd, need_flags);
    if (err != 0) {
        close(fd);
        *out_err = err;
        return -1;
    }
    return fd;
}

static int accept_unix_socket(int server_fd, int * out_err) {
    int fd;
    bool need_flags = true;
    for (;;) {
#if defined(__linux__) && defined(SOCK_NONBLOCK) && defined(SOCK_CLOEXEC)
        fd = accept4(server_fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd >= 0) {
            need_flags = false;
            break;
        }
        if (errno == EINTR) {
            continue;
        }
        if (errno == ENOSYS) {
            fd = accept(server_fd, NULL, NULL);
            if (fd < 0 && errno == EINTR) {
                continue;
            }
            break;
        }
        *out_err = errno;
        return -1;
#else
        fd = accept(server_fd, NULL, NULL);
        if (fd >= 0) {
            break;
        }
        if (errno == EINTR) {
            continue;
        }
        *out_err = errno;
        return -1;
#endif
    }
    if (fd < 0) {
        *out_err = errno;
        return -1;
    }
    int err = configure_socket_fd(fd, need_flags);
    if (err != 0) {
        close(fd);
        *out_err = err;
        return -1;
    }
    return fd;
}

/* Vectored write that suppresses SIGPIPE: SO_NOSIGPIPE is set on macOS,
 * while Linux uses sendmsg(2) with MSG_NOSIGNAL. */
static ssize_t socket_writev(int fd, struct iovec * iov, int iovcnt) {
#if defined(SO_NOSIGPIPE)
    return writev(fd, iov, iovcnt);
#elif defined(MSG_NOSIGNAL)
    struct msghdr msg;
    memset(&msg, 0, sizeof(msg));
    msg.msg_iov = iov;
    msg.msg_iovlen = (size_t)iovcnt;
    return sendmsg(fd, &msg, MSG_NOSIGNAL);
#else
    return writev(fd, iov, iovcnt);
#endif
}

/* Validates a Lean path string and builds a sockaddr_un without truncating. */
static int make_sockaddr(b_lean_obj_arg path, struct sockaddr_un * sa, socklen_t * salen, size_t * out_len) {
    size_t n = lean_string_size(path) - 1;
    char const * cstr = lean_string_cstr(path);
    if (n == 0 || n >= sizeof(sa->sun_path) || memchr(cstr, 0, n) != NULL) {
        return EINVAL;
    }
    memset(sa, 0, sizeof(*sa));
    sa->sun_family = AF_UNIX;
    memcpy(sa->sun_path, cstr, n);
    sa->sun_path[n] = '\0';
    *salen = (socklen_t)(offsetof(struct sockaddr_un, sun_path) + n + 1);
    if (out_len != NULL) {
        *out_len = n;
    }
    return 0;
}

static char * copy_cstr(char const * s, size_t len) {
    char * copy = malloc(len + 1);
    if (copy == NULL) {
        return NULL;
    }
    memcpy(copy, s, len);
    copy[len] = '\0';
    return copy;
}

/* Extracts a pathname from raw sockaddr_un bytes (with len <= buf_cap), returning
 * none for unnamed or Linux abstract-namespace sockets. */
static lean_obj_res extract_unix_path(char const * addr_bytes, socklen_t len) {
    size_t hdr = offsetof(struct sockaddr_un, sun_path);
    if ((size_t)len <= hdr) {
        return mk_option_none();
    }
    char const * path = addr_bytes + hdr;
    size_t avail = (size_t)len - hdr;
    if (avail == 0 || path[0] == '\0') {
        return mk_option_none();
    }
    size_t slen = strnlen(path, avail);
    if (slen == 0) {
        return mk_option_none();
    }
    return mk_option_some(lean_mk_string_from_bytes(path, slen));
}

/* =========================================================================
 * Pipe state and reactor data structures
 * ========================================================================= */

enum read_kind {
    READ_NONE = 0,
    READ_DATA,
    READ_WAIT
};

enum accept_kind {
    ACCEPT_NONE = 0,
    ACCEPT_CONN,
    ACCEPT_WAIT
};

enum completion_kind {
    COMP_UNIT,       /* Resolve `promise` with Except IO.Error Unit (`err`). */
    COMP_WRITE,      /* Resolve `promise` with Except IO.Error Unit, dec `obj`, free node (write_req). */
    COMP_READ,       /* Resolve `promise` with Except IO.Error (Option ByteArray). */
    COMP_WAIT_READ,  /* Resolve `promise` with Except IO.Error Bool (`flag`). */
    COMP_ACCEPT,     /* Resolve `promise` with Except IO.Error Pipe (`fd` or `err`). */
    COMP_DROP        /* Release `obj` without resolving any promise. */
};

/* Intrusive completion node. Embedded in `write_req` and in each `domino_pipe`'s
 * fixed operation slots so recording a completion never allocates or fails. */
typedef struct comp_node {
    struct comp_node * next;
    enum completion_kind kind;
    lean_object * promise;
    lean_object * obj;
    int err;
    int fd;
    bool flag;
} comp_node;

typedef struct {
    comp_node * head;
    comp_node * tail;
} comp_list;

typedef struct write_req {
    comp_node comp;          /* Must be first so COMP_WRITE can free(node) directly. */
    struct write_req * next;
    lean_object * data;      /* Array ByteArray (marked MT) */
    lean_object * promise;   /* IO.Promise (Except IO.Error Unit) */
    size_t count;            /* Number of ByteArrays in `data` */
    size_t buf_idx;          /* Current ByteArray index */
    size_t buf_off;          /* Offset within current ByteArray */
} write_req;

typedef struct domino_pipe {
    int fd;
    char * bound_path;       /* Path created by `bind`; unlinked on close/finalize. */

    /* Pending connect. */
    bool connecting;
    bool connected;
    lean_object * connect_promise;

    /* Single pending read or waitReadable slot. */
    enum read_kind read_kind;
    lean_object * read_promise;
    size_t read_max_size;

    /* Single pending accept or waitAcceptable slot. */
    enum accept_kind accept_kind;
    lean_object * accept_promise;

    /* FIFO write queue. */
    write_req * write_head;
    write_req * write_tail;

    /* Pending shutdown (runs once connect and write queue drain). */
    bool shutdown_requested;
    lean_object * shutdown_promise;

    bool listening;
    bool closed;
    bool closed_done;

    /* Active reactor list membership. While `in_reactor` is true, the reactor
     * holds one reference to `self` (the Lean external object). */
    bool in_reactor;
    bool polled;
    lean_object * self;
    struct domino_pipe * prev_active;
    struct domino_pipe * next_active;

    /* Embedded completion nodes owned exclusively by the reactor thread during a tick. */
    comp_node comp_connect;
    comp_node comp_read;
    comp_node comp_accept;
    comp_node comp_shutdown;
    comp_node comp_drop;

    /* Intrusive link for allocation-free finalization queue. */
    struct domino_pipe * finalize_next;
} domino_pipe;

static lean_external_class * g_pipe_class;

enum reactor_state {
    REACTOR_UNSTARTED = 0,
    REACTOR_RUNNING,
    REACTOR_STOPPING,
    REACTOR_STOPPED
};

/* Reactor lifecycle synchronization.
 * Lock order (never invert): g_init_mutex -> g_reactor_mutex -> g_finalize_mutex -> g_wake_mutex.
 * Golden rule: NEVER call lean_dec, lean_io_promise_resolve, or pthread_join
 * while holding any mutex, so finalizers and (sync := true) continuations can
 * freely interact with domino without deadlocking. */
static pthread_mutex_t g_init_mutex = PTHREAD_MUTEX_INITIALIZER;
static atomic_int g_reactor_state_atomic;

static pthread_mutex_t g_reactor_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_poll_done_cond = PTHREAD_COND_INITIALIZER;
static pthread_cond_t g_shutdown_cond = PTHREAD_COND_INITIALIZER;
static enum reactor_state g_reactor_state = REACTOR_UNSTARTED;
static pthread_t g_reactor_thread;
static bool g_in_poll;
static domino_pipe * g_active_head;
static domino_pipe * g_active_tail;
static size_t g_active_count;

/* Pre-allocated initial poll snapshot transferred to the reactor thread on start. */
static struct pollfd * g_init_pollfds;
static domino_pipe ** g_init_poll_sockets;
static size_t g_init_poll_cap;

/* Self-pipe wake-up channel. `g_wake_mutex` is a leaf lock guarding `g_wake_wr`
 * so concurrent wakes can never race with closing the pipe during shutdown. */
static pthread_mutex_t g_wake_mutex = PTHREAD_MUTEX_INITIALIZER;
static int g_wake_rd = -1;
static int g_wake_wr = -1;

/* Leaf mutex for finalizers: never held across blocking syscalls or Lean calls. */
static pthread_mutex_t g_finalize_mutex = PTHREAD_MUTEX_INITIALIZER;
static domino_pipe * g_finalize_head;
static bool g_finalize_direct;

static _Thread_local bool t_on_reactor_thread;

static void pipe_finalizer(void * ptr);
static void pipe_foreach(void * ptr, b_lean_obj_arg f);
static lean_obj_res pipe_make_with_fd(int fd, bool connected, int * out_err);

static domino_pipe * to_pipe(b_lean_obj_arg o) {
    return (domino_pipe *)lean_get_external_data(o);
}

static void wake_reactor(void) {
    pthread_mutex_lock(&g_wake_mutex);
    int fd = g_wake_wr;
    if (fd >= 0) {
        uint8_t byte = 1;
        ssize_t n;
        do {
            n = write(fd, &byte, 1);
        } while (n < 0 && errno == EINTR);
    }
    pthread_mutex_unlock(&g_wake_mutex);
}

static bool pipe_has_pending_ops(domino_pipe const * p) {
    return p->connecting
        || p->read_promise != NULL
        || p->accept_promise != NULL
        || p->write_head != NULL
        || p->shutdown_promise != NULL;
}

/* Must be called with `g_reactor_mutex` held. If `p` leaves the active list,
 * the reactor's reference to `p->self` is returned in `*out_dec_self` to be
 * released after unlocking `g_reactor_mutex`. */
static void reactor_sync_pipe(domino_pipe * p, lean_object * socket, lean_object ** out_dec_self) {
    bool need = !p->closed && pipe_has_pending_ops(p);
    if (need && !p->in_reactor) {
        lean_inc(socket);
        p->self = socket;
        p->in_reactor = true;
        p->prev_active = g_active_tail;
        p->next_active = NULL;
        if (g_active_tail != NULL) {
            g_active_tail->next_active = p;
        } else {
            g_active_head = p;
        }
        g_active_tail = p;
        g_active_count++;
    } else if (!need && p->in_reactor) {
        if (p->prev_active != NULL) {
            p->prev_active->next_active = p->next_active;
        } else {
            g_active_head = p->next_active;
        }
        if (p->next_active != NULL) {
            p->next_active->prev_active = p->prev_active;
        } else {
            g_active_tail = p->prev_active;
        }
        p->prev_active = NULL;
        p->next_active = NULL;
        p->in_reactor = false;
        *out_dec_self = p->self;
        p->self = NULL;
        g_active_count--;
    }
}

/* =========================================================================
 * Allocation-free reactor completion batching
 * ========================================================================= */

static void comp_push(comp_list * list, comp_node * node) {
    node->next = NULL;
    if (list->tail != NULL) {
        list->tail->next = node;
    } else {
        list->head = node;
    }
    list->tail = node;
}

static void comp_dispatch_all(comp_list * list) {
    comp_node * node = list->head;
    list->head = NULL;
    list->tail = NULL;

    while (node != NULL) {
        comp_node * next = node->next;
        comp_node c = *node;
        if (c.kind == COMP_WRITE) {
            free(node);
        }

        switch (c.kind) {
        case COMP_UNIT:
            resolve_errno(c.err, c.promise);
            lean_dec(c.promise);
            break;
        case COMP_WRITE:
            resolve_errno(c.err, c.promise);
            lean_dec(c.promise);
            dec_opt(c.obj);
            break;
        case COMP_READ:
            if (c.err != 0) {
                resolve(mk_except_err(lean_decode_io_error(c.err, NULL)), c.promise);
                dec_opt(c.obj);
            } else if (c.obj != NULL) {
                resolve(mk_except_ok(mk_option_some(c.obj)), c.promise);
            } else {
                resolve(mk_except_ok(mk_option_none()), c.promise);
            }
            lean_dec(c.promise);
            break;
        case COMP_WAIT_READ:
            if (c.err != 0) {
                resolve(mk_except_err(lean_decode_io_error(c.err, NULL)), c.promise);
            } else {
                resolve(mk_except_ok(lean_box(c.flag ? 1 : 0)), c.promise);
            }
            lean_dec(c.promise);
            break;
        case COMP_ACCEPT:
            if (c.err != 0) {
                resolve(mk_except_err(lean_decode_io_error(c.err, NULL)), c.promise);
            } else {
                int mk_err = 0;
                lean_object * client = pipe_make_with_fd(c.fd, true, &mk_err);
                if (client != NULL) {
                    resolve(mk_except_ok(client), c.promise);
                } else {
                    close(c.fd);
                    resolve(mk_except_err(lean_decode_io_error(mk_err, NULL)), c.promise);
                }
            }
            lean_dec(c.promise);
            break;
        case COMP_DROP:
            dec_opt(c.obj);
            break;
        }
        node = next;
    }
}

/* =========================================================================
 * Reactor I/O handlers (all run on the reactor thread under g_reactor_mutex)
 * ========================================================================= */

static void complete_write_req(write_req * w, int err, comp_list * comps) {
    w->comp = (comp_node){
        .kind = COMP_WRITE,
        .promise = w->promise,
        .obj = w->data,
        .err = err
    };
    comp_push(comps, &w->comp);
}

static void fail_pending_read(domino_pipe * p, int err, comp_list * comps) {
    if (p->read_promise == NULL) {
        return;
    }
    lean_object * rp = p->read_promise;
    enum read_kind rk = p->read_kind;
    p->read_promise = NULL;
    p->read_kind = READ_NONE;
    p->comp_read = (comp_node){
        .kind = (rk == READ_WAIT ? COMP_WAIT_READ : COMP_READ),
        .promise = rp,
        .err = err
    };
    comp_push(comps, &p->comp_read);
}

static void fail_queued_writes_and_shutdown(domino_pipe * p, int err, comp_list * comps) {
    while (p->write_head != NULL) {
        write_req * w = p->write_head;
        p->write_head = w->next;
        complete_write_req(w, err, comps);
    }
    p->write_tail = NULL;

    if (p->shutdown_promise != NULL) {
        lean_object * sp = p->shutdown_promise;
        p->shutdown_promise = NULL;
        p->shutdown_requested = false;
        p->comp_shutdown = (comp_node){
            .kind = COMP_UNIT,
            .promise = sp,
            .err = err
        };
        comp_push(comps, &p->comp_shutdown);
    }
}

static void maybe_finish_shutdown(domino_pipe * p, comp_list * comps) {
    if (p->shutdown_promise == NULL || p->connecting || p->write_head != NULL) {
        return;
    }
    int err = 0;
    if (shutdown(p->fd, SHUT_WR) < 0) {
        err = errno;
        p->shutdown_requested = false;
    }
    lean_object * sp = p->shutdown_promise;
    p->shutdown_promise = NULL;
    p->comp_shutdown = (comp_node){
        .kind = COMP_UNIT,
        .promise = sp,
        .err = err
    };
    comp_push(comps, &p->comp_shutdown);
}

static void flush_writes(domino_pipe * p, comp_list * comps) {
    while (p->write_head != NULL) {
        write_req * w = p->write_head;

        /* Skip any empty ByteArray segments. */
        while (w->buf_idx < w->count) {
            lean_object * ba = lean_array_get_core(w->data, w->buf_idx);
            if (w->buf_off < lean_sarray_size(ba)) {
                break;
            }
            w->buf_idx++;
            w->buf_off = 0;
        }

        if (w->buf_idx == w->count) {
            p->write_head = w->next;
            if (p->write_head == NULL) {
                p->write_tail = NULL;
            }
            complete_write_req(w, 0, comps);
            continue;
        }

        struct iovec iov[DOMINO_MAX_IOV];
        int iovcnt = 0;
        for (size_t idx = w->buf_idx; idx < w->count && iovcnt < DOMINO_MAX_IOV; idx++) {
            lean_object * ba = lean_array_get_core(w->data, idx);
            size_t len = lean_sarray_size(ba);
            size_t off = (idx == w->buf_idx) ? w->buf_off : 0;
            if (off < len) {
                iov[iovcnt].iov_base = (uint8_t *)lean_sarray_cptr(ba) + off;
                iov[iovcnt].iov_len = len - off;
                iovcnt++;
            }
        }

        ssize_t n;
        do {
            n = socket_writev(p->fd, iov, iovcnt);
        } while (n < 0 && errno == EINTR);

        if (n < 0) {
            int err = errno;
            if (is_wouldblock(err)) {
                return;
            }
            p->write_head = w->next;
            if (p->write_head == NULL) {
                p->write_tail = NULL;
            }
            complete_write_req(w, err, comps);
            continue;
        }

        size_t written = (size_t)n;
        while (written > 0 && w->buf_idx < w->count) {
            lean_object * ba = lean_array_get_core(w->data, w->buf_idx);
            size_t rem = lean_sarray_size(ba) - w->buf_off;
            if (written < rem) {
                w->buf_off += written;
                written = 0;
            } else {
                written -= rem;
                w->buf_idx++;
                w->buf_off = 0;
            }
        }
    }
}

static void handle_connect(domino_pipe * p, comp_list * comps) {
    int so_err = 0;
    socklen_t len = sizeof(so_err);
    if (getsockopt(p->fd, SOL_SOCKET, SO_ERROR, &so_err, &len) < 0) {
        so_err = errno;
    }

    p->connecting = false;
    lean_object * cp = p->connect_promise;
    p->connect_promise = NULL;

    if (so_err == 0) {
        p->connected = true;
    }

    p->comp_connect = (comp_node){
        .kind = COMP_UNIT,
        .promise = cp,
        .err = so_err
    };
    comp_push(comps, &p->comp_connect);

    if (so_err == 0) {
        if (p->write_head != NULL) {
            flush_writes(p, comps);
        }
        maybe_finish_shutdown(p, comps);
    } else {
        fail_queued_writes_and_shutdown(p, so_err, comps);
        fail_pending_read(p, so_err, comps);
    }
}

static void handle_read(domino_pipe * p, uint8_t * scratch, size_t scratch_size, comp_list * comps) {
    if (p->read_kind == READ_DATA) {
        size_t to_read = p->read_max_size < scratch_size ? p->read_max_size : scratch_size;
        ssize_t n;
        do {
            n = read(p->fd, scratch, to_read);
        } while (n < 0 && errno == EINTR);

        if (n < 0) {
            int err = errno;
            if (is_wouldblock(err)) {
                return;
            }
            lean_object * rp = p->read_promise;
            p->read_promise = NULL;
            p->read_kind = READ_NONE;
            p->comp_read = (comp_node){
                .kind = COMP_READ,
                .promise = rp,
                .err = err
            };
            comp_push(comps, &p->comp_read);
            return;
        }

        lean_object * rp = p->read_promise;
        p->read_promise = NULL;
        p->read_kind = READ_NONE;

        if (n == 0) {
            p->comp_read = (comp_node){
                .kind = COMP_READ,
                .promise = rp,
                .obj = NULL,
                .err = 0
            };
            comp_push(comps, &p->comp_read);
        } else {
            lean_object * bytes = lean_alloc_sarray(1, (size_t)n, (size_t)n);
            memcpy(lean_sarray_cptr(bytes), scratch, (size_t)n);
            p->comp_read = (comp_node){
                .kind = COMP_READ,
                .promise = rp,
                .obj = bytes,
                .err = 0
            };
            comp_push(comps, &p->comp_read);
        }
    } else if (p->read_kind == READ_WAIT) {
        uint8_t byte;
        ssize_t n;
        do {
            n = recv(p->fd, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
        } while (n < 0 && errno == EINTR);

        if (n < 0) {
            int err = errno;
            if (is_wouldblock(err)) {
                return;
            }
            lean_object * rp = p->read_promise;
            p->read_promise = NULL;
            p->read_kind = READ_NONE;
            p->comp_read = (comp_node){
                .kind = COMP_WAIT_READ,
                .promise = rp,
                .err = err
            };
            comp_push(comps, &p->comp_read);
            return;
        }

        lean_object * rp = p->read_promise;
        p->read_promise = NULL;
        p->read_kind = READ_NONE;
        p->comp_read = (comp_node){
            .kind = COMP_WAIT_READ,
            .promise = rp,
            .flag = (n > 0),
            .err = 0
        };
        comp_push(comps, &p->comp_read);
    }
}

static void handle_accept(domino_pipe * p, comp_list * comps) {
    if (p->accept_kind == ACCEPT_CONN) {
        int err = 0;
        int cfd = accept_unix_socket(p->fd, &err);
        if (cfd < 0 && is_wouldblock(err)) {
            return;
        }
        lean_object * ap = p->accept_promise;
        p->accept_promise = NULL;
        p->accept_kind = ACCEPT_NONE;
        p->comp_accept = (comp_node){
            .kind = COMP_ACCEPT,
            .promise = ap,
            .fd = cfd,
            .err = (cfd >= 0 ? 0 : err)
        };
        comp_push(comps, &p->comp_accept);
    } else if (p->accept_kind == ACCEPT_WAIT) {
        /* Recheck readiness in case the slot was cancelled, drained by tryAccept,
         * and rearmed after poll(2) returned. */
        struct pollfd pfd = { .fd = p->fd, .events = POLLIN, .revents = 0 };
        int pr;
        do {
            pr = poll(&pfd, 1, 0);
        } while (pr < 0 && errno == EINTR);
        if (pr == 0 || (pr > 0 && (pfd.revents & (POLLIN | POLLERR | POLLHUP)) == 0)) {
            return;
        }
        lean_object * ap = p->accept_promise;
        p->accept_promise = NULL;
        p->accept_kind = ACCEPT_NONE;
        p->comp_accept = (comp_node){
            .kind = COMP_UNIT,
            .promise = ap,
            .err = 0
        };
        comp_push(comps, &p->comp_accept);
    }
}

static void fail_all_pending(domino_pipe * p, int err, comp_list * comps) {
    if (p->connecting) {
        p->connecting = false;
        lean_object * cp = p->connect_promise;
        p->connect_promise = NULL;
        p->comp_connect = (comp_node){ .kind = COMP_UNIT, .promise = cp, .err = err };
        comp_push(comps, &p->comp_connect);
    }
    fail_pending_read(p, err, comps);
    if (p->accept_promise != NULL) {
        lean_object * ap = p->accept_promise;
        enum accept_kind ak = p->accept_kind;
        p->accept_promise = NULL;
        p->accept_kind = ACCEPT_NONE;
        p->comp_accept = (comp_node){
            .kind = (ak == ACCEPT_CONN ? COMP_ACCEPT : COMP_UNIT),
            .promise = ap,
            .fd = -1,
            .err = err
        };
        comp_push(comps, &p->comp_accept);
    }
    fail_queued_writes_and_shutdown(p, err, comps);
}

static void cancel_all_active_locked(comp_list * comps) {
    domino_pipe * cur = g_active_head;
    while (cur != NULL) {
        domino_pipe * next = cur->next_active;
        fail_all_pending(cur, ECANCELED, comps);
        lean_object * dec_self = NULL;
        reactor_sync_pipe(cur, cur->self, &dec_self);
        if (dec_self != NULL) {
            cur->comp_drop = (comp_node){ .kind = COMP_DROP, .obj = dec_self };
            comp_push(comps, &cur->comp_drop);
        }
        cur = next;
    }
}

static void drain_wake_pipe(void) {
    uint8_t buf[64];
    for (;;) {
        ssize_t n = read(g_wake_rd, buf, sizeof(buf));
        if (n <= 0) {
            if (n < 0 && errno == EINTR) {
                continue;
            }
            break;
        }
    }
}

static void free_finalized_pipe(domino_pipe * p) {
    /* Unlink before closing so another listener cannot bind the path before unlink. */
    if (p->bound_path != NULL) {
        unlink(p->bound_path);
        free(p->bound_path);
        p->bound_path = NULL;
    }
    if (p->fd >= 0) {
        close(p->fd);
        p->fd = -1;
    }
    free(p);
}

static void free_finalized_list(domino_pipe * list) {
    while (list != NULL) {
        domino_pipe * p = list;
        list = p->finalize_next;
        free_finalized_pipe(p);
    }
}

static void drain_finalized_pipes(void) {
    pthread_mutex_lock(&g_finalize_mutex);
    domino_pipe * list = g_finalize_head;
    g_finalize_head = NULL;
    pthread_mutex_unlock(&g_finalize_mutex);
    free_finalized_list(list);
}

/* =========================================================================
 * Reactor thread loop and lazy initialization
 * ========================================================================= */

/* Computes the maximum poll(2) nfds (including the wake pipe) accepted by this OS. */
static size_t initial_poll_limit(void) {
    size_t limit = SIZE_MAX;
#if defined(__APPLE__) && defined(OPEN_MAX)
    if ((size_t)OPEN_MAX < limit) {
        limit = (size_t)OPEN_MAX;
    }
#endif
    struct rlimit rl;
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur != RLIM_INFINITY && rl.rlim_cur >= 2) {
        if ((size_t)rl.rlim_cur < limit) {
            limit = (size_t)rl.rlim_cur;
        }
    }
    return limit < 2 ? 2 : limit;
}

static void * reactor_main(void * arg) {
    (void)arg;
    t_on_reactor_thread = true;

    struct pollfd * pollfds = g_init_pollfds;
    domino_pipe ** poll_sockets = g_init_poll_sockets;
    size_t poll_cap = g_init_poll_cap;
    g_init_pollfds = NULL;
    g_init_poll_sockets = NULL;
    g_init_poll_cap = 0;
    size_t poll_limit = initial_poll_limit();
    comp_list comps = { NULL, NULL };

    uint8_t * scratch = malloc(DOMINO_READ_SCRATCH_SIZE);
    size_t scratch_size = DOMINO_READ_SCRATCH_SIZE;
    uint8_t fallback_scratch[4096];
    if (scratch == NULL) {
        scratch = fallback_scratch;
        scratch_size = sizeof(fallback_scratch);
    }

    for (;;) {
        drain_finalized_pipes();

        pthread_mutex_lock(&g_reactor_mutex);
        if (g_reactor_state == REACTOR_STOPPING) {
            cancel_all_active_locked(&comps);
            pthread_mutex_unlock(&g_reactor_mutex);
            comp_dispatch_all(&comps);
            drain_finalized_pipes();
            break;
        }

        size_t need = g_active_count + 1;
        if (need > poll_limit) {
            need = poll_limit;
        }
        if (need > poll_cap) {
            size_t next_cap = poll_cap;
            while (next_cap < need) {
                next_cap *= 2;
            }
            if (next_cap > poll_limit) {
                next_cap = poll_limit;
            }
            struct pollfd * next_fds = realloc(pollfds, next_cap * sizeof(struct pollfd));
            domino_pipe ** next_socks = realloc(poll_sockets, next_cap * sizeof(domino_pipe *));
            if (next_fds != NULL) {
                pollfds = next_fds;
            }
            if (next_socks != NULL) {
                poll_sockets = next_socks;
            }
            if (next_fds != NULL && next_socks != NULL) {
                poll_cap = next_cap;
            }
        }

        size_t max_nfds = poll_cap < poll_limit ? poll_cap : poll_limit;
        pollfds[0].fd = g_wake_rd;
        pollfds[0].events = POLLIN;
        pollfds[0].revents = 0;
        poll_sockets[0] = NULL;
        size_t nfds = 1;
        bool truncated = false;

        domino_pipe * s = g_active_head;
        for (; s != NULL; s = s->next_active) {
            if (s->closed || s->fd < 0) {
                continue;
            }
            short events = 0;
            if (s->read_promise != NULL || s->accept_promise != NULL) {
                events |= POLLIN;
            }
            if (s->connecting || s->write_head != NULL) {
                events |= POLLOUT;
            }
            if (events == 0) {
                continue;
            }
            if (nfds == max_nfds) {
                truncated = true;
                break;
            }
            s->polled = true;
            pollfds[nfds].fd = s->fd;
            pollfds[nfds].events = events;
            pollfds[nfds].revents = 0;
            poll_sockets[nfds] = s;
            nfds++;
        }

        /* When not all active sockets fit in `pollfds` (OS poll limit or OOM), rotate
         * the active list so omitted sockets move to the front and poll with a bounded timeout. */
        if (truncated && s != NULL && s != g_active_head) {
            domino_pipe * old_head = g_active_head;
            domino_pipe * new_tail = s->prev_active;
            s->prev_active = NULL;
            new_tail->next_active = NULL;
            g_active_tail->next_active = old_head;
            old_head->prev_active = g_active_tail;
            g_active_head = s;
            g_active_tail = new_tail;
        }

        g_in_poll = true;
        pthread_mutex_unlock(&g_reactor_mutex);

        int timeout_ms = truncated ? DOMINO_OOM_POLL_TIMEOUT_MS : -1;
        int nready = poll(pollfds, (nfds_t)nfds, timeout_ms);
        int poll_err = (nready < 0) ? errno : 0;

        if (nready > 0 && (pollfds[0].revents & POLLIN) != 0) {
            drain_wake_pipe();
        }

        pthread_mutex_lock(&g_reactor_mutex);
        g_in_poll = false;
        for (size_t i = 1; i < nfds; i++) {
            poll_sockets[i]->polled = false;
        }
        pthread_cond_broadcast(&g_poll_done_cond);

        if (g_reactor_state == REACTOR_STOPPING) {
            cancel_all_active_locked(&comps);
            pthread_mutex_unlock(&g_reactor_mutex);
            comp_dispatch_all(&comps);
            drain_finalized_pipes();
            break;
        }

        if (nready > 0) {
            for (size_t i = 1; i < nfds; i++) {
                short revents = pollfds[i].revents;
                if (revents == 0) {
                    continue;
                }
                domino_pipe * cur = poll_sockets[i];
                if (cur->closed || cur->fd < 0) {
                    continue;
                }

                if (revents & POLLNVAL) {
                    fail_all_pending(cur, EBADF, &comps);
                } else {
                    if (cur->connecting && (revents & (POLLOUT | POLLERR | POLLHUP))) {
                        handle_connect(cur, &comps);
                    } else if (!cur->connecting && cur->write_head != NULL &&
                               (revents & (POLLOUT | POLLERR | POLLHUP))) {
                        flush_writes(cur, &comps);
                        maybe_finish_shutdown(cur, &comps);
                    }

                    if (cur->read_promise != NULL && (revents & (POLLIN | POLLERR | POLLHUP))) {
                        handle_read(cur, scratch, scratch_size, &comps);
                    }
                    if (cur->accept_promise != NULL && (revents & (POLLIN | POLLERR | POLLHUP))) {
                        handle_accept(cur, &comps);
                    }
                }

                lean_object * dec_self = NULL;
                reactor_sync_pipe(cur, cur->self, &dec_self);
                if (dec_self != NULL) {
                    cur->comp_drop = (comp_node){ .kind = COMP_DROP, .obj = dec_self };
                    comp_push(&comps, &cur->comp_drop);
                }
            }
        }
        pthread_mutex_unlock(&g_reactor_mutex);

        comp_dispatch_all(&comps);

        if (nready < 0) {
            if (poll_err == EINVAL) {
                size_t os_limit = initial_poll_limit();
                if (os_limit < nfds) {
                    poll_limit = os_limit;
                } else if (nfds > 2) {
                    poll_limit = nfds / 2;
                    if (poll_limit < 2) {
                        poll_limit = 2;
                    }
                } else {
                    struct timespec ts = { 0, DOMINO_OOM_POLL_TIMEOUT_MS * 1000000L };
                    nanosleep(&ts, NULL);
                }
            } else if (poll_err != EINTR) {
                struct timespec ts = { 0, DOMINO_OOM_POLL_TIMEOUT_MS * 1000000L };
                nanosleep(&ts, NULL);
            }
        } else if (truncated) {
            size_t os_limit = initial_poll_limit();
            if (os_limit > poll_limit) {
                poll_limit = os_limit;
            }
        }
    }

    free(pollfds);
    free(poll_sockets);
    if (scratch != fallback_scratch) {
        free(scratch);
    }
    return NULL;
}

static int start_reactor_locked(void) {
    if (g_pipe_class == NULL) {
        g_pipe_class = lean_register_external_class(pipe_finalizer, pipe_foreach);
    }

    struct pollfd * pollfds = malloc(DOMINO_INITIAL_POLL_CAP * sizeof(struct pollfd));
    domino_pipe ** poll_sockets = malloc(DOMINO_INITIAL_POLL_CAP * sizeof(domino_pipe *));
    if (pollfds == NULL || poll_sockets == NULL) {
        free(pollfds);
        free(poll_sockets);
        return ENOMEM;
    }

    int fds[2];
    if (pipe(fds) < 0) {
        int err = errno;
        free(pollfds);
        free(poll_sockets);
        return err;
    }
    int err = set_cloexec_nonblock(fds[0]);
    if (err == 0) {
        err = set_cloexec_nonblock(fds[1]);
    }
    if (err != 0) {
        close(fds[0]);
        close(fds[1]);
        free(pollfds);
        free(poll_sockets);
        return err;
    }

    g_wake_rd = fds[0];
    pthread_mutex_lock(&g_wake_mutex);
    g_wake_wr = fds[1];
    pthread_mutex_unlock(&g_wake_mutex);
    g_init_pollfds = pollfds;
    g_init_poll_sockets = poll_sockets;
    g_init_poll_cap = DOMINO_INITIAL_POLL_CAP;

    err = pthread_create(&g_reactor_thread, NULL, reactor_main, NULL);
    if (err != 0) {
        pthread_mutex_lock(&g_wake_mutex);
        g_wake_wr = -1;
        pthread_mutex_unlock(&g_wake_mutex);
        close(fds[0]);
        close(fds[1]);
        g_wake_rd = -1;
        free(pollfds);
        free(poll_sockets);
        g_init_pollfds = NULL;
        g_init_poll_sockets = NULL;
        g_init_poll_cap = 0;
        return err;
    }
    return 0;
}

static int ensure_reactor(bool * out_shutdown) {
    *out_shutdown = false;
    int state = atomic_load_explicit(&g_reactor_state_atomic, memory_order_acquire);
    if (state == REACTOR_RUNNING) {
        return 0;
    }
    if (state == REACTOR_STOPPING || state == REACTOR_STOPPED) {
        *out_shutdown = true;
        return 0;
    }

    pthread_mutex_lock(&g_init_mutex);
    pthread_mutex_lock(&g_reactor_mutex);
    enum reactor_state cur = g_reactor_state;
    pthread_mutex_unlock(&g_reactor_mutex);

    if (cur == REACTOR_RUNNING) {
        pthread_mutex_unlock(&g_init_mutex);
        return 0;
    }
    if (cur == REACTOR_STOPPING || cur == REACTOR_STOPPED) {
        pthread_mutex_unlock(&g_init_mutex);
        *out_shutdown = true;
        return 0;
    }

    int err = start_reactor_locked();
    if (err == 0) {
        pthread_mutex_lock(&g_reactor_mutex);
        g_reactor_state = REACTOR_RUNNING;
        atomic_store_explicit(&g_reactor_state_atomic, REACTOR_RUNNING, memory_order_release);
        pthread_mutex_unlock(&g_reactor_mutex);
    }
    pthread_mutex_unlock(&g_init_mutex);
    return err;
}

/* Domino.Internal.shutdown : IO Unit */
LEAN_EXPORT lean_obj_res domino_shutdown(void) {
    if (t_on_reactor_thread) {
        return io_other_error(EDEADLK,
            "cannot shut down domino from inside a synchronous reactor callback");
    }

    pthread_mutex_lock(&g_init_mutex);
    pthread_mutex_lock(&g_reactor_mutex);
    enum reactor_state cur = g_reactor_state;

    if (cur == REACTOR_UNSTARTED) {
        g_reactor_state = REACTOR_STOPPED;
        atomic_store_explicit(&g_reactor_state_atomic, REACTOR_STOPPED, memory_order_release);
        pthread_mutex_lock(&g_finalize_mutex);
        g_finalize_direct = true;
        pthread_mutex_unlock(&g_finalize_mutex);
        pthread_mutex_unlock(&g_reactor_mutex);
        pthread_mutex_unlock(&g_init_mutex);
        return lean_io_result_mk_ok(lean_box(0));
    }

    if (cur == REACTOR_STOPPED) {
        pthread_mutex_unlock(&g_reactor_mutex);
        pthread_mutex_unlock(&g_init_mutex);
        return lean_io_result_mk_ok(lean_box(0));
    }

    if (cur == REACTOR_STOPPING) {
        pthread_mutex_unlock(&g_init_mutex);
        while (g_reactor_state != REACTOR_STOPPED) {
            pthread_cond_wait(&g_shutdown_cond, &g_reactor_mutex);
        }
        pthread_mutex_unlock(&g_reactor_mutex);
        return lean_io_result_mk_ok(lean_box(0));
    }

    /* REACTOR_RUNNING -> REACTOR_STOPPING */
    g_reactor_state = REACTOR_STOPPING;
    atomic_store_explicit(&g_reactor_state_atomic, REACTOR_STOPPING, memory_order_release);
    pthread_t thread = g_reactor_thread;
    pthread_mutex_unlock(&g_reactor_mutex);
    pthread_mutex_unlock(&g_init_mutex);

    wake_reactor();
    pthread_join(thread, NULL);

    /* Reactor thread has exited: switch finalizers to direct cleanup and drain any queued pipes. */
    pthread_mutex_lock(&g_finalize_mutex);
    g_finalize_direct = true;
    domino_pipe * leftover = g_finalize_head;
    g_finalize_head = NULL;
    pthread_mutex_unlock(&g_finalize_mutex);
    free_finalized_list(leftover);

    pthread_mutex_lock(&g_wake_mutex);
    int wr = g_wake_wr;
    g_wake_wr = -1;
    if (wr >= 0) {
        close(wr);
    }
    pthread_mutex_unlock(&g_wake_mutex);
    if (g_wake_rd >= 0) {
        close(g_wake_rd);
        g_wake_rd = -1;
    }

    pthread_mutex_lock(&g_reactor_mutex);
    g_reactor_state = REACTOR_STOPPED;
    atomic_store_explicit(&g_reactor_state_atomic, REACTOR_STOPPED, memory_order_release);
    pthread_cond_broadcast(&g_shutdown_cond);
    pthread_mutex_unlock(&g_reactor_mutex);

    return lean_io_result_mk_ok(lean_box(0));
}

/* =========================================================================
 * Pipe objects
 * ========================================================================= */

static void pipe_foreach(void * ptr, b_lean_obj_arg f) {
    domino_pipe * p = (domino_pipe *)ptr;
    lean_object * refs[] = {
        p->connect_promise, p->read_promise, p->accept_promise, p->shutdown_promise
    };
    for (size_t i = 0; i < sizeof(refs) / sizeof(refs[0]); i++) {
        if (refs[i] != NULL) {
            lean_inc(f);
            lean_inc(refs[i]);
            lean_dec(lean_apply_1(f, refs[i]));
        }
    }
    for (write_req * w = p->write_head; w != NULL; w = w->next) {
        lean_object * wrefs[] = { w->data, w->promise };
        for (size_t i = 0; i < 2; i++) {
            if (wrefs[i] != NULL) {
                lean_inc(f);
                lean_inc(wrefs[i]);
                lean_dec(lean_apply_1(f, wrefs[i]));
            }
        }
    }
}

/* Finalizers may run on any thread, including the reactor thread during lean_dec.
 * Queue the pipe for cleanup and free on the reactor thread using the intrusive
 * link so finalization never blocks, allocates, or deadlocks. After reactor
 * shutdown, clean up directly since the reactor thread has exited. */
static void pipe_finalizer(void * ptr) {
    domino_pipe * p = (domino_pipe *)ptr;
    pthread_mutex_lock(&g_finalize_mutex);
    if (g_finalize_direct) {
        pthread_mutex_unlock(&g_finalize_mutex);
        free_finalized_pipe(p);
        return;
    }
    p->finalize_next = g_finalize_head;
    g_finalize_head = p;
    pthread_mutex_unlock(&g_finalize_mutex);
    wake_reactor();
}

static lean_obj_res pipe_make_with_fd(int fd, bool connected, int * out_err) {
    domino_pipe * p = calloc(1, sizeof(domino_pipe));
    if (p == NULL) {
        *out_err = ENOMEM;
        return NULL;
    }
    p->fd = fd;
    p->connected = connected;

    lean_object * obj = lean_alloc_external(g_pipe_class, p);
    lean_mark_mt(obj);
    return obj;
}

/* Domino.Internal.Pipe.new : IO Pipe */
LEAN_EXPORT lean_obj_res domino_pipe_new(void) {
    bool reactor_stopped = false;
    int err = ensure_reactor(&reactor_stopped);
    if (reactor_stopped) {
        return io_reactor_shutdown();
    }
    if (err != 0) {
        return io_errno(err);
    }

    int fd = create_unix_socket(&err);
    if (fd < 0) {
        return io_errno(err);
    }

    lean_object * obj = pipe_make_with_fd(fd, false, &err);
    if (obj == NULL) {
        close(fd);
        return io_errno(err);
    }
    return lean_io_result_mk_ok(obj);
}

/* =========================================================================
 * Connect, send, receive
 * ========================================================================= */

/* Domino.Internal.Pipe.connect (pipe : @& Pipe) (path : @& String) : IO (IO.Promise (Except IO.Error Unit)) */
LEAN_EXPORT lean_obj_res domino_pipe_connect(b_lean_obj_arg socket, b_lean_obj_arg path) {
    domino_pipe * p = to_pipe(socket);

    struct sockaddr_un sa;
    socklen_t salen;
    int err = make_sockaddr(path, &sa, &salen, NULL);
    if (err != 0) {
        return io_errno(err);
    }

    lean_object * promise = mk_mt_promise();
    int sync_err = 0;
    bool reactor_stopped = false;
    int promise_err = 0;
    bool pending = false;

    pthread_mutex_lock(&g_reactor_mutex);
    if (p->closed) {
        sync_err = EBADF;
    } else if (g_reactor_state != REACTOR_RUNNING) {
        reactor_stopped = true;
    } else if (p->connecting) {
        sync_err = EALREADY;
    } else if (p->connected) {
        promise_err = EISCONN;
    } else {
        int rc = connect(p->fd, (struct sockaddr *)&sa, salen);
        if (rc == 0) {
            p->connected = true;
            promise_err = 0;
        } else {
            int cerr = errno;
            if (cerr == EINPROGRESS || cerr == EINTR) {
                lean_inc(promise);
                p->connecting = true;
                p->connect_promise = promise;
                lean_object * unused = NULL;
                reactor_sync_pipe(p, socket, &unused);
                pending = true;
            } else {
                promise_err = cerr;
            }
        }
    }
    pthread_mutex_unlock(&g_reactor_mutex);

    if (reactor_stopped) {
        lean_dec(promise);
        return io_reactor_shutdown();
    }
    if (sync_err != 0) {
        lean_dec(promise);
        return io_errno(sync_err);
    }
    if (pending) {
        wake_reactor();
    } else {
        resolve_errno(promise_err, promise);
    }
    return lean_io_result_mk_ok(promise);
}

/* Domino.Internal.Pipe.send (pipe : @& Pipe) (data : Array ByteArray) : IO (IO.Promise (Except IO.Error Unit)) */
LEAN_EXPORT lean_obj_res domino_pipe_send(b_lean_obj_arg socket, lean_obj_arg data) {
    domino_pipe * p = to_pipe(socket);
    size_t count = lean_array_size(data);

    if (count == 0) {
        lean_dec(data);
        int err = 0;
        bool reactor_stopped = false;
        pthread_mutex_lock(&g_reactor_mutex);
        if (p->closed) {
            err = EBADF;
        } else if (g_reactor_state != REACTOR_RUNNING) {
            reactor_stopped = true;
        }
        pthread_mutex_unlock(&g_reactor_mutex);
        if (reactor_stopped) {
            return io_reactor_shutdown();
        }
        if (err != 0) {
            return io_errno(err);
        }
        lean_object * promise = mk_mt_promise();
        resolve_errno(0, promise);
        return lean_io_result_mk_ok(promise);
    }

    if (count > UINT_MAX) {
        lean_dec(data);
        return io_invalid_argument("too many buffers to send");
    }
    for (size_t i = 0; i < count; i++) {
        if (lean_sarray_size(lean_array_get_core(data, i)) > UINT_MAX) {
            lean_dec(data);
            return io_invalid_argument("buffer to send must be smaller than 4 GiB");
        }
    }

    write_req * req = calloc(1, sizeof(write_req));
    if (req == NULL) {
        lean_dec(data);
        return io_errno(ENOMEM);
    }
    lean_mark_mt(data);
    lean_object * promise = mk_mt_promise();
    lean_inc(promise);
    req->data = data;
    req->promise = promise;
    req->count = count;

    int err = 0;
    bool reactor_stopped = false;
    pthread_mutex_lock(&g_reactor_mutex);
    if (p->closed) {
        err = EBADF;
    } else if (g_reactor_state != REACTOR_RUNNING) {
        reactor_stopped = true;
    } else if (!p->connected && !p->connecting) {
        err = ENOTCONN;
    } else if (p->shutdown_requested) {
        err = EPIPE;
    } else {
        if (p->write_tail != NULL) {
            p->write_tail->next = req;
        } else {
            p->write_head = req;
        }
        p->write_tail = req;
        lean_object * unused = NULL;
        reactor_sync_pipe(p, socket, &unused);
    }
    pthread_mutex_unlock(&g_reactor_mutex);

    if (reactor_stopped || err != 0) {
        lean_dec(req->promise);
        lean_dec(req->data);
        free(req);
        lean_dec(promise);
        return reactor_stopped ? io_reactor_shutdown() : io_errno(err);
    }

    wake_reactor();
    return lean_io_result_mk_ok(promise);
}

/* Domino.Internal.Pipe.recv? (pipe : @& Pipe) (size : UInt64) : IO (IO.Promise (Except IO.Error (Option ByteArray))) */
LEAN_EXPORT lean_obj_res domino_pipe_recv(b_lean_obj_arg socket, uint64_t size) {
    domino_pipe * p = to_pipe(socket);

    lean_object * size_err = recv_size_error(size);
    if (size_err != NULL) {
        return size_err;
    }

    lean_object * promise = mk_mt_promise();
    int err = 0;
    bool reactor_stopped = false;

    pthread_mutex_lock(&g_reactor_mutex);
    if (p->closed) {
        err = EBADF;
    } else if (g_reactor_state != REACTOR_RUNNING) {
        reactor_stopped = true;
    } else if (!p->connected && !p->connecting) {
        err = ENOTCONN;
    } else if (p->read_promise != NULL) {
        err = EALREADY;
    } else {
        lean_inc(promise);
        p->read_kind = READ_DATA;
        p->read_promise = promise;
        p->read_max_size = (size_t)size;
        lean_object * unused = NULL;
        reactor_sync_pipe(p, socket, &unused);
    }
    pthread_mutex_unlock(&g_reactor_mutex);

    if (reactor_stopped) {
        lean_dec(promise);
        return io_reactor_shutdown();
    }
    if (err != 0) {
        lean_dec(promise);
        return io_errno(err);
    }

    wake_reactor();
    return lean_io_result_mk_ok(promise);
}

/* Domino.Internal.Pipe.waitReadable (pipe : @& Pipe) : IO (IO.Promise (Except IO.Error Bool)) */
LEAN_EXPORT lean_obj_res domino_pipe_wait_readable(b_lean_obj_arg socket) {
    domino_pipe * p = to_pipe(socket);

    lean_object * promise = mk_mt_promise();
    int sync_err = 0;
    bool reactor_stopped = false;
    int immediate_err = 0;
    bool immediate = false;
    bool has_data = false;

    pthread_mutex_lock(&g_reactor_mutex);
    if (p->closed) {
        sync_err = EBADF;
    } else if (g_reactor_state != REACTOR_RUNNING) {
        reactor_stopped = true;
    } else if (!p->connected && !p->connecting) {
        sync_err = ENOTCONN;
    } else if (p->read_promise != NULL) {
        sync_err = EALREADY;
    } else if (p->connecting) {
        lean_inc(promise);
        p->read_kind = READ_WAIT;
        p->read_promise = promise;
        lean_object * unused = NULL;
        reactor_sync_pipe(p, socket, &unused);
    } else {
        uint8_t byte;
        ssize_t n;
        do {
            n = recv(p->fd, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
        } while (n < 0 && errno == EINTR);

        if (n >= 0) {
            immediate = true;
            has_data = (n > 0);
        } else {
            int rerr = errno;
            if (is_wouldblock(rerr)) {
                lean_inc(promise);
                p->read_kind = READ_WAIT;
                p->read_promise = promise;
                lean_object * unused = NULL;
                reactor_sync_pipe(p, socket, &unused);
            } else {
                immediate = true;
                immediate_err = rerr;
            }
        }
    }
    pthread_mutex_unlock(&g_reactor_mutex);

    if (reactor_stopped) {
        lean_dec(promise);
        return io_reactor_shutdown();
    }
    if (sync_err != 0) {
        lean_dec(promise);
        return io_errno(sync_err);
    }

    if (immediate) {
        if (immediate_err != 0) {
            resolve(mk_except_err(lean_decode_io_error(immediate_err, NULL)), promise);
        } else {
            resolve(mk_except_ok(lean_box(has_data ? 1 : 0)), promise);
        }
    } else {
        wake_reactor();
    }
    return lean_io_result_mk_ok(promise);
}

/* Domino.Internal.Pipe.cancelRecv (pipe : @& Pipe) : IO Unit */
LEAN_EXPORT lean_obj_res domino_pipe_cancel_recv(b_lean_obj_arg socket) {
    domino_pipe * p = to_pipe(socket);

    lean_object * promise = NULL;
    lean_object * dec_self = NULL;

    pthread_mutex_lock(&g_reactor_mutex);
    if (p->read_promise != NULL) {
        promise = p->read_promise;
        p->read_promise = NULL;
        p->read_kind = READ_NONE;
        reactor_sync_pipe(p, socket, &dec_self);
    }
    pthread_mutex_unlock(&g_reactor_mutex);

    if (promise != NULL) {
        wake_reactor();
        /* Dropping the promise resolves its `result?` to `none`. */
        lean_dec(promise);
    }
    dec_opt(dec_self);
    return lean_io_result_mk_ok(lean_box(0));
}

/* =========================================================================
 * Bind, listen, accept
 * ========================================================================= */

/* Domino.Internal.Pipe.bind (pipe : @& Pipe) (path : @& String) : IO Unit */
LEAN_EXPORT lean_obj_res domino_pipe_bind(b_lean_obj_arg socket, b_lean_obj_arg path) {
    domino_pipe * p = to_pipe(socket);

    struct sockaddr_un sa;
    socklen_t salen;
    size_t len;
    int err = make_sockaddr(path, &sa, &salen, &len);
    if (err != 0) {
        return io_errno(err);
    }

    char * path_copy = copy_cstr(lean_string_cstr(path), len);
    if (path_copy == NULL) {
        return io_errno(ENOMEM);
    }

    bool reactor_stopped = false;
    pthread_mutex_lock(&g_reactor_mutex);
    if (p->closed) {
        err = EBADF;
    } else if (g_reactor_state != REACTOR_RUNNING) {
        reactor_stopped = true;
    } else if (p->bound_path != NULL) {
        err = EINVAL;
    } else if (bind(p->fd, (struct sockaddr *)&sa, salen) < 0) {
        err = errno;
    } else {
        p->bound_path = path_copy;
        path_copy = NULL;
    }
    pthread_mutex_unlock(&g_reactor_mutex);

    free(path_copy);
    if (reactor_stopped) {
        return io_reactor_shutdown();
    }
    if (err != 0) {
        return io_errno(err);
    }
    return lean_io_result_mk_ok(lean_box(0));
}

/* Domino.Internal.Pipe.listen (pipe : @& Pipe) (backlog : UInt32) : IO Unit */
LEAN_EXPORT lean_obj_res domino_pipe_listen(b_lean_obj_arg socket, uint32_t backlog) {
    domino_pipe * p = to_pipe(socket);
    int err = 0;
    bool reactor_stopped = false;

    pthread_mutex_lock(&g_reactor_mutex);
    if (p->closed) {
        err = EBADF;
    } else if (g_reactor_state != REACTOR_RUNNING) {
        reactor_stopped = true;
    } else if (listen(p->fd, backlog > INT_MAX ? INT_MAX : (int)backlog) < 0) {
        err = errno;
    } else {
        p->listening = true;
    }
    pthread_mutex_unlock(&g_reactor_mutex);

    if (reactor_stopped) {
        return io_reactor_shutdown();
    }
    if (err != 0) {
        return io_errno(err);
    }
    return lean_io_result_mk_ok(lean_box(0));
}

enum accept_check { ACCEPT_OK, ACCEPT_CLOSED, ACCEPT_SHUTDOWN, ACCEPT_PENDING, ACCEPT_NOT_LISTENING };

static enum accept_check check_accept(domino_pipe const * p) {
    if (p->closed) return ACCEPT_CLOSED;
    if (g_reactor_state != REACTOR_RUNNING) return ACCEPT_SHUTDOWN;
    if (p->accept_promise != NULL) return ACCEPT_PENDING;
    if (!p->listening) return ACCEPT_NOT_LISTENING;
    return ACCEPT_OK;
}

static lean_obj_res accept_check_error(enum accept_check check) {
    switch (check) {
    case ACCEPT_CLOSED: return io_errno(EBADF);
    case ACCEPT_SHUTDOWN: return io_reactor_shutdown();
    case ACCEPT_PENDING: return io_other_error(EALREADY, "parallel accept is not allowed");
    case ACCEPT_NOT_LISTENING: return io_invalid_argument("socket is not listening");
    default: return NULL;
    }
}

/* Domino.Internal.Pipe.accept (pipe : @& Pipe) : IO (IO.Promise (Except IO.Error Pipe)) */
LEAN_EXPORT lean_obj_res domino_pipe_accept(b_lean_obj_arg socket) {
    domino_pipe * p = to_pipe(socket);

    lean_object * promise = mk_mt_promise();
    enum accept_check check;
    int cfd = -1;
    int err = 0;
    bool pending = false;

    pthread_mutex_lock(&g_reactor_mutex);
    check = check_accept(p);
    if (check == ACCEPT_OK) {
        cfd = accept_unix_socket(p->fd, &err);
        if (cfd < 0 && is_wouldblock(err)) {
            lean_inc(promise);
            p->accept_kind = ACCEPT_CONN;
            p->accept_promise = promise;
            lean_object * unused = NULL;
            reactor_sync_pipe(p, socket, &unused);
            pending = true;
        }
    }
    pthread_mutex_unlock(&g_reactor_mutex);

    if (check != ACCEPT_OK) {
        lean_dec(promise);
        return accept_check_error(check);
    }

    if (pending) {
        wake_reactor();
    } else if (cfd >= 0) {
        int mk_err = 0;
        lean_object * client = pipe_make_with_fd(cfd, true, &mk_err);
        if (client != NULL) {
            resolve(mk_except_ok(client), promise);
        } else {
            close(cfd);
            resolve(mk_except_err(lean_decode_io_error(mk_err, NULL)), promise);
        }
    } else {
        resolve(mk_except_err(lean_decode_io_error(err, NULL)), promise);
    }
    return lean_io_result_mk_ok(promise);
}

/* Domino.Internal.Pipe.tryAccept (pipe : @& Pipe) : IO (Except IO.Error (Option Pipe)) */
LEAN_EXPORT lean_obj_res domino_pipe_try_accept(b_lean_obj_arg socket) {
    domino_pipe * p = to_pipe(socket);

    enum accept_check check;
    int cfd = -1;
    int err = 0;

    pthread_mutex_lock(&g_reactor_mutex);
    check = check_accept(p);
    if (check == ACCEPT_OK) {
        cfd = accept_unix_socket(p->fd, &err);
    }
    pthread_mutex_unlock(&g_reactor_mutex);

    if (check != ACCEPT_OK) {
        return accept_check_error(check);
    }
    if (cfd >= 0) {
        int mk_err = 0;
        lean_object * client = pipe_make_with_fd(cfd, true, &mk_err);
        if (client == NULL) {
            close(cfd);
            return io_errno(mk_err);
        }
        return lean_io_result_mk_ok(mk_except_ok(mk_option_some(client)));
    }
    if (is_wouldblock(err)) {
        return lean_io_result_mk_ok(mk_except_ok(mk_option_none()));
    }
    return io_errno(err);
}

/* Domino.Internal.Pipe.waitAcceptable (pipe : @& Pipe) : IO (IO.Promise (Except IO.Error Unit)) */
LEAN_EXPORT lean_obj_res domino_pipe_wait_acceptable(b_lean_obj_arg socket) {
    domino_pipe * p = to_pipe(socket);

    lean_object * promise = mk_mt_promise();
    enum accept_check check;
    bool ready = false;

    pthread_mutex_lock(&g_reactor_mutex);
    check = check_accept(p);
    if (check == ACCEPT_OK) {
        struct pollfd pfd = { .fd = p->fd, .events = POLLIN, .revents = 0 };
        int pr;
        do {
            pr = poll(&pfd, 1, 0);
        } while (pr < 0 && errno == EINTR);

        if (pr > 0 && (pfd.revents & (POLLIN | POLLERR | POLLHUP))) {
            ready = true;
        } else {
            lean_inc(promise);
            p->accept_kind = ACCEPT_WAIT;
            p->accept_promise = promise;
            lean_object * unused = NULL;
            reactor_sync_pipe(p, socket, &unused);
        }
    }
    pthread_mutex_unlock(&g_reactor_mutex);

    if (check != ACCEPT_OK) {
        lean_dec(promise);
        if (check == ACCEPT_PENDING) {
            return io_errno(EALREADY);
        }
        return accept_check_error(check);
    }
    if (ready) {
        resolve_errno(0, promise);
    } else {
        wake_reactor();
    }
    return lean_io_result_mk_ok(promise);
}

/* Domino.Internal.Pipe.cancelAccept (pipe : @& Pipe) : IO Unit */
LEAN_EXPORT lean_obj_res domino_pipe_cancel_accept(b_lean_obj_arg socket) {
    domino_pipe * p = to_pipe(socket);

    lean_object * promise = NULL;
    lean_object * dec_self = NULL;

    pthread_mutex_lock(&g_reactor_mutex);
    if (p->accept_promise != NULL) {
        promise = p->accept_promise;
        p->accept_promise = NULL;
        p->accept_kind = ACCEPT_NONE;
        reactor_sync_pipe(p, socket, &dec_self);
    }
    pthread_mutex_unlock(&g_reactor_mutex);

    if (promise != NULL) {
        wake_reactor();
        lean_dec(promise);
    }
    dec_opt(dec_self);
    return lean_io_result_mk_ok(lean_box(0));
}

/* =========================================================================
 * Shutdown and close
 * ========================================================================= */

/* Domino.Internal.Pipe.shutdown (pipe : @& Pipe) : IO (IO.Promise (Except IO.Error Unit)) */
LEAN_EXPORT lean_obj_res domino_pipe_shutdown(b_lean_obj_arg socket) {
    domino_pipe * p = to_pipe(socket);

    lean_object * promise = mk_mt_promise();
    int sync_err = 0;
    bool reactor_stopped = false;
    bool already = false;
    bool pending = false;
    int shut_err = 0;

    pthread_mutex_lock(&g_reactor_mutex);
    if (p->closed) {
        sync_err = EBADF;
    } else if (g_reactor_state != REACTOR_RUNNING) {
        reactor_stopped = true;
    } else if (!p->connected && !p->connecting) {
        sync_err = ENOTCONN;
    } else if (p->shutdown_requested) {
        already = true;
    } else if (p->connecting || p->write_head != NULL) {
        p->shutdown_requested = true;
        lean_inc(promise);
        p->shutdown_promise = promise;
        lean_object * unused = NULL;
        reactor_sync_pipe(p, socket, &unused);
        pending = true;
    } else {
        if (shutdown(p->fd, SHUT_WR) < 0) {
            shut_err = errno;
        } else {
            p->shutdown_requested = true;
        }
    }
    pthread_mutex_unlock(&g_reactor_mutex);

    if (reactor_stopped) {
        lean_dec(promise);
        return io_reactor_shutdown();
    }
    if (already) {
        lean_dec(promise);
        return io_other_error(EALREADY, "shutdown already requested");
    }
    if (sync_err != 0) {
        lean_dec(promise);
        return io_errno(sync_err);
    }
    if (pending) {
        wake_reactor();
    } else {
        resolve_errno(shut_err, promise);
    }
    return lean_io_result_mk_ok(promise);
}

/* Domino.Internal.Pipe.close (pipe : @& Pipe) : IO Unit */
LEAN_EXPORT lean_obj_res domino_pipe_close(b_lean_obj_arg socket) {
    domino_pipe * p = to_pipe(socket);

    lean_object * connect_p = NULL;
    lean_object * read_p = NULL;
    lean_object * accept_p = NULL;
    lean_object * shutdown_p = NULL;
    lean_object * dec_self = NULL;
    write_req * writes = NULL;
    int fd = -1;
    char * bound_path = NULL;

    pthread_mutex_lock(&g_reactor_mutex);
    if (p->closed) {
        while (!p->closed_done) {
            pthread_cond_wait(&g_poll_done_cond, &g_reactor_mutex);
        }
        pthread_mutex_unlock(&g_reactor_mutex);
        return lean_io_result_mk_ok(lean_box(0));
    }
    p->closed = true;

    if (p->connecting) {
        p->connecting = false;
        connect_p = p->connect_promise;
        p->connect_promise = NULL;
    }
    if (p->read_promise != NULL) {
        read_p = p->read_promise;
        p->read_promise = NULL;
        p->read_kind = READ_NONE;
    }
    if (p->accept_promise != NULL) {
        accept_p = p->accept_promise;
        p->accept_promise = NULL;
        p->accept_kind = ACCEPT_NONE;
    }
    writes = p->write_head;
    p->write_head = NULL;
    p->write_tail = NULL;
    if (p->shutdown_promise != NULL) {
        shutdown_p = p->shutdown_promise;
        p->shutdown_promise = NULL;
    }

    reactor_sync_pipe(p, socket, &dec_self);

    fd = p->fd;
    p->fd = -1;
    bound_path = p->bound_path;
    p->bound_path = NULL;

    /* Never close an fd while the reactor is blocked inside poll(2) watching it.
     * Waking the self-pipe immediately ends poll(2) and clears `p->polled`. */
    if (!t_on_reactor_thread && g_in_poll && p->polled) {
        wake_reactor();
        while (g_in_poll && p->polled) {
            pthread_cond_wait(&g_poll_done_cond, &g_reactor_mutex);
        }
    }
    pthread_mutex_unlock(&g_reactor_mutex);

    /* Unlink before closing so another listener cannot bind the path before unlink. */
    if (bound_path != NULL) {
        unlink(bound_path);
        free(bound_path);
    }
    if (fd >= 0) {
        close(fd);
    }

    pthread_mutex_lock(&g_reactor_mutex);
    p->closed_done = true;
    pthread_cond_broadcast(&g_poll_done_cond);
    pthread_mutex_unlock(&g_reactor_mutex);

    if (connect_p != NULL) {
        resolve_errno(ECANCELED, connect_p);
        lean_dec(connect_p);
    }
    if (read_p != NULL) {
        resolve_errno(ECANCELED, read_p);
        lean_dec(read_p);
    }
    if (accept_p != NULL) {
        resolve_errno(ECANCELED, accept_p);
        lean_dec(accept_p);
    }
    while (writes != NULL) {
        write_req * w = writes;
        writes = w->next;
        resolve_errno(ECANCELED, w->promise);
        lean_dec(w->promise);
        lean_dec(w->data);
        free(w);
    }
    if (shutdown_p != NULL) {
        resolve_errno(ECANCELED, shutdown_p);
        lean_dec(shutdown_p);
    }
    dec_opt(dec_self);
    return lean_io_result_mk_ok(lean_box(0));
}

/* =========================================================================
 * Names
 * ========================================================================= */

typedef int (*sockname_fn)(int, struct sockaddr *, socklen_t *);

static lean_obj_res pipe_name(b_lean_obj_arg socket, sockname_fn fn) {
    domino_pipe * p = to_pipe(socket);

    union {
        struct sockaddr sa;
        struct sockaddr_un un;
        struct sockaddr_storage storage;
        char bytes[DOMINO_SOCKADDR_BUF_SIZE];
    } addr;
    memset(&addr, 0, sizeof(addr));
    socklen_t cap = (socklen_t)sizeof(addr);
    socklen_t len = cap;
    int err = 0;

    pthread_mutex_lock(&g_reactor_mutex);
    if (p->closed) {
        err = EBADF;
    } else if (fn(p->fd, &addr.sa, &len) < 0) {
        err = errno;
    } else if (len > cap) {
        err = ENAMETOOLONG;
    }
    pthread_mutex_unlock(&g_reactor_mutex);

    if (err != 0) {
        return io_errno(err);
    }
    return lean_io_result_mk_ok(extract_unix_path(addr.bytes, len));
}

/* Domino.Internal.Pipe.getPeerName (pipe : @& Pipe) : IO (Option String) */
LEAN_EXPORT lean_obj_res domino_pipe_getpeername(b_lean_obj_arg socket) {
    return pipe_name(socket, getpeername);
}

/* Domino.Internal.Pipe.getSockName (pipe : @& Pipe) : IO (Option String) */
LEAN_EXPORT lean_obj_res domino_pipe_getsockname(b_lean_obj_arg socket) {
    return pipe_name(socket, getsockname);
}
