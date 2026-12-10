/*
 * Unix domain stream sockets for Lean, on the Lean runtime's libuv event loop.
 *
 * The socket operations are a port of the runtime's `src/runtime/uv/tcp.cpp`
 * (Lean 4, Apache 2.0) to `uv_pipe_t`. The runtime guards every libuv call
 * with a lock on its loop, `lean::global_ev`, which is internal to the
 * runtime. This file replaces that lock with its own, described below.
 */

#include <lean/lean.h>
#include <uv.h>

#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#if defined(_WIN32)
#error "domino does not support Windows"
#endif

/* Exported by the runtime, but not declared in `lean.h`. */
LEAN_EXPORT lean_obj_res lean_io_promise_new(void);
LEAN_EXPORT lean_obj_res lean_io_promise_resolve(lean_obj_arg value, b_lean_obj_arg promise);

/* =========================================================================
 * The loop lock
 *
 * libuv is not thread-safe. The runtime runs its loop, `uv_default_loop()`, on
 * a thread of its own, and serialises libuv calls with a mutex that the loop
 * thread holds while it runs `uv_run`. That mutex is internal, so this file
 * cannot take it. Instead it takes the loop thread itself:
 *
 * - Once, on the loop thread, `domino_attach_on_loop` initialises `g_async`, a
 *   `uv_async_t` on the runtime's loop. Lean code gets there with a
 *   `(sync := true)` continuation on a timer promise, which runs inline in the
 *   timer callback (see `Domino/Internal/Attach.lean`).
 *
 * - `loop_enter` queues a request and wakes `g_async`. Its callback, `drain`,
 *   runs on the loop thread with the runtime's mutex held. It grants the
 *   request and waits until the requester calls `loop_exit`. While it waits,
 *   no other thread can touch libuv: the runtime's own callers wait for its
 *   mutex, and other callers here wait in the queue. That is the same
 *   exclusion the runtime's lock gives, so the requester may call libuv.
 *
 * - On the loop thread, in libuv callbacks and in the continuations they run
 *   inline, the runtime's mutex is already held, so `loop_enter` does nothing.
 *
 * While a request holds the loop, the loop thread also holds the runtime's
 * mutex. The requester must therefore not call anything that may take that
 * mutex: no runtime libuv binding, and no `lean_dec` or promise resolution,
 * since either can run finalizers or continuations. Like `tcp.cpp`, the
 * functions below release references and resolve promises after
 * `loop_exit`.
 *
 * Finalizers may run on any thread, including one that holds the runtime's
 * mutex, so they never wait for the loop. They queue a task for `drain` to
 * run instead.
 * ========================================================================= */

typedef struct domino_work {
    struct domino_work * next;
    /* A task to run on the loop thread, or `NULL` for a `loop_enter` request. */
    void (*fn)(void *);
    void * arg;
    /* For a request: set when `drain` grants it. On the requester's stack. */
    bool * granted;
} domino_work;

static uv_async_t g_async;
static atomic_bool g_attached;
static atomic_uint_fast64_t g_generation;
static atomic_uint_fast64_t g_armed;

static pthread_mutex_t g_queue_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_queue_cond = PTHREAD_COND_INITIALIZER;
static domino_work * g_queue_head;
static domino_work * g_queue_tail;
/* Whether the request `drain` last granted has called `loop_exit`. */
static bool g_released;

static _Thread_local bool t_on_loop_thread;
/* How many times this thread has entered the loop without exiting it. */
static _Thread_local unsigned t_loop_depth;

static void queue_push(domino_work * w) {
    w->next = NULL;
    if (g_queue_tail != NULL) {
        g_queue_tail->next = w;
    } else {
        g_queue_head = w;
    }
    g_queue_tail = w;
}

static void drain(uv_async_t * handle) {
    (void)handle;
    for (;;) {
        pthread_mutex_lock(&g_queue_mutex);
        domino_work * w = g_queue_head;
        if (w == NULL) {
            pthread_mutex_unlock(&g_queue_mutex);
            return;
        }
        g_queue_head = w->next;
        if (g_queue_head == NULL) {
            g_queue_tail = NULL;
        }

        if (w->fn == NULL) {
            /* `w` lives on the requester's stack: it may be gone once granted. */
            g_released = false;
            *w->granted = true;
            pthread_cond_broadcast(&g_queue_cond);
            while (!g_released) {
                pthread_cond_wait(&g_queue_cond, &g_queue_mutex);
            }
            pthread_mutex_unlock(&g_queue_mutex);
        } else {
            pthread_mutex_unlock(&g_queue_mutex);
            w->fn(w->arg);
            free(w);
        }
    }
}

static void loop_enter(void) {
    if (t_on_loop_thread || t_loop_depth++ > 0) {
        return;
    }

    bool granted = false;
    domino_work w = { .fn = NULL, .arg = NULL, .granted = &granted };

    pthread_mutex_lock(&g_queue_mutex);
    queue_push(&w);
    pthread_mutex_unlock(&g_queue_mutex);

    uv_async_send(&g_async);

    pthread_mutex_lock(&g_queue_mutex);
    while (!granted) {
        pthread_cond_wait(&g_queue_cond, &g_queue_mutex);
    }
    pthread_mutex_unlock(&g_queue_mutex);
}

static void loop_exit(void) {
    if (t_on_loop_thread || --t_loop_depth > 0) {
        return;
    }

    pthread_mutex_lock(&g_queue_mutex);
    g_released = true;
    pthread_cond_broadcast(&g_queue_cond);
    pthread_mutex_unlock(&g_queue_mutex);
}

/* Runs `fn(arg)` on the loop thread without waiting for it. `false` if out of memory. */
static bool loop_post(void (*fn)(void *), void * arg) {
    if (t_on_loop_thread) {
        fn(arg);
        return true;
    }

    domino_work * w = malloc(sizeof(domino_work));
    if (w == NULL) {
        return false;
    }
    w->fn = fn;
    w->arg = arg;
    w->granted = NULL;

    pthread_mutex_lock(&g_queue_mutex);
    queue_push(w);
    pthread_mutex_unlock(&g_queue_mutex);

    uv_async_send(&g_async);
    return true;
}

/* =========================================================================
 * Lean helpers (ports of the runtime's `util.h` and `buffer.h`)
 * ========================================================================= */

static lean_obj_res io_uv_error(int code) {
    return lean_io_result_mk_error(lean_decode_uv_error(code, NULL));
}

static lean_obj_res io_invalid_argument(char const * msg) {
    return lean_io_result_mk_error(lean_mk_io_error_invalid_argument(EINVAL, lean_mk_string(msg)));
}

static lean_obj_res io_other_error(int code, char const * msg) {
    return lean_io_result_mk_error(lean_mk_io_error_other_error((uint32_t)code, lean_mk_string(msg)));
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

/* The loop thread resolves and releases the promise, so its refcount has to be atomic. */
static lean_obj_res mk_mt_promise(void) {
    lean_object * promise = lean_io_promise_new();
    lean_mark_mt(promise);
    return promise;
}

static void resolve(lean_obj_arg value, b_lean_obj_arg promise) {
    lean_dec(lean_io_promise_resolve(value, promise));
}

/* Resolves `promise` with `.ok ()` if `status` is zero, and with the libuv error otherwise. */
static void resolve_with_code(int status, b_lean_obj_arg promise) {
    resolve(status == 0 ? mk_except_ok(lean_box(0))
                        : mk_except_err(lean_decode_uv_error(status, NULL)),
            promise);
}

static void dec_opt(lean_object * o) {
    if (o != NULL) {
        lean_dec(o);
    }
}

/* `NULL` if `size` is a valid receive buffer size, and otherwise the error to return. */
static lean_obj_res recv_size_error(uint64_t size) {
    if (size == 0) {
        return io_invalid_argument("receive buffer size must be positive");
    }
    if (size > UINT_MAX) {
        return io_invalid_argument("receive buffer size must be smaller than 4 GiB");
    }
    return NULL;
}

/* Sets the size of a receive buffer to the `nread` bytes it received, moving a
 * read that fills less than half of it into a buffer of its own size. */
static lean_object * fit_read_buffer(lean_object * byte_array, size_t nread) {
    if (nread * 2 >= lean_sarray_capacity(byte_array)) {
        lean_sarray_set_size(byte_array, nread);
        return byte_array;
    }

    lean_object * fitted = lean_alloc_sarray(1, nread, nread);
    memcpy(lean_sarray_cptr(fitted), lean_sarray_cptr(byte_array), nread);
    lean_dec(byte_array);
    return fitted;
}

/* Checks a socket path and returns its length, or a negative libuv error. A
 * path with a NUL byte is rejected: libuv would truncate it, or on Linux read
 * a leading NUL as the abstract namespace. */
static int check_path(b_lean_obj_arg path, size_t * len) {
    size_t n = lean_string_size(path) - 1;
    if (n == 0 || memchr(lean_string_cstr(path), 0, n) != NULL) {
        return UV_EINVAL;
    }
    *len = n;
    return 0;
}

/* =========================================================================
 * Attaching to the runtime's loop
 * ========================================================================= */

static lean_external_class * g_pipe_class;
static void pipe_finalizer(void * ptr);
static void pipe_foreach(void * ptr, b_lean_obj_arg f);

/* Domino.Internal.Attach.attached : BaseIO Bool */
LEAN_EXPORT uint8_t domino_attached(void) {
    return atomic_load(&g_attached);
}

/* Domino.Internal.Attach.nextGeneration : BaseIO UInt64 */
LEAN_EXPORT uint64_t domino_attach_next_generation(void) {
    return atomic_fetch_add(&g_generation, 1) + 1;
}

/* Domino.Internal.Attach.arm (gen : UInt64) : BaseIO Unit */
LEAN_EXPORT lean_obj_res domino_attach_arm(uint64_t gen) {
    atomic_store(&g_armed, gen);
    return lean_box(0);
}

/*
 * Domino.Internal.Attach.attachOnLoop (gen : UInt64) : IO Bool
 *
 * Called from a `(sync := true)` continuation on the timer promise of attempt
 * `gen`. That continuation runs on the loop thread, inside the timer callback,
 * unless the promise was already resolved when it was attached. Then it runs
 * inline in the attaching thread, before `arm gen` returns. So if `gen` is
 * armed, this is the loop thread. Otherwise this returns `false`, and the
 * caller tries again.
 */
LEAN_EXPORT lean_obj_res domino_attach_on_loop(uint64_t gen) {
    if (atomic_load(&g_attached)) {
        return lean_io_result_mk_ok(lean_box(1));
    }

    if (atomic_load(&g_armed) != gen) {
        return lean_io_result_mk_ok(lean_box(0));
    }

    /* libuv keeps its ABI within a major version, and these headers must not
     * be newer than the library they are used with. */
    unsigned runtime = uv_version();
    if ((runtime >> 16) != UV_VERSION_MAJOR || runtime < (unsigned)UV_VERSION_HEX) {
        return io_other_error(0, "domino: the Lean runtime's libuv version does not match the vendored libuv headers");
    }

    /* The runtime's loop always has work: its own wake-up handle. A loop with
     * none is a second copy of libuv, linked into this shim's library, whose
     * loop no thread runs. */
    if (!uv_loop_alive(uv_default_loop())) {
        return io_other_error(0, "domino: the shim is linked against its own copy of libuv instead of the Lean runtime's");
    }

    g_pipe_class = lean_register_external_class(pipe_finalizer, pipe_foreach);

    int result = uv_async_init(uv_default_loop(), &g_async, drain);
    if (result != 0) {
        return io_uv_error(result);
    }
    /* Not counted as work of the loop, like the runtime's own wake-up handle. */
    uv_unref((uv_handle_t *)&g_async);

    t_on_loop_thread = true;
    atomic_store(&g_attached, true);
    return lean_io_result_mk_ok(lean_box(1));
}

/* =========================================================================
 * Pipe objects
 * ========================================================================= */

/* An operation in flight on a pipe: its promise and an optional payload. The
 * loop holds a reference to the pipe exactly while `promise` is set. */
typedef struct {
    lean_object * promise;
    lean_object * payload;
} pending_op;

static bool op_pending(pending_op const * op) {
    return op->promise != NULL;
}

static pending_op op_take(pending_op * op) {
    pending_op r = *op;
    op->promise = NULL;
    op->payload = NULL;
    return r;
}

static void op_release(pending_op op) {
    dec_opt(op.promise);
    dec_opt(op.payload);
}

typedef struct {
    uv_pipe_t   uv;
    pending_op  read;                 /* `recv?` (payload: the buffer) or `waitReadable` (none). */
    pending_op  accept;               /* `accept` (payload: the client) or `waitAcceptable` (none). */
    lean_object * promise_shutdown;   /* The pending `shutdown`. */
    bool        shutdown_requested;   /* Whether `uv_shutdown` was already requested. */
    bool        listening;            /* Whether `uv_listen` succeeded. */
    bool        closed;               /* Whether `close` closed the handle. Every later operation fails. */
    unsigned    pending_connections;  /* Connections reported by the listen callback and not yet accepted. */
    char *      bound_path;           /* The path `bind` created, removed on close. */
    dev_t       bound_dev;            /* The socket file `bind` created, so that a file someone */
    ino_t       bound_ino;            /*   else put at the path later is not removed. */
} domino_pipe;

static domino_pipe * to_pipe(b_lean_obj_arg o) {
    return (domino_pipe *)lean_get_external_data(o);
}

static void pipe_foreach(void * ptr, b_lean_obj_arg f) {
    domino_pipe * p = (domino_pipe *)ptr;
    lean_object * refs[] = {
        p->read.promise, p->read.payload, p->accept.promise, p->accept.payload, p->promise_shutdown
    };
    for (size_t i = 0; i < sizeof(refs) / sizeof(refs[0]); i++) {
        if (refs[i] != NULL) {
            lean_inc(f);
            lean_inc(refs[i]);
            lean_dec(lean_apply_1(f, refs[i]));
        }
    }
}

/* Removes the socket file `p` bound, unless something else replaced it. */
static void unlink_bound_path(domino_pipe * p) {
    if (p->bound_path == NULL) {
        return;
    }
    struct stat st;
    if (stat(p->bound_path, &st) == 0 && S_ISSOCK(st.st_mode) &&
        st.st_dev == p->bound_dev && st.st_ino == p->bound_ino) {
        unlink(p->bound_path);
    }
    free(p->bound_path);
    p->bound_path = NULL;
}

static void pipe_free(domino_pipe * p) {
    free(p->bound_path);
    free(p);
}

static void close_freed_pipe_cb(uv_handle_t * handle) {
    pipe_free((domino_pipe *)handle->data);
}

/* Runs on the loop thread for a pipe whose Lean object was freed before `close`. */
static void close_freed_pipe(void * arg) {
    domino_pipe * p = (domino_pipe *)arg;
    unlink_bound_path(p);
    /* No callback reads `data` as the Lean object after `uv_close`. */
    p->uv.data = p;
    uv_close((uv_handle_t *)&p->uv, close_freed_pipe_cb);
}

static void pipe_finalizer(void * ptr) {
    domino_pipe * p = (domino_pipe *)ptr;

    /* `close` held the pipe until its close callback, so the handle is already fully closed. */
    if (p->closed) {
        pipe_free(p);
        return;
    }

    /* A finalizer may run on a thread that holds the runtime's mutex, so it
     * must not wait for the loop. Without memory to queue the close, leak the
     * handle rather than touch the loop from here. */
    (void)loop_post(close_freed_pipe, p);
}

/* Creates a pipe. Must be called with the loop held. */
static lean_obj_res pipe_make(int * error) {
    domino_pipe * p = calloc(1, sizeof(domino_pipe));
    if (p == NULL) {
        *error = UV_ENOMEM;
        return NULL;
    }

    int result = uv_pipe_init(uv_default_loop(), &p->uv, 0);
    if (result != 0) {
        free(p);
        *error = result;
        return NULL;
    }

    lean_object * obj = lean_alloc_external(g_pipe_class, p);
    lean_mark_mt(obj);
    p->uv.data = obj;
    return obj;
}

/* Domino.Internal.Pipe.newRaw : IO Pipe */
LEAN_EXPORT lean_obj_res domino_pipe_new(void) {
    if (!atomic_load(&g_attached)) {
        return io_other_error(0, "domino: not attached to the event loop");
    }

    int error = 0;
    loop_enter();
    lean_object * obj = pipe_make(&error);
    loop_exit();

    if (obj == NULL) {
        return io_uv_error(error);
    }
    return lean_io_result_mk_ok(obj);
}

/* =========================================================================
 * Connect, send, receive
 * ========================================================================= */

typedef struct {
    uv_connect_t uv;
    lean_object * promise;
    lean_object * socket;
} connect_req;

static void on_connect(uv_connect_t * uv, int status) {
    connect_req * req = (connect_req *)uv->data;
    resolve_with_code(status, req->promise);
    lean_dec(req->promise);
    lean_dec(req->socket);
    free(req);
}

/* Domino.Internal.Pipe.connect (pipe : @& Pipe) (path : @& String) : IO (IO.Promise (Except IO.Error Unit)) */
LEAN_EXPORT lean_obj_res domino_pipe_connect(b_lean_obj_arg socket, b_lean_obj_arg path) {
    domino_pipe * p = to_pipe(socket);

    size_t len;
    int result = check_path(path, &len);
    if (result < 0) {
        return io_uv_error(result);
    }

    connect_req * req = malloc(sizeof(connect_req));
    if (req == NULL) {
        return io_uv_error(UV_ENOMEM);
    }
    req->uv.data = req;
    req->promise = mk_mt_promise();
    lean_inc(socket);
    req->socket = socket;
    lean_object * promise = req->promise;
    lean_inc(promise);

    loop_enter();
    if (p->closed) {
        result = UV_EBADF;
    } else {
        /* Errors from `connect` itself arrive in the callback. */
        result = uv_pipe_connect2(&req->uv, &p->uv, lean_string_cstr(path), len,
                                  UV_PIPE_NO_TRUNCATE, on_connect);
    }
    loop_exit();

    if (result < 0) {
        lean_dec(req->promise);
        lean_dec(req->socket);
        free(req);
        lean_dec(promise);
        return io_uv_error(result);
    }
    return lean_io_result_mk_ok(promise);
}

typedef struct {
    uv_write_t uv;
    lean_object * socket;
    lean_object * data;
    lean_object * promise;
} send_req;

static void on_write(uv_write_t * uv, int status) {
    send_req * req = (send_req *)uv->data;
    resolve_with_code(status, req->promise);
    lean_dec(req->promise);
    lean_dec(req->data);
    lean_dec(req->socket);
    free(req);
}

/* Domino.Internal.Pipe.send (pipe : @& Pipe) (data : Array ByteArray) : IO (IO.Promise (Except IO.Error Unit)) */
LEAN_EXPORT lean_obj_res domino_pipe_send(b_lean_obj_arg socket, lean_obj_arg data) {
    domino_pipe * p = to_pipe(socket);
    size_t count = lean_array_size(data);

    if (count == 0) {
        lean_dec(data);
        lean_object * promise = mk_mt_promise();
        resolve_with_code(0, promise);
        return lean_io_result_mk_ok(promise);
    }

    /* libuv takes buffer lengths and the buffer count as `unsigned int`. */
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

    /* `uv_write` copies the buffer array, so it only has to outlive that call. */
    uv_buf_t inline_bufs[16];
    uv_buf_t * bufs = inline_bufs;
    if (count > sizeof(inline_bufs) / sizeof(inline_bufs[0])) {
        bufs = malloc(count * sizeof(uv_buf_t));
        if (bufs == NULL) {
            lean_dec(data);
            return io_uv_error(UV_ENOMEM);
        }
    }
    for (size_t i = 0; i < count; i++) {
        lean_object * bytes = lean_array_get_core(data, i);
        bufs[i] = uv_buf_init((char *)lean_sarray_cptr(bytes), (unsigned)lean_sarray_size(bytes));
    }

    send_req * req = malloc(sizeof(send_req));
    if (req == NULL) {
        if (bufs != inline_bufs) free(bufs);
        lean_dec(data);
        return io_uv_error(UV_ENOMEM);
    }
    /* The loop thread releases the data. */
    lean_mark_mt(data);
    req->uv.data = req;
    lean_inc(socket);
    req->socket = socket;
    req->data = data;
    req->promise = mk_mt_promise();
    lean_object * promise = req->promise;
    lean_inc(promise);

    int result;
    loop_enter();
    result = p->closed ? UV_EBADF
                       : uv_write(&req->uv, (uv_stream_t *)&p->uv, bufs, (unsigned)count, on_write);
    loop_exit();

    if (bufs != inline_bufs) free(bufs);

    if (result < 0) {
        lean_dec(req->promise);
        lean_dec(req->data);
        lean_dec(req->socket);
        free(req);
        lean_dec(promise);
        return io_uv_error(result);
    }
    return lean_io_result_mk_ok(promise);
}

static void recv_alloc_cb(uv_handle_t * handle, size_t suggested_size, uv_buf_t * buf) {
    (void)suggested_size;
    domino_pipe * p = to_pipe((lean_object *)handle->data);
    buf->base = (char *)lean_sarray_cptr(p->read.payload);
    buf->len = lean_sarray_capacity(p->read.payload);
}

static void recv_read_cb(uv_stream_t * stream, ssize_t nread, uv_buf_t const * buf) {
    (void)buf;
    if (nread == 0) return;

    uv_read_stop(stream);

    lean_object * socket = (lean_object *)stream->data;
    domino_pipe * p = to_pipe(socket);
    pending_op op = op_take(&p->read);

    if (nread >= 0) {
        lean_object * bytes = fit_read_buffer(op.payload, (size_t)nread);
        op.payload = NULL;
        resolve(mk_except_ok(mk_option_some(bytes)), op.promise);
    } else if (nread == UV_EOF) {
        resolve(mk_except_ok(mk_option_none()), op.promise);
    } else {
        resolve(mk_except_err(lean_decode_uv_error((int)nread, NULL)), op.promise);
    }

    op_release(op);
    /* The loop's reference, released last. */
    lean_dec(socket);
}

/* Domino.Internal.Pipe.recv? (pipe : @& Pipe) (size : UInt64) : IO (IO.Promise (Except IO.Error (Option ByteArray))) */
LEAN_EXPORT lean_obj_res domino_pipe_recv(b_lean_obj_arg socket, uint64_t size) {
    domino_pipe * p = to_pipe(socket);

    lean_object * size_error = recv_size_error(size);
    if (size_error != NULL) {
        return size_error;
    }

    lean_object * promise = NULL;
    pending_op failed = { NULL, NULL };
    int result;

    loop_enter();
    if (p->closed) {
        result = UV_EBADF;
    } else if (op_pending(&p->read)) {
        result = UV_EALREADY;
    } else {
        promise = mk_mt_promise();
        lean_inc(promise);
        p->read.promise = promise;
        p->read.payload = lean_alloc_sarray(1, 0, size);

        result = uv_read_start((uv_stream_t *)&p->uv, recv_alloc_cb, recv_read_cb);
        if (result < 0) {
            failed = op_take(&p->read);
        } else {
            /* The loop owns the pipe. */
            lean_inc(socket);
        }
    }
    loop_exit();

    op_release(failed);
    if (result < 0) {
        dec_opt(promise);
        return io_uv_error(result);
    }
    return lean_io_result_mk_ok(promise);
}

static void wait_alloc_cb(uv_handle_t * handle, size_t suggested_size, uv_buf_t * buf) {
    (void)handle;
    (void)suggested_size;
    /* libuv then reports `UV_ENOBUFS` in the read callback, without losing data. */
    buf->base = NULL;
    buf->len = 0;
}

static void wait_read_cb(uv_stream_t * stream, ssize_t nread, uv_buf_t const * buf) {
    (void)buf;
    /* libuv's equivalent of `EAGAIN`: not actually readable, so keep waiting. */
    if (nread == 0) return;

    uv_read_stop(stream);

    lean_object * socket = (lean_object *)stream->data;
    domino_pipe * p = to_pipe(socket);
    pending_op op = op_take(&p->read);

    if (nread == UV_EOF) {
        resolve(mk_except_ok(lean_box(0)), op.promise);
    } else if (nread < 0 && nread != UV_ENOBUFS) {
        resolve(mk_except_err(lean_decode_uv_error((int)nread, NULL)), op.promise);
    } else {
        resolve(mk_except_ok(lean_box(1)), op.promise);
    }

    op_release(op);
    lean_dec(socket);
}

/* Domino.Internal.Pipe.waitReadable (pipe : @& Pipe) : IO (IO.Promise (Except IO.Error Bool)) */
LEAN_EXPORT lean_obj_res domino_pipe_wait_readable(b_lean_obj_arg socket) {
    domino_pipe * p = to_pipe(socket);

    lean_object * promise = NULL;
    pending_op failed = { NULL, NULL };
    int result;

    loop_enter();
    if (p->closed) {
        result = UV_EBADF;
    } else if (op_pending(&p->read)) {
        result = UV_EALREADY;
    } else {
        promise = mk_mt_promise();
        lean_inc(promise);
        p->read.promise = promise;

        result = uv_read_start((uv_stream_t *)&p->uv, wait_alloc_cb, wait_read_cb);
        if (result < 0) {
            failed = op_take(&p->read);
        } else {
            lean_inc(socket);
        }
    }
    loop_exit();

    op_release(failed);
    if (result < 0) {
        dec_opt(promise);
        return io_uv_error(result);
    }
    return lean_io_result_mk_ok(promise);
}

/* Domino.Internal.Pipe.cancelRecv (pipe : @& Pipe) : IO Unit */
LEAN_EXPORT lean_obj_res domino_pipe_cancel_recv(b_lean_obj_arg socket) {
    domino_pipe * p = to_pipe(socket);

    pending_op op = { NULL, NULL };
    bool cancelled = false;

    loop_enter();
    if (op_pending(&p->read)) {
        uv_read_stop((uv_stream_t *)&p->uv);
        op = op_take(&p->read);
        cancelled = true;
    }
    loop_exit();

    /* Dropping the promise resolves its `result?` to `none`. */
    op_release(op);
    if (cancelled) {
        lean_dec(socket);
    }
    return lean_io_result_mk_ok(lean_box(0));
}

/* =========================================================================
 * Bind, listen, accept
 * ========================================================================= */

/* Domino.Internal.Pipe.bind (pipe : @& Pipe) (path : @& String) : IO Unit */
LEAN_EXPORT lean_obj_res domino_pipe_bind(b_lean_obj_arg socket, b_lean_obj_arg path) {
    domino_pipe * p = to_pipe(socket);

    size_t len;
    int result = check_path(path, &len);
    if (result < 0) {
        return io_uv_error(result);
    }

    char * copy = malloc(len + 1);
    if (copy == NULL) {
        return io_uv_error(UV_ENOMEM);
    }
    memcpy(copy, lean_string_cstr(path), len + 1);

    loop_enter();
    if (p->closed) {
        /* On a closed handle, libuv would open a new socket. */
        result = UV_EBADF;
    } else if (p->bound_path != NULL) {
        result = UV_EINVAL;
    } else {
        result = uv_pipe_bind2(&p->uv, copy, len, UV_PIPE_NO_TRUNCATE);
        struct stat st;
        if (result == 0 && stat(copy, &st) == 0) {
            p->bound_path = copy;
            p->bound_dev = st.st_dev;
            p->bound_ino = st.st_ino;
            copy = NULL;
        }
    }
    loop_exit();

    free(copy);
    if (result < 0) {
        return io_uv_error(result);
    }
    return lean_io_result_mk_ok(lean_box(0));
}

static void on_connection(uv_stream_t * stream, int status) {
    lean_object * socket = (lean_object *)stream->data;
    domino_pipe * p = to_pipe(socket);

    /* libuv reports a connection once and keeps it queued until `uv_accept` takes it. */
    if (status >= 0 && p->accept.payload == NULL) {
        p->pending_connections++;
    }

    if (!op_pending(&p->accept)) {
        return;
    }

    pending_op op = op_take(&p->accept);
    int result = status;

    if (status >= 0 && op.payload != NULL) {
        result = uv_accept((uv_stream_t *)&p->uv, (uv_stream_t *)&to_pipe(op.payload)->uv);
    }

    if (result < 0) {
        resolve_with_code(result, op.promise);
    } else {
        lean_object * client = op.payload != NULL ? op.payload : lean_box(0);
        op.payload = NULL;
        resolve(mk_except_ok(client), op.promise);
    }

    op_release(op);
    lean_dec(socket);
}

/* Domino.Internal.Pipe.listen (pipe : @& Pipe) (backlog : UInt32) : IO Unit */
LEAN_EXPORT lean_obj_res domino_pipe_listen(b_lean_obj_arg socket, uint32_t backlog) {
    domino_pipe * p = to_pipe(socket);
    int result;

    loop_enter();
    if (p->closed) {
        result = UV_EBADF;
    } else {
        result = uv_listen((uv_stream_t *)&p->uv, backlog > INT_MAX ? INT_MAX : (int)backlog, on_connection);
        if (result == 0) {
            p->listening = true;
        }
    }
    loop_exit();

    if (result < 0) {
        return io_uv_error(result);
    }
    return lean_io_result_mk_ok(lean_box(0));
}

/* An accept on a socket that is not listening would wait for a connection that never arrives. */
static lean_obj_res not_listening_error(void) {
    return io_invalid_argument("socket is not listening");
}

static lean_obj_res parallel_accept_error(void) {
    return io_other_error(-UV_EALREADY, "parallel accept is not allowed");
}

enum accept_check { ACCEPT_OK, ACCEPT_CLOSED, ACCEPT_PENDING, ACCEPT_NOT_LISTENING };

static enum accept_check check_accept(domino_pipe * p) {
    if (p->closed) return ACCEPT_CLOSED;
    if (op_pending(&p->accept)) return ACCEPT_PENDING;
    if (!p->listening) return ACCEPT_NOT_LISTENING;
    return ACCEPT_OK;
}

static lean_obj_res accept_check_error(enum accept_check check) {
    switch (check) {
    case ACCEPT_CLOSED: return io_uv_error(UV_EBADF);
    case ACCEPT_PENDING: return parallel_accept_error();
    case ACCEPT_NOT_LISTENING: return not_listening_error();
    default: return NULL;
    }
}

/* Domino.Internal.Pipe.accept (pipe : @& Pipe) : IO (IO.Promise (Except IO.Error Pipe)) */
LEAN_EXPORT lean_obj_res domino_pipe_accept(b_lean_obj_arg socket) {
    domino_pipe * p = to_pipe(socket);

    lean_object * client = NULL;
    lean_object * promise = NULL;
    enum accept_check check;
    int result = 0;

    loop_enter();
    check = check_accept(p);
    if (check == ACCEPT_OK) {
        client = pipe_make(&result);
        if (client != NULL) {
            promise = mk_mt_promise();
            result = uv_accept((uv_stream_t *)&p->uv, (uv_stream_t *)&to_pipe(client)->uv);

            /* `uv_accept` takes the queued connection unless there is none, even when it fails. */
            if (result != UV_EAGAIN && p->pending_connections > 0) {
                p->pending_connections--;
            }

            if (result == UV_EAGAIN) {
                /* The loop owns the pipe until the listen callback. */
                lean_inc(socket);
                lean_inc(promise);
                p->accept.promise = promise;
                p->accept.payload = client;
                client = NULL;
            }
        }
    }
    loop_exit();

    if (check != ACCEPT_OK) {
        return accept_check_error(check);
    }
    if (promise == NULL) {
        return io_uv_error(result);
    }

    if (result < 0 && result != UV_EAGAIN) {
        resolve_with_code(result, promise);
    } else if (result >= 0) {
        resolve(mk_except_ok(client), promise);
        client = NULL;
    }
    dec_opt(client);
    return lean_io_result_mk_ok(promise);
}

/* Domino.Internal.Pipe.tryAccept (pipe : @& Pipe) : IO (Except IO.Error (Option Pipe)) */
LEAN_EXPORT lean_obj_res domino_pipe_try_accept(b_lean_obj_arg socket) {
    domino_pipe * p = to_pipe(socket);

    lean_object * client = NULL;
    enum accept_check check;
    int result = 0;

    loop_enter();
    check = check_accept(p);
    if (check == ACCEPT_OK) {
        client = pipe_make(&result);
        if (client != NULL) {
            result = uv_accept((uv_stream_t *)&p->uv, (uv_stream_t *)&to_pipe(client)->uv);
            if (result != UV_EAGAIN && p->pending_connections > 0) {
                p->pending_connections--;
            }
        }
    }
    loop_exit();

    if (check != ACCEPT_OK) {
        return accept_check_error(check);
    }
    if (client == NULL) {
        return io_uv_error(result);
    }

    if (result >= 0) {
        return lean_io_result_mk_ok(mk_except_ok(mk_option_some(client)));
    }
    lean_dec(client);
    if (result == UV_EAGAIN) {
        return lean_io_result_mk_ok(mk_except_ok(mk_option_none()));
    }
    return io_uv_error(result);
}

/* Domino.Internal.Pipe.waitAcceptable (pipe : @& Pipe) : IO (IO.Promise (Except IO.Error Unit)) */
LEAN_EXPORT lean_obj_res domino_pipe_wait_acceptable(b_lean_obj_arg socket) {
    domino_pipe * p = to_pipe(socket);

    lean_object * promise = NULL;
    enum accept_check check;
    bool ready = false;

    loop_enter();
    check = check_accept(p);
    if (check == ACCEPT_OK) {
        promise = mk_mt_promise();
        ready = p->pending_connections > 0;
        if (!ready) {
            lean_inc(socket);
            lean_inc(promise);
            p->accept.promise = promise;
            p->accept.payload = NULL;
        }
    }
    loop_exit();

    if (check != ACCEPT_OK) {
        if (check == ACCEPT_PENDING) {
            return io_uv_error(UV_EALREADY);
        }
        return accept_check_error(check);
    }
    if (ready) {
        resolve(mk_except_ok(lean_box(0)), promise);
    }
    return lean_io_result_mk_ok(promise);
}

/* Domino.Internal.Pipe.cancelAccept (pipe : @& Pipe) : IO Unit */
LEAN_EXPORT lean_obj_res domino_pipe_cancel_accept(b_lean_obj_arg socket) {
    domino_pipe * p = to_pipe(socket);

    pending_op op = { NULL, NULL };
    bool cancelled = false;

    loop_enter();
    if (op_pending(&p->accept)) {
        op = op_take(&p->accept);
        cancelled = true;
    }
    loop_exit();

    op_release(op);
    if (cancelled) {
        lean_dec(socket);
    }
    return lean_io_result_mk_ok(lean_box(0));
}

/* =========================================================================
 * Shutdown and close
 * ========================================================================= */

static void on_shutdown(uv_shutdown_t * req, int status) {
    lean_object * socket = (lean_object *)req->data;
    domino_pipe * p = to_pipe(socket);

    lean_object * promise = p->promise_shutdown;
    p->promise_shutdown = NULL;

    resolve_with_code(status, promise);
    lean_dec(promise);
    free(req);
    lean_dec(socket);
}

/* Domino.Internal.Pipe.shutdown (pipe : @& Pipe) : IO (IO.Promise (Except IO.Error Unit)) */
LEAN_EXPORT lean_obj_res domino_pipe_shutdown(b_lean_obj_arg socket) {
    domino_pipe * p = to_pipe(socket);

    uv_shutdown_t * req = malloc(sizeof(uv_shutdown_t));
    if (req == NULL) {
        return io_uv_error(UV_ENOMEM);
    }
    req->data = socket;

    lean_object * promise = NULL;
    lean_object * failed = NULL;
    bool already = false;
    int result = 0;

    loop_enter();
    if (p->closed) {
        result = UV_EBADF;
    } else if (p->shutdown_requested) {
        /* `uv_shutdown` would fail with `ENOTCONN` whether or not the first one is still pending. */
        already = true;
    } else {
        promise = mk_mt_promise();
        lean_inc(promise);
        p->promise_shutdown = promise;

        result = uv_shutdown(req, (uv_stream_t *)&p->uv, on_shutdown);
        if (result < 0) {
            failed = p->promise_shutdown;
            p->promise_shutdown = NULL;
        } else {
            p->shutdown_requested = true;
            lean_inc(socket);
        }
    }
    loop_exit();

    if (already) {
        free(req);
        return io_other_error(-UV_EALREADY, "shutdown already requested");
    }
    if (result < 0) {
        free(req);
        dec_opt(failed);
        dec_opt(promise);
        return io_uv_error(result);
    }
    return lean_io_result_mk_ok(promise);
}

static void on_close(uv_handle_t * handle) {
    lean_dec((lean_object *)handle->data);
}

/* Domino.Internal.Pipe.close (pipe : @& Pipe) : IO Unit */
LEAN_EXPORT lean_obj_res domino_pipe_close(b_lean_obj_arg socket) {
    domino_pipe * p = to_pipe(socket);

    pending_op read = { NULL, NULL };
    pending_op accept = { NULL, NULL };
    bool read_cancelled = false;
    bool accept_cancelled = false;

    loop_enter();
    if (p->closed) {
        loop_exit();
        return lean_io_result_mk_ok(lean_box(0));
    }
    p->closed = true;

    if (op_pending(&p->read)) {
        read = op_take(&p->read);
        read_cancelled = true;
    }
    if (op_pending(&p->accept)) {
        accept = op_take(&p->accept);
        accept_cancelled = true;
    }

    unlink_bound_path(p);

    /* libuv reads `data` as the Lean object until the close callback, which
     * then releases it. Pending writes, connects and shutdowns complete with
     * `UV_ECANCELED` before that. */
    lean_inc(socket);
    uv_close((uv_handle_t *)&p->uv, on_close);
    loop_exit();

    if (read_cancelled) {
        resolve_with_code(UV_ECANCELED, read.promise);
    }
    if (accept_cancelled) {
        resolve_with_code(UV_ECANCELED, accept.promise);
    }
    op_release(read);
    op_release(accept);
    /* Each is the loop's reference for a pending read or accept, which no
     * callback releases once the handle is closed. */
    if (read_cancelled) lean_dec(socket);
    if (accept_cancelled) lean_dec(socket);
    return lean_io_result_mk_ok(lean_box(0));
}

/* =========================================================================
 * Names
 * ========================================================================= */

typedef int (*pipe_name_fn)(uv_pipe_t const *, char *, size_t *);

static lean_obj_res pipe_name(b_lean_obj_arg socket, pipe_name_fn fn) {
    domino_pipe * p = to_pipe(socket);

    char buf[256];
    size_t size = sizeof(buf);
    int result;

    loop_enter();
    result = p->closed ? UV_EBADF : fn(&p->uv, buf, &size);
    loop_exit();

    if (result < 0) {
        return io_uv_error(result);
    }
    /* An unnamed socket, or one in the Linux abstract namespace, which domino does not support. */
    if (size == 0 || buf[0] == '\0') {
        return lean_io_result_mk_ok(mk_option_none());
    }
    return lean_io_result_mk_ok(mk_option_some(lean_mk_string_from_bytes(buf, size)));
}

/* Domino.Internal.Pipe.getPeerName (pipe : @& Pipe) : IO (Option String) */
LEAN_EXPORT lean_obj_res domino_pipe_getpeername(b_lean_obj_arg socket) {
    return pipe_name(socket, uv_pipe_getpeername);
}

/* Domino.Internal.Pipe.getSockName (pipe : @& Pipe) : IO (Option String) */
LEAN_EXPORT lean_obj_res domino_pipe_getsockname(b_lean_obj_arg socket) {
    return pipe_name(socket, uv_pipe_getsockname);
}
