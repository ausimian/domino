# domino

Asynchronous Unix domain stream sockets for Lean 4, with the same interface as
`Std.Async.TCP.Socket`. domino runs on the Lean runtime's own libuv event loop:
it adds no event loop or thread of its own.

It needs Lean `v4.37.0-rc2` and runs on macOS and Linux. Windows is not supported.

## Usage

```lean
-- lakefile.lean
require domino from git "https://github.com/ausimian/domino" @ "main"
```

```lean
import Domino
open Std.Async Domino.Socket

def main : IO Unit := Async.block do
  let path : System.FilePath := "/tmp/example.sock"
  let server ← Server.mk
  server.bind path
  server.listen 128

  let client ← Client.mk
  let (_, peer) ← Async.concurrently (client.connect path) server.accept
  client.send "hello".toUTF8
  let some data ← peer.recv? 1024 | throw (IO.userError "unexpected EOF")
  IO.println (String.fromUTF8! data)

  peer.close
  client.close
  server.close  -- also removes /tmp/example.sock
```

`Domino.Socket.Server` and `Domino.Socket.Client` mirror
`Std.Async.TCP.Socket.Server` and `.Client`. Every function has the same
signature, except that addresses are paths (`System.FilePath`) rather than
`Std.Net.SocketAddress`. These functions are provided:

| `Server`         | `Client`        |
|------------------|-----------------|
| `mk`             | `mk`            |
| `bind`           | `bind`          |
| `listen`         | `connect`       |
| `accept`         | `send`          |
| `tryAccept`      | `sendAll`       |
| `acceptSelector` | `recv?`         |
| `getSockName`    | `recvSelector`  |
| `close`          | `shutdown`      |
|                  | `getPeerName`   |
|                  | `getSockName`   |
|                  | `close`         |

The TCP-only `noDelay` and `keepAlive` are omitted. `getSockName` and
`getPeerName` return `Option System.FilePath`, with `none` for an unnamed
socket, such as the client end of most connections.

### Socket files

- `bind` creates the socket file and fails with `EADDRINUSE` if the path
  already exists. It never removes an existing file.
- `close`, or the finalizer of a socket that was never closed, removes the
  path that `bind` created, as libuv and Node do. If another process has
  meanwhile removed that file and bound a socket of its own there, that file
  is removed instead.
- Paths are not truncated. A path longer than the platform allows fails with
  `EINVAL`: the limit is 108 bytes on Linux, and 253 bytes on macOS.
- Paths may not contain a NUL byte. The Linux abstract namespace is not
  supported.

## How it uses the runtime's event loop

The Lean runtime runs libuv's default loop on a thread of its own. Every libuv
call is serialised with a mutex that is internal to the runtime, so a library
outside the runtime cannot take it. domino takes the loop thread instead:

1. **Attach.** The first `mk` starts a runtime timer and attaches a
   `(sync := true)` continuation to it. The continuation runs inline in the
   timer callback, on the loop thread, and creates a `uv_async_t` that belongs
   to domino. A generation check spots the case where the timer fired before
   the continuation was attached, and the attach is then retried. See
   `Domino/Internal/Attach.lean`.
2. **Lock.** To call libuv, a thread queues a request and wakes domino's
   handle. Its callback runs on the loop thread, which holds the runtime's
   mutex. The callback grants the request and waits until the thread is
   done. That is the same exclusion the runtime's own lock gives. On the loop
   thread itself, the lock is a no-op.

The socket operations themselves are a port of the runtime's `tcp.cpp` to
`uv_pipe_t`. See `native/domino_shim.c`.

The shim must use the runtime's copy of libuv. Executables link it statically
with the runtime and `libuv.a`. The library's shared facet, which `lean` loads
for `#eval` and the interpreter, binds it to `libleanshared`. domino vendors
the libuv 1.53.0 headers in `native/uv`, because the toolchain ships none, and
checks the runtime's libuv version when it attaches.

### Limitation

The first domino operation in a process must not run on the loop thread, that
is, inside an explicit `(sync := true)` continuation of a runtime I/O
operation. Attaching waits for a timer callback, which that thread cannot run
while it waits. Such a call fails after five seconds with an error saying so.
The attach then completes, and later operations work.

Ordinary `Async` code is not affected. Its continuations run in the task pool,
so a first operation after `await`, `sleep` or Std TCP I/O attaches normally.
Once domino is attached, every operation may run anywhere.

## Development

```sh
lake build
DOMINO_WERROR=1 lake test   # warnings in the shim become errors
lake test -- echo names     # selected cases only
```

`lake test` runs the suite in `Tests/Main.lean` twice. The first run is a
compiled executable. The second runs under the interpreter, with the library's
shared facet loaded as `lean` loads it for dependents. Then two cases about the
first domino operation run, each in a process of its own. One case talks to a
peer written in Python, and is skipped if `python3` is not on the `PATH`.

## License

Apache 2.0. The vendored libuv headers are under the MIT license; see
`native/uv/LICENSE`.
