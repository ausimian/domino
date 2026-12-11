# domino

Asynchronous Unix domain stream sockets for Lean 4, with the same interface as
`Std.Async.TCP.Socket`. domino drives non-blocking `AF_UNIX` `SOCK_STREAM`
sockets on a lazily-started private POSIX `poll(2)` reactor thread.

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
  Domino.shutdown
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
  path that `bind` created. If another process has meanwhile removed that file
  and bound a socket of its own there, that file is removed instead.
- Paths are not truncated. A path exceeding `sizeof(sun_path) - 1` fails with
  `EINVAL`: the limit is 107 bytes on Linux, and 103 bytes on macOS.
- Paths may not contain a NUL byte. The Linux abstract namespace is not
  supported.

### Reactor shutdown

`Domino.shutdown : IO Unit` is an opt-in teardown function for programs that
need guaranteed reactor cleanup before `main` returns (so no queued promise
resolution on the reactor thread can race with Lean's task-manager teardown):

- Stops accepting new sockets and new operations (including `bind` and `listen`).
- Cancels pending reactor-owned operations with `ECANCELED` and drains queued
  reactor completions. (Concurrent `close` calls resolve their own detached
  operations on the closing thread, so await them before exiting `main`;
  `(sync := true)` continuations on internal pipe promises must not block
  waiting on other domino operations.)
- Joins the reactor thread before returning.
- Idempotent (safe to call even if no sockets were created, or more than once).
  Existing sockets can still be closed after `Domino.shutdown`.

## Architecture

On first socket creation, domino lazily starts a single background thread
that runs POSIX `poll(2)` over active non-blocking `AF_UNIX` `SOCK_STREAM`
sockets plus a non-blocking self-pipe wake-up channel. See `native/domino_shim.c`.

- Operations queue work onto the reactor and resolve Lean `IO.Promise` values
  directly when I/O completes.
- Because domino does not attach to or park Lean's internal libuv loop, socket
  creation and operations work from any thread, including `(sync := true)`
  continuations running on Lean's event-loop thread.
- Finalizers enqueue cleanup onto an intrusive list and wake the reactor
  without blocking or allocating.
- `SIGPIPE` is suppressed per socket (`SO_NOSIGPIPE` on macOS, `MSG_NOSIGNAL`
  on Linux), so writes to a closed peer fail with `EPIPE`.

## Development

```sh
lake build
DOMINO_WERROR=1 lake test   # warnings in the shim become errors
lake test -- echo names     # selected cases only
```

`lake test` runs the suite in `Tests/Main.lean` twice. The first run is a
compiled executable. The second runs under the interpreter, with the library's
shared facet loaded as `lean` loads it for dependents. Then isolated cases
about startup and reactor shutdown run, each in a process of its own. One case
talks to a peer written in Python, and is skipped if `python3` is not on the
`PATH`.

## License

Apache 2.0.
