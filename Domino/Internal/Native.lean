module

public import Init.System.Promise

public section

/-!
Bindings to domino's native code: a POSIX Unix domain stream socket driven by domino's reactor
thread. They mirror `Std.Internal.UV.TCP`, with socket addresses given as paths.
-/

namespace Domino.Internal

private opaque PipeImpl : NonemptyType.{0}

/--
A Unix domain stream socket.
-/
def Pipe : Type := PipeImpl.type

instance : Nonempty Pipe := by exact PipeImpl.property

namespace Pipe

/--
Creates a new Unix domain stream socket.
-/
@[extern "domino_pipe_new"]
opaque new : IO Pipe

/--
Connects a socket to the socket file at `path`. A path that does not fit in a `sockaddr_un` fails
with `IO.Error.invalidArgument` rather than being truncated.
-/
@[extern "domino_pipe_connect"]
opaque connect (pipe : @& Pipe) (path : @& String) : IO (IO.Promise (Except IO.Error Unit))

/--
Sends data through a socket.
-/
@[extern "domino_pipe_send"]
opaque send (pipe : @& Pipe) (data : Array ByteArray) : IO (IO.Promise (Except IO.Error Unit))

/--
Receives data from a socket with a maximum size of `size` bytes. The promise resolves when data is
available or an error occurs. If data is received, it's wrapped in `.some`. If EOF is reached, the
result is `.none`. Receiving data in parallel on the same socket is not supported, and neither is
calling this function in parallel with `waitReadable`.
-/
@[extern "domino_pipe_recv"]
opaque recv? (pipe : @& Pipe) (size : UInt64) : IO (IO.Promise (Except IO.Error (Option ByteArray)))

/--
Returns an `IO.Promise` that resolves to `true` once `pipe` has data available for reading, or to
`false` if the peer closes it first. Calling this function twice on the same `Pipe` or in parallel
with `recv?` is not supported.
-/
@[extern "domino_pipe_wait_readable"]
opaque waitReadable (pipe : @& Pipe) : IO (IO.Promise (Except IO.Error Bool))

/--
Cancels a pending `recv?` or `waitReadable`, if there is one. Its promise is dropped, so its
`result?` resolves to `none`. Idempotent.
-/
@[extern "domino_pipe_cancel_recv"]
opaque cancelRecv (pipe : @& Pipe) : IO Unit

/--
Binds a socket to `path`, creating a socket file there. Fails with `EADDRINUSE` if the path
exists. Closing the socket removes the file.
-/
@[extern "domino_pipe_bind"]
opaque bind (pipe : @& Pipe) (path : @& String) : IO Unit

/--
Starts listening for incoming connections on a socket.
-/
@[extern "domino_pipe_listen"]
opaque listen (pipe : @& Pipe) (backlog : UInt32) : IO Unit

/--
Accepts an incoming connection on a listening socket.
-/
@[extern "domino_pipe_accept"]
opaque accept (pipe : @& Pipe) : IO (IO.Promise (Except IO.Error Pipe))

/--
Tries to accept an incoming connection on a listening socket.
-/
@[extern "domino_pipe_try_accept"]
opaque tryAccept (pipe : @& Pipe) : IO (Except IO.Error (Option Pipe))

/--
Returns an `IO.Promise` that resolves once `pipe` has a connection that `tryAccept` returns
without waiting. Calling this function in parallel with `accept` is not supported; `cancelAccept`
cancels the wait.
-/
@[extern "domino_pipe_wait_acceptable"]
opaque waitAcceptable (pipe : @& Pipe) : IO (IO.Promise (Except IO.Error Unit))

/--
Cancels a pending `accept` or `waitAcceptable`, if there is one.
-/
@[extern "domino_pipe_cancel_accept"]
opaque cancelAccept (pipe : @& Pipe) : IO Unit

/--
Shuts down the write side of a socket. Throws if a shutdown was already requested.
-/
@[extern "domino_pipe_shutdown"]
opaque shutdown (pipe : @& Pipe) : IO (IO.Promise (Except IO.Error Unit))

/--
Closes a socket: pending operations fail, and so does every later one. Removes the socket file
that `bind` created, if it is still there. Closing twice does nothing.
-/
@[extern "domino_pipe_close"]
opaque close (pipe : @& Pipe) : IO Unit

/--
Gets the path of the peer of a connected socket, or `none` if the peer is unnamed.
-/
@[extern "domino_pipe_getpeername"]
opaque getPeerName (pipe : @& Pipe) : IO (Option String)

/--
Gets the path a socket is bound to, or `none` if it is unnamed.
-/
@[extern "domino_pipe_getsockname"]
opaque getSockName (pipe : @& Pipe) : IO (Option String)

end Pipe

/--
Shuts down domino's background reactor thread, cancelling any pending operations, draining queued
completions, and joining the reactor thread before returning.
-/
@[extern "domino_shutdown"]
opaque shutdown : IO Unit

end Domino.Internal
