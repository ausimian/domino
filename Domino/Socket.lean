module

public import Std.Async.Select
public import Domino.Internal.Native

public section

/-!
Asynchronous Unix domain stream sockets, with the interface of `Std.Async.TCP.Socket`. Sockets
are named by paths in the file system rather than by `Std.Net.SocketAddress`.
-/

namespace Domino
namespace Socket

open Std.Async

/--
Represents a Unix domain server socket, managing incoming client connections.
-/
structure Server where
  private ofNative ::
    /-- The native socket. -/
    native : Internal.Pipe

/--
Represents a Unix domain client socket, used to connect to a server.
-/
structure Client where
  private ofNative ::
    /-- The native socket. -/
    native : Internal.Pipe

namespace Server

/--
Creates a new server socket.
-/
@[inline]
def mk : IO Server := do
  let native ← Internal.Pipe.new
  return Server.ofNative native

/--
Binds the server socket to `path`, creating a socket file there. Fails with `EADDRINUSE` if the
path already exists; closing the server removes the file.
-/
@[inline]
def bind (s : Server) (path : System.FilePath) : IO Unit :=
  s.native.bind path.toString

/--
Listens for incoming connections with the given backlog.
-/
@[inline]
def listen (s : Server) (backlog : UInt32) : IO Unit :=
  s.native.listen backlog

/--
Accepts an incoming connection.
-/
@[inline]
def accept (s : Server) : Async Client := do
  s.native.accept
  |> Async.ofPromise
  |>.map Client.ofNative

/--
Tries to accept an incoming connection.
-/
@[inline]
def tryAccept (s : Server) : IO (Option Client) := do
  let res ← s.native.tryAccept
  let socket ← IO.ofExcept res
  return Client.ofNative <$> socket

/--
Creates a `Selector` that resolves once `s` has a connection available. Calling this function
does not start the connection wait, so it must not be called in parallel with `accept`.
-/
def acceptSelector (s : Server) : Selector Client :=
  {
    tryFn :=
      s.tryAccept

    registerFn waiter := do
      let ready ← s.native.waitAcceptable

      -- If we get cancelled the promise will be dropped so prepare for that
      IO.chainTask (t := ready.result?) fun
        | none => pure ()
        | some res =>
          waiter.race (lose := pure ()) fun promise => do
            -- A connection is pending, so this accept does not wait.
            match ← (do IO.ofExcept res; s.tryAccept).toBaseIO with
            | .ok (some client) => promise.resolve (.ok client)
            | .ok none => promise.resolve (.error (.userError "the pending connection was accepted concurrently"))
            | .error e => promise.resolve (.error e)

    unregisterFn := s.native.cancelAccept
  }

/--
Closes the server socket: it stops listening, a pending accept fails, and so does every later
operation. Removes the socket file that `bind` created, if it is still there. Closing twice does
nothing.
-/
@[inline]
def close (s : Server) : IO Unit :=
  s.native.close

/--
Gets the path the server socket is bound to, or `none` if it is not bound.
-/
@[inline]
def getSockName (s : Server) : IO (Option System.FilePath) :=
  (·.map System.FilePath.mk) <$> s.native.getSockName

end Server

namespace Client

/--
Creates a new client socket.
-/
@[inline]
def mk : IO Client := do
  let native ← Internal.Pipe.new
  return Client.ofNative native

/--
Binds the client socket to `path`, creating a socket file there, so that the server sees it as the
peer's name. Fails with `EADDRINUSE` if the path already exists; closing the client removes the
file.
-/
@[inline]
def bind (s : Client) (path : System.FilePath) : IO Unit :=
  s.native.bind path.toString

/--
Connects the client socket to the server socket at `path`.
-/
@[inline]
def connect (s : Client) (path : System.FilePath) : Async Unit :=
  Async.ofPromise <| s.native.connect path.toString

/--
Sends multiple data buffers through the client socket. Throws an `IO.Error.invalidArgument` if a
buffer is 4 GiB or larger.
-/
@[inline]
def sendAll (s : Client) (data : Array ByteArray) : Async Unit :=
  Async.ofPromise <| s.native.send data

/--
Sends data through the client socket. Throws an `IO.Error.invalidArgument` if `data` is 4 GiB or
larger.
-/
@[inline]
def send (s : Client) (data : ByteArray) : Async Unit :=
  Async.ofPromise <| s.native.send #[data]

/--
Receives data from the client socket. If data is received, it’s wrapped in .some. If EOF is reached,
the result is .none, indicating no more data is available. Receiving data in parallel on the same
socket is not supported. Furthermore calling this function in parallel with `recvSelector` is not
supported.

Throws an `IO.Error.invalidArgument` if `size` is 0 or at least 4 GiB.
-/
@[inline]
def recv? (s : Client) (size : UInt64) : Async (Option ByteArray) :=
  Async.ofPromise <| s.native.recv? size

/--
Creates a `Selector` that resolves once `s` has data available, up to at most `size` bytes,
and provides that data. Calling this function does not starts the data wait, so it must not be called
in parallel with `recv?`. Fails with an `IO.Error.invalidArgument` if `size` is 0 or at least 4 GiB,
like `recv?`.
-/
def recvSelector (s : Client) (size : UInt64) : Selector (Option ByteArray) :=
  {
    tryFn := do
      let readableWaiter ← s.native.waitReadable

      if ← readableWaiter.isResolved then
        let res ← s.recv? size
        return some res
      else
        s.native.cancelRecv
        return none

    registerFn waiter := do
      let readableWaiter ← s.native.waitReadable

      -- If we get cancelled the promise will be dropped so prepare for that
      discard <| IO.mapTask (t := readableWaiter.result?) fun res => do
        match res with
        | none => return ()
        | some res =>
          let lose := return ()
          let win promise := do
            try
              discard <| IO.ofExcept res
              let readPromise ← s.native.recv? size
              discard <| BaseIO.mapTask (t := AsyncTask.ofPromise readPromise) promise.resolve
            catch e =>
              promise.resolve (.error e)
          waiter.race lose win

    unregisterFn := s.native.cancelRecv
  }

/--
Shuts down the write side of the client socket.
-/
@[inline]
def shutdown (s : Client) : Async Unit :=
  Async.ofPromise <| s.native.shutdown

/--
Closes the client socket. Pending operations fail, and so does every later one. Writes still in
flight are cancelled, so the peer may receive only part of them. Removes the socket file that
`bind` created, if it is still there. Closing twice does nothing.
-/
@[inline]
def close (s : Client) : IO Unit :=
  s.native.close

/--
Gets the path of the peer of the client socket, or `none` if the peer is not bound to a path. The
client end of a connection usually is not.
-/
@[inline]
def getPeerName (s : Client) : IO (Option System.FilePath) :=
  (·.map System.FilePath.mk) <$> s.native.getPeerName

/--
Gets the path the client socket is bound to, or `none` if it is not bound.
-/
@[inline]
def getSockName (s : Client) : IO (Option System.FilePath) :=
  (·.map System.FilePath.mk) <$> s.native.getSockName

end Client
end Socket

/--
Shuts down domino's background reactor thread: stops accepting new sockets and operations, cancels
pending reactor-owned socket operations with `ECANCELED`, drains queued reactor completions, and
waits for the reactor thread to exit.

Call this before `main` returns if the process may exit with pending operations or immediately after
closing sockets, so no promise resolution on the reactor thread can race with Lean's task-manager
teardown. Concurrent `close` calls resolve any operations they detached on the closing thread rather
than on the reactor, so callers should also await concurrent `close` calls before returning from
`main`. Synchronous (`sync := true`) continuations attached directly to `Domino.Internal.Pipe`
promises run inline on the reactor thread and must not block waiting on other domino operations.

Idempotent: calling `shutdown` when the reactor was never started or has already stopped does
nothing. Once `shutdown` has been called, creating new sockets and starting new operations
(including `bind` and `listen`) fail, while closing existing sockets continues to work. Fails if
called from inside a synchronous (`sync := true`) continuation running on the reactor thread.
-/
@[inline]
def shutdown : IO Unit :=
  Internal.shutdown

end Domino
