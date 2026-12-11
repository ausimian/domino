module

import Domino
import Std.Async.Timer
import Std.Internal.UV.Timer

open Std.Async
open Domino.Socket

/-! Loopback tests for `Domino.Socket`. Each case gets a fresh temporary directory. -/

private def check (condition : Bool) (message : String) : Async Unit :=
  unless condition do throw (IO.userError message)

/-- Run `action`, which must fail. -/
private def expectFailure (what : String) (action : Async α) : Async Unit := do
  let failed ← try
    let _ ← action
    pure false
  catch _ => pure true
  check failed s!"expected {what} to fail"

private def readExactly (c : Client) (size : Nat) : Async ByteArray := do
  let mut bytes := ByteArray.empty
  while bytes.size < size do
    let some data ← c.recv? (min (size - bytes.size) 65536).toUInt64
      | throw (IO.userError "unexpected EOF")
    check (!data.isEmpty) "empty successful read"
    bytes := bytes ++ data
  return bytes

private def expectEOF (c : Client) : Async Unit := do
  check (← c.recv? 1).isNone "expected EOF"

/-- Echo everything until EOF, then shut down and close. -/
private partial def echo (c : Client) : Async Unit := do
  match ← c.recv? 65536 with
  | none =>
    c.shutdown
    c.close
  | some data =>
    c.send data
    echo c

private def listening (path : System.FilePath) (backlog : UInt32 := 128) : IO Server := do
  let server ← Server.mk
  server.bind path
  server.listen backlog
  return server

/-- Connect a client to `path` and accept it on `server`. -/
private def pair (server : Server) (path : System.FilePath) : Async (Client × Client) := do
  let client ← Client.mk
  let (_, accepted) ← Async.concurrently (client.connect path) server.accept
  return (client, accepted)

private def fileExists (path : System.FilePath) : IO Bool := do
  -- `pathExists` follows the path with `stat`, which works for socket files.
  path.pathExists

private def echoCase (dir : System.FilePath) : Async Unit := do
  let path := dir / "s"
  let server ← listening path
  let (client, accepted) ← pair server path
  background (echo accepted)
  client.send "hello".toUTF8
  check ((← readExactly client 5) == "hello".toUTF8) "echo differed"
  client.sendAll #[]
  client.sendAll #["multi".toUTF8, ByteArray.empty, "-part".toUTF8]
  check ((← readExactly client 10) == "multi-part".toUTF8) "sendAll echo differed"
  client.shutdown
  expectEOF client
  client.close
  server.close

private def eofCase (dir : System.FilePath) : Async Unit := do
  let path := dir / "s"
  let server ← listening path
  let (client, accepted) ← pair server path
  client.send "bye".toUTF8
  client.shutdown
  check ((← readExactly accepted 3) == "bye".toUTF8) "data before EOF differed"
  expectEOF accepted
  expectFailure "a second shutdown" client.shutdown
  accepted.close
  expectEOF client
  client.close
  -- Writing to a closed peer must fail with EPIPE rather than terminating via SIGPIPE.
  let (client2, accepted2) ← pair server path
  accepted2.close
  expectEOF client2
  expectFailure "sending to a closed peer" (client2.send "after close".toUTF8)
  client2.close
  server.close

private def largeCase (dir : System.FilePath) : Async Unit := do
  let path := dir / "s"
  let server ← listening path
  let (client, accepted) ← pair server path
  let size := 8 * 1024 * 1024
  let payload := ByteArray.mk <| (Array.range size).map (·.toUInt8)
  -- The send completes only once the peer reads, so read concurrently.
  let (_, received) ← Async.concurrently (do client.send payload; client.shutdown) (readExactly accepted size)
  check (received == payload) "large payload differed"
  expectEOF accepted
  accepted.close
  client.close
  server.close

private def tryAcceptCase (dir : System.FilePath) : Async Unit := do
  let path := dir / "s"
  let server ← listening path
  check (← server.tryAccept).isNone "tryAccept accepted without a connection"
  let client ← Client.mk
  client.connect path
  let mut found := none
  for _ in [0:200] do
    found ← server.tryAccept
    if found.isSome then break
    sleep 5
  let some accepted := found | throw (IO.userError "tryAccept never accepted")
  client.send "x".toUTF8
  check ((← readExactly accepted 1) == "x".toUTF8) "tryAccept connection differed"
  accepted.close
  client.close
  server.close

private def selectorCase (dir : System.FilePath) : Async Unit := do
  let path := dir / "s"
  let server ← listening path
  let timedOut ← Selectable.one #[
    .case server.acceptSelector fun _ => pure false,
    .case (← Selector.sleep 25) fun _ => pure true]
  check timedOut "expected the timer to win against accept"
  let client ← Client.mk
  let (_, accepted) ← Async.concurrently (client.connect path)
    (Selectable.one #[.case server.acceptSelector pure])
  let timedOut ← Selectable.one #[
    .case (accepted.recvSelector 3) fun _ => pure false,
    .case (← Selector.sleep 25) fun _ => pure true]
  check timedOut "expected the timer to win against recv"
  client.send "message!".toUTF8
  let first ← Selectable.one #[.case (accepted.recvSelector 3) pure]
  check (first == some "mes".toUTF8) "recvSelector result differed"
  check ((← readExactly accepted 5) == "sage!".toUTF8) "recvSelector dropped its remainder"
  expectFailure "a zero-sized recv" (accepted.recv? 0)
  client.shutdown
  let eofRes ← Selectable.one #[.case (accepted.recvSelector 16) pure]
  check eofRes.isNone "expected recvSelector to report EOF"
  accepted.close
  client.close
  server.close

private def namesCase (dir : System.FilePath) : Async Unit := do
  let path := dir / "s"
  let server ← listening path
  check ((← server.getSockName) == some path) "server name differed"
  let (client, accepted) ← pair server path
  check ((← client.getPeerName) == some path) "client peer name differed"
  check ((← client.getSockName) == none) "unbound client has a name"
  check ((← accepted.getPeerName) == none) "unbound peer has a name"
  check ((← accepted.getSockName) == some path) "accepted name differed"
  accepted.close
  client.close
  -- A bound client is named to the server.
  let clientPath := dir / "c"
  let client ← Client.mk
  client.bind clientPath
  let (_, accepted) ← Async.concurrently (client.connect path) server.accept
  check ((← accepted.getPeerName) == some clientPath) "bound peer name differed"
  check ((← client.getSockName) == some clientPath) "bound client name differed"
  accepted.close
  client.close
  check (!(← fileExists clientPath)) "client close left its socket file"
  server.close

private def bindErrorsCase (dir : System.FilePath) : Async Unit := do
  let path := dir / "s"
  let server ← listening path
  let other ← Server.mk
  expectFailure "binding a path in use" (other.bind path)
  other.close
  check (← fileExists path) "a failed bind removed the socket file"
  let file := dir / "f"
  IO.FS.writeFile file "not a socket"
  let other ← Server.mk
  expectFailure "binding over a file" (other.bind file)
  other.close
  check ((← IO.FS.readFile file) == "not a socket") "a failed bind changed a file"
  server.close

private def connectErrorsCase (dir : System.FilePath) : Async Unit := do
  -- A second connect fails while the first is pending, or because it has connected; either way
  -- the first one completes.
  let path := dir / "s"
  let server ← listening path
  let client ← Client.mk
  let first ← client.native.connect path.toString
  expectFailure "a second connect" (client.connect path)
  Async.ofPromise (pure first)
  let accepted ← server.accept
  client.send "x".toUTF8
  check ((← readExactly accepted 1) == "x".toUTF8) "connection after a second connect differed"
  accepted.close
  client.close
  server.close
  let client ← Client.mk
  expectFailure "connecting to a missing path" (client.connect (dir / "missing"))
  client.close
  let client ← Client.mk
  expectFailure "connecting to an empty path" (client.connect "")
  client.close
  let client ← Client.mk
  expectFailure "connecting to a path with a NUL" (client.connect (dir / "a\x00b"))
  client.close
  -- Unconnected client I/O and shutdown fail with ENOTCONN rather than hanging or poisoning state.
  let server ← listening path
  let fresh ← Client.mk
  expectFailure "send on an unconnected client" (fresh.send "nope".toUTF8)
  expectFailure "recv on an unconnected client" (fresh.recv? 16)
  expectFailure "shutdown on an unconnected client" fresh.shutdown
  let (_, accepted) ← Async.concurrently (fresh.connect path) server.accept
  fresh.send "ok".toUTF8
  check ((← readExactly accepted 2) == "ok".toUTF8) "send after failed shutdown differed"
  fresh.shutdown
  expectEOF accepted
  accepted.close
  fresh.close
  server.close

private def longPathCase (dir : System.FilePath) : Async Unit := do
  -- Longer than `sizeof(sun_path) - 1` on any platform (107 bytes on Linux, 103 on macOS).
  let path := dir / String.ofList (List.replicate 300 'x')
  let server ← Server.mk
  expectFailure "binding an over-long path" (server.bind path)
  server.close
  let truncated ← (← dir.readDir).filterM fun entry => pure (entry.fileName.startsWith "x")
  check truncated.isEmpty "an over-long bind created a truncated socket file"
  let client ← Client.mk
  expectFailure "connecting to an over-long path" (client.connect path)
  client.close

private def closeCase (dir : System.FilePath) : Async Unit := do
  let path := dir / "s"
  let server ← listening path
  let (client, accepted) ← pair server path
  -- A pending accept fails when the server closes.
  let pending ← async (t := AsyncTask) server.accept
  sleep 10
  server.close
  server.close
  check (!(← fileExists path)) "close left the socket file"
  expectFailure "a pending accept on a closed server" (await pending)
  expectFailure "accept on a closed server" server.accept
  expectFailure "tryAccept on a closed server" server.tryAccept
  expectFailure "listen on a closed server" (server.listen 1)
  expectFailure "getSockName on a closed server" server.getSockName
  -- A pending receive fails when the socket closes.
  let pending ← async (t := AsyncTask) (accepted.recv? 16)
  sleep 10
  accepted.close
  expectFailure "a pending recv on a closed socket" (await pending)
  expectFailure "send on a closed socket" (accepted.send "x".toUTF8)
  expectFailure "recv on a closed socket" (accepted.recv? 1)
  expectEOF client
  client.close

private def finalizerCase (dir : System.FilePath) : Async Unit := do
  let path := dir / "s"
  -- The server is dropped without `close`; its finalizer closes it and removes the file.
  discard <| listening path
  let mut removed := false
  for _ in [0:200] do
    removed := !(← fileExists path)
    if removed then break
    sleep 5
  check removed "the finalizer left the socket file"

private def concurrentCase (dir : System.FilePath) : Async Unit := do
  let path := dir / "s"
  let n := 100
  let server ← listening path (backlog := n.toUInt32)
  background do
    for _ in [0:n] do
      let c ← server.accept
      background (echo c)
  let clients := (Array.range n).map fun i => (do
    let client ← Client.mk
    client.connect path
    let message := s!"client {i}".toUTF8
    client.send message
    let reply ← readExactly client message.size
    client.shutdown
    expectEOF client
    client.close
    return reply == message : Async Bool)
  let results ← Async.concurrentlyAll clients
  check (results.all id) "a concurrent echo differed"
  server.close

private def python3Available : IO Bool := do
  try
    let out ← IO.Process.output { cmd := "python3", args := #["--version"] }
    return out.exitCode == 0
  catch _ => return false

private def interopCase (dir : System.FilePath) : Async Unit := do
  unless ← python3Available do
    IO.println "  skipped: python3 not found"
    return
  let path := dir / "s"
  let server ← listening path
  let script := "import socket, sys
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.connect(sys.argv[1])
s.sendall(b'from python')
s.shutdown(socket.SHUT_WR)
data = b''
while True:
    chunk = s.recv(4096)
    if not chunk:
        break
    data += chunk
sys.stdout.write(data.decode())
"
  let child ← IO.Process.spawn {
    cmd := "python3", args := #["-c", script, path.toString], stdout := .piped
  }
  let accepted ← server.accept
  check ((← readExactly accepted 11) == "from python".toUTF8) "python's message differed"
  expectEOF accepted
  accepted.send "from lean".toUTF8
  accepted.shutdown
  accepted.close
  let output ← child.stdout.readToEnd
  let code ← child.wait
  check (code == 0) s!"python exited with {code}"
  check (output == "from lean") s!"python received {output.quote}"
  server.close

private def cases : List (String × (System.FilePath → Async Unit)) := [
  ("echo", echoCase),
  ("eof", eofCase),
  ("large", largeCase),
  ("tryAccept", tryAcceptCase),
  ("selector", selectorCase),
  ("names", namesCase),
  ("bindErrors", bindErrorsCase),
  ("connectErrors", connectErrorsCase),
  ("longPath", longPathCase),
  ("close", closeCase),
  ("finalizer", finalizerCase),
  ("concurrent", concurrentCase),
  ("interop", interopCase)
]

/-- An echo round trip over a fresh server and client in `dir`. -/
private def roundTrip (dir : System.FilePath) : Async Unit := do
  let path := dir / "s"
  let server ← listening path
  let (client, accepted) ← pair server path
  client.send "ping".toUTF8
  check ((← readExactly accepted 4) == "ping".toUTF8) "round trip differed"
  accepted.close
  client.close
  server.close

/-- A short temporary directory: socket paths must fit in `sun_path`. -/
private def withShortTempDir (f : System.FilePath → IO α) : IO α := do
  let bytes ← IO.getRandomBytes 6
  let name := bytes.foldl (fun s b => s ++ String.ofList (Nat.toDigits 16 b.toNat)) "domino-"
  let dir : System.FilePath := "/tmp" / name
  IO.FS.createDir dir
  try f dir finally IO.FS.removeDirAll dir

/-- The first domino operation in the process runs after an `await`, on a task-pool thread. -/
private def firstUseAfterAwaitCase (dir : System.FilePath) : IO Unit := do
  Async.block do
    sleep 5
    roundTrip dir

/--
The first domino operation in the process runs in a `(sync := true)` continuation on the event
loop thread. Because domino uses its own poll(2) reactor thread rather than attaching to Lean's
libuv loop, creating and using sockets there succeeds immediately.
-/
private def firstUseInSyncCase (dir : System.FilePath) : IO Unit := do
  let path := dir / "sync"
  let timer ← Std.Internal.UV.Timer.mk 5 false
  let fired ← timer.next
  let outcome ← IO.Promise.new
    (α := Except IO.Error (Server × Client × IO.Promise (Except IO.Error Unit)))
  discard <| BaseIO.mapTask (t := fired.result?) (sync := true) fun _ => do
    let res ← (do
      let server ← listening path
      let client ← Client.mk
      let conn ← client.native.connect path.toString
      return (server, client, conn)).toBaseIO
    outcome.resolve res
  let (server, client, conn) ← match ← IO.wait outcome.result? with
    | some (.ok v) => pure v
    | some (.error e) => throw <| IO.userError s!"firstUseInSync failed: {e}"
    | none => throw <| IO.userError "the continuation never ran"
  timer.stop
  (do
    let (_, accepted) ← Async.concurrently (Async.ofPromise (pure conn)) server.accept
    client.send "ping".toUTF8
    check ((← readExactly accepted 4) == "ping".toUTF8) "sync round trip differed"
    accepted.close
    client.close
    server.close).block

/-- Calling `Domino.shutdown` before any socket is created is idempotent and stops later creation. -/
private def shutdownBeforeStartCase (_dir : System.FilePath) : IO Unit := do
  Domino.shutdown
  Domino.shutdown
  (do
    expectFailure "Server.mk after shutdown" (Server.mk : IO Server)
    expectFailure "Client.mk after shutdown" (Client.mk : IO Client)).block

/--
`Domino.shutdown` cancels pending operations, drains queued completions (including `(sync := true)`
continuations), joins the reactor thread, rejects later operations, and still allows closing and
finalizing existing sockets.
-/
private def shutdownCancelsPendingCase (dir : System.FilePath) : IO Unit := do
  let path := dir / "s"
  let unclosedPath := dir / "unclosed"
  let latePath := dir / "late"
  let server ← listening path
  let unboundServer ← Server.mk
  let unclosedRef ← IO.mkRef (some (← listening unclosedPath))
  let (client, accepted) ← (pair server path).block
  let pendingAccept ← server.native.accept
  let pendingRecv ← accepted.native.recv? 16
  let syncRan ← IO.mkRef false
  let syncShutdownFailed ← IO.mkRef false
  let syncNewFailed ← IO.mkRef false
  discard <| BaseIO.mapTask (t := pendingRecv.result?) (sync := true) fun _ => do
    let shutFailed := !(← Domino.shutdown.toBaseIO).isOk
    let newFailed := !(← (Client.mk : IO Client).toBaseIO).isOk
    syncShutdownFailed.set shutFailed
    syncNewFailed.set newFailed
    syncRan.set true
  -- Give the reactor a moment to enter `poll(2)` with the pending operations.
  IO.sleep 10
  -- Concurrent shutdown callers must both succeed after the reactor has exited.
  let otherShutdown ← IO.asTask Domino.shutdown
  Domino.shutdown
  IO.ofExcept (← IO.wait otherShutdown)
  -- Completions must already have been dispatched before `Domino.shutdown` returned.
  unless ← syncRan.get do
    throw (IO.userError "synchronous continuation did not run before Domino.shutdown returned")
  unless ← syncShutdownFailed.get do
    throw (IO.userError "Domino.shutdown inside synchronous reactor callback should have failed")
  unless ← syncNewFailed.get do
    throw (IO.userError "Client.mk inside shutdown callback should have failed")
  match ← IO.wait pendingAccept.result? with
  | some (.error _) => pure ()
  | _ => throw (IO.userError "pending accept did not fail on Domino.shutdown")
  match ← IO.wait pendingRecv.result? with
  | some (.error _) => pure ()
  | _ => throw (IO.userError "pending recv did not fail on Domino.shutdown")
  -- Idempotent after stopping.
  Domino.shutdown
  (do
    expectFailure "Server.mk after shutdown" (Server.mk : IO Server)
    expectFailure "Client.mk after shutdown" (Client.mk : IO Client)
    expectFailure "bind after shutdown" (unboundServer.bind latePath)
    expectFailure "listen after shutdown" (unboundServer.listen 16)
    expectFailure "accept after shutdown" server.accept
    expectFailure "tryAccept after shutdown" server.tryAccept
    expectFailure "send after shutdown" (client.send "x".toUTF8)
    expectFailure "sendAll #[] after shutdown" (client.sendAll #[])
    expectFailure "recv? after shutdown" (accepted.recv? 16)
    expectFailure "client shutdown after reactor shutdown" client.shutdown).block
  if ← fileExists latePath then
    throw (IO.userError "bind after Domino.shutdown created a socket file")
  -- Closing existing sockets still works and removes bound socket files.
  unboundServer.close
  accepted.close
  client.close
  server.close
  if ← fileExists path then
    throw (IO.userError "server.close after Domino.shutdown left its socket file")
  -- Dropping an unclosed bound socket after shutdown still cleans up via direct finalization.
  unless ← fileExists unclosedPath do
    throw (IO.userError "unclosed socket file vanished before drop")
  unclosedRef.set none
  if ← fileExists unclosedPath then
    throw (IO.userError "direct finalizer after Domino.shutdown left its socket file")

/--
Cases that must run in a process of their own (either making the first domino operation or shutting
down the process-wide reactor). They run only when named, and the driver spawns one process each.
-/
private def isolatedCases : List (String × (System.FilePath → IO Unit)) := [
  ("firstUseAfterAwait", firstUseAfterAwaitCase),
  ("firstUseInSync", firstUseInSyncCase),
  ("shutdownBeforeStart", shutdownBeforeStartCase),
  ("shutdownCancelsPending", shutdownCancelsPendingCase)
]

/-- Runs the cases named in `args`, or every case. Returns the number of failures. -/
public def main (args : List String) : IO UInt32 := do
  if let [name] := args then
    if let some (_, run) := isolatedCases.find? (·.1 == name) then
      IO.println name
      match ← (withShortTempDir run).toBaseIO with
      | .ok () => IO.println "1/1 passed"; return 0
      | .error e => IO.eprintln s!"  FAILED: {e}"; return 1
  let selected := if args.isEmpty then cases else cases.filter (args.contains ·.1)
  if selected.isEmpty then
    IO.eprintln s!"no such case; cases are: {cases.map (·.1)}"
    return 1
  let mut failures : UInt32 := 0
  for (name, run) in selected do
    IO.println s!"{name}"
    match ← (withShortTempDir fun dir => (run dir).block).toBaseIO with
    | .ok () => pure ()
    | .error e =>
      IO.eprintln s!"  FAILED: {e}"
      failures := failures + 1
  IO.println s!"{selected.length - failures.toNat}/{selected.length} passed"
  Domino.shutdown
  return failures
