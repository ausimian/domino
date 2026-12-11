### Added

- Asynchronous Unix domain stream sockets, `Domino.Socket.Server` and
  `Domino.Socket.Client`, with the interface of `Std.Async.TCP.Socket` and
  paths as addresses.
- Sockets run on a private POSIX `poll(2)` reactor thread, in compiled
  executables and under the interpreter.
- `close` removes the socket file that `bind` created.
