### Added

- Asynchronous Unix domain stream sockets, `Domino.Socket.Server` and
  `Domino.Socket.Client`, with the interface of `Std.Async.TCP.Socket` and
  paths as addresses.
- Sockets run on the Lean runtime's libuv event loop, in compiled executables
  and under the interpreter.
- `close` removes the socket file that `bind` created.
