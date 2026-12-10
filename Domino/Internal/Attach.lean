module

public import Std.Internal.UV.Timer

public section

/-!
Attaches domino's native code to the Lean runtime's libuv event loop.

The native code reaches the loop through a `uv_async_t` handle of its own, which libuv lets it
create only on the loop thread. The runtime runs Lean code on that thread only in the
continuations that libuv callbacks run inline, so this module starts a runtime timer and attaches
a `(sync := true)` continuation to its promise.

That continuation runs on the loop thread unless the timer has already fired by the time it is
attached, in which case it runs at once, in the attaching thread. To tell the two apart, each
attempt has a generation, which the attaching thread arms only after it has attached the
continuation. A continuation that finds its generation armed is on the loop thread; any other
gives up, and the attempt is retried.

The first domino operation must not run on the loop thread, inside a `(sync := true)`
continuation of some other runtime operation, because the attachment would then wait for a timer
that the blocked loop thread could never fire. Every later operation may.
-/

namespace Domino.Internal.Attach

/-- Whether the native code is attached to the event loop. -/
@[extern "domino_attached"]
opaque attached : BaseIO Bool

/-- A fresh attempt generation. -/
@[extern "domino_attach_next_generation"]
opaque nextGeneration : BaseIO UInt64

/-- Marks `gen` as the attempt whose continuation has been attached. -/
@[extern "domino_attach_arm"]
opaque arm (gen : UInt64) : BaseIO Unit

/--
Attaches the native code if `gen` is armed, which means the caller is on the loop thread. Returns
whether the native code is attached.
-/
@[extern "domino_attach_on_loop"]
opaque attachOnLoop (gen : UInt64) : IO Bool

/-- One attempt with a timer of `delay` milliseconds. Returns whether the native code is attached. -/
private def attempt (delay : UInt64) : IO Bool := do
  let gen ← nextGeneration
  let timer ← Std.Internal.UV.Timer.mk delay false
  let fired ← timer.next
  let result ← IO.Promise.new (α := Except IO.Error Bool)
  discard <| BaseIO.mapTask (t := fired.result?) (sync := true) fun _ => do
    result.resolve (← (attachOnLoop gen).toBaseIO)
  arm gen
  let outcome ← IO.wait result.result?
  -- Keeps the timer alive until its callback has run.
  timer.stop
  match outcome with
  | some (.ok attached) => return attached
  | some (.error e) => throw e
  | none => return false

/--
Attaches the native code to the event loop unless it already is. Must not be called on the loop
thread before the native code is attached; see the module documentation.
-/
partial def ensureAttached : IO Unit := do
  unless ← attached do
    go 1
where
  go (delay : UInt64) : IO Unit := do
    unless ← attempt delay do
      go (min (delay * 2) 64)

end Domino.Internal.Attach
