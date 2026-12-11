/-!
The `lake test` driver. Lake builds this executable and the targets it `needs`, then runs it in the
workspace's environment with the arguments after `lake test --`.
-/

/-- Run `cmd` in `dir` and return its exit code. -/
private def run (dir : System.FilePath) (cmd : String) (args : Array String) : IO UInt32 := do
  IO.println s!"$ {cmd} {" ".intercalate args.toList}"
  let child ← IO.Process.spawn { cmd, args, cwd := dir }
  child.wait

/--
Run the test suite twice: as the compiled `domino-tests`, which links the shim statically, and
under the interpreter with the library's shared facet. Then run each isolated case in a fresh
process. `args` select cases of the suite by name, and skip the isolated cases. Stop at the first
failing run and return its exit code.
-/
def main (args : List String) : IO UInt32 := do
  -- Lake puts the test binaries in the package's `.lake/build/bin`.
  let bin := (← IO.appPath).parent.getD "."
  let root ← IO.FS.realPath (bin / ".." / ".." / "..")
  unless ← (root / "Tests" / "Main.lean").pathExists do
    throw <| IO.userError s!"expected the domino package three levels above {bin}"
  let ext := if System.Platform.isOSX then "dylib" else "so"
  let shared := root / ".lake" / "build" / "lib" / s!"libdomino_Domino.{ext}"
  let lean := (← IO.getEnv "LEAN").getD "lean"
  let tests := (bin / "domino-tests").toString
  let suite : Array (String × Array String) := #[
    (tests, args.toArray),
    (lean, #[s!"--load-dynlib={shared}", "--run", "Tests/Main.lean"] ++ args.toArray)]
  -- Each needs a fresh process (first domino operation or reactor shutdown).
  let isolated := if args.isEmpty then
      #["firstUseAfterAwait", "firstUseInSync", "shutdownBeforeStart", "shutdownCancelsPending"].map
        fun name => (tests, #[name])
    else #[]
  let runs := suite ++ isolated
  for (cmd, args) in runs do
    let code ← run root cmd args
    if code != 0 then return code
  return 0
