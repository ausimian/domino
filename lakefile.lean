import Lake
open Lake DSL

package domino where
  version := v!"0.1.0"

input_file shimSource where
  path := "native" / "domino_shim.c"

-- Dependents compile the shim too, so a new compiler warning must not fail their builds.
private def warningFlags : IO (Array String) := do
  let werror := if (← IO.getEnv "DOMINO_WERROR") == some "1" then #["-Werror"] else #[]
  return #["-std=c11", "-Wall", "-Wextra"] ++ werror

/--
The native shim implementing Unix domain stream sockets on a private POSIX `poll(2)` reactor thread.
-/
target dominoShimO pkg : System.FilePath := do
  let source ← shimSource.fetch
  let weakArgs := #["-I", (← getLeanIncludeDir).toString]
  -- Lake gives `buildO` targets no optimisation flags, so take them from the build type, as Lake
  -- does for the C it generates from Lean: `-O3 -DNDEBUG` in the default `release`.
  let traceArgs := pkg.buildType.leancArgs ++ (← warningFlags) ++ #["-fPIC"]
  buildO (pkg.buildDir / "native" / "domino_shim.o") source weakArgs traceArgs
    (extraDepTrace := getLeanTrace)

@[default_target]
lean_lib Domino where
  globs := #[.submodules `Domino, .one `Domino]
  leanOptions := #[⟨`linter.missingDocs, true⟩]
  -- Under the module system, the interpreter runs imported definitions only as native code.
  precompileModules := true
  moreLinkObjs := #[dominoShimO]

lean_exe «domino-tests» where
  root := `Tests.Main

/--
The test driver, `Tests/Driver.lean`. It runs the test suite as a compiled executable, and again
under the interpreter with the library's shared facet, as `lean` loads it for dependents.
Arguments after `lake test --` select cases by name.
-/
@[test_driver]
lean_exe «domino-test-driver» where
  root := `Tests.Driver
  needs := #[`@/Domino:shared, «domino-tests»]
