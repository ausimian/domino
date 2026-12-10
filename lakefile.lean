import Lake
open Lake DSL

package domino where
  version := v!"0.1.0"

input_file shimSource where
  path := "native" / "domino_shim.c"

/-- The vendored libuv headers, traced so that the shim is rebuilt if they change. -/
input_dir uvHeaders where
  path := "native" / "uv"
  filter := .extension "h"

-- Dependents compile the shim too, so a new compiler warning must not fail their builds.
private def warningFlags : IO (Array String) := do
  let werror := if (← IO.getEnv "DOMINO_WERROR") == some "1" then #["-Werror"] else #[]
  return #["-std=c11", "-Wall", "-Wextra"] ++ werror

/--
The native shim. It must share the Lean runtime's copy of libuv, whose event loop it uses: an
executable links it with the runtime and `libuv.a` statically, and the library's shared facet,
which `lean` loads to run `#eval` and the interpreter, binds it to `libleanshared`.
-/
target dominoShimO pkg : System.FilePath := do
  let headers ← uvHeaders.fetch
  let source ← shimSource.fetch
  let source := source.zipWith (fun file _ => file) headers
  let weakArgs := #["-I", (← getLeanIncludeDir).toString, "-I", (pkg.dir / "native" / "uv").toString]
  let traceArgs := (← warningFlags) ++ #["-fPIC"]
  buildO (pkg.buildDir / "native" / "domino_shim.o") source weakArgs traceArgs
    (extraDepTrace := getLeanTrace)

@[default_target]
lean_lib Domino where
  globs := #[.submodules `Domino, .one `Domino]
  leanOptions := #[⟨`linter.missingDocs, true⟩]
  -- Under the module system, the interpreter runs imported definitions only as native code.
  precompileModules := true
  moreLinkObjs := #[dominoShimO]
  -- For the library's shared facet only, which `lean` loads to elaborate dependents: bind the
  -- shim's libuv references to `libleanshared` before the toolchain's `-luv` can link a private
  -- copy of libuv, whose event loop nothing would run. Executables do not use these arguments.
  moreLinkArgs := #["-lleanshared"]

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
