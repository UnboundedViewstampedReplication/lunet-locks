# Windows build and package

The Windows release contains the self-contained PAXE demo, the advisory-lock
native DLL, and the official Lunet `v0.21.6` runtime. The AOF/WAL backend is
POSIX-only; Windows uses the durable file-state backend and does not claim AOF
compatibility.

Requirements:

- Rustup with the repository-pinned Rust toolchain
- PowerShell 7 or Windows PowerShell 5.1
- No system crypto or database installation is required

From the repository root:

```powershell
./windows/build.ps1
./windows/test.ps1
./windows/package.ps1
```

`build.ps1` builds the Cyan-generated Lunet service, PAXE, and the Windows
advisory-lock DLL. `test.ps1` runs the PAXE unit/integration suite, the two-node
TCP/UDP forwarding demonstration, and (when the pinned runtime is available)
the three-node durable-file service smoke. The service smoke exercises startup,
acquire, read/contention, renew, release, and restart recovery from the same
state file.
`package.ps1` reads the shared `packaging/runtime.mk` pin, verifies the Lunet
checksum and the PAXE v0.4.0 gitlink, then creates a clean release ZIP in a
fresh staging directory. The staging directory is removed after each run, so
repeated builds cannot carry stale files forward. Run `package_test.ps1` for
the checksum, missing-artifact, path-with-spaces, fresh-staging, and gitlink
guards.

The release gate runs `windows/package_verify.ps1` against the exact ZIP it is
about to publish. That verifier checks the complete packaged layout and runs
the PAXE plus hosted-service smoke from the extracted tree, with no checkout
or build tools involved.

The packaged `six-seven-server.exe` is the separately identified PAXE network
demonstration. `build/server.lua` and its generated modules are the Lunet-hosted
service. The package includes the Lunet runtime and places the compiled
advisory-lock DLL in `lib/`, the package-facing loader location used by Unix
archives. A Windows deployment uses the durable file-state backend and never
the Unix-only AOF/WAL backend.
