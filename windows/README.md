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

`build.ps1` builds PAXE and the Windows advisory-lock DLL. `test.ps1` runs the
PAXE unit/integration suite and the two-node TCP/UDP forwarding demonstration.
`package.ps1` downloads and verifies Lunet, then creates the release ZIP.

The packaged `six-seven-server.exe` is the PAXE network demonstration. The
Lunet runtime and compiled advisory-lock DLL are included for the Lunet-hosted
service; a Windows deployment must use the non-AOF state backend.
