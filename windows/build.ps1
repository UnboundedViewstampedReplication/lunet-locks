$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
Push-Location $root
try {
    # The Windows package carries the generated Lunet service tree. Resolve
    # Cyan from this checkout first so packaging never silently uses an
    # unrelated system installation.
    $cyan = if ($env:CYAN) { $env:CYAN } elseif (Test-Path '.rocks/bin/cyan.bat') { '.rocks/bin/cyan.bat' } elseif (Test-Path '.rocks/bin/cyan') { '.rocks/bin/cyan' } else { $null }
    if ($cyan) {
        & $cyan build --prune
        if ($LASTEXITCODE -ne 0) { throw 'Cyan service build failed' }
    } elseif (-not (Test-Path 'build/server.lua')) {
        throw 'Missing build/server.lua and Cyan; install project dependencies or provide CYAN'
    }
    if (-not (Test-Path 'build/server.lua')) { throw 'Cyan did not produce build/server.lua' }

    # Build the bin and cdylib separately. Cargo's --all-targets mode emits
    # colliding Windows PDB/import-library names for this dual-purpose crate.
    & cargo build --release --bin six-seven-server --manifest-path ext/paxe-core/Cargo.toml
    if ($LASTEXITCODE -ne 0) { throw 'PAXE demo release build failed' }
    & cargo build --release --lib --manifest-path ext/paxe-core/Cargo.toml
    if ($LASTEXITCODE -ne 0) { throw 'PAXE DLL release build failed' }
    & cargo build --release --manifest-path ext/advisory_lock/Cargo.toml
    if ($LASTEXITCODE -ne 0) { throw 'advisory-lock Windows release build failed' }
    if (-not (Test-Path 'ext/paxe-core/target/release/paxe.dll')) { throw 'paxe.dll was not produced' }
    if (-not (Test-Path 'ext/advisory_lock/target/release/lunet_advisory_lock.dll')) { throw 'lunet_advisory_lock.dll was not produced' }
    Write-Host 'Generated Lunet service tree and Windows native build passed.'
} finally { Pop-Location }
