$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
Push-Location $root
try {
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
    Write-Host 'Windows native build passed.'
} finally { Pop-Location }
