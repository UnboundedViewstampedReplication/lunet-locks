param(
    [Parameter(Mandatory = $true)]
    [string]$Archive
)
$ErrorActionPreference = 'Stop'
$archivePath = (Resolve-Path $Archive).Path
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$extract = Join-Path $root ('.tmp\windows-package-verify-' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Force -Path $extract | Out-Null
try {
    Expand-Archive -LiteralPath $archivePath -DestinationPath $extract
    $required = @(
        (Join-Path $extract 'six-seven-server.exe'),
        (Join-Path $extract 'paxe.dll'),
        (Join-Path $extract 'lunet_advisory_lock.dll'),
        (Join-Path $extract 'build/server.lua'),
        (Join-Path $extract 'lunet/v0.21.6/lunet-run.exe')
    )
    foreach ($path in $required) {
        if (-not (Test-Path -LiteralPath $path -PathType Leaf)) { throw "Archive is missing required artifact: $path" }
    }
    & (Join-Path $extract 'windows/test.ps1') -SkipBuild
    if ($LASTEXITCODE -ne 0) { throw 'Packaged Windows smoke failed' }
    Write-Host "Verified packaged Windows archive: $archivePath"
}
finally {
    if (Test-Path -LiteralPath $extract) { Remove-Item -LiteralPath $extract -Recurse -Force }
}
