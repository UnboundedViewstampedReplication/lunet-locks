param([switch]$SkipBuild)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'package_helpers.ps1')
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$config = Read-RuntimeConfig (Join-Path $root 'packaging/runtime.mk')
Assert-PaxeGitlink $root $config.PAXE_CORE_V040_COMMIT

$scratch = Join-Path $root ('.tmp/windows-package-' + [guid]::NewGuid().ToString('N'))
$runtime = Join-Path $scratch 'lunet'
$stage = Join-Path $scratch 'stage'
$archive = Join-Path $scratch $config.LUNET_WINDOWS_AMD64_ARCHIVE
$output = Join-Path $root 'lunet-locks-windows-amd64.zip'
New-Item -ItemType Directory -Path $runtime,$stage -Force | Out-Null
try {
    Invoke-WebRequest ("https://github.com/lua-lunet/lunet/releases/download/{0}/{1}" -f $config.LUNET_VERSION, $config.LUNET_WINDOWS_AMD64_ARCHIVE) -OutFile $archive
    Assert-Sha256 $archive $config.LUNET_WINDOWS_AMD64_SHA256
    Expand-Archive -LiteralPath $archive -DestinationPath (Join-Path $runtime $config.LUNET_VERSION)
    if (-not $SkipBuild) { & (Join-Path $PSScriptRoot 'build.ps1') }
    $artifacts = @(
        (Join-Path $root 'ext/paxe-core/target/release/paxe.dll'),
        (Join-Path $root 'ext/paxe-core/target/release/six-seven-server.exe')
    )
    Assert-RequiredArtifacts $artifacts
    Assert-RequiredArtifacts @((Join-Path $root 'build/server.lua'))
    $serviceDll = Join-Path $root 'ext/advisory_lock/target/release/lunet_advisory_lock.dll'
    Assert-RequiredArtifacts @($serviceDll)
    Copy-Item $artifacts $stage
    $nativeLib = Join-Path $stage 'lib'
    New-Item -ItemType Directory -Path $nativeLib -Force | Out-Null
    Copy-Item $serviceDll $nativeLib
    $paxeLib = Join-Path $root 'ext/paxe-core/target/release/paxe.lib'
    if (Test-Path -LiteralPath $paxeLib -PathType Leaf) { Copy-Item $paxeLib $stage }
    Copy-Item (Join-Path $root 'windows') $stage -Recurse -Force
    Copy-Item (Join-Path $root 'build') (Join-Path $stage 'build') -Recurse -Force
    Copy-Item (Join-Path $root 'README.md'),(Join-Path $root 'LICENSE') $stage
    Copy-Item (Join-Path $scratch 'lunet') $stage -Recurse -Force
    $tempOutput = Join-Path $scratch 'release.zip'
    Compress-Archive -Path (Join-Path $stage '*') -DestinationPath $tempOutput
    Move-Item -LiteralPath $tempOutput -Destination $output -Force
    Write-Host "Wrote $output"
}
finally {
    if (Test-Path -LiteralPath $scratch) { Remove-Item -LiteralPath $scratch -Recurse -Force }
}
