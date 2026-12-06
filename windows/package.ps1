$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$version = 'v0.21.6'
$sha = 'fd6feaf292c610c7a426c1626af0cb5bb756a6ea79fab94146fd48075439073e'
$scratch = Join-Path $root '.tmp/windows-package'
$runtime = Join-Path $scratch "lunet/$version"
$stage = Join-Path $scratch 'stage'
$zip = Join-Path $root 'lunet-locks-windows-amd64.zip'
New-Item -ItemType Directory -Force -Path $runtime,$stage | Out-Null
$archive = Join-Path $scratch 'lunet-windows-amd64.zip'
Invoke-WebRequest "https://github.com/lua-lunet/lunet/releases/download/$version/lunet-windows-amd64.zip" -OutFile $archive
if ((Get-FileHash $archive -Algorithm SHA256).Hash.ToLower() -ne $sha) { throw 'Lunet Windows archive SHA-256 mismatch' }
Expand-Archive -LiteralPath $archive -DestinationPath $runtime -Force
& "$PSScriptRoot/build.ps1"
Copy-Item (Join-Path $root 'ext/paxe-core/target/release/paxe.dll') $stage
Copy-Item (Join-Path $root 'ext/paxe-core/target/release/paxe.lib') $stage -ErrorAction SilentlyContinue
Copy-Item (Join-Path $root 'ext/paxe-core/target/release/six-seven-server.exe') $stage
Copy-Item (Join-Path $root 'ext/advisory_lock/target/release/lunet_advisory_lock.dll') $stage
Copy-Item (Join-Path $root 'windows') $stage -Recurse -Force
Copy-Item (Join-Path $root 'README.md'),(Join-Path $root 'LICENSE') $stage
Copy-Item (Join-Path $scratch 'lunet') $stage -Recurse -Force
Compress-Archive -Path (Join-Path $stage '*') -DestinationPath $zip -Force
Write-Host "Wrote $zip"
