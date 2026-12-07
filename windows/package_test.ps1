$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'package_helpers.ps1')
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$config = Read-RuntimeConfig (Join-Path $root 'packaging/runtime.mk')
Assert-PaxeGitlink $root $config.PAXE_CORE_V040_COMMIT
$windowsTest = Get-Content -Raw (Join-Path $root 'windows/test.ps1')
if ($windowsTest -notmatch "lunet/v0\.21\.6/lunet-run\.exe") { throw 'Windows test does not check the packaged Lunet runtime path' }
if ($windowsTest -match "\.lunet/v0\.21\.6/lunet-run\.exe") { throw 'Windows test contains the obsolete checkout runtime path' }
if ($windowsTest -notmatch 'hosted-service smoke cannot be skipped') { throw 'Packaged Windows test may silently skip hosted-service smoke' }
if ($windowsTest -match '(?s)service_smoke\.ps1.*?\$LASTEXITCODE') { throw 'Windows test checks stale native exit status after a PowerShell smoke script' }
if ($windowsTest -notmatch 'ReceiveTimeout\s*=\s*10000') { throw 'PAXE smoke lacks a bounded receive timeout' }
if ($windowsTest -notmatch 'function Wait-Port') { throw 'PAXE smoke lacks readiness polling' }
if ($windowsTest -match 'Start-Sleep -Seconds 2') { throw 'PAXE smoke still relies on an unbounded fixed startup sleep' }
if ($windowsTest -notmatch '\$procs \+= \$a' -or $windowsTest -notmatch '\$procs \+= \$b') { throw 'PAXE smoke does not register each child immediately' }
$serviceSmoke = Get-Content -Raw (Join-Path $root 'windows/service_smoke.ps1')
if ($serviceSmoke -notmatch '"lease_ms"') { throw 'Windows lock smoke does not use the current lease_ms request field' }
if ($serviceSmoke -match '"expiry"') { throw 'Windows lock smoke uses the obsolete client-writable expiry field' }
if ($serviceSmoke -notmatch '\$holder = ''11111111-1111-1111-1111-111111111111''') { throw 'Windows lock smoke does not use a valid UUID lock holder' }
if ($serviceSmoke -notmatch 'function Wait-ServiceReady' -or $serviceSmoke -notmatch 'Wait-ServiceReady \$ports\[0\]') { throw 'Windows lock smoke does not wait for observable protocol readiness' }
if ($serviceSmoke -notmatch '\$s\.ReadTimeout\s*=\s*\$TimeoutMs') { throw 'Windows lock smoke lacks a bounded request read timeout' }
if ($serviceSmoke -notmatch '\$p\.WaitForExit\(10000\)' -or $serviceSmoke -notmatch '\$p\.Dispose\(\)') { throw 'Windows lock smoke does not wait for child exit before removing redirected logs' }
foreach ($id in @('6619137', '13238273', '19857409')) {
    if ($serviceSmoke -notmatch ('"id":' + $id + ',"name"')) { throw "Windows lock smoke omits the valid sparse NodeId $id" }
}
$packageScript = Get-Content -Raw (Join-Path $root 'windows/package.ps1')
if ($packageScript -notmatch 'Join-Path \$stage ''lib''') { throw 'Windows package does not stage the service DLL in its documented library directory' }
if ($packageScript -notmatch 'Assert-RequiredArtifacts @\(\$serviceDll\)') { throw 'Windows package does not fail clearly when the service DLL is missing' }
$packageVerify = Get-Content -Raw (Join-Path $root 'windows/package_verify.ps1')
if ($packageVerify -notmatch '\$extract ''lib/lunet_advisory_lock\.dll''') { throw 'Windows package verification does not require the service DLL at the loader path' }
if ($packageVerify -match '\$LASTEXITCODE') { throw 'Windows package verifier checks a stale native exit status after a PowerShell script' }
$unixVerify = Get-Content -Raw (Join-Path $root 'tests/package_verify.sh')
if ($unixVerify -match '"expiry"\s*:') { throw 'Unix package smoke uses the obsolete client-writable expiry field' }
if ($unixVerify -notmatch 'my \@expected' -or $unixVerify -notmatch 'index\(\$reply, \$marker\)') { throw 'Unix package smoke does not assert every sequential response' }
foreach ($verb in @('join', 'increment', 'decrement', 'leave')) {
    if ($unixVerify -match "drive_admin $verb .*\|\| true") { throw "Unix package smoke ignores failed $verb" }
}
if ($unixVerify -notmatch '(?s)if grep -q "STREAM ERROR".*?cat "\$work/stream\.err" >&2\s+exit 1\s+fi') { throw 'Unix package smoke does not fail on stream errors' }
if ($unixVerify -notmatch 'wait_for_node_boot\(\)' -or $unixVerify -notmatch 'wait_for_node_boot n4') { throw 'Unix package smoke has no bounded boot-readiness check for the joining replica' }
if ($unixVerify -notmatch 'grep -q ''"event":"state-status"'' "\$work/\$name\.out"') { throw 'Unix package smoke does not wait for the joining process boot event' }
if ($unixVerify -notmatch 'eeeeeeee-eeee-eeee-eeee-\$probe_id' -or $unixVerify -notmatch 'ffffffff-ffff-ffff-ffff-\$probe_id') { throw 'Unix package readiness probes do not use IDs disjoint from client exchanges' }
if ($unixVerify -notmatch '(?s)request_lines 28103 .*?ffffffff-ffff-ffff-ffff-\$probe_id.*?33333333-3333-3333-3333-333333333333'' 2; then') { throw 'Unix recovery readiness does not assert one successful recovered lease reply' }
if ($unixVerify -match '"id":404' -or $unixVerify -notmatch '"id":26476545') { throw 'Unix package reconfiguration does not use n4 configured NodeId' }
if ($unixVerify -notmatch 'lease_id=\$\(sed -n .*\$work/client\.out' -or $unixVerify -match 'lock_id\\":9201.*lease_id\\":5}"') { throw 'Unix package release does not use the lease ID returned by set' }

$scratch = Join-Path $root ('.tmp/package-tests-' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $scratch -Force | Out-Null
try {
    $artifact = Join-Path $scratch 'artifact with spaces.bin'
    Set-Content -LiteralPath $artifact -Value 'package fixture'
    $hash = (Get-FileHash -LiteralPath $artifact -Algorithm SHA256).Hash
    Assert-Sha256 $artifact $hash

    $wrongChecksum = $false
    try { Assert-Sha256 $artifact ('0' * 64) } catch { $wrongChecksum = $true }
    if (-not $wrongChecksum) { throw 'wrong checksum was accepted' }

    $missingArtifact = $false
    try { Assert-Sha256 (Join-Path $scratch 'missing.bin') $hash } catch { $missingArtifact = $true }
    if (-not $missingArtifact) { throw 'missing artifact was accepted' }

    $missingRequired = $false
    try { Assert-RequiredArtifacts @($artifact, (Join-Path $scratch 'missing.dll')) } catch { $missingRequired = $true }
    if (-not $missingRequired) { throw 'missing required package artifact was accepted' }

    # Each build gets a fresh stage. A stale file from a prior build must not
    # be visible in the next stage, including when the root path has spaces.
    $oldStage = Join-Path $scratch 'old stage'
    $newStage = Join-Path $scratch 'new stage'
    New-Item -ItemType Directory -Path $oldStage,$newStage -Force | Out-Null
    Set-Content -LiteralPath (Join-Path $oldStage 'stale.txt') -Value stale
    if (Test-Path -LiteralPath (Join-Path $newStage 'stale.txt')) { throw 'fresh stage inherited stale files' }
    if ($oldStage -eq $newStage) { throw 'repeated build reused its stage' }

    Write-Host 'package helper tests passed (wrong checksum, missing artifacts, spaces, fresh staging, PAXE gitlink)'
}
finally {
    if (Test-Path -LiteralPath $scratch) { Remove-Item -LiteralPath $scratch -Recurse -Force }
}
